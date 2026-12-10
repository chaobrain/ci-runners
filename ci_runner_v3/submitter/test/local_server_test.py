"""Exercise the exported user folders through a real Unix relay and compute controller."""
import asyncio
import json
import os
from pathlib import Path
import sys
import unittest

from compute_submitter_test import LocalComputeCase, wait_for


class LocalServerTest(LocalComputeCase):
    node_names = ("node-a", "node-b")

    async def asyncSetUp(self):
        await super().asyncSetUp()
        export = self.root / "distribution"
        deploy = Path(__file__).resolve().parents[3] / "deployment/deploy.py"
        proc = await asyncio.create_subprocess_exec(sys.executable, str(deploy), "layout", "--root", str(export))
        self.assertEqual(await proc.wait(), 0)
        # Run the entire user distribution outside the controller distribution.
        self.user = self.root / "separate user directory"
        (export / "user").rename(self.user)
        self.local = self.user / "local_server"
        self.listen = self.root / "local.sock"
        self.client_config = self.root / "client.toml"
        self.client_config.write_text(f"socket_path = {json.dumps(str(self.listen))}\n"
                                      f"controller_socket_path = {json.dumps(str(self.compute.socket_path))}\n")
        self.relay = await self.start_service()

    async def process(self, script, *args):
        env = {**os.environ, "COMPUTE_SUBMITTER_CONFIG": str(self.client_config),
               "COMPUTE_SUBMITTER_TOKEN_FILE": str(self.credential)}
        env.pop("COMPUTE_SUBMITTER_PATH", None)
        client = await asyncio.create_subprocess_exec(
            sys.executable, "-E", str(script), *args, cwd=self.root, env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        self.clients.append(client)
        return client

    async def start_service(self):
        service = await self.process(self.local / "local_server.py")
        ready = await asyncio.wait_for(service.stderr.readline(), 5)
        self.assertIn(b"Listening on", ready, ready)
        return service

    async def cli(self, *args, expected=0):
        client = await self.process(self.local / "compute_submitter.py", *args)
        output, error = await asyncio.wait_for(client.communicate(), 10)
        self.assertEqual(client.returncode, expected, error)
        return output

    async def test_workspace_submits_binary_archive_and_queries_each_matrix(self):
        self.slurm.nodes_by_job[102] = "node-b"
        self.slurm.auto_allocate = True
        workspace = self.user / "workspace"
        (workspace / "cluster_job/data/extra.bin").write_bytes(bytes(range(256)) * 1500)
        client = await self.process(workspace / "submit.py", "--python-path", sys.executable)
        output, error = await asyncio.wait_for(client.communicate(), 15)
        self.assertEqual(client.returncode, 0, error)
        events = [json.loads(line) for line in output.splitlines()]
        ack, final = events[0], events[-1]
        self.assertEqual(ack["task_ids"], ["task-0", "task-1"])
        self.assertTrue(final["success"])
        matrices = []
        for name, result in zip(("node-a", "node-b"), final["job_results"], strict=True):
            query = json.loads(await self.cli("query", ack["workflow_id"], result["task_id"]))
            self.assertEqual((query["executor_name"], query["state"]), (name, "PASSED"))
            matrices.append(json.loads((Path(query["result_dir"]) / "matrix_result.json").read_bytes())["result"])
        self.assertEqual(matrices, [[[58, 64], [139, 154]], [[116, 128], [278, 308]]])
        workflow = json.loads(await self.cli("query-workflow", ack["workflow_id"]))["workflows"][0]
        self.assertEqual([task["state"] for task in workflow["task_list"]], ["PASSED", "PASSED"])
        self.assertEqual(json.loads(await self.cli("query-workflow"))["workflows"], [])
        self.assertEqual(json.loads(await self.cli("query-queue", ack["workflow_id"]))["task_count"], 2)
        status = json.loads(await self.cli("user-status"))
        self.assertEqual((status["user"], status["user_task_count"]), ("alice", 0))
        history = json.loads(await self.cli("history", ack["workflow_id"]))["workflows"][0]
        self.assertEqual(history["report_dir"], ack["report_dir"])
        self.assertTrue(history["finished_at"])
        self.assertTrue(all("finished_at" not in task for task in history["task_list"]))
        denied = json.loads(await self.cli("status", expected=1))
        self.assertFalse(denied["success"])
        self.credential.write_text(self.tokens["admin"] + "\n")
        self.assertTrue(json.loads(await self.cli("status"))["success"])
        user_info = json.loads(await self.cli("query-user-info", "alice", "--limit", "1"))
        self.assertEqual((user_info["requester"], user_info["user"]), ("admin", "alice"))
        self.assertEqual(user_info["history"]["workflows"][0]["workflow_id"], ack["workflow_id"])
        usage = json.loads(await self.cli("query_usage", "--scope", "user", "--user-id", "alice",
                                         "--start-time", "2020-01-01T00:00:00Z",
                                         "--end-time", "2100-01-01T00:00:00Z"))
        self.assertEqual((usage["type"], usage["user"]), ("usage", "alice"))
        self.assertEqual(set(usage["sources"]), {"compute"})
        logs = json.loads(await self.cli("query-service-logs", "--limit", "1"))
        self.assertEqual(logs["type"], "service_logs")
        self.assertLessEqual(len(logs["logs"]), 1)
        batch = json.loads(await self.cli("cancel-user-tasks", "alice"))
        self.assertTrue(batch["accepted"])

    async def test_half_close_and_restart_preserve_workflow_and_forward_live_controls(self):
        request, package = self.wire(self.plan(2))
        ack, original, writer = await self.open_request(request, self.listen)
        workflow_id = ack["workflow_id"]
        wf = self.core.workflows_by_id[workflow_id]
        writer.write(package)
        await writer.drain()
        writer.write_eof()
        await wait_for(lambda: wf.submission_complete)
        # The write-half is closed. The client can still read new controller events.
        event = json.loads(await asyncio.wait_for(original.readline(), 5))
        self.assertEqual(event, {"type": "source_received", "workflow_id": workflow_id})
        self.relay.terminate()
        await asyncio.wait_for(self.relay.wait(), 5)
        self.assertFalse(self.listen.exists())
        self.assertTrue(self.compute.socket_path.is_socket())
        self.relay = await self.start_service()
        self.assertEqual(json.loads(await self.cli("query", workflow_id, "task-0"))["state"], "QUEUED")
        terminal = await self.process(self.local / "compute_submitter.py", "attach", workflow_id)
        await wait_for(lambda: bool(wf.adapter.listeners))
        cancelled = json.loads(await self.cli("cancel", workflow_id, "task-1"))
        self.assertEqual(cancelled["state"], "CANCELLED")
        self.slurm.states[wf.slurm_job_ids[0]] = "RUNNING"
        output, error = await asyncio.wait_for(terminal.communicate(), 10)
        self.assertEqual((output, error, terminal.returncode), (b"ran\n", b"", 1))
        self.assertFalse(wf.cancelled)

    async def test_second_listener_and_missing_upstream_leave_socket_ownership_intact(self):
        self.assertEqual(self.listen.stat().st_mode & 0o777, 0o600)
        inode = self.listen.stat().st_ino
        duplicate = await self.process(self.local / "local_server.py")
        await asyncio.wait_for(duplicate.communicate(), 5)
        self.assertEqual(duplicate.returncode, 1)
        self.assertEqual(self.listen.stat().st_ino, inode)
        self.client_config.write_text(f"socket_path = {json.dumps(str(self.listen))}\n"
                                      f"controller_socket_path = {json.dumps(str(self.listen))}\n")
        loop = await self.process(self.local / "local_server.py")
        _, error = await asyncio.wait_for(loop.communicate(), 5)
        self.assertIn(b"different from socket_path", error)
        self.relay.terminate()
        await asyncio.wait_for(self.relay.wait(), 5)
        self.client_config.write_text(f"socket_path = {json.dumps(str(self.listen))}\n"
                                      f"controller_socket_path = {json.dumps(str(self.root / 'absent.sock'))}\n")
        self.relay = await self.start_service()
        response, _, _ = await self.open_request({"type": "submit_compute", "padding": "x" * 400_000}, self.listen)
        self.assertFalse(response["accepted"])
        self.assertIn("controller unavailable", response["error"])


if __name__ == "__main__":
    unittest.main()
