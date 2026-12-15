"""Local TLS submission to mixed login modes, using real executor processes."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from unittest.mock import patch

from compute_server_test import LocalComputeCase, wait_for


class SharedDirect_RoutingTest(LocalComputeCase):
    node_names = ("node-a", "node-b")
    shared_nodes = ("node-b",)

    async def test_mixed_workflow_delivers_both_modes(self):
        self.assertEqual(self.core.shared_direct_executors, {"node-b"})
        self.assertEqual(self.core.identity_executors, {"node-a"})
        target = self.allowed / "run"
        plan = self.plan(2, result_dir=str(target))
        plan["task_list"][0]["resources"]["node"] = "node-a"
        plan["task_list"][1]["task_inputs"] = {"inputs/arg.json": 42}
        self.slurm.nodes_by_job[102] = "node-b"  # No node supplied by the client.
        self.slurm.auto_allocate = True
        (self.project / "run.py").write_text(
            'import json, os, pathlib, stat\n'
            'out = pathlib.Path(os.environ["CI_JOB_RESULT_DIR"])\n'
            'assert "SHARED_TEST" not in os.environ\n'
            'if (out / "inputs").exists():\n'
            '    assert json.loads((out / "inputs/arg.json").read_text()) == 42\n'
            '    assert os.environ["CUDA_VISIBLE_DEVICES"] == ""\n'
            '    assert len(os.sched_getaffinity(0)) == 1\n'
            'answer = out / "answer"\nanswer.touch(mode=0o600)\n'
            'answer.write_text(json.dumps([os.geteuid(),stat.S_IMODE(out.stat().st_mode)]))\n'
            'print("ran", flush=True)\n')
        request, package = self.wire(plan)
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        writer.write(package)
        await writer.drain()
        result = await self.read_result(reader)
        self.assertTrue(result["success"], result)
        self.assertEqual(result["delivery"]["status"], "delivered")
        self.assertEqual(result["report_states"], {"node-a": "COLLECTED", "node-b": "COLLECTED"})
        shared = target / "node-b/102"
        self.assertEqual(json.loads((shared / "answer").read_text()), [os.geteuid(), 0o777])
        self.assertNotEqual(json.loads((target / "node-a/101/answer").read_text())[1], 0o777)
        self.assertIn("仅计入调度", (shared / "console.log").read_text())
        self.assertEqual({p.name for p in shared.iterdir()}, {"console.log", "inputs", "answer"})
        self.assertFalse((self.root / "sudo-called").exists())
        core = self.settings.workflow_result_root / ack["workflow_id"]
        self.assertEqual(json.loads((target / "scheduler.jsonl").read_text().splitlines()[-1])["event"], "finished")
        for path in core.rglob("*"):
            if path.is_file():
                self.assertEqual(path.read_bytes(), (target / path.relative_to(core)).read_bytes())
        await wait_for(lambda: not (self.root / "node-b/ci_task/outputs" / ack["workflow_id"]).exists())

    async def test_config_mismatch_prevents_dispatch_in_both_directions(self):
        self.settings.executors["node-a"]["compute_mode"] = "shared_direct"
        self.settings.executors["node-b"]["compute_mode"] = "user_uid"
        self.slurm.nodes_by_job[102] = "node-b"
        self.slurm.auto_allocate = True
        # A dispatch failure ends its workflow. Exercise each direction independently.
        for reason in ("shared_direct", "verified user identity"):
            request, package = self.wire()
            ack, reader, writer = await self.open_request(request)
            self.assertTrue(ack["accepted"], ack)
            writer.write(package)
            await writer.drain()
            result = await self.read_result(reader)
            self.assertFalse(result["success"])
            self.assertIn(reason, str(result["errors"]))
        self.assertFalse(any(item[0] == "receive-source" for item in self.transfers))


class SharedDirect_ControlTest(LocalComputeCase):
    shared_nodes = ("node-a",)
    real_scopes = os.environ.get("RUNNER_TEST_REAL_SCOPES") == "1"

    async def _control_submit(self, plan):
        self.slurm.auto_allocate = True
        request, package = self.wire(plan)
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        writer.write(package)
        await writer.drain()
        return ack["workflow_id"], reader

    async def test_cancel_cleans_one_group_and_preserves_sibling(self):
        marker = self.root / "pids"
        gate = self.root / "release"
        plan = self.plan(2)
        plan["task_list"][0]["command"] = ["python", "-c",
            'import os,pathlib,subprocess,sys,time\n'
            'child=subprocess.Popen([sys.executable,"-c","import time; time.sleep(30)"])\n'
            'pathlib.Path(sys.argv[1]).write_text(f"{os.getpid()} {child.pid}")\ntime.sleep(30)', str(marker)]
        plan["task_list"][1]["command"] = ["python", "-c",
            'import pathlib,time,sys\nwhile not pathlib.Path(sys.argv[1]).exists(): time.sleep(.02)', str(gate)]
        workflow, reader = await self._control_submit(plan)
        try:
            await wait_for(lambda: marker.exists() and self.core.slurm_jobs_by_id[102].started)
            parent, child = marker.read_text().split()
            if self.real_scopes:
                self.assertIn("ci-job-101-", Path(f"/proc/{child}/cgroup").read_text())
            reply, _, _ = await self.open_request({"type": "cancel_task", "workflow_id": workflow,
                                                   "login": "alice", "password": self.passwords["alice"], "task_id": "task-0"})
            self.assertEqual(reply["state"], "CANCELLING")
            await wait_for(lambda: self.core.slurm_jobs_by_id[101].finished)
            for pid in (parent, child):
                info = Path(f"/proc/{pid}/stat")
                self.assertTrue(not info.exists() or info.read_text().rsplit(") ", 1)[1].startswith("Z"))
            self.assertFalse(self.core.slurm_jobs_by_id[102].finished)
        finally:
            gate.touch()
        result = await self.read_result(reader)
        self.assertEqual([r["state"] for r in result["job_results"]], ["CANCELLED", "PASSED"])
        self.assertEqual(result["report_states"], {"node-a": "COLLECTED"})
        self.assertFalse((self.root / "sudo-called").exists())

    async def test_deadline_stops_explicit_node_without_retry(self):
        plan = self.plan()
        plan["task_list"][0]["resources"]["node"] = "node-a"
        self.slurm.starts[101] = datetime.now(timezone.utc) - timedelta(seconds=57)
        (self.project / "run.py").write_text(
            'import time\nprint("started-once", flush=True)\ntime.sleep(30)\n')
        # The controller also tracks its own deadline. Check the node's receipt independently.
        with patch.object(self.core, "record_executor_job_done", wraps=self.core.record_executor_job_done) as done:
            workflow, reader = await self._control_submit(plan)
            result = await self.read_result(reader)
        self.assertEqual(done.await_args.args[1:], (124, "timeout"))
        self.assertFalse(done.await_args.kwargs["cancelled"])
        self.assertEqual(result["job_results"][0]["state"], "TIMEOUT")
        self.assertEqual(self.slurm.releases, [101])
        log = (self.settings.workflow_result_root / workflow / "node-a/101/console.log").read_text()
        self.assertEqual(log.count("started-once"), 1)
        if self.real_scopes:
            self.assertNotIn("仅计入调度", log)
        self.assertEqual(result["delivery"]["status"], "skipped")
