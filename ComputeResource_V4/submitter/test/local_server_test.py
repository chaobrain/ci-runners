"""Exercise the exported compute client over a real TLS TCP connection."""
import asyncio
from contextlib import redirect_stderr
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import ssl
import tarfile
import tomllib
import unittest
from unittest.mock import patch

from compute_server_test import LocalComputeCase, wait_for
import compute_client
from permission_test_support import Free_TCPPort, TLSFixture
from permission_client import Compute_ParseNetwork, Controller_ReadSettings
from submission_protocol import Local_config_read


class Local_ConfigTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.enterContext(patch.dict(os.environ, {"HOME": str(self.root)}))
        self.source = self.root / "ComputeResource_V4/compute_client"
        self.source.mkdir(parents=True)
        self.central = self.root / ".config/compute/compute_client.toml"
        self.central.parent.mkdir(parents=True)

    def _assert_selected_config(self, directory, expected, *, env=None, explicit=None, missing=False):
        program = directory / Path(compute_client.__file__).name
        argv = [str(program)]
        if explicit is not None:
            argv += ["--config", str(explicit)]
        with patch.object(compute_client, "__file__", str(program)), \
                patch.object(sys, "argv", argv + ["query-workflow"]), \
                patch.dict(os.environ, {"HOME": str(self.root), **(env or {})}, clear=True), \
                redirect_stderr(io.StringIO()) as error:
            self.assertEqual(compute_client.main(), 1)
            if missing:
                self.assertIn(str(expected), error.getvalue())
            else:
                self.assertIn(f"invalid local configuration: {expected}", error.getvalue())

    def test_client_default_and_explicit_overrides(self):
        environment = self.root / "personal.toml"
        explicit = self.root / "selected.toml"
        for path in (self.central, environment, explicit):
            path.touch(mode=0o600)
            path.write_text("[")
        self._assert_selected_config(self.source, self.central)
        self._assert_selected_config(self.source, environment,
                                     env={"COMPUTE_CLIENT_CONFIG": str(environment)})
        self._assert_selected_config(self.source, explicit,
                                     env={"COMPUTE_CLIENT_CONFIG": str(environment)}, explicit=explicit)

    def test_client_ignores_legacy_files_and_server_config(self):
        self.central.with_suffix(".toml.example").write_text("[")
        legacy = self.central.with_name("compute_submitter.toml")
        legacy.write_text("[")
        (self.root / "config").mkdir()
        (self.root / "config/local_server.toml").write_text("[")
        self._assert_selected_config(self.source, self.central,
                                     env={"COMPUTE_SUBMITTER_CONFIG": str(legacy)}, missing=True)
        portable = self.root / "delivery/local_server"
        portable.mkdir(parents=True)
        (portable / "controller.toml").write_text("[")
        (portable / "compute_submitter.toml").write_text("[")
        self._assert_selected_config(portable, self.central, missing=True)

    def test_client_config_excluded_from_source(self):
        project = self.root / "project"
        folder = project / "nested"
        folder.mkdir(parents=True)
        private = folder / "personal.toml"
        private.write_text("token-fixture")
        (project / "compute_client.toml").write_text("other-fixture")
        (project / "alias").hardlink_to(private)
        (self.root / ".netrc").write_text("hidden-netrc")
        (project / "netrc-copy").hardlink_to(self.root / ".netrc")
        (folder / ".netrc").write_text("another-secret")
        (folder / "job.py").touch()
        for include in (["."], ["nested", "alias", "compute_client.toml"], ["nested/personal.toml"]):
            with self.subTest(include=include), io.BytesIO() as stream:
                compute_client.pack_source({"root": project, "include": include}, stream, config_path=private)
                self.assertNotIn(b"token-fixture", stream.getvalue())
                self.assertNotIn(b"other-fixture", stream.getvalue())
                with tarfile.open(fileobj=stream) as archive:
                    expected = [] if include == ["nested/personal.toml"] else ["nested", "nested/job.py"]
                    self.assertEqual(archive.getnames(), expected)

    def test_netrc_requires_exact_host_and_private_credentials(self):
        tls = TLSFixture(self.root)
        tls.client_write(self.central)
        netrc = self.root / ".netrc"
        for line in ("default login alice password secret", "machine 127.0.0.1 login alice",
                     "machine elsewhere login alice password secret", "invalid secret"):
            netrc.write_text(line)
            with self.assertRaises(ValueError) as error:
                Local_config_read(self.central)
            self.assertNotIn("secret", str(error.exception))
        netrc.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "private"):
            Local_config_read(self.central)

    def test_client_configuration_validates_tcp_and_tls(self):
        tls = TLSFixture(self.root)
        tls.client_write(self.central)
        parsed = Local_config_read(self.central)
        self.assertEqual(parsed.password, "token-fixture")
        self.assertNotIn(parsed.password, repr(parsed))
        self.assertEqual((parsed.controller_host, parsed.controller_port), ("127.0.0.1", tls.port))
        self.assertTrue(parsed.tls_context.check_hostname)
        self.assertEqual(parsed.tls_context.verify_mode, ssl.CERT_REQUIRED)
        relative = tls.client_config().replace(str(tls.ca_file), "../../test-tls/certificate.pem")
        self.central.write_text(relative)
        self.assertTrue(Local_config_read(self.central).tls_context.check_hostname)
        for invalid in (
            tls.client_config() + 'token=" "\n',
            tls.client_config() + "token=42\n",
            tls.server_config(),
            'controller_host = ""\n',
            tls.client_config().replace("127.0.0.1", "0.0.0.0"),
            tls.client_config().replace(f"controller_port = {tls.port}", "controller_port = 0"),
            tls.client_config().replace(f"controller_port = {tls.port}", "controller_port = 65536"),
            tls.client_config().replace(str(tls.ca_file), "/missing/ca.pem"),
            'socket_path = "/old.sock"\n',
            'controller_socket_path = "/old.sock"\n',
            'controller_host = "127.0.0.1"\n',
        ):
            with self.subTest(config=invalid):
                self.central.write_text(invalid)
                with self.assertRaises((ValueError, OSError)):
                    Local_config_read(self.central)

    def test_controller_configuration_requires_tls_and_specific_listen_address(self):
        tls = TLSFixture(self.root)
        settings = tomllib.loads(tls.server_config())["compute"]
        settings.pop("listen_port")
        network = Compute_ParseNetwork(settings, self.central)
        self.assertEqual(network.listen_port, 8766)
        self.assertEqual(network.max_package_bytes, 1024 ** 3)
        self.assertEqual(network.tls_context.minimum_version, ssl.TLSVersion.TLSv1_2)
        for overrides in (
            {"listen_host": "0.0.0.0"}, {"listen_host": "::"},
            {"listen_port": 0}, {"listen_port": 65536},
            {"tls_cert_file": "relative.pem"}, {"tls_key_file": "/missing/key.pem"},
            {"max_package_bytes": 0},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                Compute_ParseNetwork({**settings, **overrides}, self.central)
        with self.assertRaisesRegex(ValueError, "socket_path"):
            Controller_ReadSettings(b'[compute]\nsocket_path="/old.sock"')


class SDKResultTest(unittest.TestCase):
    def test_sdk_displays_only_confirmed_delivery_paths(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.enterContext(patch.dict(os.environ, {"HOME": str(root)}))
        config = root / "compute_client.toml"
        TLSFixture(root).client_write(config)
        private = "/controller/ci_runner_core/result/workflow"
        plan = {
            "workflow_context": {
                "source": {"root": str(Path(__file__).parent), "include": [Path(__file__).name]},
                "environment": {"python_path": sys.executable},
            },
            "task_list": [{
                "command": ["python", "run.py"],
                "resources": {"cpus": 1, "gpus": 0, "memory": "1G", "minutes": 5},
            }],
        }
        ack = {"accepted": True, "workflow_id": "workflow", "task_ids": ["task-0"], "report_dir": private}
        report = {
            "type": "result", "success": False, "report_dir": private,
            "job_results": [{"task_id": "task-0", "result_dir": private + "/node/1"}],
            "errors": [f"could not collect '{private}/node/1'", "ci_runner_core/result/earlier"],
        }
        for configured_dir, option, expected, status in (
            (None, None, None, "skipped"),
            ("/shared/from-plan", None, "/shared/from-plan", "delivered"),
            ("/shared/from-plan", "", None, "skipped"),
            ("/shared/from-plan", Path("/shared/override"), "/shared/override", "delivered"),
            (None, "/shared/run", "/shared/run", "failed"),
            (None, "/shared/run", "/shared/run", "unconfirmed"),
            (None, "/shared/run", "/shared/run", None),
        ):
            with self.subTest(configured_dir=configured_dir, option=option, status=status):
                context = dict(plan["workflow_context"])
                if configured_dir is not None:
                    context["result_dir"] = configured_dir
                response = report.copy()
                if status:
                    response["delivery"] = {"status": status}
                if status == "delivered":
                    response["delivery"].update(mode="direct", path=expected)
                events = []
                with patch.object(compute_client._protocol, "Compute_Connect") as connect:
                    connection = connect.return_value.__enter__.return_value
                    connection.makefile.return_value = io.BytesIO(
                        b"".join(compute_client._protocol.encode_message(event) for event in (ack, response))
                    )
                    result = compute_client.Compute_Submit(
                        {**plan, "workflow_context": context}, config=config,
                        on_event=events.append, result_dir=option,
                    )
                    sent = json.loads(connection.sendall.call_args_list[0].args[0])
                self.assertEqual(sent["password"], "token-fixture")
                self.assertEqual(sent["workflow_context"].get("result_dir"), expected)
                self.assertEqual(context.get("result_dir"), configured_dir)
                self.assertEqual(result, events[-1])
                self.assertNotIn("ci_runner_core/result", json.dumps(events))
                self.assertNotIn("report_dir", events[0])
                self.assertNotIn("result_dir", result["job_results"][0])
                if status == "delivered":
                    self.assertEqual(result["result_dir"], expected)
                else:
                    self.assertNotIn("result_dir", result)


class TCPClientTest(LocalComputeCase):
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
        self.assertFalse((self.local / "local_server.py").exists())
        self.client_config = self.local / "compute_client.toml"
        self._client_select("alice")

    async def process(self, script, *args):
        env = {**os.environ, "HOME": str(self.root), "COMPUTE_CLIENT_CONFIG": str(self.client_config)}
        env.pop("COMPUTE_SUBMITTER_PATH", None)
        client = await asyncio.create_subprocess_exec(
            sys.executable, "-E", str(script), *args, cwd=self.root, env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        self.clients.append(client)
        return client

    async def cli(self, *args, expected=0):
        client = await self.process(self.local / "compute_submitter.py", *args)
        output, error = await asyncio.wait_for(client.communicate(), 10)
        self.assertEqual(client.returncode, expected, error)
        return output

    async def test_workspace_submits_binary_archive_and_queries_each_cpu_task(self):
        self.slurm.nodes_by_job[102] = "node-b"
        self.slurm.auto_allocate = True
        source = self.user / "workspace/CPU_task_E_Slurm"
        (source / "extra.bin").write_bytes(bytes(range(256)) * 1500)
        plan = self.plan(2, source={"root": str(source)})
        for index, task in enumerate(plan["task_list"]):
            task["task_inputs"] = {"parameters.json": {"index": index}}
        program = [sys.executable, "-E", str(self.local / "compute_submitter.py"), "submit"]
        client = await self.start_cli(plan, program=program)
        output, error = await asyncio.wait_for(client.communicate(), 15)
        self.assertEqual(client.returncode, 0, error)
        events = [json.loads(line) for line in output.splitlines()]
        ack, final = events[0], events[-1]
        self.assertEqual(ack["task_ids"], ["task-0", "task-1"])
        self.assertTrue(final["success"])
        inputs = []
        for name, result in zip(("node-a", "node-b"), final["job_results"], strict=True):
            query = json.loads(await self.cli("query", ack["workflow_id"], result["task_id"]))
            self.assertEqual((query["executor_name"], query["state"]), (name, "PASSED"))
            directory = Path(query["result_dir"])
            self.assertIn("333383335000", (directory / "console.log").read_text())
            inputs.append(json.loads((directory / "parameters.json").read_text()))
        self.assertEqual(inputs, [{"index": 0}, {"index": 1}])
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
        self._client_select("admin")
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

    async def test_disconnect_and_reconnect_preserve_workflow_and_live_controls(self):
        request, package = self.wire(self.plan(2))
        ack, original, writer = await self.open_request(request)
        workflow_id = ack["workflow_id"]
        wf = self.core.workflows_by_id[workflow_id]
        # Fragment the archive across multiple writes, independent of TCP/TLS
        # framing. A complete upload may detach before the job finishes.
        for offset in range(0, len(package), 317):
            writer.write(package[offset:offset + 317])
            await writer.drain()
        event = json.loads(await asyncio.wait_for(original.readline(), 5))
        self.assertEqual(event, {"type": "source_received", "workflow_id": workflow_id})
        writer.transport.abort()
        try:
            await writer.wait_closed()
        except OSError:
            pass
        await wait_for(lambda: wf.submission_complete)
        self.assertEqual(json.loads(await self.cli("query", workflow_id, "task-0"))["state"], "QUEUED")
        terminal = await self.process(self.local / "compute_submitter.py", "attach", workflow_id)
        await wait_for(lambda: bool(wf.adapter.listeners))
        cancelled = json.loads(await self.cli("cancel", workflow_id, "task-1"))
        self.assertEqual(cancelled["state"], "CANCELLED")
        self.slurm.states[wf.slurm_job_ids[0]] = "RUNNING"
        output, error = await asyncio.wait_for(terminal.communicate(), 10)
        self.assertEqual((output, error, terminal.returncode), (b"ran\n", b"", 1))
        self.assertFalse(wf.cancelled)

    async def test_tls_rejects_untrusted_and_wrong_hostname_before_authentication(self):
        host, port = self.compute.network.listen_host, self.compute.network.listen_port
        requests = len(self.permission.requests)
        for context, hostname in (
            (ssl.create_default_context(), host),
            (self.tls.client_context(), "wrong-host.invalid"),
        ):
            with self.subTest(hostname=hostname), self.assertRaises(ssl.SSLCertVerificationError):
                await asyncio.open_connection(host, port, ssl=context, server_hostname=hostname)
        self.assertEqual(len(self.permission.requests), requests)
        self.assertFalse(self.core.workflows_by_id)

    async def test_plain_tcp_cannot_access_compute(self):
        reader, writer = await asyncio.open_connection(self.compute.network.listen_host,
                                                         self.compute.network.listen_port)
        self.writers.append(writer)
        writer.write(b"not a TLS connection\n")
        await writer.drain()
        try:
            data = await asyncio.wait_for(reader.read(), 5)
        except ConnectionError:
            data = b""
        self.assertEqual(data, b"")
        self.assertFalse(self.core.workflows_by_id)

    async def test_shared_input_and_output_are_not_in_the_uploaded_archive(self):
        shared = self.root / "shared"
        shared.mkdir()
        data2, output = shared / "data2", shared / "result"
        data2.write_text("7")
        (self.project / "data1").write_text("6")
        (self.project / "run.py").write_text(
            "from pathlib import Path\nimport sys\n"
            "Path(sys.argv[2]).write_text(str(int(Path('data1').read_text()) * int(Path(sys.argv[1]).read_text())))\n"
        )
        plan = self.plan()
        plan["task_list"][0]["command"] = ["python", "run.py", str(data2), str(output)]
        self.slurm.auto_allocate = True
        client = await self.start_cli(plan)
        stdout, stderr = await asyncio.wait_for(client.communicate(), 15)
        self.assertEqual(client.returncode, 0, stderr)
        self.assertTrue(json.loads(stdout.splitlines()[-1])["success"])
        self.assertEqual(output.read_text(), "42")
        _, archive = self.wire(plan)
        import io
        import tarfile
        with tarfile.open(fileobj=io.BytesIO(archive)) as packaged:
            self.assertIn("data1", packaged.getnames())
            self.assertNotIn("data2", packaged.getnames())
            self.assertNotIn("result", packaged.getnames())

    async def test_unreachable_tcp_endpoint_reports_failure(self):
        self.client_config.write_text(self.tls.client_config(Free_TCPPort()))
        client = await self.process(self.local / "compute_submitter.py", "query-workflow")
        _, error = await asyncio.wait_for(client.communicate(), 5)
        self.assertEqual(client.returncode, 1)
        self.assertTrue(error)

    async def test_client_rejects_old_token_even_with_valid_netrc(self):
        legacy = self.root / ".netrc"
        legacy.touch(mode=0o600)
        legacy.write_text(f"machine 127.0.0.1 login alice password {self.passwords['alice']}\n")
        valid = self.tls.client_config()
        cases = (
            (valid, 0o644, b"private file"),
            (valid + 'token = "token-fixture"\n', 0o600, b"unknown compute client configuration"),
        )
        for contents, mode, message in cases:
            with self.subTest(message=message):
                self.client_config.write_text(contents)
                self.client_config.chmod(mode)
                client = await self.process(self.local / "compute_submitter.py", "query-workflow")
                output, error = await asyncio.wait_for(client.communicate(), 5)
                self.assertEqual((client.returncode, output), (1, b""))
                self.assertIn(message, error)
                self.assertNotIn(b"token-fixture", error)
        self.assertEqual(self.permission.requests, [])


if __name__ == "__main__":
    unittest.main()
