"""Compute TLS CLI, local CI socket, and the real Executor/Worker protocol."""
import asyncio
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tarfile
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

from client_paths import COMPUTE_CLIENT_DIR, add_client_paths

add_client_paths()
from compute_client import pack_source
from permission_client import PermissionClient
from permission_test_support import (
    Fixture_ComputeServer, Fixture_Identity, Free_TCPPort, PermissionFixture, TLSFixture, compute_policy,
)
from scheduler import Scheduler, Slurm, encode_message
from controller import serve_submission_sockets
from ci.server import CIServer
from ci_server_test import config


class LocalSlurm(Slurm):
    def __init__(self, settings):
        super().__init__(settings)
        self.submissions = []
        self.states = {}
        self.releases = []
        self.auto_allocate = False
        self.gres = "(null)"
        self.held = set()
        self.nodes_by_job = {}
        self.starts = {}

    def _job_comment(self, job_id):
        return next(arg.removeprefix("--comment=") for arg in self.submissions[job_id - 101]
                    if arg.startswith("--comment="))

    async def run(self, command, *args):
        if command == "sbatch":
            if "--external" not in args or "--parsable" not in args:
                raise AssertionError(args)
            job = 101 + len(self.submissions)
            self.submissions.append(args)
            if "--hold" in args:
                self.held.add(job)
            self.states[job] = "RUNNING" if self.auto_allocate and job not in self.held else "PENDING"
            return str(job)
        if command == "squeue":
            if "--format=%i|%k|%r" in args:
                return "\n".join(f"{job}|{self._job_comment(job)}|{'JobHeldUser' if job in self.held else 'Resources'}"
                                 for job, state in self.states.items() if state == "PENDING")
            if "--format=%i|%k" in args:
                return "\n".join(f"{job}|{self._job_comment(job)}" for job in self.states)
            if any(arg.startswith("--format=%i|%P|") for arg in args):
                priority = any("%Q" in arg for arg in args)
                return "\n".join(f"{job}|cpu|{state}|{self.nodes_by_job.get(job, 'node-a') if state == 'RUNNING' else '(null)'}"
                                 + (f"|{200 - job}" if priority else "") + "|None"
                                 for job, state in self.states.items())
            return "\n".join(f"{job}|{state}" for job, state in self.states.items())
        if command == "scancel":
            job = int(args[0])
            self.releases.append(job)
            self.held.discard(job)
            del self.states[job]
            return ""
        if command == "scontrol" and args[0] == "release":
            self.held.remove(int(args[1]))
            return ""
        if command == "scontrol" and args[:2] == ("show", "nodes"):
            names = self.config.executor_names
            selectors = [arg for arg in args[2:] if not arg.startswith("-")]
            if selectors:
                names = names.intersection(selectors[0].split(","))
            return "\n".join(f"NodeName={node} AvailableFeatures=ci_general ActiveFeatures=ci_general Gres={self.gres} "
                             "GresUsed=(null) State=IDLE+EXTERNAL Partitions=cpu,gpu CPUAlloc=0 CPUTot=16 CPUEfctv=16 "
                             "RealMemory=16384 AllocMem=0 MemSpecLimit=0" for node in sorted(names))
        if command == "scontrol" and args[:2] == ("show", "partitions"):
            nodes = ",".join(sorted(self.config.executor_names))
            return "\n".join(f"PartitionName={name} State=UP Nodes={nodes} PriorityTier=1 Exclusive=NO MaxTime=UNLIMITED"
                             for name in ("cpu", "gpu"))
        if command == "scontrol" and args[:2] == ("show", "job"):
            job_id = int(args[-1])
            start = self.starts.setdefault(job_id, datetime.now(timezone.utc))
            minutes = int(next(a[7:] for a in self.submissions[job_id - 101] if a.startswith("--time=")))
            end = start + timedelta(minutes=minutes)
            return (f"Nodes={self.nodes_by_job.get(job_id, 'node-a')} CPU_IDs=0 Mem=1024 GRES=\n"
                    f"StartTime={start.isoformat()} EndTime={end.isoformat()}")
        if command == "scontrol" and args[:2] == ("show", "drainedtres"):
            return ""
        raise AssertionError((command, args))


async def wait_for(predicate):
    async with asyncio.timeout(10):
        while not predicate():
            await asyncio.sleep(0.01)


class LocalComputeCase(unittest.IsolatedAsyncioTestCase):
    node_names = ("node-a",)
    shared_nodes = ()
    real_scopes = False

    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.project = self.root / "project"
        (self.project / "nested").mkdir(parents=True)
        (self.project / "nested/input").write_text("inside")
        (self.project / ".hidden").write_text("hidden")
        (self.project / "run.py").write_text("print('ran')\n")
        self.allowed = self.root / "authorized"
        self.allowed.mkdir()
        self.passwords = {name: secrets.token_hex(32) for name in ("alice", "bob", "admin")}
        self.permission = PermissionFixture({token: compute_policy(name, self.node_names,
                                             role="admin" if name == "admin" else "user")
                                             for name, token in self.passwords.items()})
        self.addCleanup(self.permission.close)
        self.tls = TLSFixture(self.root)
        self.config = self.root / "controller.toml"
        self.config.write_text(
            self.tls.server_config() +
            f'permission_server_url = "{self.permission.url}"\n' +
            '\n'.join(f'[compute.users.{name}]\n'
                      f'result_roots = [{json.dumps(str(self.allowed))}]\n'
                      + ('account = "research"\n' if name == "alice" else "")
                      for name in self.passwords)
        )
        self.client_config = self.root / "compute_client.toml"
        self._client_select("alice")
        self.settings = replace(config(self.root / "core"), poll_interval=.015,
                                executor_names=frozenset(self.node_names),
                                executors={n: {"ssh_target": "fixture", "executor_root": "/unused"} for n in self.node_names})
        self.slurm = LocalSlurm(self.settings)
        self.core = Scheduler(self.settings, self.slurm)
        self.compute = Fixture_ComputeServer(self.core, self.config)
        self.node = self.root / "node"
        node_configs = {}
        for name in self.node_names:
            mode = "shared_direct" if name in self.shared_nodes else "user_uid"
            if name in self.shared_nodes:
                self.settings.executors[name]["compute_mode"] = mode
            identity = self.settings.ssh_root / name / "id_ed25519"
            identity.parent.mkdir(parents=True)
            identity.touch()
            node = self.node if name == "node-a" else self.root / name
            node.mkdir()
            node_configs[name] = node / "executor.toml"
            node_configs[name].write_text(
                f'executor_name="{name}"\nexecutor_root_dir={json.dumps(str(node))}\ncompute_mode="{mode}"\n'
                f'base_python_path={json.dumps(sys.executable)}\n[slurm_cpu_to_os_cpu]\n'
                f'"0"={min(os.sched_getaffinity(0))}\n[slurm_gpu_to_cuda_device]\n'
            )
        bin_dir = self.root / "tools"
        bin_dir.mkdir()
        executor = Path(__file__).resolve().parents[2] / "executor/local"
        program = executor / "executor.py"
        if not self.real_scopes:
            # Look for the CPU fixture's GPU policy beside its own launcher, independent of the host.
            program = bin_dir / "test_executor.py"
            program.write_text(f"""import sys
from pathlib import Path
sys.path.insert(0, {str(executor)!r})
import executor
executor.GPU_POLICY_PATH = Path(__file__).with_name("compute-launcher.gpu.json")
sys.exit(executor.main())
""")
            # Exercise the real post-switch bootstrap without changing any host account.
            sudo = bin_dir / "sudo"
            sudo.write_text('#!/bin/sh\nif [ -n "$SHARED_TEST" ]; then touch "$SHARED_TEST"; exit 1; fi\n'
                            'shift\nexec "$@"\n')
            sudo.chmod(0o700)
            helper = bin_dir / "compute-launcher"
            helper.write_text(f"""#!{sys.executable}
import json, os, sys
sys.path.insert(0, {str(executor)!r})
from compute_launcher import Launcher_Child
request = json.load(sys.stdin)
if request["operation"] == "probe":
    print("compute_identity_v1")
elif request["operation"] != "stop":
    request["service_uid"] = os.geteuid()
    sys.exit(Launcher_Child(request))
""")
            helper.chmod(0o700)
            launcher = bin_dir / "systemd-run"
            launcher.write_text('#!/bin/sh\n[ -n "$SHARED_TEST" ] && exit 1\n'
                                'while [ "$1" != taskset ]; do shift; done\nexec "$@"\n')
            launcher.chmod(0o755)
            systemctl = bin_dir / "systemctl"
            systemctl.write_text('#!/bin/sh\nif [ "$2" = show ]; then echo "LoadState=not-found\\nActiveState=inactive\\nSubState=dead"; fi\n')
            systemctl.chmod(0o755)
        self.transfers = []

        def local_ssh(settings, name, command, *args):
            self.transfers.append((command, *args))
            shared_env = [f"SHARED_TEST={self.root / 'sudo-called'}"] if name in self.shared_nodes else []
            return ["env", f"PATH={bin_dir}:{os.environ['PATH']}", *shared_env, sys.executable, str(program),
                    "--config", str(node_configs[name]), command, *args]

        self.enterContext(patch("scheduler.executor_ssh_command", side_effect=local_ssh))
        self.server = asyncio.create_task(serve_submission_sockets(CIServer(self.core), self.compute))
        self.clients = []
        self.writers = []
        await wait_for(lambda: self.server.done() or set(self.node_names) == self.core.executor_channels_by_name.keys())
        if self.server.done():
            await self.server

    async def asyncTearDown(self):
        for client in self.clients:
            if client.returncode is None:
                client.terminate()
                await asyncio.wait_for(client.communicate(), 5)
        for writer in self.writers:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass  # A stopped daemon can reset a partially uploaded request.
        self.server.cancel()
        await asyncio.gather(self.server, return_exceptions=True)

    def task(self, command=None):
        return {"command": command or ["python", "run.py"],
                "resources": {"cpus": 1, "gpus": 0, "minutes": 1, "memory": "1G"}}

    def plan(self, count=1, **context):
        return {"workflow_context": {
            "source": {"root": str(self.project)}, "environment": {"python_path": sys.executable}, **context,
        }, "task_list": [self.task() for _ in range(count)]}

    def wire(self, plan=None, name="alice"):
        plan = plan or self.plan()
        context = dict(plan["workflow_context"])
        stream = io.BytesIO()
        context["package"] = pack_source(context.pop("source"), stream)
        return ({"type": "submit_compute", "login": name, "password": self.passwords[name],
                 "workflow_context": context, "task_list": plan["task_list"]}, stream.getvalue())

    async def open_request(self, request, socket_path=None):
        if socket_path is not None:
            reader, writer = await asyncio.open_unix_connection(socket_path)
        else:
            reader, writer = await asyncio.open_connection(
                self.compute.network.listen_host, self.compute.network.listen_port,
                ssl=self.tls.client_context(), server_hostname="127.0.0.1")
        self.writers.append(writer)
        writer.write(encode_message(request))
        await writer.drain()
        response = json.loads(await asyncio.wait_for(reader.readline(), 5))
        return response, reader, writer

    async def read_result(self, reader, *, events=None):
        async with asyncio.timeout(10):
            while line := await reader.readline():
                event = json.loads(line)
                if events is not None:
                    events.append(event)
                if event.get("type") == "result":
                    return event
        self.fail("connection closed before result")

    def _client_select(self, user):
        self.tls.client_write(self.client_config, login=user, password=self.passwords[user])

    async def start_cli(self, plan, program=None):
        cli = COMPUTE_CLIENT_DIR / "compute_client.py"
        argv = ([sys.executable, str(cli),
                 "--config", str(self.client_config), "submit", "--output-format", "jsonl"] if program is None else program)
        proc = await asyncio.create_subprocess_exec(
            *argv, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=self.project, env={**os.environ, "HOME": str(self.root),
                                   "COMPUTE_CLIENT_CONFIG": str(self.client_config),
                                   "COMPUTE_SUBMITTER_PATH": str(cli)},
        )
        self.clients.append(proc)
        proc.stdin.write(json.dumps(plan).encode())
        proc.stdin.close()
        return proc

class Delivery_ReceiverTests(unittest.TestCase):
    def test_receiver_rejects_short_tar_without_publishing(self):
        from result_receiver import Delivery_Publish
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            stream = io.BytesIO()
            with tarfile.open(mode="w", fileobj=stream) as archive:
                archive.addfile(tarfile.TarInfo("one"))
            data = stream.getvalue()
            truncated = io.BytesIO(f"{len(data):020d}\n".encode() + data[:-512])
            with self.assertRaisesRegex(ValueError, "incomplete delivery archive"):
                Delivery_Publish(root, root / "result", stream=truncated)
            self.assertEqual(list(root.iterdir()), [])

    def test_direct_acl_and_changed_parent(self):
        from result_receiver import Delivery_Publish
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "source"
            source.mkdir()
            (source / "report").write_bytes(b"data")
            root = Path(temp) / "results"
            root.mkdir()
            uid = os.geteuid() + 100
            target = root / "workflow"
            Delivery_Publish(root, target, source=source, uid=uid)
            for path, rights in ((target, "r-x"), (target / "report", "r--")):
                acl = subprocess.check_output(["getfacl", "-cpn", path], text=True)
                self.assertIn(f"user:{uid}:{rights}", acl)
                self.assertIn("other::---", acl)
            (root / "subdir").symlink_to(source)
            with self.assertRaises(OSError):
                Delivery_Publish(root, root / "subdir/run", source=source, uid=uid)
            self.assertFalse((source / "run").exists())


class ComputeTest(LocalComputeCase):
    async def test_delivery_ssh_for_failed_task_and_owner_only_file(self):
        from compute.delivery import _delivery_ssh_command

        key = self.settings.core_root / "ssh/delivery/alice/id_ed25519"
        key.parent.mkdir(parents=True)
        key.touch()
        users = self.core.compute_users
        users["alice"] = replace(users["alice"], ssh_target="fixture", ssh_result_root=self.allowed)
        target = self.allowed / "it's a result"
        (self.project / "run.py").write_text(
            'import os\nfrom pathlib import Path\n'
            'folder = Path(os.environ["CI_JOB_RESULT_DIR"]) / "private"\n'
            'folder.mkdir(mode=0o700)\n'
            'file = folder / "artifact"\nfile.touch(mode=0o600)\nfile.write_bytes(b"task output")\n'
            'raise SystemExit(7)\n'
        )
        self.slurm.auto_allocate = True
        request, package = self.wire(self.plan(result_dir=str(target), result_mode="ssh"))
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        with patch("compute.delivery._delivery_ssh_command",
                   side_effect=lambda *args: ["sh", "-c", _delivery_ssh_command(*args)[-1]]):
            writer.write(package)
            await writer.drain()
            result = await self.read_result(reader)
        self.assertFalse(result["success"])
        self.assertEqual(result["job_results"][0]["exit_code"], 7)
        self.assertEqual(result["delivery"], {"mode": "ssh", "status": "delivered", "path": str(target)})
        self.assertEqual((target / "node-a/101/private/artifact").read_bytes(), b"task output")
        core = self.settings.workflow_result_root / ack["workflow_id"]
        for path in core.rglob("*"):
            if path.is_file():
                self.assertEqual(path.read_bytes(), (target / path.relative_to(core)).read_bytes())

    async def test_delivery_revoked_root(self):
        target = self.allowed / "revoked"
        self.slurm.auto_allocate = True
        request, package = self.wire(self.plan(result_dir=str(target)))
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        users = self.core.compute_users
        users["alice"] = replace(users["alice"], result_roots=())
        writer.write(package)
        await writer.drain()
        result = await self.read_result(reader)
        self.assertTrue(result["success"])
        self.assertEqual(result["delivery"]["status"], "failed")
        self.assertFalse(target.exists())
        self.assertTrue((Path(ack["report_dir"]) / "job_index.json").is_file())

    async def test_late_delivery_conflict_retains_report_and_history(self):
        target = self.allowed / "run"
        self.slurm.auto_allocate = True
        request, package = self.wire(self.plan(result_dir=str(target)))
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        target.mkdir()
        original_inode = target.stat().st_ino
        writer.write(package)
        await writer.drain()
        result = await self.read_result(reader)
        self.assertTrue(result["success"])
        self.assertEqual(result["delivery"]["status"], "failed")
        self.assertNotIn("path", result["delivery"])
        self.assertEqual(target.stat().st_ino, original_inode)
        self.assertEqual(list(target.iterdir()), [])
        core = self.settings.workflow_result_root / ack["workflow_id"]
        self.assertTrue((core / "node-a/101/console.log").is_file())
        journal = (core / "scheduler.jsonl").read_bytes()
        self.assertEqual(json.loads(journal.splitlines()[-1])["event"], "finished")
        restored = Scheduler(self.settings, self.slurm).load_compute_record(ack["workflow_id"], user="alice")
        self.assertEqual(restored["delivery"], result["delivery"])
        history, _, _ = await self.open_request({"type": "query_history", "login": "alice", "password": self.passwords["alice"]})
        self.assertEqual(history["workflows"][0]["delivery"], result["delivery"])
        self.assertEqual((core / "scheduler.jsonl").read_bytes(), journal)

    async def test_private_execution_fails_closed_on_legacy_executor(self):
        self.core.identity_executors.clear()
        self.slurm.auto_allocate = True
        request, package = self.wire()
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        writer.write(package)
        await writer.drain()
        result = await self.read_result(reader)
        self.assertFalse(result["success"])
        self.assertIn("verified user identity", str(result["errors"]))
        self.assertEqual(result["delivery"], {"status": "skipped"})
        self.assertFalse(any(cmd == "receive-source" for cmd, *_ in self.transfers))

    async def test_tcp_request_header_timeout_does_not_authenticate(self):
        requests = len(self.permission.requests)
        with patch("compute.server.REQUEST_HEADER_TIMEOUT", .15):
            reader, writer = await asyncio.open_connection(
                self.compute.network.listen_host, self.compute.network.listen_port,
                ssl=self.tls.client_context(), server_hostname="127.0.0.1")
            self.writers.append(writer)
            response = json.loads(await asyncio.wait_for(reader.readline(), 3))
        self.assertFalse(response["accepted"])
        self.assertIn("timed out", response["error"])
        self.assertEqual(len(self.permission.requests), requests)
        self.assertFalse(self.core.workflows_by_id)

    async def test_package_size_bound_and_upload_idle_timeout_stay_out_of_slurm(self):
        request, _ = self.wire(self.plan(2))
        request["workflow_context"]["package"]["size"] = self.compute.network.max_package_bytes + 1
        response, _, _ = await self.open_request(request)
        self.assertFalse(response["accepted"])
        self.assertIn("max_package_bytes", response["error"])
        self.assertFalse(self.core.workflows_by_id)
        self.assertEqual(await self.core.Compute_Pending("alice"), [])

        request, package = self.wire(self.plan(2))
        with patch("compute.submitter.UPLOAD_IDLE_TIMEOUT", .15):
            ack, reader, writer = await self.open_request(request)
            self.assertTrue(ack["accepted"])
            writer.write(package[:10])
            await writer.drain()
            result = await self.read_result(reader)
        self.assertFalse(result["success"])
        self.assertTrue(all(row["state"] == "FAILED" for row in result["job_results"]))
        self.assertEqual(await self.core.Compute_Pending("alice"), [])
        self.assertFalse(self.slurm.submissions)

    async def test_cli_and_controller_reject_the_same_malformed_task(self):
        plan = self.plan()
        plan["task_list"][0]["command"] = "python3 run.py"
        message = "command must contain a program and string arguments"

        offline = self.root / "offline.toml"
        self.tls.client_write(offline, port=Free_TCPPort())
        cli = COMPUTE_CLIENT_DIR / "compute_client.py"
        client = await self.start_cli(plan, [sys.executable, str(cli), "--config", str(offline), "submit"])
        stdout, stderr = await asyncio.wait_for(client.communicate(), 5)
        self.assertEqual(client.returncode, 1, stderr)
        self.assertEqual(json.loads(stdout), {"accepted": False, "error": message})

        request, _ = self.wire(plan)
        response, _, _ = await self.open_request(request)
        self.assertEqual(response, json.loads(stdout))
        self.assertFalse(self.core.workflows_by_id)

    async def test_cli_executes_project_with_selected_python_and_collects_actual_logs(self):
        managed = self.root / "user env/bin"
        managed.mkdir(parents=True)
        python = managed / "custom-python"
        python.symlink_to(sys.executable)
        outside = self.root / "external-input"
        outside.write_text("outside")
        (self.project / "run.py").write_text(
            'import json, os, sys\nfrom pathlib import Path\n'
            'folder = Path(os.environ["CI_JOB_RESULT_DIR"])\n'
            'inputs = json.loads((folder / "params.json").read_text())\n'
            'words = [Path("nested/input").read_text(), Path(".hidden").read_text(), Path(inputs).read_text()]\n'
            '(folder / "answer").write_text(" ".join(words))\nprint(sys.executable)\n'
            'print("stderr line", file=sys.stderr)\nassert "CI_PYTEST_EVENT_FILE" not in os.environ\n'
            'assert os.environ["PATH"].split(os.pathsep)[0] == str(Path(sys.executable).parent)\n'
        )
        result_dir = self.allowed / "run"
        plan = self.plan(2, environment={"python_path": str(python)}, result_dir=str(result_dir))
        plan["task_list"][1]["command"][0] = "python3"
        for task in plan["task_list"]:
            task["task_inputs"] = {"params.json": str(outside)}
        self.slurm.auto_allocate = True
        client = await self.start_cli(plan)
        stdout, stderr = await asyncio.wait_for(client.communicate(), 15)
        self.assertEqual(client.returncode, 0, (stdout, stderr))
        events = [json.loads(line) for line in stdout.splitlines()]
        ack, result = events[0], events[-1]
        self.assertEqual(ack["task_ids"], ["task-0", "task-1"])
        self.assertEqual(events[1], {"type": "source_received", "workflow_id": ack["workflow_id"]})
        self.assertTrue(result["success"])
        core_dir = self.settings.workflow_result_root / ack["workflow_id"]
        self.assertEqual((result["job_count"], result["report_dir"]), (2, str(core_dir)))
        self.assertEqual(result["delivery"], {"mode": "direct", "status": "delivered", "path": str(result_dir)})
        def _report_contents(root):
            return {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}
        self.assertEqual(_report_contents(core_dir), _report_contents(result_dir))
        self.assertEqual(json.loads((result_dir / "scheduler.jsonl").read_text().splitlines()[-1])["event"], "finished")
        self.assertEqual({e["job"]["task_id"] for e in events if e.get("job", {}).get("state") == "RUNNING"},
                         set(ack["task_ids"]))
        self.assertEqual(json.loads((result_dir / "job_index.json").read_text()), result["job_results"])
        for row in result["job_results"]:
            folder = Path(row["result_dir"])
            self.assertEqual(folder, core_dir / "node-a" / str(row["job_id"]))
            self.assertEqual(row["exit_code"], 0)
            self.assertEqual((folder / "answer").read_text(), "inside hidden outside")
            self.assertCountEqual((folder / "console.log").read_text().splitlines(), [str(python), "stderr line"])
        self.assertTrue(python.is_file())
        self.assertFalse((self.node / "ci_task/envs" / ack["workflow_id"]).exists())
        self.assertEqual(sum(cmd == "receive-source" for cmd, *_ in self.transfers), 1)
        self.assertTrue(all("--account=research" in args for args in self.slurm.submissions))
        journal = (self.settings.workflow_result_root / ack["workflow_id"] / "scheduler.jsonl").read_text()
        self.assertEqual(json.loads(journal.splitlines()[0])["submitter"], "alice")
        self.assertNotIn(self.passwords["alice"], journal + stdout.decode())
        self.assertEqual(await self.core.Compute_Pending("alice"), [])

    async def test_selected_source_and_disconnect_after_last_byte(self):
        (self.project / "run.py").write_text(
            'from pathlib import Path\nassert not Path(".hidden").exists()\n'
            'assert Path("nested/input").read_text() == "inside"\n'
        )
        plan = self.plan(source={"root": str(self.project), "include": ["nested", "run.py", "nested/input"]})
        request, package = self.wire(plan)
        ack, _, writer = await self.open_request(request)
        workflow = self.core.workflows_by_id[ack["workflow_id"]]
        self.assertEqual(workflow.workflow_phase, "UPLOADING")
        self.assertNotIn(workflow.workflow_id, self.core.pending_workflow_queue)
        self.assertFalse(self.slurm.submissions)
        writer.write(package)
        await writer.drain()
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass  # A TLS peer can still be sending the receipt as we disconnect.
        await wait_for(lambda: workflow.submission_complete)
        self.assertEqual(len(self.slurm.submissions), 1)
        job, = workflow.slurm_job_ids
        self.slurm.states[job] = "RUNNING"
        await wait_for(lambda: workflow.workflow_phase == "FINISHED")
        folder = workflow.workflow_result_dir
        row, = json.loads((folder / "job_index.json").read_text())
        self.assertEqual((row["state"], row["exit_code"]), ("PASSED", 0))
        self.assertEqual((Path(row["result_dir"]) / "console.log").read_bytes(), b"")
        records = [json.loads(line) for line in (folder / "scheduler.jsonl").read_text().splitlines()]
        self.assertEqual([r["state"] for r in records if r.get("job_id") == job],
                         ["SUBMITTED", "ALLOCATED", "RUNNING", "PASSED"])
        self.assertFalse(workflow.cancelled)

    async def test_upload_completed_after_cancellation_cannot_restart_workflow(self):
        request, package = self.wire()
        ack, reader, writer = await self.open_request(request)
        workflow = self.core.workflows_by_id[ack["workflow_id"]]
        await self.core.cancel_workflow(workflow, "withdrawn during upload", kind="cancelled")
        await wait_for(lambda: workflow.workflow_phase == "FINISHED")
        writer.write(package)
        await writer.drain()
        events = []
        result = await self.read_result(reader, events=events)
        self.assertTrue(result["cancelled"])
        self.assertNotIn("source_received", [event["type"] for event in events])
        self.assertIsNone(workflow.adapter.archive)
        self.assertEqual(await self.core.Compute_Pending("alice"), [])
        self.assertFalse(self.core.pending_workflow_queue)
        self.assertFalse(self.slurm.submissions)

    async def test_upload_failures_stay_out_of_slurm(self):
        self.slurm.auto_allocate = True
        for error in ("short", "digest", "tar", "missing_hardlink"):
            with self.subTest(error=error):
                request, package = self.wire(self.plan(3))
                if error == "digest":
                    request["workflow_context"]["package"]["sha256"] = "0" * 64
                if error == "tar":
                    package = b"this is not a tar file"
                if error == "missing_hardlink":
                    stream = io.BytesIO()
                    with tarfile.open(fileobj=stream, mode="w") as archive:
                        member = tarfile.TarInfo("alias")
                        member.type, member.linkname = tarfile.LNKTYPE, "missing"
                        archive.addfile(member)
                    package = stream.getvalue()
                if error in ("tar", "missing_hardlink"):
                    request["workflow_context"]["package"] = {"size": len(package),
                                                             "sha256": hashlib.sha256(package).hexdigest()}
                ack, reader, writer = await self.open_request(request)
                self.assertTrue(ack["accepted"])
                writer.write(package[:10] if error == "short" else package)
                await writer.drain()
                events = []
                if error == "short":
                    # TLS does not support write-half close. Disconnect the
                    # truncated upload; inspect its durable terminal result.
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except OSError:
                        pass
                    workflow = self.core.workflows_by_id[ack["workflow_id"]]
                    await wait_for(lambda: workflow.adapter.final_result is not None)
                    result = workflow.adapter.final_result
                else:
                    result = await self.read_result(reader, events=events)
                if error in ("short", "digest"):
                    self.assertNotIn("source_received", [event["type"] for event in events])
                self.assertFalse(result["success"])
                self.assertFalse(result["cancelled"])
                self.assertEqual([(r["task_id"], r["state"], r["job_id"]) for r in result["job_results"]],
                                 [(i, "FAILED", None) for i in ack["task_ids"]])
                self.assertTrue(all(r["error"] for r in result["job_results"]))
                self.assertEqual(await self.core.Compute_Pending("alice"), [])
                self.assertFalse(self.slurm.submissions)

    async def test_private_gpu_quota_over_tls_without_slurm_account(self):
        self.slurm.gres = "gpu:fixture_gpu:2"
        plan = self.plan(2)
        for task in plan["task_list"]:
            task["resources"]["gpus"] = 2
        request, package = self.wire(plan, name="bob")
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack.get("error"))
        writer.write(package)
        await writer.drain()
        workflow = self.core.workflows_by_id[ack["workflow_id"]]
        await wait_for(lambda: workflow.submission_complete)
        self.assertEqual(workflow.slurm_job_ids, [101, 102])
        self.assertEqual(self.slurm.held, {102})
        self.assertFalse(any(arg.startswith("--account=") for args in self.slurm.submissions for arg in args))
        token = self.passwords["bob"]
        status, _, _ = await self.open_request({"type": "query_user_status", "login": "bob", "password": token})
        self.assertEqual((status["user_pending_count"], status["gpu_committed"], status["gpu_dispatch_remaining"]),
                         (2, 2, 0))
        owner = {"login": "bob", "password": token, "workflow_id": workflow.workflow_id}
        query = {**owner, "type": "query_task", "task_id": "task-1"}
        waiting, _, _ = await self.open_request(query)
        self.assertEqual((waiting["job_id"], waiting["queue_reason"], waiting["gpu_committed"]),
                         (102, "JobHeldUser", {}))
        await self.open_request({**owner, "type": "cancel_task", "task_id": "task-0"})
        await wait_for(lambda: not self.slurm.held)
        ready, _, _ = await self.open_request(query)
        self.assertEqual((ready["job_id"], ready["queue_reason"], ready["gpu_committed"]),
                         (102, "Resources", {"fixture_gpu": 2}))
        await self.open_request({**owner, "type": "cancel_task", "task_id": "task-1"})
        await self.read_result(reader)
        self.assertEqual(self.core.gpu_quota_status("bob")["gpu_committed"], 0)

    async def test_concurrent_uploads_share_the_slurm_pending_limit(self):
        self.permission.policies[self.passwords["alice"]]["task_limit"] = 1
        request, package = self.wire()
        replies = await asyncio.gather(self.open_request(request), self.open_request(request))
        self.assertTrue(all(ack["accepted"] for ack, _, _ in replies))
        workflows = [self.core.workflows_by_id[ack["workflow_id"]] for ack, _, _ in replies]
        self.assertEqual(await self.core.Compute_Pending("alice"), [])

        entered_sbatch = asyncio.Event()
        return_sbatch = asyncio.Event()
        submit = self.slurm.submit_slurm_external_job

        async def delayed_submit(resources, workflow_id, task_id):
            entered_sbatch.set()
            await return_sbatch.wait()
            return await submit(resources, workflow_id, task_id)

        with patch.object(self.slurm, "submit_slurm_external_job", side_effect=delayed_submit):
            try:
                for _, _, writer in replies:
                    writer.write(package)
                    await writer.drain()
                for ack, reader, _ in replies:
                    uploaded = json.loads(await asyncio.wait_for(reader.readline(), 5))
                    self.assertEqual(uploaded, {"type": "source_received", "workflow_id": ack["workflow_id"]})
                await asyncio.wait_for(entered_sbatch.wait(), 5)
                await wait_for(lambda: all(workflow.source_prepared for workflow in workflows))
            finally:
                return_sbatch.set()
            await wait_for(lambda: all(workflow.submission_complete for workflow in workflows))

        self.assertEqual(len(self.slurm.submissions), 1)
        admitted, = (index for index, workflow in enumerate(workflows) if workflow.slurm_job_ids)
        rejected = await self.read_result(replies[1 - admitted][1])
        task, = rejected["job_results"]
        self.assertEqual((task["state"], task["job_id"]), ("FAILED", None))
        self.assertIn("Slurm pending task limit exceeded", task["error"])
        workflow = workflows[admitted]
        job_id, = workflow.slurm_job_ids
        token = self.passwords["alice"]
        query = {"type": "query_task", "workflow_id": workflow.workflow_id, "task_id": "task-0", "login": "alice", "password": token}
        status, _, _ = await self.open_request(query)
        self.assertEqual((status["job_id"], status["state"], status["queue_reason"]), (job_id, "QUEUED", "Resources"))

        # Slurm allocation releases a queue slot before the Worker starts.
        with patch.object(self.core, "send_job_to_executor", return_value=None):
            self.slurm.states[job_id] = "RUNNING"
            job = self.core.slurm_jobs_by_id[job_id]
            await wait_for(lambda: job.snapshot()["state"] == "ALLOCATED")
            self.assertFalse(job.dispatched_to_executor)
            self.assertEqual(await self.core.Compute_Pending("alice"), [])
            ack, next_reader, writer = await self.open_request(request)
            self.assertTrue(ack["accepted"])
            writer.write(package)
            await writer.drain()
            next_workflow = self.core.workflows_by_id[ack["workflow_id"]]
            await wait_for(lambda: bool(next_workflow.slurm_job_ids))
            next_job, = next_workflow.slurm_job_ids
            pending, = await self.core.Compute_Pending("alice")
            self.assertEqual(pending["job_id"], next_job)
            ci, _, _ = await self.open_request({
                "type": "submit", "ci_task_list": [dict(self.task(), task_id="ci-shard")],
                "ci_workflow_context": {"repository_name": "repo", "workflow_name": "build",
                                        "workflow_started_at": "20261127-120000", "ci_checkout_dir": str(self.project)},
            }, self.settings.ci_socket_path)
            self.assertEqual(ci["type"], "submitted")
        self.slurm.states[next_job] = "RUNNING"
        self.assertTrue((await self.read_result(replies[admitted][1]))["success"])
        self.assertTrue((await self.read_result(next_reader))["success"])

    async def test_administrator_cancel_preserves_query_ownership(self):
        request, package = self.wire()
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        workflow = self.core.workflows_by_id[ack["workflow_id"]]
        writer.write(package)
        await writer.drain()
        uploaded = json.loads(await asyncio.wait_for(reader.readline(), 5))
        self.assertEqual(uploaded, {"type": "source_received", "workflow_id": workflow.workflow_id})
        await wait_for(lambda: bool(workflow.slurm_job_ids))
        job_id, = workflow.slurm_job_ids
        with patch.object(self.core, "send_job_to_executor", return_value=None):
            self.slurm.states[job_id] = "RUNNING"
            job = self.core.slurm_jobs_by_id[job_id]
            await wait_for(lambda: job.snapshot()["state"] == "ALLOCATED")
            control = {"workflow_id": workflow.workflow_id, "task_id": "task-0"}
            for user, action in (("bob", "cancel_task"), ("admin", "query_task")):
                denied, _, _ = await self.open_request({**control, "type": action, "login": user, "password": self.passwords[user]})
                self.assertFalse(denied["accepted"])
            cancelled, _, _ = await self.open_request({**control, "type": "cancel_task", "login": "admin", "password": self.passwords["admin"]})
            self.assertIn(cancelled["state"], {"CANCELLING", "CANCELLED"})
            result = await self.read_result(reader)
        self.assertEqual(result["job_results"][0]["state"], "CANCELLED")

    async def test_submission_duration_rejects_entire_batch_and_publishes_policy(self):
        policy = self.permission.policies[self.passwords["alice"]]
        policy.update(max_task_minutes=3, gpu_limit=1, gpu_model_limits={"fixture_gpu": 1})
        request, _ = self.wire(self.plan(2))
        request["task_list"][1]["resources"]["minutes"] = 3
        rejected, _, _ = await self.open_request(request)
        self.assertFalse(rejected["accepted"])
        self.assertIn("max_task_minutes", rejected["error"])
        self.assertFalse(self.core.workflows_by_id)
        self.assertFalse(self.slurm.submissions)
        status = self.core.gpu_quota_status("alice")
        self.assertEqual(status["effective_gpu_limit"], 1)
        policy.update(gpu_limit=2)
        result, _, _ = await self.open_request({"type": "query_user_status", "login": "alice", "password": self.passwords["alice"]})
        self.assertEqual(result["gpu_limit"], 2)
        self.assertEqual(result["effective_gpu_limit"], 1)

    async def test_live_permission_service(self):
        service = Path(__file__).resolve().parents[3] / "permission_server/server.py"
        table = self.root / "permissions.json"
        bootstrap = await asyncio.create_subprocess_exec(
            sys.executable, str(service), "--permissions", str(table), "--init-admin", "admin",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        output, _ = await asyncio.wait_for(bootstrap.communicate(), 5)
        self.assertEqual(bootstrap.returncode, 0)
        admin = json.loads(output)
        self.passwords["admin"] = admin["password"]
        policy = {k: v for k, v in self.permission.policies[self.passwords["alice"]].items()
                  if k not in {"authenticated", "user", "role", "compute_enabled"}}
        policy["identity"] = Fixture_Identity()
        process = await asyncio.create_subprocess_exec(sys.executable, str(service), "--permissions", str(table),
                                                      "--port", "0", stdout=asyncio.subprocess.PIPE,
                                                      stderr=asyncio.subprocess.PIPE)
        self.clients.append(process)
        ready = (await asyncio.wait_for(process.stdout.readline(), 5)).decode().strip()
        self.assertTrue(ready.startswith("Listening on http://127.0.0.1:"), ready)
        base = ready.removeprefix("Listening on ")
        self.compute.permission_client = PermissionClient(base + "/compute/permission")
        management = PermissionClient(base + "/user/permission")
        credentials = {"login": "admin", "password": self.passwords["admin"]}
        for name in ("alice", "bob"):
            registration = await management._request(
                "register_user", **credentials, username=name, permissions={"compute": policy} if name == "alice" else {})
            self.assertTrue(registration["accepted"])
            self.passwords[name] = registration["password"]
            if name == "alice":
                user_id = registration["user_id"]
        self.assertNotEqual(user_id, "alice")
        missing, _ = self.wire(name="bob")
        response, _, _ = await self.open_request(missing)
        self.assertFalse(response["accepted"])
        self.assertIn("permission_denied", response["error"])
        request, package = self.wire()
        over_limit = json.loads(json.dumps(request))
        over_limit["task_list"][0]["resources"]["minutes"] = policy["max_task_minutes"]
        rejected, _, _ = await self.open_request(over_limit)
        self.assertFalse(rejected["accepted"])
        ack, reader, writer = await self.open_request(request)
        self.assertTrue(ack["accepted"], ack)
        self.assertEqual(self.core.workflows_by_id[ack["workflow_id"]].execution_identity, Fixture_Identity())
        writer.write(package)
        await writer.drain()
        self.assertEqual(json.loads(await reader.readline())["type"], "source_received")
        await wait_for(lambda: self.slurm.states.get(101) == "PENDING")
        decision = await management._request("delete_user_permission", **credentials, user_id=user_id, module="compute")
        self.assertTrue(decision["accepted"])
        rejected, _, _ = await self.open_request(request)
        self.assertFalse(rejected["accepted"])
        for action in ("query_history", "query_user_status", "cancel_task"):
            fields = {"task_id": "task-0", "workflow_id": ack["workflow_id"]} if action == "cancel_task" else {}
            denied, _, _ = await self.open_request({"type": action, "login": "alice",
                                                    "password": self.passwords["alice"], **fields})
            self.assertEqual(denied["error"], "permission_denied")
        # Revocation does not cancel a job the scheduler has already admitted.
        self.assertEqual(self.slurm.states[101], "PENDING")
        self.slurm.states[101] = "RUNNING"
        result = await self.read_result(reader)
        self.assertTrue(result["success"], result)
        journal = (self.settings.workflow_result_root / ack["workflow_id"] / "scheduler.jsonl").read_text()
        self.assertNotIn(self.passwords["alice"], journal)
        self.assertIn(user_id, journal)
        # An administrator needs no personal Compute grant to manage the platform.
        status, _, _ = await self.open_request({"type": "status", "login": "admin", "password": self.passwords["admin"]})
        self.assertTrue(status["success"], status)
        status_denied, _, _ = await self.open_request({"type": "status", "login": "alice", "password": self.passwords["alice"]})
        self.assertFalse(status_denied["success"])
        info, _, _ = await self.open_request({"type": "query_user_info", "login": "admin", "password": self.passwords["admin"],
                                             "user_id": user_id})
        self.assertEqual(info["requester"], admin["user_id"])
        self.assertEqual(info["user"], user_id)
        self.assertFalse(info["permission"]["compute_enabled"])
        self.assertEqual(info["permission"]["max_task_minutes"], 0)
        self.assertEqual(info["history"]["workflows"][0]["workflow_id"], ack["workflow_id"])
        denied, _, _ = await self.open_request({"type": "query_user_info", "login": "alice", "password": self.passwords["alice"],
                                               "user_id": "bob"})
        self.assertFalse(denied["accepted"])
        usage, _, _ = await self.open_request({"type": "query_usage", "login": "admin", "password": self.passwords["admin"],
                                              "scope": "user", "user_id": user_id,
                                              "start_time": "2020-01-01T00:00:00Z",
                                              "end_time": "2100-01-01T00:00:00Z"})
        self.assertEqual(usage["type"], "usage")
        self.assertEqual(usage["user"], user_id)
        logs, _, _ = await self.open_request({"type": "query_service_logs", "login": "admin", "password": self.passwords["admin"]})
        self.assertEqual(logs["type"], "service_logs")
        logs_denied, _, _ = await self.open_request({"type": "query_service_logs", "login": "bob", "password": self.passwords["bob"]})
        self.assertFalse(logs_denied["accepted"])
        batch, _, _ = await self.open_request({"type": "cancel_user_tasks", "login": "admin", "password": self.passwords["admin"],
                                              "user_id": user_id})
        self.assertTrue(batch["accepted"])
        # Non-admin is rejected before a native management command is issued.
        drain_denied, _, _ = await self.open_request({"type": "drain_node", "login": "bob", "password": self.passwords["bob"],
                                                     "node": self.node_names[0], "reason": "fixture"})
        self.assertFalse(drain_denied["accepted"])

        self.assertTrue((await management._request("delete_user", **credentials, user_id=user_id))["accepted"])
        replacement = await management._request(
            "register_user", **credentials, username="alice", permissions={"compute": policy})
        self.assertNotEqual(replacement["user_id"], user_id)
        history, _, _ = await self.open_request({"type": "query_history", "login": "alice",
                                                "password": replacement["password"]})
        self.assertEqual(history["workflows"], [])

    async def test_wrong_entry_credentials_paths_and_existing_directory_are_rejected(self):
        request, _ = self.wire()
        context = request["workflow_context"]
        existing = self.allowed / "existing"
        existing.mkdir()
        (self.allowed / "dataset").mkdir()
        escape = self.allowed / "elsewhere"
        escape.symlink_to(self.root)
        for invalid in [
            {**request, "login": "alice", "password": self.passwords["alice"] + "!"},
            {**request, "workflow_context": {**context, "environment": {"python_path": "relative"}}},
            {**request, "workflow_context": {**context, "environment": {"requirements": ["package"]}}},
            {**request, "workflow_context": {**context, "result_dir": str(existing)}},
            {**request, "workflow_context": {**context, "result_dir": str(self.allowed / "dataset/result")}},
            {**request, "workflow_context": {**context, "result_mode": "ssh"}},
            {**request, "workflow_context": {**context, "result_mode": "ssh", "result_dir": str(self.allowed / "run")}},
            {**request, "workflow_context": {**context, "result_dir": str(escape / "new")}},
            {**request, "task_list": [dict(self.task(), task_id="chosen")]},
            {**request, "task_list": [self.task() | {"resources": self.task()["resources"] | {"account": "bob"}}]},
            {"type": "submit", "ci_task_list": [], "ci_workflow_context": {}},
        ]:
            response, _, _ = await self.open_request(invalid)
            self.assertFalse(response["accepted"])
        ci, _, _ = await self.open_request(request, self.settings.ci_socket_path)
        self.assertFalse(ci["success"])
        self.assertFalse(self.core.workflows_by_id)
        self.assertEqual(await self.core.Compute_Pending("alice"), [])
        self.assertFalse(list(self.settings.workflow_result_root.iterdir()))
        self.assertTrue(existing.is_dir())
        self.assertFalse((self.root / "new").exists())

    async def test_custom_directory_rolls_back_on_disk_error_and_is_reserved_once(self):
        target = self.allowed / "run"
        request, _ = self.wire(self.plan(result_dir=str(target)))
        sync_directory = self.core.sync_directory

        def fail_registration(path):
            if path.parent == self.settings.workflow_result_root:
                raise OSError("registration could not be synchronized")
            sync_directory(path)

        with patch.object(self.core, "sync_directory", side_effect=fail_registration):
            rejected, _, _ = await self.open_request(request)
        self.assertFalse(rejected["accepted"])
        self.assertIn("synchronized", rejected["error"])
        self.assertFalse(target.exists())
        self.assertEqual(list(self.settings.workflow_result_root.iterdir()), [])
        self.assertEqual(await self.core.Compute_Pending("alice"), [])
        replies = await asyncio.gather(self.open_request(request), self.open_request(request))
        self.assertCountEqual([response["accepted"] for response, _, _ in replies], [True, False])
        _, _, writer = next(reply for reply in replies if reply[0]["accepted"])
        self.assertFalse(target.exists())
        self.assertEqual(len(list(self.settings.workflow_result_root.iterdir())), 1)
        self.assertEqual(await self.core.Compute_Pending("alice"), [])
        writer.close()  # Full disconnect before sending any archive bytes.
        try:
            await writer.wait_closed()
        except OSError:
            pass
        await wait_for(lambda: (target / "job_index.json").is_file())
        self.assertEqual(json.loads((target / "job_index.json").read_text())[0]["state"], "FAILED")
        self.assertEqual(await self.core.Compute_Pending("alice"), [])
        self.assertFalse(self.slurm.submissions)

    async def test_sbatch_failure_and_command_exit_do_not_cancel_siblings(self):
        plan = self.plan(3)
        plan["task_list"][1] = self.task(["sh", "-c", 'echo "$LABEL" >&2; exit 37'])
        plan["task_list"][1]["env"] = {"LABEL": "command ran"}
        request, package = self.wire(plan)
        submit = self.slurm.submit_slurm_external_job

        async def reject_first(resources, workflow_id, task_id):
            if task_id == "task-0":
                raise RuntimeError("sbatch rejected this request")
            return await submit(resources, workflow_id, task_id)

        with patch.object(self.slurm, "submit_slurm_external_job", side_effect=reject_first):
            ack, reader, writer = await self.open_request(request)
            workflow = self.core.workflows_by_id[ack["workflow_id"]]
            writer.write(package)
            await writer.drain()
            await wait_for(lambda: workflow.submission_complete)
        self.assertEqual({(row["workflow_id"], row["task_id"])
                          for row in await self.core.Compute_Pending("alice")}, {
            (workflow.workflow_id, "task-1"), (workflow.workflow_id, "task-2"),
        })
        self.slurm.states.update(dict.fromkeys(workflow.slurm_job_ids, "RUNNING"))
        result = await self.read_result(reader)
        self.assertFalse(result["success"])
        self.assertFalse(result["cancelled"])
        first, second, third = result["job_results"]
        self.assertEqual([r["task_id"] for r in result["job_results"]], ack["task_ids"])
        self.assertEqual((first["state"], first["job_id"]), ("FAILED", None))
        self.assertIn("sbatch rejected", first["error"])
        self.assertEqual((second["state"], second["exit_code"]), ("FAILED", 37))
        self.assertEqual((Path(second["result_dir"]) / "console.log").read_text(), "command ran\n")
        self.assertEqual((third["state"], third["exit_code"]), ("PASSED", 0))
        self.assertEqual(await self.core.Compute_Pending("alice"), [])

    async def test_daemon_stops_with_an_idle_ci_connection_and_partial_compute_upload(self):
        _, idle = await asyncio.open_unix_connection(self.settings.ci_socket_path)
        self.writers.append(idle)
        request, package = self.wire()
        ack, _, upload = await self.open_request(request)
        self.assertTrue(ack["accepted"])
        upload.write(package[:10])
        await upload.drain()
        self.server.cancel()
        done, _ = await asyncio.wait({self.server}, timeout=2)
        self.assertIn(self.server, done, "daemon waited for an idle client during shutdown")
        self.assertEqual(await self.core.Compute_Pending("alice"), [])
        self.assertFalse(self.slurm.submissions)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
            self.assertNotEqual(client.connect_ex((self.compute.network.listen_host, self.compute.network.listen_port)), 0)
        self.assertFalse(self.settings.ci_socket_path.exists())

    async def test_second_listener_cannot_replace_a_socket_bound_during_initialization(self):
        directory = self.root / "second"
        directory.mkdir()
        settings = replace(self.settings, core_root=directory)
        scheduler = Scheduler(settings, LocalSlurm(settings))
        config = directory / "controller.toml"
        port = Free_TCPPort()
        config.write_text(self.config.read_text().replace(f"listen_port = {self.tls.port}", f"listen_port = {port}"))
        compute = Fixture_ComputeServer(scheduler, config)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as other:
            async def occupy_socket():
                other.bind((compute.network.listen_host, compute.network.listen_port))
                other.listen()

            with patch.object(scheduler, "initialize", occupy_socket), patch.object(scheduler, "run", new_callable=AsyncMock):
                with self.assertRaises(OSError) as caught:
                    await serve_submission_sockets(CIServer(scheduler), compute)
            self.assertEqual(caught.exception.errno, errno.EADDRINUSE)
            self.assertFalse(settings.ci_socket_path.exists())
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
                client.connect((compute.network.listen_host, compute.network.listen_port))
                connection, _ = other.accept()
                connection.close()

    async def test_node_checks_interpreter_and_only_fails_affected_task(self):
        python = self.root / "later-python"
        request, package = self.wire(self.plan(3, environment={"python_path": str(python)}))
        ack, reader, writer = await self.open_request(request)
        wf = self.core.workflows_by_id[ack["workflow_id"]]
        writer.write(package)
        await writer.drain()
        await wait_for(lambda: len(wf.slurm_job_ids) == 3)
        first, second, third = wf.slurm_job_ids
        self.slurm.states[first] = "RUNNING"
        await wait_for(lambda: self.core.slurm_jobs_by_id[first].finished)
        python.touch(mode=0o600)
        self.slurm.states[second] = "RUNNING"
        await wait_for(lambda: self.core.slurm_jobs_by_id[second].finished)
        python.unlink()
        python.symlink_to(sys.executable)
        self.slurm.states[third] = "RUNNING"
        result = await self.read_result(reader)
        self.assertFalse(result["success"])
        self.assertFalse(result["cancelled"])
        self.assertEqual([r["state"] for r in result["job_results"]], ["INFRA_ERROR", "INFRA_ERROR", "PASSED"])
        for row in result["job_results"][:2]:
            self.assertFalse(self.core.slurm_jobs_by_id[row["job_id"]].started)
            self.assertIn("interpreter is not executable", (Path(row["result_dir"]) / "console.log").read_text())
        self.assertTrue(self.core.slurm_jobs_by_id[third].started)


if __name__ == "__main__":
    unittest.main()
