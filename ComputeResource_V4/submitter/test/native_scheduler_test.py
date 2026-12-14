"""Offline public submission-to-report tests for both kinds of Slurm pools."""

import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import secrets
import sys
import unittest
from unittest.mock import patch

from compute_server_test import LocalComputeCase, config as _private_config, wait_for
from ci.server import CIServer
from compute.server import ComputeServer
from controller import serve_submission_sockets
from permission_test_support import PermissionFixture
from scheduler import Scheduler
from slurm_config import Pool_Load


# The stand-in Slurm commands run as separate processes, just as the real
# executor's CLI calls do. The batch worker itself is not mocked.
FAKE_SITE = r'''
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys

root = Path(os.environ["NATIVE_FAKE_SITE"])
command, args = Path(sys.argv[0]).name, sys.argv[1:]

def option(name, command_args=args):
    return next((arg.split("=", 1)[1] for arg in command_args if arg.startswith(name + "=")), None)

def read(job):
    return json.loads((root / f"record-{job}.json").read_text())

def write(record):
    path = root / f"record-{record['job_id']}.json"
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(record))
    temporary.replace(path)

def records():
    return [json.loads(path.read_text()) for path in root.glob("record-*.json")]

def run_batch(record):
    batch_args = record["args"]
    script_index = next(index for index, arg in enumerate(batch_args) if not arg.startswith("--"))
    record["state"] = "RUNNING"
    write(record)
    env = {**os.environ, "SLURM_JOB_ID": str(record["job_id"]),
           "CUDA_VISIBLE_DEVICES": "0" if record["gpus"] else ""}
    with open(option("--output", batch_args), "wb") as log:
        result = subprocess.run(["/bin/sh", *batch_args[script_index:]],
                                cwd=option("--chdir", batch_args),
                                env=env, stdout=log, stderr=subprocess.STDOUT)
    record.update(state="COMPLETED" if result.returncode == 0 else "FAILED",
                  exit_code=f"{result.returncode}:0")
    write(record)

if command == "sbatch":
    assert "--external" not in args
    with (root / ".submit.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        job = max([100] + [row["job_id"] for row in records()]) + 1
        gpu = option("--gres") or option("--gpus")
        record = {
            "job_id": job, "comment": option("--comment"),
            "name": option("--job-name"), "partition": option("--partition"),
            "account": option("--account"),
            "cpus": int(option("--cpus-per-task")), "memory": option("--mem"),
            "gpus": int(gpu.rsplit(":", 1)[-1]) if gpu else 0,
            "gres_type": gpu.split(":")[-2] if gpu else None,
            "state": "PENDING", "args": args,
        }
        write(record)
    if not (root / "hold").exists():
        run_batch(record)
    if (root / "lose-reply").exists():
        sys.exit(1)
    print(f"{job};fixture")
elif command == "finish-job":
    record = read(int(args[0]))
    assert record["state"] in ("PENDING", "RUNNING")
    run_batch(record)
elif command == "mark-running":
    record = read(int(args[0]))
    record["state"] = "RUNNING"
    write(record)
elif command == "squeue":
    job, name = option("--jobs"), option("--name")
    jobs = records()
    for row in jobs:
        if (job and str(row["job_id"]) != job) or (name and row["name"] != name):
            continue
        if row["state"] not in ("PENDING", "RUNNING"):
            continue
        if option("--states") == "PENDING" and row["state"] != "PENDING":
            continue
        blocked = row["gpus"] and any(
            active["job_id"] != row["job_id"] and active["state"] == "RUNNING"
            and active["account"] == row["account"] and active["gres_type"] == row["gres_type"]
            and active["gpus"] + row["gpus"] > 2 for active in jobs)
        reason = "AssocGrpGRES" if blocked else "Resources"
        if option("--format") == "%i|%k":
            print(f"{row['job_id']}|{row['comment']}")
        elif option("--format") == "%T|%N|%k|%r":
            print(f"{row['state']}|fixture-node|{row['comment']}|{reason}")
        elif option("--format") == "%i|%k|%r":
            print(f"{row['job_id']}|{row['comment']}|{reason}")
elif command == "sacct":
    job, name = option("--jobs"), option("--name")
    for row in records():
        if (job and str(row["job_id"]) != job) or (name and row["name"] != name):
            continue
        if row["state"] == "PENDING":
            continue
        if name:
            print(f"{row['job_id']}|{row['comment']}|fixture")
            continue
        if row["state"] == "CANCELLED":
            elapsed, cpus, tres, start = 0, 0, "", "Unknown"
        else:
            elapsed, cpus, start = 7, row["cpus"], "2026-12-10T00:00:00"
            tres = f"cpu={cpus},mem={row['memory']}"
            if row["gpus"]:
                tres += f",gres/gpu={row['gpus']},gres/gpu:{row['gres_type']}={row['gpus']}"
        fields = [row["job_id"], row["state"], row.get("exit_code", "0:0"), elapsed, cpus, tres,
                  "fixture-node", start, "2026-12-10T00:00:07" if row["state"] != "RUNNING" else "Unknown",
                  row["partition"], row["comment"]]
        print("|".join(map(str, fields)))
elif command == "scontrol":
    assert args == ["show", "config"]
    print("ClusterName = fixture\nAccountingStorageType = accounting_storage/slurmdbd")
    print("AccountingStorageEnforce = limits\nAccountingStorageTRES = gres/gpu,gres/gpu:h100,gres/gpu:l40")
elif command == "sacctmgr":
    assert "cluster=fixture" in args
    account = next(arg.split("=", 1)[1] for arg in args if arg.startswith("account="))
    print(f"{account}|||gres/gpu=3,gres/gpu:h100=2,gres/gpu:l40=1")
elif command == "scancel":
    record = read(int(args[0]))
    assert record["state"] in ("PENDING", "RUNNING")
    record.update(state="CANCELLED", exit_code="0:15")
    write(record)
elif command == "sinfo":
    if "--Node" in args:
        print("fixture-cpu|cpu|IDLE|36|409600|(null)")
        print("fixture-gpu|gpu_a|IDLE|36|409600|gpu:tesla:8")
    else:
        print("cpu|up|1|(null)")
        print("gpu_a|up|1|gpu:tesla:8")
else:
    raise AssertionError(command)
'''


class Native_SchedulerTests(LocalComputeCase):
    async def asyncSetUp(self):
        self.reporter_token = secrets.token_hex(32)
        self.native_transfers = []
        self.native_unavailable = False

        def permission_fixture(policies):
            for policy in policies.values():
                policy.update(allowed_pools=["local", "institution"],
                              allowed_gpu_models=[*policy["allowed_gpu_models"], "H100", "L40"],
                              gpu_limit=3, gpu_model_limits={**policy["gpu_model_limits"], "H100": 2, "L40": 1},
                              pool_policies={"institution": {"balance": 100, "max_task_minutes": 120}})
            return PermissionFixture(policies, reporter_token=self.reporter_token)

        def config_with_pool(core_root):
            self.site = self.root / "site"
            binaries = self.site / "bin"
            binaries.mkdir(parents=True)
            script = binaries / "slurm-fixture.py"
            script.write_text(f"#!{sys.executable}\n" + FAKE_SITE)
            script.chmod(0o700)
            for command in ("sbatch", "squeue", "sacct", "scancel", "sinfo", "scontrol", "sacctmgr",
                            "finish-job", "mark-running"):
                (binaries / command).symlink_to(script)
            self.lustre = self.root / "lustre"
            self.lustre.mkdir()
            # Small CPU capacity makes pending reservations observable.
            partitions = """
[partitions.cpu]
cpus = 2
memory_mib = 2048
gpus = 0
ci = true
[partitions.gpu_a]
cpus = 12
memory_mib = 24576
gpus = 3
gpu_model = "H100"
gres_type = "h100"
[partitions.gpu_b]
cpus = 12
memory_mib = 24576
gpus = 3
gpu_model = "L40"
gres_type = "l40"
"""
            remote_settings = (
                f'executor_root={json.dumps(str(self.lustre))}\n'
                f'base_python_path={json.dumps(sys.executable)}\n'
                f'slurm_bin_dir={json.dumps(str(binaries))}\n'
                'gpu_request="gres"\n'
            )
            accounts = 'alice="fixture-alice"\n'
            self.native_executor_config = self.lustre / "executor.toml"
            self.native_executor_config.write_text('pool="institution"\n' + remote_settings + partitions
                                                   + "\n[compute_accounts]\n" + accounts)
            pool_file = self.root / "slurm.toml"
            pool_file.write_text('[pools.institution]\nssh_target="fixture"\n' + remote_settings
                                 + partitions.replace("[partitions.", "[pools.institution.partitions.")
                                 + "\n[pools.institution.compute_accounts]\n" + accounts)
            token_file = self.root / "report-token"
            token_file.write_text(self.reporter_token + "\n")
            # Put the top-level key before the [users.*] tables.
            current = self.config.read_text()
            self.destination = self.root / "receiver"
            self.destination.mkdir()
            key = core_root / "ssh/delivery/alice/id_ed25519"
            key.parent.mkdir(parents=True)
            key.touch()
            current = current.replace('[users.alice]', '[users.alice]\nssh_target="fixture"\n'
                                      f'ssh_result_root={json.dumps(str(self.destination))}')
            self.config.write_text(f'permission_report_token_file={json.dumps(str(token_file))}\n' + current)
            return replace(_private_config(core_root), native_pools=Pool_Load(pool_file),
                           native_config_path=pool_file, report_retry_interval=.01)

        def native_ssh(settings, pool, *args):
            self.assertEqual(pool, "institution")
            self.native_transfers.append(args)
            if self.native_unavailable:
                return [sys.executable, "-c", "raise SystemExit(1)"]
            program = Path(__file__).resolve().parents[2] / "executor/slurm/slurm_executor.py"
            return ["env", f"NATIVE_FAKE_SITE={self.site}", sys.executable, str(program),
                    "--config", str(self.native_executor_config), *args]

        self.enterContext(patch("compute_server_test.PermissionFixture", side_effect=permission_fixture))
        self.enterContext(patch("compute_server_test.config", side_effect=config_with_pool))
        self.enterContext(patch("native_scheduler.Native_ssh_command", side_effect=native_ssh))
        from compute.delivery import _delivery_ssh_command
        self.enterContext(patch("compute.delivery._delivery_ssh_command",
                                side_effect=lambda *args: ["sh", "-c", _delivery_ssh_command(*args)[-1]]))
        await super().asyncSetUp()

    def _native_sites(self):
        return [json.loads(path.read_text()) for path in self.site.glob("record-*.json")]

    async def _native_submit(self, plan):
        request, package = self.wire(plan)
        accepted, reader, writer = await self.open_request(request)
        self.assertTrue(accepted["accepted"], accepted)
        writer.write(package)
        await writer.drain()
        return accepted, reader

    async def _restart_controller(self):
        self.server.cancel()
        stopped, = await asyncio.gather(self.server, return_exceptions=True)
        self.assertIsInstance(stopped, asyncio.CancelledError)
        self.core = Scheduler(self.settings, self.slurm)
        self.compute = ComputeServer(self.core, self.config)
        self.server = asyncio.create_task(serve_submission_sockets(CIServer(self.core), self.compute))
        await wait_for(lambda: self.server.done() or set(self.node_names) == self.core.executor_channels_by_name.keys())
        if self.server.done():
            await self.server

    async def test_institution_requires_preset_ssh_destination(self):
        for context in ({"result_mode": "direct"}, {"result_dir": str(self.allowed / "new")},
                        {"result_mode": "ssh", "result_dir": str(self.destination / "new")}):
            request, _ = self.wire(self.plan(pool="institution", **context))
            response, _, _ = await self.open_request(request)
            self.assertFalse(response["accepted"])
            self.assertIn("institutional results require SSH", response["error"])
        users = self.core.compute_users
        users["alice"] = replace(users["alice"], ssh_target=None, ssh_result_root=None)
        request, _ = self.wire(self.plan(pool="institution"))
        response, _, _ = await self.open_request(request)
        self.assertFalse(response["accepted"])
        self.assertIn("SSH result", response["error"])
        self.assertFalse(self.core.workflows_by_id)

    async def test_compute_runs_staged_package_and_reports_actual_usage(self):
        external = self.root / "outside-data"
        external.write_text("outside")
        (self.project / "external").symlink_to(external)
        (self.project / "missing").symlink_to(self.root / "absent")
        environment = self.root / "custom-env" / "bin"
        environment.mkdir(parents=True)
        python = environment / "my-python"
        python.symlink_to(sys.executable)
        (self.project / "run.py").write_text(
            'import json, os, sys\nfrom pathlib import Path\n'
            'result = Path(os.environ["CI_JOB_RESULT_DIR"])\n'
            'assert Path("external").is_symlink() and Path("missing").is_symlink()\n'
            'assert not Path("missing").exists()\n'
            'assert Path("nested/input").read_text() == "inside"\n'
            'assert Path(".hidden").read_text() == "hidden"\n'
            'assert Path("external").read_text() == "outside"\n'
            'assert json.loads((result / "input.json").read_text()) == {"value":7}\n'
            'assert os.environ["CUDA_VISIBLE_DEVICES"] == "0"\n'
            '(result / "answer").write_text(sys.executable + " " + os.environ["USER_ARGUMENT"])\n'
            'print("native stdout")\nprint("native stderr", file=sys.stderr)\n'
        )
        plan = self.plan(pool="institution", environment={"python_path": str(python)})
        task = plan["task_list"][0]
        task["resources"].update(cpus=4, gpus=1, memory="2G", minutes=10)
        task["task_inputs"] = {"input.json": {"value": 7}}
        task["env"] = {"USER_ARGUMENT": "custom", "CUDA_VISIBLE_DEVICES": "invalid"}
        client = await self.start_cli(plan)
        stdout, stderr = await asyncio.wait_for(client.communicate(), 20)
        self.assertEqual(client.returncode, 0, (stdout, stderr))
        events = [json.loads(line) for line in stdout.splitlines()]
        ack, result = events[0], events[-1]
        self.assertTrue(result["success"], result)
        row, = result["job_results"]
        self.assertEqual((row["pool"], row["job_id"], row["state"]), ("institution", 101, "PASSED"))
        directory = Path(row["result_dir"])
        delivered = self.destination / ack["workflow_id"]
        self.assertEqual(result["delivery"], {"mode": "ssh", "status": "delivered", "path": str(delivered)})
        self.assertEqual((delivered / "scheduler.jsonl").read_bytes(),
                         (Path(result["report_dir"]) / "scheduler.jsonl").read_bytes())
        self.assertEqual((directory / "answer").read_text(), str(python) + " custom")
        self.assertCountEqual((directory / "console.log").read_text().splitlines(), ["native stdout", "native stderr"])
        self.assertEqual(result["report_states"], {"institution": "COLLECTED"})
        self.assertEqual([args[0] for args in self.native_transfers].count("receive-source"), 1)
        site, = self._native_sites()
        self.assertIn("--gres=gpu:h100:1", site["args"])
        self.assertIn("--account=fixture-alice", site["args"])
        self.assertEqual(site["partition"], "gpu_a")
        self.assertFalse((self.lustre / "source" / ack["workflow_id"]).exists())
        self.assertFalse((self.lustre / "jobs" / ack["workflow_id"] / "task-0" / "result").exists())
        await wait_for(lambda: len(self.permission.usage_records) == 1)
        usage, = self.permission.usage_records
        self.assertEqual(usage, {
            "user": "alice", "source": "compute", "pool": "institution",
            "workflow_id": ack["workflow_id"], "task_id": "task-0", "job_id": 101,
            "resources": {"cpus": 4, "memory_mib": 2048, "gpus": {"H100": 1}},
            "elapsed_seconds": 7,
        })
        self.assertFalse(self.slurm.submissions)
        queries = [request for request in self.permission.requests
                   if request["type"] == "query_execution_permission"]
        self.assertEqual(queries, [{"type": "query_execution_permission", "pool": "institution",
                                    "token": self.tokens["alice"]}])

    async def test_compute_jobs_reach_native_queue_and_equal_job_ids_do_not_block_private_work(self):
        (self.site / "hold").touch()
        plan = self.plan(2, pool="institution")
        for task in plan["task_list"]:
            task["resources"]["cpus"] = 2
        accepted, reader = await self._native_submit(plan)
        workflow_id = accepted["workflow_id"]
        first, second = accepted["task_ids"]
        native = self.core.native
        await wait_for(lambda: native.Scheduler_Record(workflow_id, first) is not None
                       and native.Scheduler_Record(workflow_id, first)["job_id"] == 101
                       and native.Scheduler_Record(workflow_id, second)["job_id"] == 102)
        self.assertEqual(len(self._native_sites()), 2)
        self.assertEqual(native.Pool_Commitments("institution", "cpu"),
                         {"cpus": 0, "memory_mib": 0, "gpus": 0})
        pending = await native.Scheduler_Pending("institution")
        self.assertEqual({(row["task_id"], row["job_id"]) for row in pending}, {(first, 101), (second, 102)})
        # A balance change only affects new Workflows; both jobs are in Slurm.
        self.permission.policies[self.tokens["alice"]]["pool_policies"]["institution"]["balance"] = 0
        denied, _, _ = await self.open_request(self.wire(self.plan(pool="institution"))[0])
        self.assertFalse(denied["accepted"])
        self.assertIn("balance", denied["error"])
        self.slurm.auto_allocate = True
        own, local_reader = await self._native_submit(self.plan())
        local = await self.read_result(local_reader)
        self.assertTrue(local["success"], local)
        self.assertEqual(local["job_results"][0]["job_id"], 101)
        self.assertEqual(local["job_results"][0]["executor_name"], "node-a")
        status, _, _ = await self.open_request({
            "type": "query_task", "token": self.tokens["alice"], "workflow_id": workflow_id, "task_id": first,
        })
        self.assertEqual((status["pool"], status["job_id"]), ("institution", 101))
        self.assertEqual(len(self._native_sites()), 2)
        self.assertEqual(self.core.slurm_jobs_by_id[101].workflow_id, own["workflow_id"])

        response, _, _ = await self.open_request({
            "type": "cancel_task", "token": self.tokens["alice"], "workflow_id": workflow_id, "task_id": first,
        })
        self.assertEqual(response["job_id"], 101, response)
        await self._site_command("finish-job", 102)
        result = await self.read_result(reader)
        self.assertFalse(result["success"])
        self.assertEqual([(row["job_id"], row["state"]) for row in result["job_results"]],
                         [(101, "CANCELLED"), (102, "PASSED")])
        await wait_for(lambda: len(self.permission.usage_records) == 2)
        usages = {usage["job_id"]: usage for usage in self.permission.usage_records}
        self.assertEqual(usages[101]["resources"], {"cpus": 0, "memory_mib": 0, "gpus": {}})
        self.assertEqual(usages[101]["elapsed_seconds"], 0)
        self.assertEqual(usages[102]["elapsed_seconds"], 7)
        self.assertEqual(native.Pool_Commitments("institution", "cpu"),
                         {"cpus": 0, "memory_mib": 0, "gpus": 0})
        self.assertEqual([row["pool"] for row in usages.values()], ["institution", "institution"])

    async def _site_command(self, command, job_id):
        worker = await asyncio.create_subprocess_exec(
            str(self.site / "bin" / command), str(job_id),
            env={**os.environ, "NATIVE_FAKE_SITE": str(self.site)},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await asyncio.wait_for(worker.communicate(), 10)
        self.assertEqual(worker.returncode, 0, (stdout, stderr))

    async def test_gpu_quota_waits_in_slurm_and_running_job_releases_queue_slot(self):
        self.permission.policies[self.tokens["alice"]]["task_limit"] = 1
        (self.site / "hold").touch()
        plan = self.plan(pool="institution")
        plan["task_list"][0]["resources"].update(gpus=2)
        first, first_reader = await self._native_submit(plan)
        await wait_for(lambda: len(self._native_sites()) == 1)
        await self._site_command("mark-running", 101)
        second, second_reader = await self._native_submit(plan)
        await wait_for(lambda: len(self._native_sites()) == 2)
        jobs = await self.core.native.Scheduler_Pending("institution")
        self.assertEqual(jobs, [{"workflow_id": second["workflow_id"], "task_id": "task-0",
                                 "job_id": 102, "reason": "AssocGrpGRES"}])
        _, local_reader = await self._native_submit(self.plan())
        denied = await self.read_result(local_reader)
        self.assertFalse(denied["success"], denied)
        self.assertIn("Slurm pending task limit exceeded", denied["job_results"][0]["error"])
        self.assertFalse(self.slurm.submissions)
        running = self.core.native.Scheduler_Record(first["workflow_id"], "task-0")
        await wait_for(lambda: running.get("usage") is not None)
        self.assertEqual(running["usage"]["gpus"], {"H100": 2})
        await self._site_command("finish-job", 101)
        await self._site_command("finish-job", 102)
        for reader in (first_reader, second_reader):
            self.assertTrue((await self.read_result(reader))["success"])

    async def test_ci_cpu_worker_and_gpu_workflow_rejection(self):
        script = self.project / "ci.py"
        script.write_text(
            'import os\nfrom pathlib import Path\n'
            'assert os.environ["CI_VENV_SCOPE"] == "workflow"\n'
            'assert Path(os.environ["CI_PIP_LOCK"]).is_file()\n'
            'assert (Path(os.environ["VIRTUAL_ENV"]) / "pyvenv.cfg").is_file()\n'
            'assert os.environ["CUDA_VISIBLE_DEVICES"] == ""\n'
            'Path(os.environ["CI_RESULTS_DIR"], "artifact").write_text("ci done")\n'
        )
        cpu = {**self.task(["python", "ci.py"]), "task_id": "cpu"}
        gpu = {**cpu, "task_id": "gpu", "resources": {**cpu["resources"], "gpus": 1}}
        request = {
            "type": "submit", "ci_task_list": [cpu, gpu],
            "ci_workflow_context": {"pool": "institution", "repository_name": "example",
                                    "workflow_name": "fixture", "workflow_started_at": "20261210-100000",
                                    "ci_checkout_dir": str(self.project)},
        }
        rejected, _, _ = await self.open_request(request, self.settings.ci_socket_path)
        self.assertFalse(rejected["success"])
        self.assertIn("CPU-only", rejected["errors"][0])
        self.assertFalse(self._native_sites())
        self.assertFalse(self.core.workflows_by_id)
        request["ci_task_list"] = [cpu]
        accepted, reader, _ = await self.open_request(request, self.settings.ci_socket_path)
        self.assertEqual(accepted["type"], "submitted")
        result = await self.read_result(reader)
        self.assertTrue(result["success"], result)
        row, = result["job_results"]
        self.assertEqual((Path(row["result_dir"]) / "results" / "artifact").read_text(), "ci done")
        self.assertFalse((self.lustre / "envs" / accepted["workflow_id"]).exists())
        self.assertFalse(self.slurm.submissions)
        await wait_for(lambda: len(self.permission.usage_records) == 1)
        usage, = self.permission.usage_records
        self.assertEqual((usage["user"], usage["source"], usage["resources"]["gpus"]), ("ci", "ci", {}))
        self.assertTrue(all(request["type"] == "report_compute_usage" for request in self.permission.requests))

    async def test_unavailable_native_executor_does_not_stop_private_pool(self):
        self.native_unavailable = True
        self.slurm.auto_allocate = True
        _, native_reader = await self._native_submit(self.plan(pool="institution"))
        _, local_reader = await self._native_submit(self.plan())
        native, local = await asyncio.gather(self.read_result(native_reader), self.read_result(local_reader))
        self.assertFalse(native["success"], native)
        self.assertTrue(local["success"], local)
        self.assertEqual(native["job_results"][0]["state"], "FAILED")
        self.assertEqual(local["job_results"][0]["job_id"], 101)
        self.assertFalse(self._native_sites())
        self.assertFalse(self.permission.usage_records)

    async def test_restart_reconciles_lost_submission_and_retries_durable_usage(self):
        (self.site / "hold").touch()
        (self.site / "lose-reply").touch()
        (self.project / "run.py").write_text(
            'import os\nfrom pathlib import Path\n'
            'Path(os.environ["CI_JOB_RESULT_DIR"], "answer").write_text("resumed")\n'
            'print("resumed task")\n'
        )
        accepted, _ = await self._native_submit(self.plan(pool="institution"))
        workflow_id = accepted["workflow_id"]
        task_id, = accepted["task_ids"]

        def job():
            return self.core.native.Scheduler_Record(workflow_id, task_id)

        await wait_for(lambda: job() is not None and job()["job_id"] == 101)
        self.assertEqual(len(self._native_sites()), 1, "lost sbatch reply must not submit again")
        self.assertFalse((self.lustre / "jobs" / workflow_id / task_id / "refused.json").exists())
        self.assertEqual(job()["state"], "QUEUED")
        await self._restart_controller()
        await wait_for(lambda: workflow_id in self.core.workflows_by_id)
        self.assertEqual(self.core.native.Pool_Commitments("institution", "cpu"),
                         {"cpus": 0, "memory_mib": 0, "gpus": 0})
        self.assertIsNotNone(job()["submitted_at"])
        self.assertEqual(job()["job_id"], 101)

        self.permission.unavailable = True
        await self._site_command("finish-job", 101)
        await wait_for(lambda: self.core.workflows_by_id[workflow_id].workflow_phase == "FINISHED")
        result_path = Path(accepted["report_dir"]) / "institution" / "101"
        self.assertEqual((result_path / "answer").read_text(), "resumed")
        self.assertEqual((result_path / "console.log").read_text(), "resumed task\n")
        await wait_for(lambda: any(request["type"] == "report_compute_usage" for request in self.permission.requests))
        self.assertFalse(self.permission.usage_records)
        self.assertFalse(job()["usage_reported"])
        durable_path = self.settings.core_root / "persistent/native_tasks" / workflow_id / f"{task_id}.json"
        durable = json.loads(durable_path.read_text())
        self.assertTrue(durable["terminal"])
        self.assertEqual(durable["usage"]["elapsed_seconds"], 7)
        self.assertFalse(durable["usage_reported"])
        self.assertEqual(self.core.native.Pool_Commitments("institution", "cpu"),
                         {"cpus": 0, "memory_mib": 0, "gpus": 0})

        # A new controller must retry the pending accounting event even
        # though this workflow is already finished on disk.
        await self._restart_controller()
        self.permission.unavailable = False
        await wait_for(lambda: job()["usage_reported"])
        self.assertEqual(len(self.permission.usage_records), 1)
        self.assertEqual(self.permission.usage_records[0]["job_id"], 101)
        self.assertEqual(len(self._native_sites()), 1)
        self.assertEqual([args[0] for args in self.native_transfers].count("receive-source"), 1)
        self.assertTrue(json.loads(durable_path.read_text())["usage_reported"])

    async def test_missing_external_file_fails_in_worker_and_still_reports_usage(self):
        (self.project / "missing").symlink_to(self.root / "absent-data")
        (self.project / "run.py").write_text(
            'from pathlib import Path\n'
            'Path("missing").read_text()\n'
        )
        accepted, reader = await self._native_submit(self.plan(pool="institution"))
        result = await self.read_result(reader)
        self.assertFalse(result["success"], result)
        job, = result["job_results"]
        self.assertEqual((job["job_id"], job["state"], job["exit_code"]), (101, "FAILED", 1))
        self.assertIn("FileNotFoundError", (Path(job["result_dir"]) / "console.log").read_text())
        self.assertEqual(result["report_states"], {"institution": "COLLECTED"})
        await wait_for(lambda: len(self.permission.usage_records) == 1)
        usage, = self.permission.usage_records
        self.assertEqual((usage["workflow_id"], usage["elapsed_seconds"]), (accepted["workflow_id"], 7))
        self.assertEqual(usage["resources"], {"cpus": 1, "memory_mib": 1024, "gpus": {}})

    async def test_missing_usage_reporter_rejects_institution_but_keeps_private_pool(self):
        native = self.core.native
        client, token_file = native.permission_client, native.report_token_file
        for settings in ((None, token_file), (client, None)):
            native.Scheduler_Reporter(*settings)
            rejected, _, _ = await self.open_request(self.wire(self.plan(pool="institution"))[0])
            self.assertFalse(rejected["accepted"], rejected)
            self.assertIn("usage reporter", rejected["error"])
        rejected, _, _ = await self.open_request({
            "type": "submit",
            "ci_task_list": [{**self.task(), "task_id": "cpu"}],
            "ci_workflow_context": {"pool": "institution", "repository_name": "example",
                                    "workflow_name": "fixture", "workflow_started_at": "20261210-100000",
                                    "ci_checkout_dir": str(self.project)},
        }, self.settings.ci_socket_path)
        self.assertFalse(rejected["success"], rejected)
        self.assertIn("usage reporter", rejected["errors"][0])
        self.assertFalse(self.core.workflows_by_id)
        self.assertFalse(self.native_transfers)
        self.slurm.auto_allocate = True
        _, reader = await self._native_submit(self.plan())
        result = await self.read_result(reader)
        self.assertTrue(result["success"], result)
        self.assertFalse(self.permission.usage_records)


if __name__ == "__main__":
    unittest.main()
