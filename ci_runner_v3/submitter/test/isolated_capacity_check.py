"""Explicit integration check against a private External Slurm controller.

Usage: python3 isolated_capacity_check.py /path/to/installed/slurm
Never invokes the caller's default Slurm controller and never runs a Worker.
"""
from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve()
REPO = HERE.parents[3]
sys.path.insert(0, str(HERE.parents[1]))
from scheduler import Slurm, ControllerConfig
from node_admin import NodeAdmin, actual_capacity, state_flags


async def check(prefix, inventory, port):
    config = ControllerConfig(prefix, prefix / "bin", prefix / "etc/slurm.conf",
                             frozenset({"node-a", "node-b"}), inventory_path=inventory)
    slurm = Slurm(config)
    states = {0: "free", 1: "busy"}
    scheduler = SimpleNamespace(config=config, slurm=slurm, workflows_by_id={}, slurm_jobs_by_id={},
                                gpu_status={"node-a": (time.monotonic(), states)},
                                gpu_is_unblocked=lambda _, i: states[i] == "free")
    admin = NodeAdmin(scheduler)
    job = int((await slurm.run("sbatch", "--external", "--parsable", "--partition=test",
                              "--nodelist=node-b", "--cpus-per-task=1", "--mem=1G", "--time=5")).strip())
    for _ in range(100):
        if (await slurm.query_slurm_jobs({job})).get(job) == "RUNNING":
            break
        await asyncio.sleep(.2)
    assert (await slurm.query_slurm_jobs({job}))[job] == "RUNNING"

    async def handle(action, **kwargs):
        return await admin.handle(action, {"node": "node-a", **kwargs}, "fixture-admin")

    try:
        for index in (0, 1):
            result = await handle("drain_gpu", gpu_index=index, reason="isolated fixture")
            assert result["allocation_blocked"] and result["manual_drained"]
        saved = await handle("set_node_capacity", cpu_limit=4, memory_limit_mib=4096)
        assert not saved["applied"] and "DRAIN" not in state_flags(await admin.read_node("node-a"))
        await handle("apply_node_capacity")
        pending = int((await slurm.run("sbatch", "--external", "--parsable", "--partition=test",
                                       "--nodelist=node-a", "--cpus-per-task=1", "--mem=1G", "--time=5")).strip())
        await admin.reconcile()
        assert admin.state["capacity"]["node-a"]["apply_state"] == "blocked"
        assert actual_capacity(await admin.read_node("node-a")) == (8, 8192)
        await slurm.release_slurm_job(pending)
        for _ in range(100):
            if (await slurm.query_slurm_jobs({pending})).get(pending) != "PENDING":
                break
            await asyncio.sleep(.1)
        await admin.reconcile()
        assert admin.state["capacity"]["node-a"]["apply_state"] == "applied", admin.state["capacity"]
        assert actual_capacity(await admin.read_node("node-a")) == (4, 4096)
        assert (await slurm.query_slurm_jobs({job}))[job] == "RUNNING"
        assert await slurm.read_drained_gpus() == {("node-a", 0): "stage3_manual_gpu",
                                                 ("node-a", 1): "stage3_manual_gpu"}
        # Re-create admin state from disk; manual drains survive.
        admin = NodeAdmin(scheduler)
        assert admin.manual_gpu_intent("node-a", 0)
        await handle("resume_gpu", gpu_index=0)
        busy = await handle("resume_gpu", gpu_index=1)
        assert not busy["manual_drained"] and busy["allocation_blocked"]
        assert ("node-a", 0) not in await slurm.read_drained_gpus()
        assert ("node-a", 1) in await slurm.read_drained_gpus()
        await handle("resume_node")
        assert "DRAIN" not in state_flags(await admin.read_node("node-a"))
        assert ("node-a", 1) in await slurm.read_drained_gpus()
        states[1] = "free"
        await admin.reconcile()
        assert ("node-a", 1) not in await slurm.read_drained_gpus()
        # Increasing the cap while drained exercises both directions.
        await handle("drain_node", reason="isolated fixture")
        await handle("set_node_capacity", cpu_limit=8, memory_limit_mib=8192)
        await admin.reconcile()
        assert admin.state["capacity"]["node-a"]["apply_state"] == "applied"
        assert actual_capacity(await admin.read_node("node-a")) == (8, 8192)
        assert (await slurm.query_slurm_jobs({job}))[job] == "RUNNING"
        # Inject a failure only for the desired node creation. The original
        # capacity must be re-created drained, with memberships preserved.
        await handle("set_node_capacity", cpu_limit=4, memory_limit_mib=4096)
        original_run = slurm.run
        async def fail_create(command, *args):
            if command == "scontrol" and args[0] == "create" and "MemSpecLimit=4096" in args:
                raise RuntimeError("fixture desired creation failure")
            return await original_run(command, *args)
        slurm.run = fail_create
        await admin.reconcile()
        slurm.run = original_run
        failed = admin.state["capacity"]["node-a"]
        assert failed["apply_state"] == "failed" and not failed.get("transaction"), failed
        assert actual_capacity(await admin.read_node("node-a")) == (8, 8192)
        assert "DRAIN" in state_flags(await admin.read_node("node-a"))
        await handle("apply_node_capacity")
        # Simulate interruption immediately after the native deletion. The
        # persisted transaction, not a new guessed registration, recovers it.
        async def interrupted_delete(command, *args):
            response = await original_run(command, *args)
            if command == "scontrol" and args[:2] == ("delete", "NodeName=node-a"):
                raise asyncio.CancelledError
            return response
        slurm.run = interrupted_delete
        try:
            await admin.reconcile()
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("fixture interruption was not exercised")
        slurm.run = original_run
        assert "node-a" not in await admin.read_nodes()
        # The Slurm bootstrap must not create/enroll the missing node before
        # the Scheduler replays the durable transaction.
        spec = importlib.util.spec_from_file_location("stage3_slurm_deploy", REPO / "SLURM/deploy.py")
        deploy_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(deploy_module)
        deployment = deploy_module.SlurmDeployment(prefix, port, deploy_module.load_inventory(inventory),
                                                   admin_state_path=admin.path)
        await asyncio.to_thread(deployment.bootstrap_nodes_and_partitions)
        assert "node-a" not in await admin.read_nodes()
        admin = NodeAdmin(scheduler)
        assert "node-a" in admin.reconfiguring
        await admin.reconcile()
        assert admin.state["capacity"]["node-a"]["apply_state"] == "applied", admin.state["capacity"]
        assert actual_capacity(await admin.read_node("node-a")) == (4, 4096)
        assert (await slurm.query_slurm_jobs({job}))[job] == "RUNNING"
        print("isolated capacity/drain, rollback and recovery checks passed (neighbor allocation unchanged)")
    finally:
        await slurm.release_slurm_job(job)


def main(binary: Path):
    with tempfile.TemporaryDirectory(prefix="stage3-slurm-", dir=REPO.parent) as d:
        prefix = Path(d)
        for entry in ("bin", "sbin", "lib"):
            (prefix / entry).symlink_to(binary / entry, target_is_directory=True)
        inventory = prefix / "inventory.toml"
        inventory.write_text('cluster_name="stage3test"\ndefault_time="00:10:00"\nmax_time="01:00:00"\n'
                             '[nodes.node-a]\nsockets=1\ncores_per_socket=4\nthreads_per_core=2\nmemory_mb=8192\n'
                             '[[nodes.node-a.gpu_groups]]\ngres_type="fixture"\ngpu_indices=[0,1]\ndevice_minors=[0,1]\n'
                             '[nodes.node-b]\nsockets=1\ncores_per_socket=4\nthreads_per_core=2\nmemory_mb=8192\n'
                             '[partitions.test]\nnodes=["node-a","node-b"]\n')
        with socket.socket() as s:
            s.bind(("", 0))
            port = s.getsockname()[1]
        with (prefix / "probe.log").open("w+") as out:
            worker = subprocess.Popen([sys.executable, str(REPO / "SLURM/deploy.py"), "--prefix", str(prefix),
                                       "--inventory", str(inventory), "--port", str(port), "run"],
                                      stdout=out, stderr=out)
            previous_socket = os.environ.get("SLURM_SACK_SOCKET")
            try:
                for _ in range(150):
                    time.sleep(.2)
                    out.seek(0)
                    text = out.read()
                    if "READY" in text:
                        break
                    if worker.poll() is not None:
                        raise RuntimeError(text[-1000:])
                else:
                    raise RuntimeError("isolated Slurm failed to become ready")
                prefix_id = hashlib.sha256(os.fsencode(prefix.resolve())).hexdigest()[:8]
                os.environ["SLURM_SACK_SOCKET"] = f"/run/user/{os.getuid()}/chaobrain-slurm-{prefix_id}/sack.socket"
                asyncio.run(check(prefix, inventory, port))
            finally:
                if previous_socket is None:
                    os.environ.pop("SLURM_SACK_SOCKET", None)
                else:
                    os.environ["SLURM_SACK_SOCKET"] = previous_socket
                if worker.poll() is None:
                    worker.terminate()
                try:
                    worker.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait()


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
