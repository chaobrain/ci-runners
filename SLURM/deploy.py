#!/usr/bin/env python3
"""Configure and run the local, ordinary-user External Slurm controller."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import re
import os
from pathlib import Path
import pwd
import shlex
import signal
import socket
import subprocess
import sys
import time
import tomllib

try:
    from node_inventory import Inventory_Validate, node_arguments, cpu_indices
except ModuleNotFoundError:
    # Source checkout; both packaged roles carry the same implementation.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ComputeResource_V4/protocol"))
    from node_inventory import Inventory_Validate, node_arguments, cpu_indices

HERE = Path(__file__).resolve().parent
DEFAULT_PORT = 16817
PARTITION_PRIORITY_WEIGHT = 10000
RESERVATION_PRIORITY_THRESHOLD = 5000


def load_inventory(path: Path) -> dict:
    with path.open("rb") as stream:
        return Inventory_Validate(tomllib.load(stream))


def partition_arguments(name, partition, inventory) -> list[str]:
    args = [
        f"PartitionName={name}", "Nodes=" + ",".join(partition["nodes"]), "State=UP",
        f"DefaultTime={inventory['default_time']}", f"MaxTime={inventory['max_time']}",
    ]
    if "def_cpu_per_gpu" in partition:
        # Dynamic partitions use the job-defaults field of scontrol.
        args.append(f"JobDefaults=DefCpuPerGPU={partition['def_cpu_per_gpu']}")
    if "max_cpus_per_node" in partition:
        args.append(f"MaxCPUsPerNode={partition['max_cpus_per_node']}")
    if "priority_tier" in partition:
        args.append(f"PriorityTier={partition['priority_tier']}")
    if "exclusive" in partition:
        args.append(f"Exclusive={partition['exclusive']}")
    # PriorityTier orders partitions; the numeric job priority determines
    # reservation eligibility. Even an existing ordinary partition must have
    # its default PriorityJobFactor (1) explicitly reset to 0.
    reserves = partition.get("exclusive") == "NODE" and partition.get("priority_tier", 1) > 1
    args.append(f"PriorityJobFactor={int(reserves)}")
    return args


def render_gres_config(inventory) -> str:
    lines = ["AutoDetect=off"]
    for name, node in inventory["nodes"].items():
        devices = sorted(
            (minor, group["gres_type"], group.get("slurm_cores"))
            for group in node.get("gpu_groups", []) for minor in group["device_minors"]
        )
        for minor, gres_type, cores in devices:
            line = f"NodeName={name} Name=gpu Type={gres_type} File=/dev/nvidia{minor}"
            if cores:
                line += f" Cores={cores}"
            lines.append(line)
    return "\n".join(lines) + "\n"


class SlurmDeployment:
    def __init__(self, prefix: Path, port: int, inventory: dict, admin_state_path: Path | None = None):
        self.prefix = prefix.expanduser().resolve()
        self.port = port
        self.inventory = inventory
        self.admin_state_path = admin_state_path
        self.config_path = self.prefix / "etc/slurm.conf"
        self.state_dir = self.prefix / "state"
        self.log_dir = self.prefix / "log"
        # Short per-prefix socket paths avoid collisions with the system Slurm
        # and with isolated test controllers. sackd requires a /run/ path.
        prefix_id = hashlib.sha256(os.fsencode(self.prefix)).hexdigest()[:8]
        self.runtime_dir = Path(f"/run/user/{os.getuid()}/chaobrain-slurm-{prefix_id}")

    def client_environment(self):
        return {
            "SLURM_CONF": str(self.config_path),
            "SLURM_SACK_SOCKET": str(self.runtime_dir / "sack.socket"),
        }

    def configure(self):
        def _accounting_configuration():
            settings_path = self.config_path.with_name("accounting.toml")
            if not settings_path.exists():
                if self.config_path.exists() and re.search(
                    r"(?im)^\s*AccountingStorageType\s*=\s*accounting_storage/slurmdbd\s*(?:#.*)?$",
                    self.config_path.read_text(encoding="utf-8"),
                ):
                    raise ValueError("accounting.toml is required by the existing SlurmDBD configuration")
                return ["AccountingStorageType=accounting_storage/none"]
            with settings_path.open("rb") as stream:
                settings = tomllib.load(stream)
            host = settings.get("host")
            port = settings.get("port", 6819)
            if (set(settings) - {"host", "port"} or not isinstance(host, str)
                    or not re.fullmatch(r"[A-Za-z0-9_.:-]+", host)
                    or type(port) is not int or not 1 <= port <= 65535):
                raise ValueError("accounting.toml requires a SlurmDBD host and optional TCP port")
            gpu_types = sorted({group["gres_type"] for node in self.inventory["nodes"].values()
                                for group in node.get("gpu_groups", [])})
            tres = ["gres/gpu", *(f"gres/gpu:{gpu_type}" for gpu_type in gpu_types)]
            return [
                "AccountingStorageType=accounting_storage/slurmdbd",
                f"AccountingStorageHost={host}",
                f"AccountingStoragePort={port}",
                "AccountingStorageEnforce=limits",
                f"AccountingStorageTRES={','.join(tres)}",
            ]

        if os.getuid() == 0:
            raise ValueError("use the ordinary CI runner user, not root")
        if not 1024 <= self.port < 65536:
            raise ValueError("SlurmctldPort must be an unprivileged TCP port")
        accounting = _accounting_configuration()
        hostname = socket.gethostname()
        address = socket.gethostbyname(hostname)
        # NoCtldInAddrAny binds to the local hostname's resolved address.
        for directory in (self.config_path.parent, self.state_dir, self.log_dir):
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            directory.chmod(0o700)
        key_path = self.config_path.with_name("slurm.key")
        # Keep the same private key across controller restarts.
        if not key_path.exists():
            fd = os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(os.urandom(1024))
        key_path.chmod(0o600)
        self.config_path.write_text("\n".join([
            f"ClusterName={self.inventory['cluster_name']}",
            f"SlurmctldHost={hostname.split('.')[0]}({address})",
            f"SlurmUser={pwd.getpwuid(os.getuid()).pw_name}",
            f"SlurmctldPort={self.port}",
            "CommunicationParameters=NoCtldInAddrAny",
            "AuthType=auth/slurm", "AuthInfo=disable_sack", "CredType=cred/slurm",
            f"StateSaveLocation={self.state_dir}",
            f"SlurmctldPidFile={self.state_dir / 'slurmctld.pid'}",
            f"SlurmctldLogFile={self.log_dir / 'slurmctld.log'}",
            f"PluginDir={self.prefix / 'lib/slurm'}",
            f"MaxNodeCount={len(self.inventory['nodes'])}",
            "ProctrackType=proctrack/pgid", "TaskPlugin=task/none",
            "SelectType=select/cons_tres", "SelectTypeParameters=CR_Core_Memory",
            "GresTypes=gpu", "DefMemPerCPU=2048", "EnforcePartLimits=ANY",
            "PriorityType=priority/multifactor", "PriorityWeightAge=1000",
            f"PriorityWeightPartition={PARTITION_PRIORITY_WEIGHT}",
            "PreemptType=preempt/none",
            "SchedulerType=sched/backfill",
            "SchedulerParameters=bf_continue,bf_window=4320,bf_resolution=300,"
            f"bf_min_prio_reserve={RESERVATION_PRIORITY_THRESHOLD}",
            *accounting, "",
        ]), encoding="utf-8")
        self.config_path.with_name("gres.conf").write_text(render_gres_config(self.inventory), encoding="utf-8")

    def scontrol(self, *args):
        result = subprocess.run(
            [str(self.prefix / "bin/scontrol"), *args],
            env={**os.environ, **self.client_environment(), "LC_ALL": "C"},
            capture_output=True, text=True, timeout=5, check=True,
        )
        return result.stdout

    def bootstrap_nodes_and_partitions(self):
        state = {"nodes": {}, "gpus": {}, "capacity": {}}
        if self.admin_state_path is not None and self.admin_state_path.is_file():
            state = json.loads(self.admin_state_path.read_text(encoding="utf-8"))
            if set(state) != {"nodes", "gpus", "capacity"} or any(not isinstance(value, dict) for value in state.values()):
                raise ValueError("invalid node administration state")
        pending = {node for node, entry in state["capacity"].items() if entry.get("transaction")}
        if not pending <= self.inventory["nodes"].keys():
            raise ValueError("pending capacity transaction no longer matches inventory")
        existing_nodes = self.scontrol("show", "nodes", "-o")
        for name, node in self.inventory["nodes"].items():
            existing = next((line for line in existing_nodes.splitlines() if line.startswith(f"NodeName={name} ")), None)
            if name in pending:
                # The Scheduler must restore the persisted transaction before
                # strict inventory initialization. Don't create/enroll a
                # temporarily removed node using the current desired TOML.
                if existing and not re.search(r"State=\S*DRAIN", existing):
                    self.scontrol("update", f"NodeName={name}", "State=DRAIN", "Reason=stage3_manual_node")
                continue
            if existing is None:
                self.scontrol("create", *node_arguments(name, node))
            if name in state["nodes"] and (existing is None or not re.search(r"State=\S*DRAIN", existing)):
                self.scontrol("update", f"NodeName={name}", "State=DRAIN", "Reason=stage3_manual_node")
            saved_gpus = state["gpus"].get(name)
            if saved_gpus:
                total = sum(len(group["device_minors"]) for group in node.get("gpu_groups", ()))
                drained = set()
                output = self.scontrol("show", "drainedtres", "TresName=gres/gpu", f"NodeName={name}")
                for line in output.splitlines():
                    if not line.startswith(f"NodeName={name} "):
                        continue
                    match = re.search(r"(?:^|\s)Index=(\S+)", line)
                    if match is None:
                        raise ValueError("invalid native GPU drain state during bootstrap")
                    drained.update(cpu_indices(match[1], total))
                for index in saved_gpus:
                    if not index.isdecimal() or not 0 <= int(index) < total:
                        raise ValueError("persisted GPU protection no longer matches inventory")
                    if int(index) not in drained:
                        self.scontrol("update", "TresName=gres/gpu", f"NodeName={name}", f"Index={index}",
                                      "Action=Drain", "Reason=stage3_manual_gpu")
        existing_partitions = self.scontrol("show", "partitions", "-o")
        for name, partition in self.inventory["partitions"].items():
            action = "update" if f"PartitionName={name} " in existing_partitions else "create"
            safe = dict(partition, nodes=[node for node in partition["nodes"] if node not in pending])
            self.scontrol(action, *partition_arguments(name, safe, self.inventory))

    @staticmethod
    def wait_until(process, ready, name):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited ({process.returncode}); see log directory")
            try:
                if ready():
                    return
            except (OSError, subprocess.SubprocessError):
                pass
            time.sleep(0.25)
        raise RuntimeError(f"{name} did not become ready; see log directory")

    def run(self):
        self.prefix.mkdir(parents=True, exist_ok=True)
        with (self.prefix / "deploy.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.configure()
            self.run_controller()

    def run_controller(self):
        self.runtime_dir.mkdir(mode=0o700, exist_ok=True)
        self.runtime_dir.chmod(0o700)
        env = {**os.environ, **self.client_environment(), "RUNTIME_DIRECTORY": str(self.runtime_dir)}
        processes = []
        try:
            with (self.log_dir / "sackd.log").open("ab") as log:
                sackd = subprocess.Popen(
                    [str(self.prefix / "sbin/sackd"), "-D", "-f", str(self.config_path)],
                    env=env, stdout=log, stderr=log, start_new_session=True,
                )
            processes.append((sackd, signal.SIGINT))
            self.wait_until(sackd, (self.runtime_dir / "sack.socket").is_socket, "sackd")
            with (self.log_dir / "controller-foreground.log").open("ab") as log:
                controller = subprocess.Popen(
                    [str(self.prefix / "sbin/slurmctld"), "-D", "-f", str(self.config_path)],
                    env=env, stdout=log, stderr=log, start_new_session=True,
                )
            processes.append((controller, signal.SIGTERM))
            self.wait_until(controller, lambda: " is UP" in self.scontrol("ping"), "slurmctld")
            self.bootstrap_nodes_and_partitions()
            print("READY", flush=True)
            while all(process.poll() is None for process, _ in processes):
                time.sleep(0.5)
            raise RuntimeError("Slurm controller or sackd stopped; see log directory")
        finally:
            for process, sig in reversed(processes):
                if process.poll() is None:
                    process.send_signal(sig)
                    try:
                        process.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
            (self.runtime_dir / "sack.socket").unlink(missing_ok=True)
            self.runtime_dir.rmdir()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", type=Path, required=True)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    inventory = HERE / "inventory.toml"
    if not inventory.is_file():
        inventory = HERE.parent / "config/inventory.toml"
    parser.add_argument("--inventory", type=Path, default=inventory)
    parser.add_argument("--admin-state", type=Path, help="persisted node administration state")
    parser.add_argument("command", choices=("configure", "run", "env"), nargs="?", default="run")
    args = parser.parse_args()
    try:
        deployment = SlurmDeployment(args.prefix, args.port, load_inventory(args.inventory),
                                     args.admin_state or args.inventory.parent / "node_admin.json")
        if args.command == "env":
            for key, value in deployment.client_environment().items():
                print(f"export {key}={shlex.quote(value)}")
        elif args.command == "configure":
            deployment.configure()
        else:
            signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
            deployment.run()
    except KeyboardInterrupt:
        return 0
    except subprocess.CalledProcessError as error:
        print(f"Slurm startup failed: {shlex.join(error.cmd)}: {error.stderr.strip()}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Slurm startup failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
