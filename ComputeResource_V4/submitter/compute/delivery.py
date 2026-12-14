"""Deliver the sealed compute report. Delivery state lives outside the report."""
import json
import os
from pathlib import Path
import shlex
import subprocess
import tarfile
import tempfile

import archive_transfer
import result_receiver
from result_receiver import Delivery_ValidatePath, Delivery_Publish


def Delivery_Plan(context, user, core_root, identity):
    if "result_dir" not in context:
        return None
    path = Delivery_ValidatePath(context["result_dir"])
    mode = context.get("result_mode", "direct")
    if mode == "ssh":
        key = core_root / "ssh" / "delivery" / user.name / "id_ed25519"
        if not user.ssh_target or not user.ssh_result_root or not key.is_file():
            raise ValueError("SSH result endpoint, root and identity are required")
        root = user.ssh_result_root
        if not path.parent.is_relative_to(root):
            raise ValueError("result_dir outside authorized SSH root")
        return {"mode": mode, "root": str(root), "path": str(path)}

    parent = path.parent.resolve(strict=True)
    path = Delivery_ValidatePath(parent / path.name)
    root = next((r for r in user.result_roots if parent.is_relative_to(r)), None)
    if root is None or path.is_relative_to(core_root.resolve()):
        raise ValueError("result_dir outside authorized user result roots")
    if os.path.lexists(path):
        raise ValueError("result_dir already exists")
    # The registered plan must suffice to grant read access after a Core restart.
    return {"mode": mode, "root": str(root), "path": str(path), "uid": identity["uid"]}


def _delivery_ssh_command(core_root, user):
    key = core_root / "ssh" / "delivery" / user.name / "id_ed25519"
    if not key.is_file():
        raise ValueError("missing SSH identity")
    # Only fixed, controller-owned Python code appears in the remote command.
    # Target paths travel in the input stream, never through a remote shell.
    program = "\n".join(Path(module.__file__).read_text(encoding="utf-8")
                        for module in (archive_transfer, result_receiver))
    return ["ssh", "-T", "-i", str(key), "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes",
            "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=15", user.ssh_target,
            shlex.join(["python3", "-I", "-c", program])]


def _delivery_send(core_root, user, plan, source):
    if user is None or str(user.ssh_result_root) != plan["root"] or not user.ssh_target:
        raise ValueError("SSH endpoint no longer authorized")
    with tempfile.TemporaryFile() as stream:
        # Reserve space for the archive length. A dropped SSH connection can
        # otherwise look like a clean end of tar at a member boundary.
        header = json.dumps(plan).encode() + b"\n"
        stream.seek(len(header) + 21)
        with tarfile.open(fileobj=stream, mode="w|", dereference=False) as archive:
            for entry in sorted(source.iterdir()):
                archive.add(entry, arcname=entry.name)
        size = stream.tell() - len(header) - 21
        stream.seek(0)
        stream.write(header + f"{size:020d}\n".encode())
        stream.seek(0)
        result = subprocess.run(_delivery_ssh_command(core_root, user), stdin=stream,
                                capture_output=True, timeout=3600)
        if result.returncode or result.stdout.strip() != b"delivered":
            raise OSError("SSH receiver did not confirm delivery")


def Delivery_StatePath(core_root, workflow_id):
    return core_root / "persistent" / "deliveries" / (workflow_id + ".json")


def Delivery_State(core_root, registration):
    if "delivery" not in registration:
        return None
    if registration["delivery"] is None:
        return {"status": "skipped"}
    try:
        return json.loads(Delivery_StatePath(core_root, registration["workflow_id"]).read_bytes())
    except (OSError, ValueError):
        return {"status": "unconfirmed", "mode": registration["delivery"]["mode"]}


def Delivery_Finish(scheduler, workflow):
    plan = workflow.delivery
    root = scheduler.config.core_root
    source = workflow.workflow_result_dir
    state = {"mode": plan["mode"], "status": "failed"}
    try:
        if workflow.journal_failed or not all((source / name).is_file()
                                              for name in ("scheduler.jsonl", "job_index.json", "console.log")):
            state["error"] = "incomplete workflow report"
            raise ValueError(state["error"])
        user = scheduler.compute_users.get(workflow.submitter)
        if plan["mode"] == "ssh":
            _delivery_send(root, user, plan, source)
        else:
            if user is None or Path(plan["root"]) not in user.result_roots:
                raise ValueError("direct result root no longer authorized")
            Delivery_Publish(plan["root"], plan["path"], source=source, uid=plan["uid"])
        state.update(status="delivered", path=plan["path"])
    except FileExistsError:
        state["error"] = "result directory already exists"
    except (OSError, ValueError, AttributeError, tarfile.TarError, subprocess.SubprocessError) as error:
        state.setdefault("error", "result delivery failed")
        scheduler.log_service("ERROR", f"{workflow.workflow_id} delivery failed ({type(error).__name__})")
    path = Delivery_StatePath(root, workflow.workflow_id)
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path.parent) as temp:
            pending = Path(temp) / "state"
            with pending.open("w") as stream:
                json.dump(state, stream)
                stream.flush()
                os.fsync(stream.fileno())
            pending.replace(path)
            scheduler.sync_directory(path.parent)
    except OSError:
        scheduler.log_service("ERROR", f"could not persist delivery state for {workflow.workflow_id}")
    return state
