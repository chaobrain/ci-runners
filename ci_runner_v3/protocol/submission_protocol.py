"""Wire formats, structural validation and Unix sockets shared by the submitters."""
import asyncio
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import socket

JSON_LINE_LIMIT = 64 * 1024 * 1024
CHUNK_SIZE = 256 * 1024

# One schema shared by CLI and controller, with action-specific auth/semantics
# handled by the controller after structural validation.
NODE_ADMIN_ACTIONS = frozenset({"drain_node", "resume_node", "drain_gpu", "resume_gpu",
                                "set_node_capacity", "apply_node_capacity"})
OWN_QUERY_ACTIONS = frozenset({"query_task", "query_workflow", "query_queue",
                               "query_user_status", "query_history"})
CONTROL_FIELDS = {
    "query_task": ({"workflow_id", "task_id"}, set()),
    "query_workflow": (set(), {"workflow_id", "pool"}),
    "query_queue": ({"workflow_id"}, set()),
    "query_user_status": (set(), {"pool"}),
    "query_history": (set(), {"workflow_id", "pool"}),
    "cancel_task": ({"workflow_id", "task_id"}, set()),
    "attach": ({"workflow_id"}, set()),
    "status": (set(), {"pool"}),
    "drain_node": ({"node", "reason"}, {"pool"}),
    "resume_node": ({"node"}, {"pool"}),
    "drain_gpu": ({"node", "gpu_index", "reason"}, {"pool"}),
    "resume_gpu": ({"node", "gpu_index"}, {"pool"}),
    "set_node_capacity": ({"node", "cpu_limit", "memory_limit_mib"}, {"pool"}),
    "apply_node_capacity": ({"node"}, {"pool"}),
    "set_pool_capacity": ({"pool", "partition", "cpu_limit", "memory_limit_mib", "gpu_limit"}, set()),
    "cancel_user_tasks": ({"user_id"}, set()),
    "query_service_logs": (set(), {"start_time", "end_time", "cursor", "limit"}),
    "query_user_info": ({"user_id"}, {"cursor", "limit", "pool"}),
    "query_usage": ({"start_time", "end_time"}, {"scope", "user_id", "pool"}),
}


@dataclass(frozen=True)
class ControllerPaths:
    """Controller paths shared by the CI client and the scheduler."""

    core_root: Path

    @property
    def ci_socket_path(self) -> Path:
        return self.core_root / "runner" / "submitter" / "submitter.sock"

    @property
    def workflow_result_root(self) -> Path:
        return self.core_root / "result"


def path_component(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", value) or value in {".", ".."}:
        raise ValueError(f"invalid path component: {value!r}")
    return value


def read_token():
    token_file = os.environ.get("COMPUTE_SUBMITTER_TOKEN_FILE")
    if not token_file:
        raise ValueError("set COMPUTE_SUBMITTER_TOKEN_FILE to the personal credential file")
    token = Path(token_file).read_text(encoding="utf-8").strip()
    if not token:
        raise ValueError("empty compute credential")
    return token


def validate_control_request(request):
    action = request.get("type") if isinstance(request, dict) else None
    if not isinstance(action, str) or action not in CONTROL_FIELDS:
        raise ValueError("invalid compute control request")
    required, optional = CONTROL_FIELDS[action]
    required = required | {"type", "token"}
    if not required <= request.keys() <= required | optional:
        raise ValueError("invalid compute control request")
    if "pool" in request:
        path_component(request["pool"])
    if action == "set_pool_capacity":
        path_component(request["partition"])
    return action


def validate_submit_request(request):
    if (not isinstance(request, dict) or set(request) != {"type", "token", "workflow_context", "task_list"}
            or request["type"] != "submit_compute"):
        raise ValueError("expected a compute submission")


def validate_submit_context(context):
    if not isinstance(context, dict) or set(context) - {"package", "environment", "result_dir", "pool"}:
        raise ValueError("invalid compute workflow_context")
    if "pool" in context:
        path_component(context["pool"])
    environment = context["environment"]
    if not isinstance(environment, dict) or set(environment) != {"python_path"}:
        raise ValueError("environment must specify python_path")
    python = environment["python_path"]
    if not isinstance(python, str) or not Path(python).is_absolute() or "\0" in python:
        raise ValueError("environment.python_path must be an absolute interpreter path")
    package = context["package"]
    if (not isinstance(package, dict) or type(package.get("size")) is not int or package["size"] <= 0
            or not isinstance(package.get("sha256"), str) or not re.fullmatch("[a-f0-9]{64}", package["sha256"])):
        raise ValueError("invalid package size or SHA-256")


def relative_path(value: str) -> Path:
    if not isinstance(value, str) or not value or "\0" in value:
        raise ValueError("expected a relative path")
    path = Path(value)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("expected a path inside the selected directory")
    return path


def validate_submit_tasks(tasks):
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("task_list must be a nonempty list")
    for task in tasks:
        if not isinstance(task, dict) or set(task) - {"command", "resources", "env", "task_inputs"}:
            raise ValueError("invalid compute task fields")
        command = task["command"]
        if (not isinstance(command, list) or not command
                or not all(isinstance(arg, str) and "\0" not in arg for arg in command) or not command[0]):
            raise ValueError("command must contain a program and string arguments")
        env = task.get("env", {})
        if not isinstance(env, dict) or any(not isinstance(key, str) or not key or "=" in key or "\0" in key
                                            or not isinstance(val, str) or "\0" in val for key, val in env.items()):
            raise ValueError("invalid task environment")
        inputs = task.get("task_inputs", {})
        if not isinstance(inputs, dict) or any(relative_path(name) == Path(".") for name in inputs):
            raise ValueError("task_inputs must name relative files")
        resources = task["resources"]
        if not isinstance(resources, dict) or set(resources) - {
            "cpus", "gpus", "memory", "minutes", "partition", "node", "device",
            "constraint", "gpu_group", "gpu_type", "exclusive",
        }:
            raise ValueError("invalid compute resources")
        for key in ("partition", "node", "device", "constraint", "gpu_group", "gpu_type"):
            if key in resources and (not isinstance(resources[key], str) or "\0" in resources[key]):
                raise ValueError(f"invalid {key} resource")


def encode_message(message: dict) -> bytes:
    return (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")


async def read_message(reader: asyncio.StreamReader) -> dict | None:
    line = await reader.readline()
    if not line:
        return None
    message = json.loads(line)
    if not isinstance(message, dict):
        raise ValueError("expected a JSON object")
    return message


async def send_message(writer: asyncio.StreamWriter, message: dict) -> None:
    writer.write(encode_message(message))
    await writer.drain()


def socket_path(settings: dict, config_path: Path) -> Path:
    path = Path(settings.get("socket_path", config_path.resolve().with_name("compute_submitter.sock")))
    if not path.is_absolute():
        raise ValueError("socket_path must be absolute")
    return path


async def open_submission_socket(path: Path, handler, *, limit=JSON_LINE_LIMIT) -> asyncio.Server:
    # Bind exclusively. Passing a pathname to asyncio can unlink a socket
    # another controller bound while Slurm initialization was in progress.
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    bound = False
    try:
        listener.bind(str(path))
        bound = True
        path.chmod(0o600)
        return await asyncio.start_unix_server(handler, sock=listener, limit=limit, start_serving=False)
    except BaseException:
        listener.close()
        if bound:
            path.unlink(missing_ok=True)
        raise
