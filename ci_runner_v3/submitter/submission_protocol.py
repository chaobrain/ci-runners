"""Shared Unix socket and JSON-lines protocol for the V3 submitters."""
import asyncio
import json
from pathlib import Path
import socket

JSON_LINE_LIMIT = 64 * 1024 * 1024

# One schema shared by CLI and controller, with action-specific auth/semantics
# handled by the controller after structural validation.
NODE_ADMIN_ACTIONS = frozenset({"drain_node", "resume_node", "drain_gpu", "resume_gpu",
                                "set_node_capacity", "apply_node_capacity"})
OWN_QUERY_ACTIONS = frozenset({"query_task", "query_workflow", "query_queue",
                               "query_user_status", "query_history"})
CONTROL_FIELDS = {
    "query_task": ({"workflow_id", "task_id"}, set()),
    "query_workflow": (set(), {"workflow_id"}),
    "query_queue": ({"workflow_id"}, set()),
    "query_user_status": (set(), set()),
    "query_history": (set(), {"workflow_id"}),
    "cancel_task": ({"workflow_id", "task_id"}, set()),
    "attach": ({"workflow_id"}, set()),
    "status": (set(), set()),
    "drain_node": ({"node", "reason"}, set()),
    "resume_node": ({"node"}, set()),
    "drain_gpu": ({"node", "gpu_index", "reason"}, set()),
    "resume_gpu": ({"node", "gpu_index"}, set()),
    "set_node_capacity": ({"node", "cpu_limit", "memory_limit_mib"}, set()),
    "apply_node_capacity": ({"node"}, set()),
    "cancel_user_tasks": ({"user_id"}, set()),
    "query_service_logs": (set(), {"start_time", "end_time", "cursor", "limit"}),
    "query_user_info": ({"user_id"}, {"cursor", "limit"}),
    "query_usage": ({"start_time", "end_time"}, {"scope", "user_id"}),
}


def validate_control_request(request):
    action = request.get("type")
    if not isinstance(action, str) or action not in CONTROL_FIELDS:
        raise ValueError("invalid compute control request")
    required, optional = CONTROL_FIELDS[action]
    required = required | {"type", "token"}
    if not required <= request.keys() <= required | optional:
        raise ValueError("invalid compute control request")
    return action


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
