"""Wire formats, structural validation and connections shared by the submitters."""
import asyncio
from dataclasses import dataclass
import ipaddress
import json
from netrc import NetrcParseError, netrc
import os
from pathlib import Path
import re
import socket
import ssl
import stat
import tomllib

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


def Token_read(controller_host: str) -> str:
    """Read the personal Compute credential for the configured controller."""
    try:
        info = (Path.home() / ".netrc").stat()
    except FileNotFoundError:
        raise ValueError("create ~/.netrc with a Compute machine entry") from None
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("~/.netrc must be a regular file")
    if os.name == "posix" and (info.st_uid != os.getuid() or info.st_mode & 0o077):
        raise ValueError("~/.netrc must be a user-owned private file (chmod 600 ~/.netrc)")

    try:
        hosts = netrc().hosts
    except (NetrcParseError, UnicodeError):
        # Parser exceptions can include text from the credential file.
        raise ValueError("invalid ~/.netrc") from None
    entry = hosts.get(controller_host) if controller_host != "default" else None
    if entry is None:
        raise ValueError(f"no Compute machine entry for {controller_host} in ~/.netrc")
    login, _, token = entry
    if not login.strip() or not token.strip():
        raise ValueError("the Compute machine entry in ~/.netrc requires login and password")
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
    if not isinstance(context, dict) or set(context) - {"package", "environment", "result_dir", "result_mode", "pool"}:
        raise ValueError("invalid compute workflow_context")
    if "pool" in context:
        path_component(context["pool"])
    if "result_mode" in context and context["result_mode"] not in ("direct", "ssh"):
        raise ValueError("result_mode must be direct or ssh")
    if context.get("pool", "local") != "local":
        if "result_dir" in context or context.get("result_mode", "ssh") != "ssh":
            raise ValueError("institutional results require SSH and do not accept result_dir")
    elif "result_mode" in context and "result_dir" not in context:
        raise ValueError("result_mode requires result_dir")
    if "result_dir" in context and (not isinstance(context["result_dir"], str)
                                    or not context["result_dir"].startswith("/") or "\0" in context["result_dir"]):
        raise ValueError("result_dir must be an absolute path")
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


def Local_config_path(script_path: str | Path) -> Path:
    """Choose the user configuration for a source checkout or a portable client."""
    if "COMPUTE_SUBMITTER_CONFIG" in os.environ:
        return Path(os.environ["COMPUTE_SUBMITTER_CONFIG"])
    script = Path(script_path).resolve()
    adjacent = script.with_name("compute_submitter.toml")
    if script.parent.name == "compute_client" and script.parents[1].name == "ComputeResource_V4":
        central = script.parents[2] / "config/local_server.toml"
        if central.exists() or not adjacent.is_file():
            return central
    return adjacent


@dataclass(frozen=True)
class Local_Config:
    controller_host: str
    controller_port: int
    tls_context: ssl.SSLContext


def Local_config_settings(config_path: Path) -> dict:
    """Read the personal configuration and validate its controller host."""
    try:
        with config_path.open("rb") as stream:
            settings = tomllib.load(stream)
    except (tomllib.TOMLDecodeError, UnicodeError):
        raise ValueError(f"invalid local configuration: {config_path}") from None

    if {"socket_path", "controller_socket_path"} & settings.keys():
        raise ValueError("legacy compute socket configuration: migrate to controller_host, controller_port and tls_ca_file")
    if set(settings) - {"controller_host", "controller_port", "tls_ca_file"}:
        raise ValueError("unknown compute client configuration field")
    host = settings.get("controller_host")
    if (not isinstance(host, str) or not host or host == "*"
            or any(char.isspace() or char in "/\\\0" for char in host)):
        raise ValueError("controller_host must be a concrete network address")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*", host) or host.replace(".", "").isdigit():
            raise ValueError("controller_host must be a concrete network address") from None
    else:
        if address.is_unspecified:
            raise ValueError("controller_host must be a concrete network address")
    return settings


def Local_config_read(config_path: Path) -> Local_Config:
    """Read the fixed compute TCP address and its trusted TLS CA."""
    settings = Local_config_settings(config_path)
    port = settings.get("controller_port", 8766)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("controller_port must be an integer from 1 through 65535")
    ca = settings.get("tls_ca_file")
    if not isinstance(ca, str) or not ca or "\0" in ca:
        raise ValueError("tls_ca_file is required for the compute controller")
    ca_path = config_path.resolve().parent / Path(ca).expanduser()
    if not ca_path.is_file():
        raise ValueError("tls_ca_file must name an existing CA certificate file")
    try:
        context = ssl.create_default_context(cafile=str(ca_path))
    except (OSError, ValueError) as error:
        raise ValueError("invalid tls_ca_file") from error
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.hostname_checks_common_name = False
    return Local_Config(settings["controller_host"], port, context)


def Compute_Connect(config: Local_Config) -> ssl.SSLSocket:
    """Connect and verify the controller before any credential is sent."""
    connection = socket.create_connection((config.controller_host, config.controller_port), timeout=10)
    try:
        protected = config.tls_context.wrap_socket(connection, server_hostname=config.controller_host)
    except BaseException:
        connection.close()
        raise
    protected.settimeout(None)
    return protected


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
