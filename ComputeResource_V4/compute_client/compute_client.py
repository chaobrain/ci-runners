"""Submit, query, cancel or attach to a compute workflow over TLS TCP."""
import argparse
import base64
from collections.abc import Callable
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tarfile
import tempfile

if __package__ == "ComputeResource":
    from . import _protocol
else:
    # Role exports place the shared protocol beside the CLI.
    if not Path(__file__).with_name("submission_protocol.py").is_file():
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "protocol"))
    import submission_protocol as _protocol


_COMPUTE_PRIVATE_REPORT = re.compile(
    r"""(?<![\w/])(?:/(?:[^/\s'"]+/)*)?ci_runner_core/result(?=$|[/\s'":),\]])(?:/[^\s'"]*)?"""
)


def pack_source(source: dict, stream, *, config_path: Path | None = None) -> dict:
    if not isinstance(source, dict) or set(source) - {"root", "include"} or not source.get("root"):
        raise ValueError("source must specify a root directory and optional include list")
    root = Path(source["root"]).resolve(strict=True)
    if not root.is_dir():
        raise ValueError("source.root must be a directory")
    included = source.get("include", ["."])
    if not isinstance(included, list) or not included:
        raise ValueError("source.include must be a nonempty list")
    selected = {_protocol.relative_path(name) for name in included}
    private_files = [config_path.stat()] if config_path is not None else []
    netrc_path = Path.home() / ".netrc"
    if netrc_path.is_file():
        private_files.append(netrc_path.stat())

    def _source_filter(member):
        path = root / member.name
        if path.name in {"compute_client.toml", ".netrc", "_netrc"}:
            return None
        if any((member.islnk() or member.size == info.st_size)
               and os.path.samestat(path.lstat(), info) for info in private_files):
            return None
        return member

    with tarfile.open(fileobj=stream, mode="w|", dereference=False) as archive:
        for relative in sorted(selected):
            if any(parent in selected for parent in relative.parents):
                continue
            path = root / relative
            if relative == Path("."):
                for entry in sorted(root.iterdir()):
                    archive.add(entry, arcname=entry.name, filter=_source_filter)
            else:
                if not path.parent.resolve(strict=True).is_relative_to(root):
                    raise ValueError("source.include escapes source.root")
                archive.add(path, arcname=relative.as_posix(), filter=_source_filter)
    size = stream.tell()
    stream.seek(0)
    digest = hashlib.file_digest(stream, "sha256").hexdigest()
    stream.seek(0)
    return {"size": size, "sha256": digest}


def _compute_control_messages(config, action, workflow_id=None, task_id=None, **fields):
    settings = _protocol.Local_config_read(_protocol.Local_config_path(config))
    if {"type", "login", "password"} & fields.keys():
        raise ValueError("invalid compute control fields")
    request = {"type": action, "login": settings.login, "password": settings.password, **fields}
    if workflow_id is not None:
        request["workflow_id"] = workflow_id
    if task_id is not None:
        request["task_id"] = task_id
    _protocol.validate_control_request(request)
    with _protocol.Compute_Connect(settings) as connection:
        connection.sendall(_protocol.encode_message(request))
        with connection.makefile("rb") as responses:
            for line in responses:
                yield json.loads(line)


def _compute_control_reply(config, action, reply_type, **fields):
    with closing(_compute_control_messages(config, action, **fields)) as messages:
        response = next(messages, None)
    if response is None:
        raise RuntimeError("compute connection closed before the result")
    if not isinstance(response, dict):
        raise ValueError("invalid compute control response")
    response = _compute_public_event(response, None)
    if response.get("accepted") is False or ("error" in response and response.get("type") != "task"):
        raise ValueError(response.get("error") or "compute request rejected")
    if response.get("type") != reply_type:
        raise ValueError("unexpected compute control response")
    return response


def control(config, action, workflow_id=None, task_id=None, **fields):
    with closing(_compute_control_messages(config, action, workflow_id, task_id, **fields)) as messages:
        for message in messages:
            if action == "status" and message.get("type") == "status":
                print(json.dumps(message, ensure_ascii=False))
                return 0 if message.get("success") is True else 1
            if "error" in message and message.get("type") != "task":
                raise ValueError(message["error"])
            if action != "attach":
                print(json.dumps(message, ensure_ascii=False))
                return 1 if message.get("accepted") is False else 0
            if message["type"] == "console":
                sys.stdout.buffer.write(base64.b64decode(message["data"], validate=True))
                sys.stdout.buffer.flush()
            elif message["type"] == "result":
                return 0 if message["success"] else 1
    raise RuntimeError("compute connection closed before the result")


def _compute_context(plan):
    if not isinstance(plan, dict) or set(plan) != {"workflow_context", "task_list"}:
        raise ValueError("expected workflow_context and task_list")
    context = plan["workflow_context"]
    if not isinstance(context, dict) or set(context) - {"source", "environment", "result_dir", "result_mode", "pool"}:
        raise ValueError("invalid local compute workflow_context")
    return dict(context)


def _compute_submit(config: str | Path | None, context: dict, tasks, emit) -> dict:
    config_path = _protocol.Local_config_path(config)
    settings = _protocol.Local_config_read(config_path)
    with tempfile.TemporaryFile() as stream:
        context["package"] = pack_source(context.pop("source"), stream, config_path=config_path)
        request = {"type": "submit_compute", "login": settings.login, "password": settings.password, "workflow_context": context, "task_list": tasks}
        try:
            _protocol.validate_submit_request(request)
            _protocol.validate_submit_context(context)
            _protocol.validate_submit_tasks(request["task_list"])
        except (KeyError, ValueError) as exc:
            rejected = {"accepted": False, "error": str(exc)}
            emit(rejected)
            return rejected
        with _protocol.Compute_Connect(settings) as connection:
            connection.sendall(_protocol.encode_message(request))
            with connection.makefile("rb") as responses:
                first = responses.readline(_protocol.JSON_LINE_LIMIT + 1)
                accepted = json.loads(first)
                emit(accepted)
                if accepted.get("accepted") is not True:
                    return accepted
                while chunk := stream.read(_protocol.CHUNK_SIZE):
                    connection.sendall(chunk)
                for line in responses:
                    message = json.loads(line)
                    emit(message, line)
                    if message.get("type") in {"error", "result"}:
                        return message
    raise RuntimeError("compute connection closed before the result")


def _compute_public_event(event, controller_dir):
    def _compute_public_value(value):
        if isinstance(value, dict):
            return {
                name: _compute_public_value(item)
                for name, item in value.items()
                if name not in {"report_dir", "result_dir"}
            }
        if isinstance(value, list):
            return [_compute_public_value(item) for item in value]
        if isinstance(value, str):
            if controller_dir:
                value = value.replace(controller_dir, "[内部报告目录]")
            if "ci_runner_core/result" in value:
                value = _COMPUTE_PRIVATE_REPORT.sub("[内部报告目录]", value)
        return value

    public = _compute_public_value(event)
    delivery = event.get("delivery") or {}
    if delivery.get("status") == "delivered":
        public["result_dir"] = delivery["path"]
    return public


def Compute_Submit(
    plan: dict, *, config: str | Path | None = None, on_event: Callable[[dict], None] | None = None,
    result_dir: str | Path | None = None, result_mode: str | None = None,
) -> dict:
    """Keep the report on Core. A result_dir requests direct delivery by default or SSH if selected."""
    context = _compute_context(plan)
    if result_dir is not None:
        context["result_dir"] = str(result_dir)
    if result_mode is not None:
        context["result_mode"] = result_mode
    if context.get("result_dir") in (None, ""):
        context.pop("result_dir", None)
    controller_dir = None

    def _compute_event(event, _line=None):
        nonlocal controller_dir
        controller_dir = event.get("report_dir") or controller_dir
        if on_event is not None:
            on_event(_compute_public_event(event, controller_dir))

    response = _compute_submit(config, context, plan["task_list"], _compute_event)
    return _compute_public_event(response, controller_dir)


def submit(config: Path | None, plan: dict) -> int:
    def _compute_jsonl(event, line=None):
        if line is None:
            print(json.dumps(event, ensure_ascii=False), flush=True)
        else:
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()

    result = _compute_submit(config, _compute_context(plan), plan["task_list"], _compute_jsonl)
    return 0 if result.get("type") == "result" and result.get("success") is True else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("submit")
    command.add_argument("--output-format", choices=("jsonl",), default="jsonl")
    def command_for(action, name=None, aliases=()):
        name = name or action.replace("_", "-")
        aliases = list(aliases)
        if action != name and action not in aliases:
            aliases.append(action)
        command = commands.add_parser(name, aliases=aliases)
        command.set_defaults(action=action)
        return command

    for action, name in (("query_task", "query"), ("cancel_task", "cancel"), ("attach", "attach")):
        command = command_for(action, name)
        command.add_argument("workflow_id")
        if action != "attach":
            command.add_argument("task_id")
    command = command_for("query_workflow")
    command.add_argument("workflow_id", nargs="?")
    command.add_argument("--pool")
    command_for("query_queue").add_argument("workflow_id")
    command_for("query_user_status", "user-status").add_argument("--pool")
    command = command_for("query_history", "history")
    command.add_argument("workflow_id", nargs="?")
    command.add_argument("--pool")
    command_for("status").add_argument("--pool")
    for action in ("drain_node", "resume_node", "drain_gpu", "resume_gpu",
                   "set_node_capacity", "apply_node_capacity"):
        command = command_for(action)
        command.add_argument("node")
        command.add_argument("--pool")
        if action.endswith("_gpu"):
            command.add_argument("gpu_index", type=int)
        if action.startswith("drain_"):
            command.add_argument("reason")
        if action == "set_node_capacity":
            command.add_argument("cpu_limit", type=int)
            command.add_argument("memory_limit_mib", type=int)
    command = command_for("set_pool_capacity")
    command.add_argument("pool")
    command.add_argument("partition")
    command.add_argument("cpu_limit", type=int)
    command.add_argument("memory_limit_mib", type=int)
    command.add_argument("gpu_limit", type=int)
    command_for("cancel_user_tasks").add_argument("user_id")
    command = command_for("query_user_info", aliases=("user-info",))
    command.add_argument("user_id")
    command.add_argument("--cursor")
    command.add_argument("--limit", type=int)
    command.add_argument("--pool")
    command = command_for("query_service_logs", aliases=("service-logs",))
    command.add_argument("--start-time")
    command.add_argument("--end-time")
    command.add_argument("--cursor")
    command.add_argument("--limit", type=int)
    command = command_for("query_usage", aliases=("usage",))
    command.add_argument("--scope", choices=("self", "user", "all"))
    command.add_argument("--user-id")
    command.add_argument("--start-time", required=True)
    command.add_argument("--end-time", required=True)
    command.add_argument("--pool")
    args = parser.parse_args()
    try:
        if args.command != "submit":
            fields = {k: v for k, v in vars(args).items()
                      if k not in {"command", "action", "config"} and v is not None}
            return control(args.config, args.action, **fields)
        return submit(args.config, json.load(sys.stdin))
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, tarfile.TarError) as exc:
        print(f"compute_client: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
