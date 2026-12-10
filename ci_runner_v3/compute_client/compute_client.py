"""Submit, query, cancel or attach to a compute workflow over a Unix socket."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
import tarfile
import tempfile
import tomllib

# Role exports place the shared protocol beside this script.
if not Path(__file__).with_name("submission_protocol.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "protocol"))
from submission_protocol import (
    CHUNK_SIZE, JSON_LINE_LIMIT, encode_message, read_token, relative_path, socket_path,
    validate_control_request, validate_submit_context, validate_submit_request, validate_submit_tasks,
)


def pack_source(source: dict, stream) -> dict:
    if not isinstance(source, dict) or set(source) - {"root", "include"} or not source.get("root"):
        raise ValueError("source must specify a root directory and optional include list")
    root = Path(source["root"]).resolve(strict=True)
    if not root.is_dir():
        raise ValueError("source.root must be a directory")
    included = source.get("include", ["."])
    if not isinstance(included, list) or not included:
        raise ValueError("source.include must be a nonempty list")
    selected = {relative_path(name) for name in included}
    with tarfile.open(fileobj=stream, mode="w|", dereference=False) as archive:
        for relative in sorted(selected):
            if any(parent in selected for parent in relative.parents):
                continue
            path = root / relative
            if relative == Path("."):
                for entry in sorted(root.iterdir()):
                    archive.add(entry, arcname=entry.name)
            else:
                if not path.parent.resolve(strict=True).is_relative_to(root):
                    raise ValueError("source.include escapes source.root")
                archive.add(path, arcname=relative.as_posix())
    size = stream.tell()
    stream.seek(0)
    digest = hashlib.file_digest(stream, "sha256").hexdigest()
    stream.seek(0)
    return {"size": size, "sha256": digest}


def client_settings(config):
    token = read_token()
    with config.open("rb") as settings:
        path = socket_path(tomllib.load(settings), config)
    return token, path


def control(config, action, workflow_id=None, task_id=None, **fields):
    token, path = client_settings(config)
    if {"type", "token"} & fields.keys():
        raise ValueError("invalid compute control fields")
    request = {"type": action, "token": token, **fields}
    if workflow_id is not None:
        request["workflow_id"] = workflow_id
    if task_id is not None:
        request["task_id"] = task_id
    validate_control_request(request)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.connect(str(path))
        connection.sendall(encode_message(request))
        with connection.makefile("rb") as responses:
            for line in responses:
                message = json.loads(line)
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


def submit(config: Path, plan: dict) -> int:
    if not isinstance(plan, dict) or set(plan) != {"workflow_context", "task_list"}:
        raise ValueError("expected workflow_context and task_list")
    context = plan["workflow_context"]
    if not isinstance(context, dict) or set(context) - {"source", "environment", "result_dir", "pool"}:
        raise ValueError("invalid local compute workflow_context")
    context = dict(context)
    token, path = client_settings(config)
    with tempfile.TemporaryFile() as stream:
        context["package"] = pack_source(context.pop("source"), stream)
        request = {"type": "submit_compute", "token": token, "workflow_context": context, "task_list": plan["task_list"]}
        try:
            validate_submit_request(request)
            validate_submit_context(context)
            validate_submit_tasks(request["task_list"])
        except (KeyError, ValueError) as exc:
            print(json.dumps({"accepted": False, "error": str(exc)}, ensure_ascii=False), flush=True)
            return 1
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.connect(str(path))
            connection.sendall(encode_message(request))
            with connection.makefile("rb") as responses:
                first = responses.readline(JSON_LINE_LIMIT + 1)
                accepted = json.loads(first)
                print(json.dumps(accepted, ensure_ascii=False), flush=True)
                if accepted.get("accepted") is not True:
                    return 1
                while chunk := stream.read(CHUNK_SIZE):
                    connection.sendall(chunk)
                for line in responses:
                    message = json.loads(line)
                    sys.stdout.buffer.write(line)
                    sys.stdout.buffer.flush()
                    if message.get("type") == "error":
                        return 1
                    if message.get("type") == "result":
                        return 0 if message["success"] is True else 1
    raise RuntimeError("compute connection closed before the result")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(os.environ.get(
        "COMPUTE_SUBMITTER_CONFIG", Path(__file__).with_name("compute_submitter.toml"))))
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
        print(f"compute_submitter: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
