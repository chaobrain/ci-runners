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

from submission_protocol import JSON_LINE_LIMIT, encode_message, socket_path

CHUNK_SIZE = 256 * 1024


def relative_path(value: str) -> Path:
    if not isinstance(value, str) or not value or "\0" in value:
        raise ValueError("expected a relative path")
    path = Path(value)
    if path.is_absolute() or ".." in path.parts:
        raise ValueError("expected a path inside the selected directory")
    return path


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


def read_token():
    token_file = os.environ.get("COMPUTE_SUBMITTER_TOKEN_FILE")
    if not token_file:
        raise ValueError("set COMPUTE_SUBMITTER_TOKEN_FILE to the personal credential file")
    token = Path(token_file).read_text(encoding="utf-8").strip()
    if not token:
        raise ValueError("empty compute credential")
    return token


def client_settings(config):
    token = read_token()
    with config.open("rb") as settings:
        path = socket_path(tomllib.load(settings), config)
    return token, path


def control(config, action, workflow_id=None, task_id=None):
    token, path = client_settings(config)
    request = {"type": action, "token": token}
    if workflow_id is not None:
        request["workflow_id"] = workflow_id
    if task_id is not None:
        request["task_id"] = task_id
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
                    return 0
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
    if not isinstance(context, dict) or set(context) - {"source", "environment", "result_dir"}:
        raise ValueError("invalid local compute workflow_context")
    context = dict(context)
    token, path = client_settings(config)
    with tempfile.TemporaryFile() as stream:
        context["package"] = pack_source(context.pop("source"), stream)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.connect(str(path))
            connection.sendall(encode_message({"type": "submit_compute", "token": token,
                                              "workflow_context": context, "task_list": plan["task_list"]}))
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
    for name in ("query", "cancel", "attach"):
        command = commands.add_parser(name)
        command.add_argument("workflow_id")
        if name != "attach":
            command.add_argument("task_id")
    commands.add_parser("query-workflow", aliases=["query_workflow"]).add_argument("workflow_id", nargs="?")
    commands.add_parser("query-queue", aliases=["query_queue"]).add_argument("workflow_id")
    commands.add_parser("user-status", aliases=["query_user_status"])
    commands.add_parser("history", aliases=["query_history"]).add_argument("workflow_id", nargs="?")
    commands.add_parser("status")
    args = parser.parse_args()
    try:
        if args.command != "submit":
            action = {"query": "query_task", "cancel": "cancel_task", "attach": "attach",
                      "query-workflow": "query_workflow", "query-queue": "query_queue",
                      "user-status": "query_user_status", "history": "query_history"}.get(args.command, args.command)
            return control(args.config, action, getattr(args, "workflow_id", None), getattr(args, "task_id", None))
        return submit(args.config, json.load(sys.stdin))
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, tarfile.TarError) as exc:
        print(f"compute_submitter: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
