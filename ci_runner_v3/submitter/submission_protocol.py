"""Shared Unix socket and JSON-lines protocol for the V3 submitters."""
import asyncio
import json
from pathlib import Path
import socket

JSON_LINE_LIMIT = 64 * 1024 * 1024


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
