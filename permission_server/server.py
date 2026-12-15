#!/usr/bin/env python3
"""Loopback platform account and permission service."""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    __package__ = Path(__file__).resolve().parent.name

from .common import InvalidRequest, PermissionStoreError, Json_Decode
from .permission_store import COMPUTE, USER, PYPI, Permission_Store


HOST = "127.0.0.1"
DEFAULT_PORT = 8765
ENDPOINTS = {COMPUTE, USER, PYPI}
MAX_REQUEST_BYTES = 16 * 1024
REQUEST_TIMEOUT = 5


class PermissionHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, store: Permission_Store):
        self.store = store
        super().__init__(address, PermissionRequestHandler)


class PermissionRequestHandler(BaseHTTPRequestHandler):
    server: PermissionHTTPServer

    def setup(self) -> None:
        super().setup()
        self.connection.settimeout(REQUEST_TIMEOUT)

    def log_message(self, _format: str, *args) -> None:
        # The default request log can contain caller-supplied URL text.
        # Never log request bodies, headers, or credential-bearing input.
        pass

    def _send_json(self, status: int, body: dict, *, allow_post: bool = False) -> None:
        payload = json.dumps(body, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            if allow_post:
                self.send_header("Allow", "POST")
            self.end_headers()
            if getattr(self, "command", None) != "HEAD":
                self.wfile.write(payload)
        except OSError:
            # Disconnected clients do not need an additional response.
            pass

    def send_error(self, code: int, message=None, explain=None) -> None:
        # BaseHTTPRequestHandler may otherwise echo untrusted request text.
        self._send_json(code, {"error": "invalid_request"})

    def _read_request(self) -> dict:
        lengths = self.headers.get_all("Content-Length") or []
        if (
            self.headers.get_content_type() != "application/json"
            or self.headers.get("Transfer-Encoding") is not None
            or len(lengths) != 1
        ):
            raise InvalidRequest("invalid request")
        length_text = lengths[0]
        if not length_text.isascii() or not length_text.isdecimal():
            raise InvalidRequest("invalid request")
        try:
            length = int(length_text)
            if not 0 < length <= MAX_REQUEST_BYTES:
                raise InvalidRequest("invalid request")
            data = self.rfile.read(length)
            if len(data) != length:
                raise InvalidRequest("invalid request")
            return Json_Decode(data.decode("utf-8"))
        except (OSError, ValueError, UnicodeError, RecursionError) as exc:
            raise InvalidRequest("invalid request") from exc

    def do_POST(self) -> None:
        if self.path not in ENDPOINTS:
            self._send_json(404, {"error": "not_found"})
            return
        try:
            request = self._read_request()
            response = self.server.store.Store_Query(self.path, request)
        except InvalidRequest:
            self._send_json(400, {"error": "invalid_request"})
        except PermissionStoreError:
            self._send_json(503, {"error": "permission_service_unavailable"})
        else:
            # Both granted and denied, well-formed decisions use the agreed
            # application-level JSON contract.
            self._send_json(200, response)

    def _method_not_allowed(self) -> None:
        self._send_json(405, {"error": "method_not_allowed"}, allow_post=True)

    do_GET = _method_not_allowed
    do_HEAD = _method_not_allowed
    do_PUT = _method_not_allowed
    do_PATCH = _method_not_allowed
    do_DELETE = _method_not_allowed
    do_OPTIONS = _method_not_allowed
    do_TRACE = _method_not_allowed


def create_server(permissions_path: str | Path, port: int = DEFAULT_PORT) -> PermissionHTTPServer:
    """Validate the initial table before opening the loopback listening socket."""
    store = Permission_Store(permissions_path)
    with store.Store_Open():
        pass
    return PermissionHTTPServer((HOST, port), store)


def _server_permission_path() -> Path:
    return Path(__file__).resolve().parent / "config" / "permissions.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--permissions", type=Path, help="path to permissions.json alongside users.json")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--init-admin", metavar="USERNAME", help="create the first administrator and print the password once")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="loopback listening port")
    mode.add_argument("--check", action="store_true", help="validate the permission table and exit without listening")
    args = parser.parse_args(argv)
    if not 0 <= args.port <= 65535:
        parser.error("--port must be between 0 and 65535")
    permissions_path = args.permissions if args.permissions is not None else _server_permission_path()
    try:
        if args.init_admin is not None:
            print(json.dumps(Permission_Store(permissions_path).Store_Initialize(args.init_admin)))
            return 0
        if args.check:
            with Permission_Store(permissions_path).Store_Open() as (users, _):
                count = len(users)
            print(f"Permission table valid ({count} users)")
            return 0
        server = create_server(permissions_path, args.port)
    except InvalidRequest:
        print("permission_server: invalid username or nonempty user table", file=sys.stderr)
        return 1
    except PermissionStoreError:
        print(f"permission_server: permission table unavailable or invalid: {permissions_path}", file=sys.stderr)
        return 1
    except OSError:
        print("permission_server: could not open listening socket", file=sys.stderr)
        return 1
    with server:
        print(f"Listening on http://{HOST}:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
