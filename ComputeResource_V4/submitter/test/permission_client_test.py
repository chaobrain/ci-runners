"""Permission JSON is strict and authority is checked for each request."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
import unittest

from permission_client import Controller_ReadSettings, PermissionClient


def response(**changes):
    return {"authenticated": True, "user": "fixture-user", "role": "user",
            "compute_enabled": True, "allowed_pools": ["local"], "allowed_nodes": ["node-a"],
            "allowed_gpu_models": ["model-a"], "gpu_limit": 2, "gpu_model_limits": {"model-a": 2},
            "task_limit": 4, "max_task_minutes": 60, **changes}


class PermissionClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.requests = []
        self.reply = response()
        self.status = 200
        self.delay = 0
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                fixture.requests.append((self.path, self.headers.get("Content-Type"),
                                         json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
                if fixture.delay:
                    time.sleep(fixture.delay)
                self.send_response(fixture.status)
                if fixture.status == 302:
                    self.send_header("Location", "/different-endpoint")
                body = fixture.reply if isinstance(fixture.reply, bytes) else json.dumps(fixture.reply).encode()
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": .01})
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/compute/permission"
        self.client = PermissionClient(self.url, 1)

    async def asyncTearDown(self):
        await asyncio.to_thread(self.server.shutdown)
        self.server.server_close()
        self.thread.join()

    async def test_exact_json_and_fresh_authentication(self):
        permission = await self.client.query_compute("fixture", "test-token")
        self.assertEqual(self.requests, [("/compute/permission", "application/json",
                                         {"type": "query_compute_permission", "login": "fixture", "password": "test-token"})])
        self.assertEqual(permission.user, "fixture-user")
        self.assertEqual(permission.task_limit, 4)
        self.reply = response(compute_enabled=False, allowed_pools=[], allowed_nodes=[], allowed_gpu_models=[],
                              gpu_limit=0, gpu_model_limits={}, task_limit=0, max_task_minutes=0)
        permission = await self.client.query_compute("fixture", "test-token")
        self.assertFalse(permission.compute_enabled)
        self.assertEqual(permission.allowed_nodes, ())
        self.assertEqual(len(self.requests), 2)
        self.reply = {"authenticated": False, "error": "invalid_credentials"}
        with self.assertRaisesRegex(ValueError, "invalid_credentials"):
            await self.client.query_compute("fixture", "test-token")

    async def test_execution_identity_requires_only_login_uid_and_primary_gid(self):
        identity = {"linux_user": "fixture-user", "uid": 12001, "gid": 13001}
        self.reply = response(identity=identity)
        permission = await self.client.query_compute("fixture", "test-token", execution=True)
        self.assertEqual(permission.identity, identity)
        for invalid in (None, {"linux_user": "fixture-user", "uid": 12001},
                        {**identity, "groups": []}, {**identity, "linux_user": "../invalid"},
                        {**identity, "uid": True}, {**identity, "gid": 0}):
            with self.subTest(identity=invalid):
                self.reply = response(identity=invalid)
                with self.assertRaisesRegex(ValueError, "invalid execution identity"):
                    await self.client.query_compute("fixture", "test-token", execution=True)

    async def test_invalid_returns_fail_closed(self):
        malformed = [
            {"authenticated": True, "user": "fixture-user"},
            response(role="operator"),
            response(task_limit=True),
            response(max_task_minutes=True),
            response(max_task_minutes=-1),
            {key: value for key, value in response().items() if key != "max_task_minutes"},
            response(gpu_limit=-1),
            response(user="../invalid"),
            response(compute_enabled=1),
            response(compute_enabled=False, max_task_minutes=0),
            response(gpu_model_limits={"model-a": 1, "MODEL-A": 2}),
            response(allowed_nodes="node-a"),
            response(allowed_gpu_models=[None]),
            response(gpu_model_limits={"model-a": False}),
            {**response(), "token": "unexpected-secret"},
            b'{"authenticated":true,"authenticated":true}',
            b'{"authenticated":NaN}',
            b'not-json',
        ]
        for reply in malformed:
            with self.subTest(reply_type=type(reply)):
                self.reply = reply
                with self.assertRaises(ValueError) as error:
                    await self.client.query_compute("fixture", "test-token")
                self.assertNotIn("test-token", str(error.exception))
                self.assertNotIn("unexpected-secret", str(error.exception))

    async def test_status_uses_distinct_permission_operation(self):
        self.reply = {"accepted": True}
        await self.client.query_status("fixture", "admin-test-token")
        self.assertEqual(self.requests[0][2], {"type": "query_status_permission", "login": "fixture", "password": "admin-test-token"})
        self.reply = {"accepted": False, "error": "permission_denied"}
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.client.query_status("fixture", "user-test-token")
        self.reply = {"accepted": 1}
        with self.assertRaisesRegex(ValueError, "invalid permission response"):
            await self.client.query_status("fixture", "user-test-token")

    async def test_reverse_user_lookup(self):
        self.reply = {"accepted": True, "requester": "admin-user",
                      "permission": {k: v for k, v in response().items() if k != "authenticated"}}
        requester, permission = await self.client.query_user_permission("fixture", "admin-token", "fixture-user")
        self.assertEqual((requester, permission.user, permission.max_task_minutes), ("admin-user", "fixture-user", 60))
        self.assertEqual(self.requests[0][2], {"type": "query_user_permission", "login": "fixture", "password": "admin-token", "user_id": "fixture-user"})
        with self.assertRaisesRegex(ValueError, "invalid permission response"):
            await self.client.query_user_permission("fixture", "admin-token", "different-user")
        self.reply = {"accepted": False, "error": "permission_denied"}
        with self.assertRaisesRegex(ValueError, "permission_denied"):
            await self.client.query_user_permission("fixture", "user-token", "fixture-user")

    async def test_pool_permission_balance_signed_and_required(self):
        for value in (-25.5, 0, 100):
            self.reply = response(allowed_pools=["local", "institution"], balance=value, max_task_minutes=120)
            permission = await self.client.query_compute("fixture", "test-token", "institution")
            self.assertEqual(permission.balance, value)
            self.assertEqual(permission.max_task_minutes, 120)
        self.assertEqual(self.requests[0][2], {
            "type": "query_compute_permission", "login": "fixture", "password": "test-token", "pool": "institution",
        })
        for reply in (response(), response(balance=True), response(balance=None),
                      response(balance="25"), response(balance=float("inf"))):
            self.reply = reply
            with self.assertRaises(ValueError):
                await self.client.query_compute("fixture", "test-token", "institution")
        self.reply = response()
        self.assertIsNone((await self.client.query_compute("fixture", "test-token")).balance)

    async def test_reverse_pool_lookup(self):
        self.reply = {"accepted": True, "requester": "admin-user",
                      "permission": {k: v for k, v in response(balance=-1, max_task_minutes=120).items()
                                     if k != "authenticated"}}
        _, permission = await self.client.query_user_permission("fixture", "admin-token", "fixture-user", "institution")
        self.assertEqual(permission.balance, -1)
        self.assertEqual(self.requests[0][2]["pool"], "institution")

    async def test_usage_report_contract(self):
        record = {
            "user": "fixture-user", "source": "compute", "pool": "institution",
            "workflow_id": "workflow-001", "task_id": "task-0", "job_id": 99,
            "resources": {"cpus": 4, "memory_mib": 8192, "gpus": {"H100": 1}},
            "elapsed_seconds": 123,
        }
        self.reply = {"accepted": True}
        await self.client.report_usage("reporter-token", record)
        self.assertEqual(self.requests[0][2], {"type": "report_compute_usage", "token": "reporter-token", **record})
        for reply in ({"accepted": False, "error": "permission_denied"}, {"accepted": 1}, {"accepted": True, "extra": 1}):
            self.reply = reply
            with self.assertRaises(ValueError):
                await self.client.report_usage("reporter-token", record)
        with self.assertRaisesRegex(ValueError, "invalid usage report"):
            await self.client.report_usage("reporter-token", {**record, "token": "user-token"})
        self.assertEqual(len(self.requests), 4)

    async def test_http_errors_redirect_and_timeout_fail_closed(self):
        self.status = 503
        with self.assertRaisesRegex(ValueError, "permission service unavailable"):
            await self.client.query_compute("fixture", "test-token")
        self.status = 302
        with self.assertRaisesRegex(ValueError, "permission service unavailable"):
            await self.client.query_compute("fixture", "test-token")
        self.assertEqual(len(self.requests), 2)
        self.status = 200
        self.delay = .1
        with self.assertRaisesRegex(ValueError, "permission service unavailable"):
            await PermissionClient(self.url, .01).query_compute("fixture", "test-token")

    async def test_bad_token_not_sent(self):
        for token in (None, "", "\ud800"):
            with self.assertRaisesRegex(ValueError, "invalid_credentials"):
                await self.client.query_compute("fixture", token)
        self.assertEqual(self.requests, [])

    def test_invalid_config(self):
        for url in ("http://remote.example.invalid/path", "http://192.0.2.10/path", "file:///etc/config", "http://username:password@localhost/path", "http://127.0.0.1:8765/path#x"):
            with self.assertRaises(ValueError):
                PermissionClient(url)
        for timeout in (0, -1, True, float("inf")):
            with self.assertRaises(ValueError):
                PermissionClient(timeout=timeout)
        valid = Controller_ReadSettings(b'[compute]\npermission_report_token_file="/path/to/token"')
        self.assertEqual(valid["compute"], {"permission_report_token_file": "/path/to/token"})
        for contents in (b'permission_report_token_file=123', b'permission_report_token_file=""',
                         b'permission_report_token="secret"', b'default_waiting_limit=3',
                         b'[compute.users.example]\nwaiting_limit=1'):
            with self.assertRaises(ValueError):
                Controller_ReadSettings(b"[compute]\n" + contents)


if __name__ == "__main__":
    unittest.main()
