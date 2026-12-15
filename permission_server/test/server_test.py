"""Exercise the permission service's public HTTP contract on loopback."""

from contextlib import redirect_stderr, redirect_stdout
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import hashlib
import http.client
import io
import json
from pathlib import Path
import secrets
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

# Keep tests runnable both directly and via unittest discovery from either
# the service directory or its parent.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from permission_server.server import create_server, main
from permission_server.permission_store import Permission_Store, USER, PYPI
from permission_server.common import InvalidRequest, PermissionStoreError


ENDPOINT = "/compute/permission"
COMPUTE = "query_compute_permission"
STATUS = "query_status_permission"
USAGE = "report_compute_usage"


def digest(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


POLICY = {
    "identity": {"linux_user": "fixture", "uid": 12001, "gid": 12001},
    "allowed_pools": ["local", "lab"], "allowed_nodes": ["example-node"],
    "allowed_gpu_models": ["gpu"], "gpu_limit": 2, "gpu_model_limits": {"gpu": 2},
    "task_limit": 4, "max_task_minutes": 60, "pool_policies": {"lab": {"balance": 10, "max_task_minutes": 30}}
}


class Permission_ServerTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "permissions.json"
        self.store = Permission_Store(self.path)
        admin = self.store.Store_Initialize("admin-example")
        self.admin_password = admin["password"]
        self.admin = {"login": admin["username"], "password": self.admin_password}
        registered = self.store.Store_Query(USER, {**self.admin, "type": "register_user",
                                                   "username": "alice", "permissions": {"compute": POLICY}})
        self.uid = registered["user_id"]
        self.user_password = registered["password"]
        self.user = {"login": "alice", "password": self.user_password}
        self.table = json.loads(self.path.read_text())

    def write_table(self):
        self.path.write_text(json.dumps(self.table))

    def manage(self, operation, **fields):
        request = {**self.admin, "type": operation, **fields}
        if operation not in ("register_user", "get_all_permissions"):
            request.setdefault("user_id", self.uid)
        return self.post(request, USER)[1]

    def query(self, operation, password):
        return self.post({"type": operation, "login": "admin-example" if password == self.admin_password else "alice",
                          "password": password})

    def start_server(self):
        server = create_server(self.path, port=0)
        self.addCleanup(server.server_close)
        worker = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        worker.start()
        self.addCleanup(self.join_server, worker)
        self.addCleanup(server.shutdown)
        self.port = server.server_address[1]
        self.assertEqual(server.server_address[0], "127.0.0.1")

    def join_server(self, worker):
        worker.join(timeout=5)
        self.assertFalse(worker.is_alive(), "permission test server did not stop")

    def post(self, body, path=ENDPOINT, content_type="application/json"):
        if not isinstance(body, bytes):
            body = json.dumps(body).encode("utf-8")
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request(
                "POST", path, body, {"Content-Type": content_type}
            )
            response = connection.getresponse()
            data = response.read()
            self.assertEqual(
                (response.getheader("Content-Type") or "").split(";", 1)[0],
                "application/json",
            )
            return response.status, json.loads(data)
        finally:
            connection.close()

    def test_account_initialization_and_cli(self):
        with self.assertRaises(InvalidRequest):
            self.store.Store_Initialize("another-admin")
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(["--permissions", str(self.path), "--check"]), 0)
        self.assertNotIn(self.admin_password, output.getvalue())
        self.assertRegex(self.user_password, r"^[a-f0-9]{64}$")
        for path in (self.store.users_path, self.path):
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertNotIn(self.user_password, path.read_text())
        self.assertNotIn("password", self.path.read_text())

    def test_identity_projection_and_admin(self):
        self.start_server()
        normal = self.query(COMPUTE, self.user_password)[1]
        self.assertEqual(normal["user"], self.uid)
        self.assertNotIn("identity", normal)
        self.assertNotIn("pool_policies", normal)
        result = self.post({**self.user, "type": "query_execution_permission", "pool": "lab"})[1]
        self.assertEqual((result["balance"], result["max_task_minutes"], result["identity"]),
                         (10, 30, POLICY["identity"]))
        self.assertEqual(self.query(STATUS, self.user_password)[1]["error"], "permission_denied")
        self.assertTrue(self.query(STATUS, self.admin_password)[1]["accepted"])
        self.assertFalse(self.query(COMPUTE, self.admin_password)[1]["compute_enabled"])
        self.assertEqual(self.query("query_execution_permission", self.admin_password)[1]["error"], "permission_denied")
        self.assertTrue(self.post(self.admin, PYPI)[1]["publish"])
        self.assertFalse(self.post(self.user, PYPI)[1]["read"])
        result = self.post({**self.admin, "type": "query_user_permission", "user_id": self.uid})[1]
        self.assertNotIn("password", str(result))
        self.assertEqual(result["permission"]["user"], self.uid)

    def test_permissions_are_independent_and_revocable(self):
        self.start_server()
        for module in ("pypi", "token", "filesys"):
            self.assertTrue(self.manage("set_user_permission", module=module, permission={})["accepted"])
            self.assertTrue(self.manage("check_permission", module=module)["allowed"])
        result = self.manage("query_user_permission")
        self.assertEqual(len(result["permissions"]), 4)
        self.assertNotIn("sha256", json.dumps(self.manage("get_all_permissions")))
        self.assertTrue(self.post(self.user, PYPI)[1]["read"])
        self.assertFalse(self.post(self.user, PYPI)[1]["publish"])
        self.manage("delete_user_permission", module="compute")
        self.assertEqual(self.query(COMPUTE, self.user_password)[1]["error"], "permission_denied")
        self.assertTrue(self.post(self.user, PYPI)[1]["read"])
        self.manage("clear_user_permissions")
        self.assertFalse(self.post(self.user, PYPI)[1]["read"])
        self.assertEqual(self.manage("query_user_permission")["permissions"], {})

    def test_expiration_and_partial_update(self):
        self.start_server()
        now = datetime.now(timezone.utc)
        account = self.manage("query_user_permission")
        grant = account["permissions"]["compute"]
        for value in (account["password_expires_at"], grant["expires_at"]):
            self.assertLess(abs((datetime.fromisoformat(value) - now - timedelta(days=365)).total_seconds()), 5)
        updated = self.manage("set_user_permission", module="compute", permission={"gpu_limit": 7})["permission"]
        self.assertEqual(updated, {**grant, "gpu_limit": 7})
        with patch("permission_server.permission_store.Time_Now", return_value=now):
            for module in ("pypi", "token", "filesys"):
                result = self.manage("set_user_permission", module=module, permission={})
                self.assertEqual(result["permission"]["expires_at"], (now + timedelta(days=365)).isoformat())
            self.manage("set_user_permission", module="compute", permission={"expires_at": now.isoformat()})
            self.assertEqual(self.query(COMPUTE, self.user_password)[1]["error"], "permission_denied")
            self.assertTrue(self.post(self.user, PYPI)[1]["read"])
            self.manage("set_password_expiration", password_expires_at=now.isoformat())
            self.assertFalse(self.post(self.user, PYPI)[1]["authenticated"])
            self.assertFalse(self.query(COMPUTE, self.user_password)[1]["authenticated"])
            new = self.manage("reset_password")
            self.assertEqual(new["password_expires_at"], (now + timedelta(days=365)).isoformat())
            self.assertFalse(self.post(self.user, PYPI)[1]["authenticated"])
            self.assertTrue(self.post({**self.user, "password": new["password"]}, PYPI)[1]["read"])
            self.assertFalse(self.manage("check_permission", module="compute")["allowed"])

    def test_admin_role_and_account_expiry_apply_to_both_services(self):
        self.start_server()
        created = self.manage("register_user", username="operator", role="admin")
        target = created["user_id"]
        credentials = {"login": "operator", "password": created["password"]}
        self.manage("clear_user_permissions", user_id=target)
        self.assertTrue(self.manage("check_permission", user_id=target, module="pypi")["allowed"])
        self.assertTrue(self.post(credentials, PYPI)[1]["manage"])
        self.assertFalse(self.manage("check_permission", user_id=target, module="compute")["allowed"])
        self.assertTrue(self.post({**credentials, "type": STATUS})[1]["accepted"])
        self.manage("set_password_expiration", user_id=target, password_expires_at="2000-01-01T00:00:00Z")
        self.assertFalse(self.post(credentials, PYPI)[1]["authenticated"])
        self.assertFalse(self.post({**credentials, "type": STATUS})[1]["accepted"])
        self.assertFalse(self.post({**credentials, "type": "get_all_permissions"}, USER)[1]["accepted"])

    def test_expired_grant_denies_reads_and_other_grants_remain_live(self):
        self.start_server()
        past = "2000-01-01T00:00:00+08:00"
        for module in ("pypi", "token", "filesys"):
            self.manage("set_user_permission", module=module, permission={"expires_at": past})
            self.assertFalse(self.manage("check_permission", module=module)["allowed"])
        self.assertFalse(self.post(self.user, PYPI)[1]["read"])
        self.assertTrue(self.query(COMPUTE, self.user_password)[1]["compute_enabled"])
        self.manage("set_password_expiration", password_expires_at=past)
        effective = self.post({**self.admin, "type": "query_user_permission", "user_id": self.uid})[1]
        self.assertFalse(effective["permission"]["compute_enabled"])
        self.assertIn("compute", self.manage("query_user_permission")["permissions"])

    def test_recreation_has_fresh_identity(self):
        self.start_server()
        self.manage("delete_user")
        self.assertFalse(self.post(self.user, PYPI)[1]["authenticated"])
        new = self.manage("register_user", username="alice")
        self.assertNotEqual(new["user_id"], self.uid)
        self.assertEqual(self.manage("query_user_permission", user_id=new["user_id"])["permissions"], {})
        self.assertEqual(self.manage("query_user_permission")["error"], "user_not_found")
        self.assertFalse(self.post(self.user, PYPI)[1]["authenticated"])

    def test_no_old_credentials_or_custom_passwords(self):
        self.start_server()
        self.assertEqual(self.post({"type": COMPUTE, "token": self.user_password})[0], 400)
        self.assertEqual(self.post({**self.user, "login": "admin-example"}, PYPI)[1]["error"], "invalid_credentials")
        self.assertEqual(self.post({**self.user, "type": "get_all_permissions"}, USER)[1]["error"], "permission_denied")
        self.assertEqual(self.manage("register_user", username="bad", user_password="custom")["error"], "invalid_request")
        self.assertEqual(self.manage("register_user", username="alice")["error"], "username_conflict")

    def test_invalid_grants_and_atomic_registration(self):
        self.start_server()
        for invalid in ({"identity": POLICY["identity"]}, {"identity": {**POLICY["identity"], "uid": 0}},
                        {"compute_enabled": True}, {"max_task_minutes": -1}, {"allowed_nodes": "node"},
                        {"gpu_model_limits": {"a": 1, "A": 2}}, {"expires_at": "2027-01-01"},
                        {"pool_policies": {"lab": {"balance": True}}}):
            response = self.manage("register_user", username="bob", permissions={"pypi": {}, "compute": {**POLICY, **invalid}})
            self.assertEqual(response["error"], "invalid_request")
        self.assertEqual(len(self.manage("get_all_permissions")["users"]), 2)
        self.assertEqual(self.table, json.loads(self.path.read_text()))

    def test_serialized_requests(self):
        self.start_server()
        def _test_register(name):
            return self.manage("register_user", username=name)
        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(_test_register, ["u1", "u2", "u3", "u1"]))
        self.assertEqual(sum(r["accepted"] for r in results), 3)
        self.assertEqual(len(self.manage("get_all_permissions")["users"]), 5)

    def test_replay_after_interrupted_commit(self):
        save = self.store._store_write
        def _test_interrupt(path, data):
            if path == self.path:
                raise OSError()
            save(path, data)
        with patch.object(self.store, "_store_write", side_effect=_test_interrupt):
            with self.assertRaises(PermissionStoreError):
                self.store.Store_Query(USER, {**self.admin, "type": "delete_user", "user_id": self.uid})
        self.assertTrue(self.store.journal.exists())
        with Permission_Store(self.path).Store_Open() as (users, grants):
            self.assertNotIn(self.uid, users)
            self.assertNotIn(self.uid, grants["compute"])
        self.assertFalse(self.store.journal.exists())

    def test_invalid_tables_fail_closed(self):
        self.start_server()
        for path in (self.path, self.store.users_path):
            original = path.read_bytes()
            for invalid in (b"{", b'{"users":{"alice":{"token_sha256":"old"}}}', b'{"users":{},"users":{}}'):
                path.write_bytes(invalid)
                self.assertEqual(self.post(self.user, PYPI)[0], 503)
                self.assertEqual(self.query(COMPUTE, self.user_password)[0], 503)
                with self.assertRaises(PermissionStoreError):
                    create_server(self.path, 0)
            path.write_bytes(original)

    def _usage_request(self):
        reporter = secrets.token_urlsafe(24)
        self.table["reporter_token_sha256"] = digest(reporter)
        self.write_table()
        return {"type": USAGE, "token": reporter,
                "user": "example-user", "source": "compute", "pool": "institution",
                "workflow_id": "wf-1", "task_id": "task-0", "job_id": 99,
                "resources": {"cpus": 4, "memory_mib": 8192, "gpus": {"H100": 1}},
                "elapsed_seconds": 123}

    def test_usage_report_is_durable_idempotent_and_separately_authorized(self):
        request = self._usage_request()
        self.start_server()
        path = self.path.with_suffix(".usage.jsonl")
        for token in (self.user_password, self.admin_password):
            self.assertEqual(self.post({**request, "token": token}),
                             (200, {"accepted": False, "error": "invalid_token"}))
        self.assertFalse(path.exists())
        self.assertEqual(self.query(COMPUTE, request["token"]),
                         (200, {"authenticated": False, "error": "invalid_credentials"}))
        with ThreadPoolExecutor(max_workers=4) as pool:
            self.assertEqual(list(pool.map(self.post, [request] * 4)), [(200, {"accepted": True})] * 4)
        # A fresh process/store must derive idempotency from disk rather than memory.
        self.assertEqual(Permission_Store(self.path).Store_Query(ENDPOINT, request), {"accepted": True})
        self.assertEqual(self.post({**request, "elapsed_seconds": 124}),
                         (200, {"accepted": False, "error": "usage_conflict"}))
        self.assertEqual([json.loads(line) for line in path.read_text().splitlines()],
                         [{k: v for k, v in request.items() if k not in {"type", "token"}}])
        self.assertNotIn(request["token"], path.read_text())
        self.assertEqual(json.loads(self.path.read_text()), self.table, "usage reporting must not change permission balances")

    def test_usage_validation_and_ci_record(self):
        request = self._usage_request()
        self.start_server()
        for changes in ({"pool": "local"}, {"job_id": 0}, {"elapsed_seconds": -1},
                        {"elapsed_seconds": 1.5}, {"resources": {"cpus": True, "memory_mib": 0, "gpus": {}}},
                        {"source": "ci", "user": "ci"}, {"source": "unknown"}, {"unexpected": 1}):
            self.assertEqual(self.post({**request, **changes}), (400, {"error": "invalid_request"}))
        ci = {**request, "source": "ci", "user": "ci", "resources": {"cpus": 2, "memory_mib": 4096, "gpus": {}}}
        self.assertEqual(self.post(ci), (200, {"accepted": True}))
        self.assertEqual(self.post({**ci, "pool": "other-pool"}), (200, {"accepted": True}))
        path = self.path.with_suffix(".usage.jsonl")
        self.assertEqual(len(path.read_text().splitlines()), 2)
        path.write_text('{"broken":true}\n')
        self.assertEqual(self.post(ci), (503, {"error": "permission_service_unavailable"}))

    def test_invalid_request_json_and_unknown_endpoint(self):
        self.start_server()
        invalid = (400, {"error": "invalid_request"})
        for label, body in (
            ("malformed-json", b"{"),
            ("not-an-object", []),
            ("unknown-operation", {"type": "unknown", "token": self.user_password}),
            ("missing-field", {"type": COMPUTE}),
            ("invalid-token-type", {"type": COMPUTE, "token": 7}),
            ("unexpected-field", {"type": COMPUTE, "token": self.user_password, "user": "example-admin"}),
            ("duplicate-field", b'{"type":"query_compute_permission","type":"query_status_permission","token":""}'),
        ):
            with self.subTest(case=label):
                self.assertEqual(self.post(body), invalid)
        status, _ = self.post(
            {"type": COMPUTE, "token": self.user_password}, path="/other"
        )
        self.assertEqual(status, 404)
        self.assertEqual(
            self.post({"type": COMPUTE, "token": self.user_password}, content_type="text/plain"),
            invalid,
        )

    def test_http_method_and_request_size_limits(self):
        self.start_server()
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request("GET", ENDPOINT)
            response = connection.getresponse()
            self.assertEqual(response.status, 405)
            self.assertEqual(response.getheader("Allow"), "POST")
            self.assertEqual(json.loads(response.read()), {"error": "method_not_allowed"})
        finally:
            connection.close()
        self.assertEqual(
            self.post({"type": COMPUTE, "token": "x" * (16 * 1024)}),
            (400, {"error": "invalid_request"}),
        )

    def test_responses_and_request_logs_do_not_echo_credentials(self):
        output = io.StringIO()
        errors = io.StringIO()
        with redirect_stdout(output), redirect_stderr(errors):
            self.start_server()
            responses = [
                self.query(COMPUTE, self.user_password),
                self.query(COMPUTE, self.admin_password),
                self.query(STATUS, self.admin_password),
            ]
            unknown_token = secrets.token_urlsafe(24)
            responses.append(self.query(COMPUTE, unknown_token))
            # A broken table must not log its contents or return them.
            self.path.write_text(
                json.dumps(self.table) + "{", encoding="utf-8"
            )
            responses.append(self.query(COMPUTE, self.user_password))
        combined = json.dumps(responses) + output.getvalue() + errors.getvalue()
        for token in (self.user_password, self.admin_password, unknown_token):
            self.assertFalse(token in combined, "credential appeared in response or log")
            self.assertFalse(
                digest(token) in combined, "credential digest appeared in response or log"
            )


if __name__ == "__main__":
    unittest.main()
