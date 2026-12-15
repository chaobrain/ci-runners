"""A loopback-only permission fixture for controller and deployment tests."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import pwd
from pathlib import Path
import socket
import ssl
import subprocess
import threading


def Free_TCPPort():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def Fixture_ComputeServer(scheduler, path):
    from compute.server import ComputeServer
    from permission_client import Controller_ReadSettings

    return ComputeServer(scheduler, path, Controller_ReadSettings(path.read_bytes())["compute"])


class TLSFixture:
    """Generate a loopback-only TLS identity for isolated protocol tests."""
    def __init__(self, root):
        self.home = Path(root)
        directory = self.home / "test-tls"
        directory.mkdir(mode=0o700)
        self.cert_file = directory / "certificate.pem"
        self.key_file = directory / "key.pem"
        self.ca_file = self.cert_file
        self.port = Free_TCPPort()
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-nodes", "-keyout", str(self.key_file), "-out", str(self.cert_file),
            "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
            "-days", "1",
        ], check=True, capture_output=True)
        self.key_file.chmod(0o600)

    def server_config(self, port=None):
        return (f'[compute]\nlisten_host = "127.0.0.1"\nlisten_port = {self.port if port is None else port}\n'
                f'tls_cert_file = {json.dumps(str(self.cert_file))}\n'
                f'tls_key_file = {json.dumps(str(self.key_file))}\n')

    def client_config(self, port=None):
        return (f'controller_host = "127.0.0.1"\ncontroller_port = {self.port if port is None else port}\n'
                f'tls_ca_file = {json.dumps(str(self.ca_file))}\n')

    def client_write(self, path, *, login="alice", password="token-fixture", port=None):
        path.touch(mode=0o600)
        path.write_text(self.client_config(port))
        credentials = self.home / ".netrc"
        credentials.touch(mode=0o600)
        credentials.write_text(f"machine 127.0.0.1 login {login} password {password}\n")

    def client_context(self):
        return ssl.create_default_context(cafile=str(self.ca_file))


def Fixture_Identity():
    return {"linux_user": pwd.getpwuid(os.getuid()).pw_name, "uid": os.getuid(), "gid": os.getgid()}


def compute_policy(user, nodes, *, role="user", task_limit=64, **overrides):
    effective = {"authenticated": True, "user": user, "role": role,
            "compute_enabled": True, "allowed_pools": ["local"],
            "allowed_gpu_models": ["fixture_gpu"], "allowed_nodes": list(nodes),
            "gpu_limit": 2, "gpu_model_limits": {"fixture_gpu": 2},
            "task_limit": task_limit, "max_task_minutes": 1440, **overrides}

    if not effective["compute_enabled"]:
        effective.update(allowed_pools=[], allowed_nodes=[], allowed_gpu_models=[], gpu_limit=0,
                         gpu_model_limits={}, task_limit=0, max_task_minutes=0)
    return effective


class PermissionFixture:
    def __init__(self, policies, reporter_token=None):
        self.policies = policies
        self.requests = []
        self.usage_records = []
        self.unavailable = False
        fixture = self

        def effective(policy, request):
            result = {k: v for k, v in policy.items() if k != "pool_policies"}
            pool = request.get("pool", "local")
            if pool != "local":
                if result["compute_enabled"] and pool in result["allowed_pools"]:
                    override = policy.get("pool_policies", {}).get(pool, {})
                    result.update(balance=override.get("balance", result.get("balance", 0)),
                                  max_task_minutes=override.get("max_task_minutes", result["max_task_minutes"]))
                else:
                    result.update(balance=0, max_task_minutes=0)
            return result

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fixture.requests.append(request)
                policy = fixture.policies.get(request.get("password"))
                if policy and request.get("login") != policy["user"]:
                    policy = None
                status = 200
                expected = {"type", "login", "password"}
                operation = request.get("type")
                if operation == "query_user_permission":
                    expected.add("user_id")
                if operation in ("query_compute_permission", "query_user_permission", "query_execution_permission") and "pool" in request:
                    expected.add("pool")
                if operation == "report_compute_usage":
                    expected = {"type", "token"}
                    expected.update({"user", "source", "pool", "workflow_id", "task_id", "job_id",
                                     "resources", "elapsed_seconds"})
                if self.path != "/compute/permission" or set(request) != expected:
                    status, result = 400, {"error": "invalid_request"}
                elif fixture.unavailable:
                    status, result = 503, {"error": "permission_service_unavailable"}
                elif operation in ("query_compute_permission", "query_execution_permission"):
                    result = effective(policy, request) if policy is not None else {"authenticated": False, "error": "invalid_credentials"}
                    if policy and operation == "query_execution_permission":
                        result["identity"] = Fixture_Identity()
                elif request["type"] == "query_status_permission":
                    result = ({"accepted": True} if policy and policy["role"] == "admin" else
                              {"accepted": False, "error": "permission_denied" if policy else "invalid_credentials"})
                elif request["type"] == "query_user_permission":
                    if not policy or policy["role"] != "admin":
                        result = {"accepted": False, "error": "permission_denied" if policy else "invalid_credentials"}
                    else:
                        target = next((row for row in fixture.policies.values() if row["user"] == request["user_id"]), None)
                        result = ({"accepted": True, "requester": policy["user"],
                                   "permission": {k: v for k, v in effective(target, request).items() if k != "authenticated"}} if target
                                  else {"accepted": False, "error": "user_not_found"})
                elif request["type"] == "report_compute_usage":
                    if reporter_token and request["token"] == reporter_token:
                        record = {k: v for k, v in request.items() if k not in {"type", "token"}}
                        if record not in fixture.usage_records:
                            fixture.usage_records.append(record)
                        result = {"accepted": True}
                    else:
                        result = {"accepted": False, "error": "permission_denied" if policy else "invalid_credentials"}
                else:
                    status, result = 400, {"error": "invalid_request"}
                body = json.dumps(result).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/compute/permission"
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
