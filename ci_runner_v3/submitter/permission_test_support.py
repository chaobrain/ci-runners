"""A loopback-only permission fixture for controller and deployment tests."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading


def compute_policy(user, nodes, *, role="user", task_limit=64, **overrides):
    return {"authenticated": True, "user": user, "role": role,
            "compute_enabled": True, "allowed_pools": ["local"],
            "allowed_gpu_models": ["fixture_gpu"], "allowed_nodes": list(nodes),
            "gpu_limit": 2, "gpu_model_limits": {"fixture_gpu": 2},
            "task_limit": task_limit, **overrides}


class PermissionFixture:
    def __init__(self, policies):
        self.policies = policies
        self.requests = []
        self.unavailable = False
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fixture.requests.append(request)
                policy = fixture.policies.get(request.get("token"))
                status = 200
                if self.path != "/compute/permission" or set(request) != {"type", "token"}:
                    status, result = 400, {"error": "invalid_request"}
                elif fixture.unavailable:
                    status, result = 503, {"error": "permission_service_unavailable"}
                elif request["type"] == "query_compute_permission":
                    result = policy if policy is not None else {"authenticated": False, "error": "invalid_token"}
                elif request["type"] == "query_status_permission":
                    result = ({"accepted": True} if policy and policy["role"] == "admin" else
                              {"accepted": False, "error": "permission_denied" if policy else "invalid_token"})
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
