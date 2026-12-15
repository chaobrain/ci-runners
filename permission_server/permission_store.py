"""Route requests using fresh, consistent account and grant tables."""
from .common import InvalidRequest, Time_Now, Value_Identifier
from .compute.permission import Compute_Effective
from .compute.usage import Usage_Report
from .pypi.permission import PyPI_Permission
from .user.authentication import User_Active, User_Authenticate
from .user.management import OPERATIONS, Permission_Check, Permission_Manage, User_Register
from .user.store import User_Store

COMPUTE = "/compute/permission"
PYPI = "/pypi/permission"
USER = "/user/permission"
COMPUTE_QUERIES = {"query_execution_permission", "query_compute_permission",
                   "query_status_permission", "query_user_permission"}


class Permission_Store(User_Store):
    def Store_Initialize(self, username):
        with self.Store_Open(initialize=True) as (users, grants):
            if users:
                raise InvalidRequest("initialization requires empty tables")
            return User_Register(users, grants, {"username": username, "role": "admin"}, Time_Now())

    def Store_Query(self, path, request):
        if not isinstance(request, dict):
            raise InvalidRequest("expected object")
        operation = request.get("type")
        if path == COMPUTE and operation == "report_compute_usage":
            with self.Store_Open() as (_, grants):
                reporter = grants.get("reporter_token_sha256")
            return Usage_Report(self.usage_path, reporter, request)
        if path == PYPI:
            if set(request) != {"login", "password"}:
                raise InvalidRequest("invalid credentials")
        elif not isinstance(operation, str):
            raise InvalidRequest("missing operation")
        elif path == USER:
            if operation not in OPERATIONS:
                raise InvalidRequest("unknown account operation")
        elif path == COMPUTE:
            fields = {"type", "login", "password"}
            if operation == "query_user_permission":
                fields.add("user_id")
                if not Value_Identifier(request.get("user_id")):
                    raise InvalidRequest("invalid user id")
            if "pool" in request and operation != "query_status_permission":
                fields.add("pool")
                if not Value_Identifier(request["pool"]):
                    raise InvalidRequest("invalid pool")
            if operation not in COMPUTE_QUERIES or set(request) != fields:
                raise InvalidRequest("invalid compute request")
        else:
            raise InvalidRequest("unknown endpoint")

        with self.Store_Open(write=path == USER) as (users, grants):
            now = Time_Now()
            user_id = User_Authenticate(users, request, now)
            management = path == USER or operation in ("query_status_permission", "query_user_permission")
            if user_id is None:
                return {"accepted" if management else "authenticated": False, "error": "invalid_credentials"}
            admin = users[user_id]["role"] == "admin"
            if management and not admin:
                return {"accepted": False, "error": "permission_denied"}
            if path == USER:
                return Permission_Manage(users, grants, request, now)
            if path == PYPI:
                return PyPI_Permission(user_id, admin, Permission_Check(grants, user_id, "pypi", now))
            if operation == "query_status_permission":
                return {"accepted": True}
            target = request.get("user_id", user_id)
            if target not in users:
                return {"accepted": False, "error": "user_not_found"}
            grant = Permission_Check(grants, target, "compute", now) if User_Active(users[target], now) else None
            effective = Compute_Effective(target, users[target]["role"], grant, request.get("pool", "local"))
            if operation == "query_user_permission":
                return {"accepted": True, "requester": user_id, "permission": effective}
            if grant is None and (not admin or operation == "query_execution_permission"):
                return {"authenticated": True, "error": "permission_denied"}
            if operation == "query_execution_permission":
                effective["identity"] = grant["identity"]
            return {"authenticated": True, **effective}
