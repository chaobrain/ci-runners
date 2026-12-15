"""Administrator operations on a single locked snapshot of the two tables."""
from datetime import datetime
import uuid

from ..common import InvalidRequest, Time_Default, Time_Valid, Value_Identifier
from ..compute.permission import Compute_Default, Compute_Valid
from ..filesys.permission import Filesys_Valid
from ..pypi.permission import PyPI_Valid
from ..token.permission import Token_Valid
from .authentication import User_Active, User_Password


MODULES = {"pypi": PyPI_Valid, "compute": Compute_Valid, "token": Token_Valid, "filesys": Filesys_Valid}
# Required fields, optional fields. Every remote operation also takes login and password.
OPERATIONS = {
    "register_user": ({"username"}, {"role", "password_expires_at", "permissions"}),
    "delete_user": ({"user_id"}, set()),
    "reset_password": ({"user_id"}, {"password_expires_at"}),
    "set_password_expiration": ({"user_id", "password_expires_at"}, set()),
    "set_user_permission": ({"user_id", "module", "permission"}, set()),
    "delete_user_permission": ({"user_id", "module"}, set()),
    "clear_user_permissions": ({"user_id"}, set()),
    "query_user_permission": ({"user_id"}, set()),
    "get_all_permissions": (set(), set()),
    "check_permission": ({"user_id", "module"}, set()),
}


def Permission_Check(permissions, user_id, module, now):
    grant = permissions[module].get(user_id)
    if grant and now < datetime.fromisoformat(grant["expires_at"]):
        return grant
    return None


def Permission_Set(permissions, user_id, module, patch, now):
    if module not in MODULES or not isinstance(patch, dict):
        raise InvalidRequest("invalid module grant")
    current = permissions[module].get(user_id)
    if current is None:
        current = Compute_Default() if module == "compute" else {}
        current["expires_at"] = Time_Default(now)
    grant = {**current, **patch}
    if not MODULES[module](grant):
        raise InvalidRequest("invalid grant")
    if module == "compute":
        for other, row in permissions[module].items():
            if other != user_id and any(row["identity"][key] == grant["identity"][key]
                                       for key in ("linux_user", "uid")):
                raise InvalidRequest("duplicate compute identity")
    permissions[module][user_id] = grant
    return {"accepted": True, "user_id": user_id, "module": module, "permission": grant}


def Permission_Delete(permissions, user_id, module):
    permissions[module].pop(user_id, None)
    return {"accepted": True, "user_id": user_id, "module": module}


def Permission_Clear(permissions, user_id):
    for module in MODULES:
        Permission_Delete(permissions, user_id, module)
    return {"accepted": True, "user_id": user_id}


def User_Delete(users, permissions, user_id):
    Permission_Clear(permissions, user_id)
    del users[user_id]
    return {"accepted": True, "user_id": user_id}


def User_ResetPassword(users, user_id, now, expires_at=None):
    password = User_Password(users[user_id], expires_at or Time_Default(now))
    return {"accepted": True, "user_id": user_id, "password": password,
            "password_expires_at": users[user_id]["password_expires_at"]}


def User_SetExpiration(users, user_id, expires_at):
    users[user_id]["password_expires_at"] = expires_at
    return {"accepted": True, "user_id": user_id, "password_expires_at": expires_at}


def User_Register(users, permissions, request, now):
    username, role = request["username"], request.get("role", "user")
    grants = request.get("permissions", {})
    if not Value_Identifier(username) or role not in ("user", "admin") or not isinstance(grants, dict):
        raise InvalidRequest("invalid account")
    if any(row["username"] == username for row in users.values()):
        return {"accepted": False, "error": "username_conflict"}
    user_id = "u" + uuid.uuid4().hex
    users[user_id] = {"username": username, "role": role}
    for module, patch in grants.items():
        Permission_Set(permissions, user_id, module, patch, now)
    result = User_ResetPassword(users, user_id, now, request.get("password_expires_at"))
    return {**result, "username": username, "role": role}


def Permission_Query(users, permissions, user_id):
    account = {k: v for k, v in users[user_id].items() if k != "password_sha256"}
    grants = {m: permissions[m][user_id] for m in MODULES if user_id in permissions[m]}
    return {"user_id": user_id, **account, "permissions": grants}


def Permission_GetAll(users, permissions):
    return [Permission_Query(users, permissions, user_id) for user_id in users]


def Permission_Manage(users, permissions, request, now):
    operation = request["type"]
    required, optional = OPERATIONS[operation]
    fields = request.keys() - {"login", "password", "type"}
    user_id, module = request.get("user_id"), request.get("module")
    expiry = request.get("password_expires_at")
    if (not required <= fields <= required | optional
            or "module" in fields and (not isinstance(module, str) or module not in MODULES)
            or "password_expires_at" in fields and not Time_Valid(expiry)
            or "user_id" in fields and not Value_Identifier(user_id)):
        raise InvalidRequest("invalid operation")
    if operation == "register_user":
        return User_Register(users, permissions, request, now)
    if operation == "get_all_permissions":
        return {"accepted": True, "users": Permission_GetAll(users, permissions)}
    if user_id not in users:
        return {"accepted": False, "error": "user_not_found"}
    if operation == "delete_user":
        return User_Delete(users, permissions, user_id)
    if operation == "reset_password":
        return User_ResetPassword(users, user_id, now, expiry)
    if operation == "set_password_expiration":
        return User_SetExpiration(users, user_id, expiry)
    if operation == "set_user_permission":
        return Permission_Set(permissions, user_id, module, request["permission"], now)
    if operation == "delete_user_permission":
        return Permission_Delete(permissions, user_id, module)
    if operation == "clear_user_permissions":
        return Permission_Clear(permissions, user_id)
    if operation == "query_user_permission":
        return {"accepted": True, **Permission_Query(users, permissions, user_id)}
    active = User_Active(users[user_id], now)
    admin_read = module == "pypi" and users[user_id]["role"] == "admin"
    allowed = active and (admin_read or Permission_Check(permissions, user_id, module, now) is not None)
    return {"accepted": True, "user_id": user_id, "module": module, "allowed": allowed}
