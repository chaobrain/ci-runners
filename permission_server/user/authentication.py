"""Platform passwords are generated once and stored only by digest."""
from datetime import datetime
import hashlib
import hmac
import secrets

from ..common import InvalidRequest, Value_Text, Value_Identifier, Value_Digest, Time_Valid


def User_Valid(row):
    return (isinstance(row, dict)
            and set(row) == {"username", "password_sha256", "role", "password_expires_at"}
            and Value_Identifier(row["username"]) and row["role"] in ("admin", "user")
            and Value_Digest(row["password_sha256"]) and Time_Valid(row["password_expires_at"]))


def User_Password(row, expires_at):
    password = secrets.token_hex(32)
    row.update(password_sha256=hashlib.sha256(password.encode()).hexdigest(), password_expires_at=expires_at)
    return password


def User_Active(row, now):
    return now < datetime.fromisoformat(row["password_expires_at"])


def User_Authenticate(users, request, now):
    login, password = request.get("login"), request.get("password")
    if not isinstance(login, str) or not isinstance(password, str):
        raise InvalidRequest("credentials required")
    if not Value_Identifier(login) or not Value_Text(password):
        return None
    digest = hashlib.sha256(password.encode()).hexdigest()
    for user_id, row in users.items():
        if row["username"] == login:
            if hmac.compare_digest(row["password_sha256"], digest) and User_Active(row, now):
                return user_id
            break
    return None
