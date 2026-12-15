"""The platform administrator manages all repositories."""
from ..common import Time_Valid


def PyPI_Valid(grant):
    return isinstance(grant, dict) and set(grant) == {"expires_at"} and Time_Valid(grant["expires_at"])


def PyPI_Permission(user_id, admin, grant):
    return {"authenticated": True, "user": user_id, "read": admin or grant is not None,
            "publish": admin, "delete": admin, "manage": admin}
