"""Shared validation for permission and usage records."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import re
from typing import Any


class PermissionStoreError(ValueError):
    """The permission table is unavailable or invalid."""


class InvalidRequest(ValueError):
    """The JSON request does not match a supported operation."""


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _invalid_constant(_value: str) -> Any:
    raise ValueError("invalid JSON numeric constant")


def Json_Decode(data: str | bytes) -> Any:
    return json.loads(
        data,
        object_pairs_hook=_unique_keys,
        parse_constant=_invalid_constant,
    )


def Value_Identifier(value: Any) -> bool:
    # Use the same stable user ID syntax as the current ComputeSubmitter.
    return (
        isinstance(value, str)
        and value not in (".", "..")
        and re.fullmatch(r"[A-Za-z0-9_.-]+", value) is not None
    )


def Value_Text(value: Any) -> bool:
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeError:
        return False
    return True


def Value_Count(value: Any) -> bool:
    return type(value) is int and value >= 0


def Value_Digest(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def Time_Valid(value):
    try:
        return isinstance(value, str) and datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def Time_Default(now):
    return (now + timedelta(days=365)).isoformat()


def Time_Now():
    return datetime.now(timezone.utc)
