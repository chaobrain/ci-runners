"""Independent reporter credential and append-only compute usage."""
import fcntl
import hashlib
import hmac
import json
import os

from ..common import InvalidRequest, Json_Decode, PermissionStoreError, Value_Count, Value_Identifier, Value_Text

USAGE_FIELDS = {"user", "source", "pool", "workflow_id", "task_id", "job_id", "resources", "elapsed_seconds"}


def Usage_Report(path, reporter, request):
    if set(request) != USAGE_FIELDS | {"type", "token"} or not Value_Text(request["token"]):
        raise InvalidRequest("invalid usage request")
    record = {field: request[field] for field in USAGE_FIELDS}
    if not _usage_valid(record):
        raise InvalidRequest("invalid usage report")
    digest = hashlib.sha256(request["token"].encode()).hexdigest()
    if not reporter or not hmac.compare_digest(digest, reporter):
        return {"accepted": False, "error": "invalid_token"}
    return _usage_record(path, record)


def _usage_record(path, record):
    """Serialize concurrent requests and append at most one event for each job."""
    try:
        fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "a+", encoding="utf-8") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            stream.seek(0)
            for line in stream:
                previous = Json_Decode(line)
                if not _usage_valid(previous):
                    raise ValueError("invalid usage ledger record")
                if _usage_key(previous) == _usage_key(record):
                    if previous != record:
                        return {"accepted": False, "error": "usage_conflict"}
                    break
            else:
                stream.write(json.dumps(record, ensure_ascii=True, separators=(",", ":"), allow_nan=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except (OSError, ValueError, UnicodeError, RecursionError) as exc:
        raise PermissionStoreError("usage ledger unavailable or invalid") from exc
    return {"accepted": True}


def _usage_valid(record):
    if (not isinstance(record, dict) or set(record) != USAGE_FIELDS
            or not all(Value_Identifier(record[field]) for field in ("user", "pool", "workflow_id", "task_id"))
            or record["pool"] == "local" or record["source"] not in ("compute", "ci")
            or not Value_Count(record["job_id"]) or not record["job_id"]
            or not Value_Count(record["elapsed_seconds"])):
        return False
    resources = record["resources"]
    if (not isinstance(resources, dict) or set(resources) != {"cpus", "memory_mib", "gpus"}
            or not all(Value_Count(resources[field]) for field in ("cpus", "memory_mib"))):
        return False
    gpus = resources["gpus"]
    return (isinstance(gpus, dict)
            and all(Value_Text(model) and Value_Count(count) for model, count in gpus.items())
            and len({model.casefold() for model in gpus}) == len(gpus)
            and (record["source"] != "ci" or (record["user"] == "ci" and not gpus)))


def _usage_key(record):
    return tuple(record[field] for field in ("pool", "workflow_id", "task_id", "job_id"))
