"""Controller-side JSON client for the independent permission service."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
import http.client
import ipaddress
import json
import math
from pathlib import Path
import re
import ssl
import tomllib
from urllib.parse import urlsplit

PERMISSION_SERVER_URL = "http://127.0.0.1:8765/compute/permission"
PERMISSION_SERVER_TIMEOUT = 5.0
MAX_REQUEST_BYTES = 16 * 1024
MAX_RESPONSE_BYTES = 64 * 1024
DEFAULT_COMPUTE_PORT = 8766
DEFAULT_MAX_PACKAGE_BYTES = 1024 ** 3


@dataclass(frozen=True)
class Compute_NetworkConfig:
    listen_host: str
    listen_port: int
    tls_context: ssl.SSLContext
    max_package_bytes: int


def Compute_ParseNetwork(settings: dict, config_path: Path) -> Compute_NetworkConfig:
    """Validate the fixed TCP listener and load its TLS credentials without binding."""
    host = settings.get("listen_host")
    try:
        if not _label(host):
            raise ValueError
        address = ipaddress.ip_address(host)
        mapped = getattr(address, "ipv4_mapped", None)
        if address.is_unspecified or (mapped is not None and mapped.is_unspecified):
            raise ValueError
    except ValueError:
        raise ValueError("listen_host must be an explicit, non-wildcard IP address") from None
    port = settings.get("listen_port", DEFAULT_COMPUTE_PORT)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("listen_port must be an integer between 1 and 65535")
    max_package_bytes = settings.get("max_package_bytes", DEFAULT_MAX_PACKAGE_BYTES)
    if type(max_package_bytes) is not int or max_package_bytes <= 0:
        raise ValueError("max_package_bytes must be a positive integer")

    def _compute_tls_file(name):
        value = settings.get(name)
        if not _label(value) or not Path(value).is_absolute():
            raise ValueError(f"{name} must be an absolute file path in the compute configuration")
        return value

    cert = _compute_tls_file("tls_cert_file")
    key = _compute_tls_file("tls_key_file")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    try:
        # Never prompt for a private key password during preflight/startup.
        context.load_cert_chain(cert, key, password="")
    except (OSError, ValueError):
        raise ValueError(f"cannot load compute TLS certificate and private key for {Path(config_path).name}") from None
    return Compute_NetworkConfig(host, port, context, max_package_bytes)


def Controller_ReadSettings(data: bytes) -> dict:
    """Check the controller document before copying or using it."""
    try:
        controller = tomllib.loads(data.decode("utf-8"))
    except (ValueError, UnicodeError):
        raise ValueError("invalid controller configuration") from None
    if set(controller) - {
        "core_root", "slurm_bin_dir", "slurm_conf_path", "inventory_path", "cpu_partitions", "gpu_partitions",
        "poll_interval", "report_retry_attempts", "report_retry_interval", "service_log_interval",
        "service_log_retention_days", "service_log_max_records", "executors", "compute",
    }:
        raise ValueError("unknown controller field; use [executors.<node>] and [compute]")
    executors = controller.get("executors", {})
    if not isinstance(executors, dict) or any(
        not isinstance(entry, dict) or set(entry) - {"ssh_target", "executor_root", "compute_mode"}
        for entry in executors.values()
    ):
        raise ValueError("invalid controller executors table")
    if "compute" not in controller:
        return controller
    settings = controller["compute"]
    if not isinstance(settings, dict):
        raise ValueError("compute must be a table")
    users = settings.get("users", {})
    if {"socket_path", "controller_socket_path"} & settings.keys():
        raise ValueError("obsolete compute socket_path/controller_socket_path; configure listen_host, listen_port and TLS certificate files")
    if (set(settings) - {"listen_host", "listen_port", "tls_cert_file", "tls_key_file", "max_package_bytes",
                         "permission_server_url", "permission_server_timeout",
                         "permission_report_token_file", "users"}
            or not isinstance(users, dict)
            or any(not isinstance(policy, dict) or set(policy) - {"result_roots", "account",
                                                                  "ssh_target", "ssh_result_root"}
                   for policy in users.values())):
        raise ValueError("invalid compute configuration: check [compute] and [compute.users.<name>] fields, "
                         "credentials and task limits belong to the permission server")
    if "permission_report_token_file" in settings and not _label(settings["permission_report_token_file"]):
        raise ValueError("invalid permission_report_token_file")
    return controller


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate permission JSON field")
        result[key] = value
    return result


def _reject_constant(value):
    raise ValueError("invalid permission JSON constant")


def _identifier(value):
    return (isinstance(value, str) and value not in {".", ".."}
            and re.fullmatch(r"[A-Za-z0-9_.-]+", value) is not None)


def _label(value):
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        return False
    value.encode("utf-8")
    return True


def _nonnegative_integer(value):
    return type(value) is int and value >= 0


def _balance_finite(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


@dataclass(frozen=True)
class ComputePermission:
    user: str
    role: str
    compute_enabled: bool
    allowed_pools: tuple[str, ...]
    allowed_gpu_models: tuple[str, ...]
    allowed_nodes: tuple[str, ...]
    gpu_limit: int
    gpu_model_limits: dict[str, int]
    task_limit: int
    max_task_minutes: int
    balance: float | int | None = None
    identity: dict | None = None


def parse_effective_permission(response, *, require_balance=False):
    if not isinstance(response, dict):
        raise ValueError("invalid permission response")
    list_fields = ("allowed_pools", "allowed_gpu_models", "allowed_nodes")
    required = {"user", "role", "compute_enabled", *list_fields, "gpu_limit",
                "gpu_model_limits", "task_limit", "max_task_minutes"}
    if require_balance:
        required.add("balance")
    if not required <= set(response) <= required | {"balance"}:
        raise ValueError("invalid permission response")
    limits = response["gpu_model_limits"]
    try:
        valid = (
            _identifier(response["user"])
            and response["role"] in ("user", "admin")
            and type(response["compute_enabled"]) is bool
            and all(isinstance(response[field], list) and all(_label(item) for item in response[field])
                    for field in list_fields)
            and _nonnegative_integer(response["gpu_limit"])
            and _nonnegative_integer(response["task_limit"])
            and _nonnegative_integer(response["max_task_minutes"])
            and ("balance" not in response or _balance_finite(response["balance"]))
            and isinstance(limits, dict)
            and all(_label(key) and _nonnegative_integer(value) for key, value in limits.items())
            and len({key.casefold() for key in limits}) == len(limits)
            and (response["compute_enabled"] or (
                not any(response[field] for field in list_fields)
                and not limits and response["gpu_limit"] == response["task_limit"] == response["max_task_minutes"] == 0
            ))
        )
    except UnicodeError:
        valid = False
    if not valid:
        raise ValueError("invalid permission response")
    return ComputePermission(
        user=response["user"], role=response["role"], compute_enabled=response["compute_enabled"],
        allowed_pools=tuple(response["allowed_pools"]),
        allowed_gpu_models=tuple(response["allowed_gpu_models"]),
        allowed_nodes=tuple(response["allowed_nodes"]),
        gpu_limit=response["gpu_limit"], gpu_model_limits=dict(limits), task_limit=response["task_limit"],
        max_task_minutes=response["max_task_minutes"],
        balance=response.get("balance"),
    )


class PermissionClient:
    def __init__(self, url=PERMISSION_SERVER_URL, timeout=PERMISSION_SERVER_TIMEOUT):
        if not isinstance(url, str):
            raise ValueError("invalid permission server URL")
        try:
            endpoint = urlsplit(url)
            valid = (endpoint.scheme in {"http", "https"} and endpoint.hostname
                     and endpoint.username is None and endpoint.password is None
                     and not endpoint.fragment and not endpoint.query and endpoint.path.startswith("/")
                     and not any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in url))
            if endpoint.scheme == "http" and endpoint.hostname != "localhost":
                valid = valid and ipaddress.ip_address(endpoint.hostname).is_loopback
            port = endpoint.port
        except ValueError:
            raise ValueError("invalid permission server URL") from None
        if not valid or port == 0:
            raise ValueError("invalid permission server URL")
        try:
            valid_timeout = type(timeout) in (int, float) and math.isfinite(timeout) and timeout > 0
        except OverflowError:
            valid_timeout = False
        if not valid_timeout:
            raise ValueError("permission server timeout must be positive and finite")
        self.url = url
        self.timeout = float(timeout)
        self._endpoint = endpoint

    def _exchange(self, body: bytes):
        endpoint = self._endpoint
        connection_type = http.client.HTTPSConnection if endpoint.scheme == "https" else http.client.HTTPConnection
        # Direct connection only: never follow redirects or use a proxy from
        # the controller's environment, either of which could disclose credentials.
        connection = connection_type(endpoint.hostname, endpoint.port, timeout=self.timeout)
        try:
            connection.request("POST", endpoint.path, body=body, headers={"Content-Type": "application/json"})
            response = connection.getresponse()
            if response.status != 200:
                raise ValueError("permission service unavailable")
            data = response.read(MAX_RESPONSE_BYTES + 1)
            if len(data) > MAX_RESPONSE_BYTES:
                raise ValueError("permission response too large")
            return json.loads(data.decode("utf-8"), object_pairs_hook=_unique_object,
                              parse_constant=_reject_constant)
        finally:
            connection.close()

    async def _request(self, operation, **fields):
        reporter = operation == "report_compute_usage"
        credentials = ("token",) if reporter else ("login", "password")
        error = "invalid_token" if reporter else "invalid_credentials"
        if not all(isinstance(fields.get(key), str) and fields[key] for key in credentials):
            raise ValueError(error)
        try:
            body = json.dumps({"type": operation, **fields}, ensure_ascii=False, allow_nan=False).encode("utf-8")
        except UnicodeError:
            raise ValueError(error) from None
        except (ValueError, TypeError):
            raise ValueError("invalid permission request") from None
        if len(body) > MAX_REQUEST_BYTES:
            raise ValueError(error)
        try:
            async with asyncio.timeout(self.timeout):
                data = await asyncio.to_thread(self._exchange, body)
        except (OSError, ValueError, http.client.HTTPException, RecursionError):
            # Never expose HTTP body, endpoint details, credentials, or raw
            # JSON parsing errors to a terminal or a persistent journal.
            raise ValueError("permission service unavailable") from None
        if not isinstance(data, dict):
            raise ValueError("invalid permission response")
        return data

    async def query_compute(self, login, password, pool="local", *, execution=False) -> ComputePermission:
        if not _identifier(pool):
            raise ValueError("invalid pool")
        fields = {} if pool == "local" else {"pool": pool}
        operation = "query_execution_permission" if execution else "query_compute_permission"
        response = await self._request(operation, login=login, password=password, **fields)
        if set(response) == {"authenticated", "error"} and response["authenticated"] is False and response["error"] == "invalid_credentials":
            raise ValueError("invalid_credentials")
        if response == {"authenticated": True, "error": "permission_denied"}:
            raise ValueError("permission_denied")
        if response.get("authenticated") is not True:
            raise ValueError("invalid permission response")
        identity = None
        if execution:
            identity = response.pop("identity", None)
            if (not isinstance(identity, dict) or set(identity) != {"linux_user", "uid", "gid"}
                    or not _identifier(identity["linux_user"])
                    or not all(type(n) is int and 0 < n < 2**32 - 1 for n in (identity["uid"], identity["gid"]))):
                raise ValueError("missing or invalid execution identity")
        permission = parse_effective_permission(
            {key: value for key, value in response.items() if key != "authenticated"},
            require_balance=pool != "local",
        )
        return replace(permission, identity=identity)

    async def query_user_permission(self, login, password, user_id, pool="local"):
        if not _identifier(user_id):
            raise ValueError("invalid user_id")
        if not _identifier(pool):
            raise ValueError("invalid pool")
        fields = {} if pool == "local" else {"pool": pool}
        response = await self._request("query_user_permission", login=login, password=password, user_id=user_id, **fields)
        if (set(response) == {"accepted", "error"} and response["accepted"] is False
                and response["error"] in ("invalid_credentials", "permission_denied", "user_not_found")):
            raise ValueError(response["error"])
        if (set(response) != {"accepted", "requester", "permission"} or response["accepted"] is not True
                or not _identifier(response["requester"])):
            raise ValueError("invalid permission response")
        permission = parse_effective_permission(response["permission"], require_balance=pool != "local")
        if permission.user != user_id:
            raise ValueError("invalid permission response")
        return response["requester"], permission

    async def report_usage(self, token, record) -> None:
        fields = {"user", "source", "pool", "workflow_id", "task_id", "job_id", "resources", "elapsed_seconds"}
        if not isinstance(record, dict) or set(record) != fields:
            raise ValueError("invalid usage report")
        response = await self._request("report_compute_usage", token=token, **record)
        if response == {"accepted": True} and response["accepted"] is True:
            return
        if (set(response) == {"accepted", "error"} and response["accepted"] is False
                and response["error"] in ("invalid_token", "permission_denied", "usage_conflict")):
            raise ValueError(response["error"])
        raise ValueError("invalid permission response")

    async def query_status(self, login, password) -> None:
        response = await self._request("query_status_permission", login=login, password=password)
        if set(response) == {"accepted"} and response["accepted"] is True:
            return
        if (set(response) == {"accepted", "error"} and response["accepted"] is False
                and response["error"] in ("invalid_credentials", "permission_denied")):
            raise ValueError(response["error"])
        raise ValueError("invalid permission response")
