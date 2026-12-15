"""Compute grant validation and effective pool limits."""
import math
from typing import Any

from ..common import Value_Count, Value_Identifier, Value_Text, Time_Valid

ALLOWLIST_FIELDS = ("allowed_pools", "allowed_gpu_models", "allowed_nodes")
LIMIT_FIELDS = ("gpu_limit", "task_limit", "max_task_minutes")
POLICY_FIELDS = (*ALLOWLIST_FIELDS, *LIMIT_FIELDS, "gpu_model_limits")


def Compute_Default():
    return {**dict.fromkeys(LIMIT_FIELDS, 0), **{key: [] for key in ALLOWLIST_FIELDS},
            "gpu_model_limits": {}, "pool_policies": {}}


def _balance_finite(value: Any) -> bool:
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def _pool_policies_valid(policies):
    return isinstance(policies, dict) and all(
        Value_Identifier(pool) and pool != "local" and isinstance(override, dict)
        and {"balance"} <= set(override) <= {"balance", "max_task_minutes"}
        and _balance_finite(override["balance"])
        and ("max_task_minutes" not in override or Value_Count(override["max_task_minutes"]))
        for pool, override in policies.items()
    )


def _identity_valid(identity):
    return (isinstance(identity, dict) and set(identity) == {"linux_user", "uid", "gid"}
            and Value_Identifier(identity["linux_user"])
            and identity["linux_user"] not in {"root", "nobody", "cirunner", "ci-runner"}
            and all(type(i) is int and 0 < i < 2**32 - 1 for i in (identity["uid"], identity["gid"])))


def Compute_Valid(policy):
    required = {*POLICY_FIELDS, "identity", "expires_at"}
    if (not isinstance(policy, dict) or not required <= policy.keys() <= required | {"pool_policies"}
            or not _identity_valid(policy["identity"]) or not Time_Valid(policy["expires_at"])
            or not _pool_policies_valid(policy.get("pool_policies", {}))):
        return False
    for field in ALLOWLIST_FIELDS:
        values = policy[field]
        if not isinstance(values, list) or not all(Value_Text(value) for value in values):
            return False
    if not all(Value_Count(policy[field]) for field in LIMIT_FIELDS):
        return False
    model_limits = policy["gpu_model_limits"]
    return isinstance(model_limits, dict) and all(
        Value_Text(model) and Value_Count(limit)
        for model, limit in model_limits.items()
    ) and len({model.casefold() for model in model_limits}) == len(model_limits)


def Compute_Effective(user, role, grant, pool="local"):
    policy = grant or Compute_Default()
    response = {"user": user, "role": role, "compute_enabled": grant is not None,
                **{field: policy[field] for field in POLICY_FIELDS}}
    if pool != "local":
        if pool in response["allowed_pools"]:
            override = policy.get("pool_policies", {}).get(pool, {})
            response["balance"] = override.get("balance", 0)
            response["max_task_minutes"] = override.get("max_task_minutes", response["max_task_minutes"])
        else:
            response.update(balance=0, max_task_minutes=0)
    return response
