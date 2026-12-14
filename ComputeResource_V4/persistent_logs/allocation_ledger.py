"""Durable allocation and GPU-commitment facts, independent of result retention."""
from __future__ import annotations

import json
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def utc_epoch(value: float) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="microseconds")


def task_key(workflow_id: str, task_id: str) -> tuple[str, str]:
    return workflow_id, task_id


class AllocationLedger:
    """Append facts before publishing them in memory; never replay a submission."""

    def __init__(self, path: Path):
        self.path = path
        self.policies: dict[str, dict] = {}
        self.reservations: dict[tuple[str, str], dict] = {}
        self.released_reservations: set[tuple[str, str]] = set()
        self.allocations: dict[tuple[str, str], dict] = {}
        self._gpu_keys: set[tuple[str, str]] = set()
        if path.exists():
            with path.open(encoding="utf-8") as stream:
                for line in stream:
                    # A corrupt event could conceal an unreleased commitment.
                    # Fail closed instead of assuming the missing quota is free.
                    self._apply(json.loads(line))

    def _apply(self, event: dict) -> None:
        kind = event["kind"]
        if kind == "gpu_policy":
            self.policies[event["user"]] = event["policy"]
            return
        key = task_key(event["workflow_id"], event["task_id"])
        if kind == "gpu_reserved":
            self.reservations[key] = event["reservation"]
            self.released_reservations.discard(key)
        elif kind == "gpu_released":
            self.reservations.pop(key, None)
            self.released_reservations.add(key)
        elif kind == "allocation":
            self.allocations[key] = {**self.allocations.get(key, {}), **event["record"]}
        else:
            raise ValueError("unknown allocation ledger event")
        # Also account for allocations from versions without Core reservations.
        # A reservation outlives Slurm when the worker has not confirmed exit.
        fact = self.allocations.get(key, {})
        if key in self.reservations or (
                fact.get("source") == "compute" and fact.get("pool", "local") == "local"
                and fact.get("gpu_models") and not fact.get("release_confirmed")):
            self._gpu_keys.add(key)
        else:
            self._gpu_keys.discard(key)

    def _append(self, event: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self.path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(json.dumps(event, separators=(",", ":"), allow_nan=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        # fsync the directory entry as well as the file; a new ledger must
        # not disappear while a corresponding sbatch remains in Slurm.
        directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        self._apply(event)

    def update_policy(self, user: str, gpu_limit: int, model_limits: dict[str, int]) -> None:
        if type(gpu_limit) is not int or gpu_limit < 0:
            raise ValueError("invalid GPU policy")
        normalized = {}
        for model, limit in model_limits.items():
            if not isinstance(model, str) or not model or type(limit) is not int or limit < 0:
                raise ValueError("invalid GPU model policy")
            key = model.casefold()
            if key in normalized:
                raise ValueError("ambiguous GPU model policy")
            normalized[key] = limit
        policy = {"gpu_limit": gpu_limit, "gpu_model_limits": normalized, "observed_at": utc_now()}
        self._append({"kind": "gpu_policy", "user": user, "policy": policy})

    def gpu_commitment(self, key: tuple[str, str]) -> tuple[int, dict]:
        if key not in self._gpu_keys:
            return 0, {}
        fact = self.allocations.get(key, {})
        if fact.get("gpu_ids") == [] or fact.get("gpu_models"):
            models = Counter(model.casefold() for model in (fact.get("gpu_models") or {}).values())
            return sum(models.values()), dict(models)
        reserved = self.reservations[key]
        return reserved.get("total", sum(reserved["models"].values())), dict(reserved["models"])

    def gpu_usage(self, user: str) -> tuple[int, Counter]:
        total, models = 0, Counter()
        for key in self._gpu_keys:
            if (self.reservations.get(key) or self.allocations[key])["user"] == user:
                count, typed = self.gpu_commitment(key)
                total += count
                models.update(typed)
        return total, models

    def reserve(self, workflow_id: str, task_id: str, user: str, models: dict[str, int],
                *, total: int | None = None) -> None:
        key = task_key(workflow_id, task_id)
        models = {str(model).casefold(): count for model, count in models.items() if count}
        if total is None:
            total = sum(models.values())
        previous = self.reservations.get(key)
        if not models:
            return
        if previous:
            if (previous["models"] != models or previous["user"] != user
                    or previous.get("total", sum(previous["models"].values())) != total):
                raise ValueError("GPU commitment changed after reservation")
            return
        self._append({"kind": "gpu_reserved", "workflow_id": workflow_id, "task_id": task_id,
                      "reservation": {"user": user, "total": total, "models": models, "reserved_at": utc_now()}})

    def release(self, workflow_id: str, task_id: str) -> None:
        if task_key(workflow_id, task_id) in self.reservations:
            self._append({"kind": "gpu_released", "workflow_id": workflow_id, "task_id": task_id})

    def note_allocation(self, workflow_id: str, task_id: str, **fields) -> None:
        key = task_key(workflow_id, task_id)
        record = {"workflow_id": workflow_id, "task_id": task_id, **fields}
        old = self.allocations.get(key, {})
        if all(old.get(k) == v for k, v in record.items()):
            return
        self._append({"kind": "allocation", "workflow_id": workflow_id, "task_id": task_id,
                      "record": record})

    def records(self) -> list[dict]:
        # JSON round trip also gives the caller independent lists and dicts.
        return json.loads(json.dumps(list(self.allocations.values())))
