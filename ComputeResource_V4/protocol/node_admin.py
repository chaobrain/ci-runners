"""Authenticated single-node operations; Scheduler owns orchestration."""
from __future__ import annotations

import asyncio
from collections import Counter
import copy
from datetime import datetime, timezone
import json
import os
import re

from node_inventory import capacity_config, durable_write, node_arguments, read_inventory, set_capacity

NODE_REASON = "stage3_manual_node"
GPU_REASON = "stage3_manual_gpu"
AUTO_REASON = "ci_gpu_occupancy"
TIMEOUT_REASON = "stage3_unconfirmed_timeout"
FAILURES = (OSError, RuntimeError, ValueError, KeyError, TypeError, TimeoutError)
DRAIN = {"DRAIN", "DRAINING", "DRAINED"}
UNSAFE = {"DOWN", "FAIL", "FAILING", "INVALID_REG", "MAINT", "FUTURE", "NO_RESPOND",
          "UNKNOWN", "POWERED_DOWN", "POWERING_DOWN", "POWERING_UP", "REBOOT", "REBOOTING", "REBOOT_REQUESTED"}
SAFE_NATIVE = {"IDLE", "MIXED", "ALLOCATED", "DRAIN", "DRAINING", "DRAINED", "DYNAMIC_NORM", "EXTERNAL", "DEGRADED"}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def native_records(output, key):
    # Same native one-line representation used by the Scheduler status parser.
    from scheduler import status_records
    return status_records(output, key)


def state_flags(row):
    return set(row["State"].split("+"))


def owned_node(row):
    return row.get("Reason") == NODE_REASON


def actual_capacity(row):
    return int(row.get("CPUEfctv", row["CPUTot"])), int(row["RealMemory"]) - int(row.get("MemSpecLimit", 0))


class NodeAdmin:
    def __init__(self, scheduler):
        self.scheduler = scheduler
        self.slurm = scheduler.slurm
        self.path = scheduler.config.core_root / "persistent/node_admin.json"
        self.audit_path = self.path.with_suffix(".jsonl")
        self.inventory_path = getattr(scheduler.config, "inventory_path", None)
        self.lock = asyncio.Lock()
        self.state = {"nodes": {}, "gpus": {}, "capacity": {}}
        if self.path.exists():
            saved = json.loads(self.path.read_text(encoding="utf-8"))
            if set(saved) != set(self.state) or any(not isinstance(saved[k], dict) for k in self.state):
                raise ValueError("invalid persisted node management state")
            self.state = saved
        self.reconfiguring = {node for node, item in self.state["capacity"].items() if item.get("transaction")}
        self.configured_capacity = {}
        self.storage_failed = False
        if self.inventory_path is not None and self.inventory_path.is_file():
            self.refresh_inventory()
        self.durable_state = copy.deepcopy(self.state)

    def refresh_inventory(self):
        inventory = read_inventory(self.inventory_path)
        for node, config in inventory["nodes"].items():
            cap = capacity_config(config)
            desired = {k: cap[k] for k in ("cpu_limit", "memory_limit_mib")}
            self.configured_capacity[node] = desired
            if "cpu_limit" in config or "memory_limit_mib" in config:
                current = self.state["capacity"].get(node, {})
                if not current.get("transaction") and any(current.get(k) != v for k, v in desired.items()):
                    self.state["capacity"][node] = {**desired, "apply_state": "waiting_drain", "actor": "scheduler"}

    def save(self):
        try:
            durable_write(self.path, (json.dumps(self.state, ensure_ascii=False, sort_keys=True) + "\n").encode())
        except OSError:
            # Never execute a native change using an undurable transaction.
            # A failed fsync can be ambiguous; freeze mutations until restart
            # reloads the actual on-disk record.
            self.state = copy.deepcopy(self.durable_state)
            self.reconfiguring = {n for n, e in self.state["capacity"].items() if e.get("transaction")}
            self.storage_failed = True
            raise
        self.durable_state = copy.deepcopy(self.state)

    def audit(self, action, actor, node, accepted, **details):
        self.audit_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(self.audit_path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps({"time": utc_now(), "action": action, "actor": actor,
                                "node": node, "accepted": accepted, **details}, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        log = getattr(self.scheduler, "log_service", None)
        if log is not None:
            log("info" if accepted else "warning", f"node administration {action} {node}: {'accepted' if accepted else 'failed'}")

    def manual_gpu_drained(self, node, index):
        # Scheduler's auto reconciler must retain either a manual intent or
        # its conservative pending-resume protection.
        return str(index) in self.state["gpus"].get(node, {})

    def manual_gpu_intent(self, node, index):
        entry = self.state["gpus"].get(node, {}).get(str(index))
        return bool(entry is not None and not entry.get("resume_pending"))

    def manual_node_drained(self, node):
        return node in self.state["nodes"]

    def gpu_unblocked(self, node, index):
        # Disabled observation is not evidence that a manual maintenance
        # operation may safely resume a physical GPU.
        record = self.scheduler.gpu_status.get(node)
        return bool(self.scheduler.gpu_is_unblocked(node, index) and record
                    and record[1].get(index) == "free")

    def node(self, value):
        if (not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", value)
                or value in {".", ".."} or value not in self.scheduler.config.executor_names):
            raise ValueError("unknown controller node")
        return value

    async def read_nodes(self):
        return native_records(await self.slurm.run("scontrol", "show", "nodes", "-o"), "NodeName")

    async def read_node(self, node):
        rows = native_records(await self.slurm.run("scontrol", "show", "nodes", node, "-o"), "NodeName")
        if set(rows) != {node}:
            raise ValueError("Slurm did not report target node")
        return rows[node]

    async def native_node_drain(self, node):
        row = await self.read_node(node)
        if not state_flags(row) & DRAIN:
            if state_flags(row) & UNSAFE:
                raise ValueError("node is in an existing fault or maintenance state")
            await self.slurm.run("scontrol", "update", f"NodeName={node}", "State=DRAIN", f"Reason={NODE_REASON}")
            row = await self.read_node(node)
        if not state_flags(row) & DRAIN:
            raise RuntimeError("node drain was not confirmed")
        return row

    async def native_gpu(self, node, index, action, reason=None):
        args = ["scontrol", "update", "TresName=gres/gpu", f"NodeName={node}", f"Index={index}", f"Action={action}"]
        if reason is not None:
            args.append("Reason=" + reason)
        await self.slurm.run(*args)

    async def verify_gpu(self, node, index):
        indices = await self.slurm.read_gpu_indices()
        if type(index) is not int or index not in indices.get(node, ()):
            raise ValueError("unknown Slurm GPU index")

    def resource_response(self, node, row, index=None, drains=None):
        flags = state_flags(row)
        reasons = []
        node_blocked = bool(flags & (DRAIN | UNSAFE))
        if flags & UNSAFE:
            reasons.append("node_fault_or_maintenance")
        if node_blocked and flags & DRAIN:
            reasons.append("node_drained")
        if index is None:
            manual = self.manual_node_drained(node)
            if manual:
                reasons.append("manual")
            effective = "draining" if flags & DRAIN and int(row["CPUAlloc"]) > 0 else (
                "drained" if flags & DRAIN else "failed" if flags & UNSAFE else "available")
            response = {"type": "resource_state", "accepted": True, "node": node,
                        "manual_drained": manual, "effective_state": effective,
                        "allocation_blocked": node_blocked or manual,
                        "block_reasons": reasons, "observed_at": utc_now()}
        else:
            manual = self.manual_gpu_intent(node, index)
            reason = drains.get((node, index))
            if manual:
                reasons.append("manual")
            if reason == AUTO_REASON or not self.gpu_unblocked(node, index):
                reasons.append("automatic_or_unknown")
            if reason not in (None, AUTO_REASON, GPU_REASON):
                reasons.append("external_gpu_drain")
            if self.manual_gpu_drained(node, index) and not manual:
                reasons.append("manual_native_drain_pending")
            blocked = bool(reason is not None or reasons or node_blocked)
            response = {"type": "resource_state", "accepted": True, "node": node, "gpu_index": index,
                        "manual_drained": manual, "effective_state": "drained" if reason is not None else
                        ("unknown" if blocked else "available"), "allocation_blocked": blocked,
                        "block_reasons": reasons, "observed_at": utc_now()}
        return response

    async def handle(self, action, request, actor):
        """Called only after the independent permission server allows admin."""
        node = self.node(request.get("node"))
        if not isinstance(actor, str) or not actor:
            raise ValueError("invalid authenticated administrator")
        async with self.lock:
            if self.storage_failed:
                raise RuntimeError("node management persistent state unavailable")
            before = json.loads(json.dumps({key: value.get(node) for key, value in self.state.items()}))
            try:
                if action in {"drain_node", "resume_node", "drain_gpu", "resume_gpu"}:
                    result = await self.resource_action(action, node, request, actor)
                elif action in {"set_node_capacity", "apply_node_capacity"}:
                    result = await self.capacity_action(action, node, request, actor)
                else:
                    raise ValueError("unsupported node management operation")
            except FAILURES as exc:
                self.audit(action, actor, node, False, error=str(exc), before=before,
                           after={key: value.get(node) for key, value in self.state.items()})
                raise
            self.audit(action, actor, node, True, before=before, after={key: value.get(node) for key, value in self.state.items()}, result=result)
            return result

    async def resource_action(self, action, node, request, actor):
        reason = request.get("reason")
        if action.startswith("drain") and (
                not isinstance(reason, str) or not reason.strip() or len(reason) > 1024
                or any(ord(c) < 32 for c in reason)):
            raise ValueError("a nonempty maintenance reason is required")
        row = await self.read_node(node)
        if action == "drain_node":
            self.state["nodes"].setdefault(node, {"reason": reason, "actor": actor, "time": utc_now()})
            self.save()
            row = await self.native_node_drain(node)
        elif action == "resume_node":
            cap = self.state["capacity"].get(node, {})
            if cap and (cap.get("transaction") or cap.get("apply_state") != "applied" or actual_capacity(row) != (cap["cpu_limit"], cap["memory_limit_mib"])):
                raise ValueError("node capacity application is not complete")
            if (node in getattr(self.scheduler, "unsafe_timed_out_nodes", ())
                    or node in getattr(self.scheduler, "stale_exclusive_nodes", ())):
                raise ValueError("unconfirmed task timeout protection remains active")
            if ((self.manual_node_drained(node) and owned_node(row)) or row.get("Reason") == TIMEOUT_REASON) and state_flags(row) & DRAIN:
                if not state_flags(row) <= SAFE_NATIVE:
                    raise ValueError("other node fault/maintenance protection remains active")
                await self.slurm.run("scontrol", "update", f"NodeName={node}", "State=UNDRAIN")
                row = await self.read_node(node)
                if state_flags(row) & DRAIN and owned_node(row):
                    raise RuntimeError("node resume was not confirmed")
            self.state["nodes"].pop(node, None)
            self.save()
        else:
            index = request.get("gpu_index")
            await self.verify_gpu(node, index)
            drains = await self.slurm.read_drained_gpus()
            key = node, index
            entries = self.state["gpus"].setdefault(node, {})
            if action == "drain_gpu":
                entries[str(index)] = {"reason": reason, "actor": actor, "time": utc_now()}
                self.save()
                if key not in drains:
                    await self.native_gpu(node, index, "Drain", GPU_REASON)
                drains = await self.slurm.read_drained_gpus()
                if key not in drains:
                    raise RuntimeError("GPU drain was not confirmed")
            else:
                if str(index) in entries and drains.get(key) in {GPU_REASON, AUTO_REASON}:
                    if self.gpu_unblocked(node, index) and state_flags(row) <= SAFE_NATIVE:
                        await self.native_gpu(node, index, "Resume")
                        drains = await self.slurm.read_drained_gpus()
                        if key in drains and drains.get(key) in {GPU_REASON, AUTO_REASON}:
                            raise RuntimeError("GPU resume was not confirmed")
                        entries.pop(str(index), None)
                    else:
                        # Clear manual intent while retaining the native drain
                        # until fresh evidence permits safe recovery.
                        entries[str(index)]["resume_pending"] = True
                else:
                    entries.pop(str(index), None)
                if not entries:
                    self.state["gpus"].pop(node, None)
                self.save()
            return self.resource_response(node, row, index, drains)
        return self.resource_response(node, row)

    def inventory(self):
        if self.inventory_path is None or not self.inventory_path.is_file():
            raise ValueError("controller inventory path is not configured")
        return read_inventory(self.inventory_path)

    def capacity_response(self, node, row):
        entry = self.state["capacity"][node]
        actual = actual_capacity(row)
        applied = actual == (entry["cpu_limit"], entry["memory_limit_mib"]) and not entry.get("transaction")
        entry["apply_state"] = "applied" if applied else entry.get("apply_state", "waiting_drain")
        return {"type": "node_capacity", "accepted": True, "node": node,
                "configured": True, "applied": applied, "apply_state": entry["apply_state"],
                "cpu_limit": entry["cpu_limit"], "memory_limit_mib": entry["memory_limit_mib"],
                "actual_cpu": actual[0], "actual_memory_mib": actual[1],
                **({"error": entry["error"]} if entry.get("error") and not applied else {})}

    async def capacity_action(self, action, node, request, actor):
        inventory = self.inventory()
        if node not in inventory["nodes"]:
            raise ValueError("unknown inventory node")
        row = await self.read_node(node)
        self.validate_inventory_node(row, inventory["nodes"][node])
        entry = self.state["capacity"].get(node)
        if entry and entry.get("transaction"):
            raise ValueError("capacity application is in progress or requires recovery")
        if action == "set_node_capacity":
            cap = set_capacity(self.inventory_path, node, request.get("cpu_limit"), request.get("memory_limit_mib"))
        else:
            local = inventory["nodes"][node]
            if "cpu_limit" not in local and "memory_limit_mib" not in local:
                raise ValueError("no saved node capacity configuration")
            cap = capacity_config(local)
        self.configured_capacity[node] = {"cpu_limit": cap["cpu_limit"], "memory_limit_mib": cap["memory_limit_mib"]}
        entry = self.state["capacity"][node] = {
            "cpu_limit": cap["cpu_limit"], "memory_limit_mib": cap["memory_limit_mib"],
            "apply_state": "waiting_drain", "actor": actor}
        self.save()
        if actual_capacity(row) != (entry["cpu_limit"], entry["memory_limit_mib"]) and action == "apply_node_capacity":
            self.state["nodes"].setdefault(node, {"reason": "capacity application", "actor": actor, "time": utc_now()})
            self.save()
            row = await self.native_node_drain(node)
            entry["apply_state"] = "draining"
        result = self.capacity_response(node, row)
        self.save()
        return result

    async def safe_to_apply(self, node, row):
        # No mutations during ambiguous Slurm submission, recovery or cleanup.
        if (not state_flags(row) & DRAIN or not owned_node(row) or state_flags(row) & UNSAFE
                or int(row["CPUAlloc"]) or int(row["AllocMem"])
                or row.get("AllocTRES", "") not in ("", "(null)", "N/A")
                or node in getattr(self.scheduler, "exclusive_node_owners", {})
                or node in getattr(self.scheduler, "stale_exclusive_nodes", ())
                or node in getattr(self.scheduler, "device_filter_tokens", {})
                or node in getattr(self.scheduler, "device_filter_restore_pending", ())
                or node in getattr(self.scheduler, "unsafe_timed_out_nodes", ())
                or not state_flags(row) <= SAFE_NATIVE):
            return "node must be safely drained by this service"
        if getattr(self.scheduler, "uncertain_submissions", {}) or getattr(self.scheduler, "legacy_unverified_tasks", {}):
            return "unconfirmed job/submission"
        if any(record.get("unreleased_task_ids") for record in getattr(self.scheduler, "recovered_workflows", {}).values()):
            return "unconfirmed recovered workflow"
        for workflow in self.scheduler.workflows_by_id.values():
            if any(task.state in {"SUBMITTING", "RECONCILING"} for task in workflow.compute_tasks.values()):
                return "submission in flight"
        for job in self.scheduler.slurm_jobs_by_id.values():
            allocation = job.slurm_allocation or {}
            if allocation.get("executor_name") == node and (
                    not job.allocation_released or (job.dispatched_to_executor and job.execution_exit_code is None)):
                return "task or cleanup still holds node resources"
        # Dynamic node re-registration changes partition membership. Do not
        # attempt it while a pending job or any reservation could be affected.
        jobs = await self.slurm.run("squeue", "--noheader", "--states=all", "--format=%T|%N")
        for line in jobs.splitlines():
            state, sep, names = line.partition("|")
            if not sep:
                raise ValueError("invalid Slurm job listing")
            if state == "PENDING":
                return "pending Slurm jobs block capacity re-registration"
            if state not in {"COMPLETED", "CANCELLED", "FAILED", "TIMEOUT", "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "BOOT_FAIL", "DEADLINE"}:
                if names and node in await self.hostnames(names):
                    return "node still assigned to an active Slurm job"
        reservations = (await self.slurm.run("scontrol", "show", "reservation", "-o")).strip()
        if reservations and reservations != "No reservations in the system":
            return "Slurm reservations block capacity re-registration"
        return None

    async def hostnames(self, expression):
        if expression in ("", "(null)", "None", "N/A"):
            return set()
        return set((await self.slurm.run("scontrol", "show", "hostnames", expression)).splitlines())

    async def partition_members(self):
        rows = native_records(await self.slurm.run("scontrol", "show", "partitions", "-o"), "PartitionName")
        return {name: sorted(await self.hostnames(row.get("Nodes", ""))) for name, row in rows.items()}

    @staticmethod
    def validate_inventory_node(row, local):
        from scheduler import gpu_entries
        hardware = ("CPUTot", "RealMemory", "Sockets", "CoresPerSocket", "ThreadsPerCore")
        if [int(row[k]) for k in hardware] != [
                local["sockets"] * local["cores_per_socket"] * local["threads_per_core"],
                local["memory_mb"], local["sockets"], local["cores_per_socket"], local["threads_per_core"]]:
            raise ValueError("inventory does not match native hardware topology")
        expected = Counter()
        observed = Counter()
        for group in local.get("gpu_groups", []):
            expected[group["gres_type"]] += len(group["device_minors"])
        for model, count, _ in gpu_entries(row.get("Gres", "")):
            observed[model] += count
        if expected != observed or local.get("address") and local["address"] != row.get("NodeAddr"):
            raise ValueError("inventory does not match native GPU/address mapping")
        return {key: row[key] for key in hardware}

    async def begin_application(self, node, entry, row, inventory):
        reason = await self.safe_to_apply(node, row)
        if reason:
            entry.update(apply_state="draining" if int(row["CPUAlloc"]) else "blocked", error=reason)
            return
        drains = await self.slurm.read_drained_gpus()
        native_drains = {str(i): reason for (n, i), reason in drains.items() if n == node}
        if any(reason not in {AUTO_REASON, GPU_REASON} for reason in native_drains.values()):
            entry.update(apply_state="blocked", error="external device drain cannot be safely re-registered")
            return
        local = inventory["nodes"][node]
        hardware = self.validate_inventory_node(row, local)
        latest = capacity_config(local)
        if (latest["cpu_limit"], latest["memory_limit_mib"]) != (entry["cpu_limit"], entry["memory_limit_mib"]):
            raise ValueError("desired inventory changed; re-read configuration before applying")
        features = (await self.slurm.read_node_features(node))[node]
        members = await self.partition_members()
        tx = {"features": sorted(features.available), "active_features": sorted(features.active),
              "partitions": {part: names for part, names in members.items() if node in names},
              "drains": native_drains, "gres": row["Gres"], "original_capacity": list(actual_capacity(row)),
              "args": node_arguments(node, local, features=sorted(features.available)),
              "hardware": hardware,
              "address": row.get("NodeAddr"), "hostname": row.get("NodeHostName")}
        # Save enough of the native configuration to restore a node if
        # creation of the new capacity fails after deletion.
        original = {k: v for k, v in local.items() if k not in {"cpu_limit", "memory_limit_mib"}}
        original["cpu_spec_list"] = row.get("CPUSpecList", row.get("CpuSpecList", ""))
        original["mem_spec_limit_mb"] = int(row.get("MemSpecLimit", 0))
        tx["original_args"] = node_arguments(node, original, features=sorted(features.available))
        # Verify configured GRES inventory before removing the node.
        expected_count = sum(len(g["device_minors"]) for g in local.get("gpu_groups", []))
        if len((await self.slurm.read_gpu_indices())[node]) != expected_count:
            entry.update(apply_state="blocked", error="GPU inventory mismatch")
            return
        for args in (tx["args"], tx["original_args"]):
            if tx["address"] and not any(a.startswith("NodeAddr=") for a in args):
                args.append("NodeAddr=" + tx["address"])
            if tx["hostname"] and tx["hostname"] != node:
                args.append("NodeHostname=" + tx["hostname"])
        entry.update(transaction=tx, apply_state="applying")
        entry.pop("error", None)
        self.save()
        self.reconfiguring.add(node)
        await self.finish_application(node, entry)

    async def finish_application(self, node, entry, *, rollback=False):
        tx = entry["transaction"]
        members = await self.partition_members()
        for part, names in tx["partitions"].items():
            if part not in members or set(members[part]) - {node} != set(names) - {node}:
                raise ValueError("partition membership changed during capacity application")
        if any(node in names and part not in tx["partitions"] for part, names in members.items()):
            raise ValueError("unexpected node partition membership")
        rows = await self.read_nodes()
        current = rows.get(node)
        desired = tuple(tx["original_capacity"]) if rollback else (entry["cpu_limit"], entry["memory_limit_mib"])
        if rollback and current is not None and actual_capacity(current) != desired:
            raise ValueError("rollback refused because node configuration is uncertain")
        if current is not None and actual_capacity(current) != desired:
            if list(actual_capacity(current)) != tx["original_capacity"]:
                raise ValueError("native node capacity unexpectedly changed")
            reason = await self.safe_to_apply(node, current)
            if reason:
                raise ValueError(reason)
            await self.slurm.run("scontrol", "delete", f"NodeName={node}")
            if node in await self.read_nodes():
                raise RuntimeError("native node deletion not confirmed")
            current = None
        if current is None:
            # Dynamic creation has no partition membership. Restore its DRAIN
            # *before* making it eligible for any partition; State=EXTERNAL+DRAIN
            # alone is insufficient on 26.11.
            await self.slurm.run("scontrol", "create", *tx["original_args" if rollback else "args"])
            current = await self.read_node(node)
        if actual_capacity(current) != desired:
            raise ValueError("native capacity does not match requested limit")
        if any(current.get(k) != v for k, v in tx["hardware"].items()) or current["Gres"] != tx["gres"]:
            raise ValueError("native hardware/GRES changed during capacity application")
        if current.get("NodeAddr") != tx["address"] or current.get("NodeHostName") != tx["hostname"]:
            raise ValueError("native node address mapping changed")
        await self.native_node_drain(node)
        current_features = (await self.slurm.read_node_features(node))[node]
        if sorted(current_features.available) != tx["features"]:
            raise ValueError("native available features changed")
        if sorted(current_features.active) != tx["active_features"]:
            await self.slurm.run("scontrol", "update", f"NodeName={node}",
                                 "ActiveFeatures=" + ",".join(tx["active_features"]))
        before_drains = await self.slurm.read_drained_gpus()
        for index, reason in tx["drains"].items():
            key = node, int(index)
            if key in before_drains and before_drains[key] != reason:
                raise ValueError("unrelated GPU drain changed during re-registration")
            if key not in before_drains:
                await self.native_gpu(node, int(index), "Drain", reason)
        drains = await self.slurm.read_drained_gpus()
        if any(drains.get((node, int(i))) != reason for i, reason in tx["drains"].items()):
            raise RuntimeError("GPU drains not restored")
        members = await self.partition_members()
        for part, names in tx["partitions"].items():
            if set(members[part]) - {node} != set(names) - {node}:
                raise ValueError("partition membership changed during capacity application")
            if set(members[part]) != set(names):
                await self.slurm.run("scontrol", "update", f"PartitionName={part}", "Nodes=" + ",".join(names))
        final = await self.read_node(node)
        members = await self.partition_members()
        final_features = (await self.slurm.read_node_features(node))[node]
        final_drains = await self.slurm.read_drained_gpus()
        if (actual_capacity(final) != desired or not state_flags(final) & DRAIN or not owned_node(final)
                or any(final.get(k) != v for k, v in tx["hardware"].items())
                or final["Gres"] != tx["gres"] or final.get("NodeAddr") != tx["address"]
                or final.get("NodeHostName") != tx["hostname"]
                or sorted(final_features.available) != tx["features"] or sorted(final_features.active) != tx["active_features"]
                or any(final_drains.get((node, int(i))) != reason for i, reason in tx["drains"].items())
                or {p for p, names in members.items() if node in names} != set(tx["partitions"])
                or any(set(members[part]) != set(names) for part, names in tx["partitions"].items())):
            raise RuntimeError("capacity or native drain/membership readback mismatch")
        entry.pop("transaction")
        if rollback:
            entry["apply_state"] = "failed"
            entry["retry_blocked"] = True
        else:
            entry.pop("error", None)
            entry["apply_state"] = "applied"
        self.save()
        self.reconfiguring.discard(node)

    async def reconcile(self):
        if self.storage_failed:
            return
        if not any(self.state.values()) and self.inventory_path is None:
            return
        async with self.lock:
            inventory_error = None
            if self.inventory_path is not None and self.inventory_path.is_file():
                try:
                    self.refresh_inventory()
                except FAILURES as exc:
                    inventory_error = str(exc)
            if not any(self.state.values()):
                return
            try:
                rows = await self.read_nodes()
            except FAILURES:
                return
            for node in tuple(self.state["nodes"]):
                if node in rows:
                    try:
                        await self.native_node_drain(node)
                    except FAILURES:
                        pass
            # Restore persisted manual GPU intent, without overwriting native
            # external/automatic markers.
            if self.state["gpus"] and not self.reconfiguring:
                try:
                    drains = await self.slurm.read_drained_gpus()
                    indices = await self.slurm.read_gpu_indices()
                    changed = False
                    for node, entries in tuple(self.state["gpus"].items()):
                        for index, item in tuple(entries.items()):
                            key = node, int(index)
                            if int(index) not in indices.get(node, ()):
                                continue
                            if item.get("resume_pending") and (key not in drains or
                                    drains[key] not in {AUTO_REASON, GPU_REASON}):
                                entries.pop(index)
                                changed = True
                            elif item.get("resume_pending") and self.gpu_unblocked(node, int(index)):
                                row = rows.get(node)
                                if row and state_flags(row) <= SAFE_NATIVE:
                                    await self.native_gpu(node, int(index), "Resume")
                                    if key not in await self.slurm.read_drained_gpus():
                                        entries.pop(index)
                                        changed = True
                            elif key not in drains:
                                await self.native_gpu(node, int(index), "Drain", GPU_REASON)
                        if not entries:
                            self.state["gpus"].pop(node)
                            changed = True
                    if changed:
                        self.save()
                except FAILURES:
                    pass
            for node, entry in self.state["capacity"].items():
                before = json.dumps(entry, sort_keys=True)
                try:
                    if entry.get("transaction"):
                        await self.finish_application(node, entry)
                    elif inventory_error:
                        entry.update(apply_state="blocked", error="inventory invalid: " + inventory_error)
                    elif entry.get("retry_blocked"):
                        # Rollback succeeded; require another explicit apply
                        # request before trying a failed re-registration again.
                        pass
                    elif node not in rows:
                        entry.update(apply_state="blocked", error="native node unavailable")
                    elif actual_capacity(rows[node]) == (entry["cpu_limit"], entry["memory_limit_mib"]):
                        entry["apply_state"] = "applied"
                        entry.pop("error", None)
                    elif not state_flags(rows[node]) & DRAIN:
                        entry["apply_state"] = "waiting_drain"
                    else:
                        # Block new local submissions during the safety check
                        # and registration/membership changes.
                        self.reconfiguring.add(node)
                        try:
                            await self.begin_application(node, entry, rows[node], self.inventory())
                        finally:
                            if not entry.get("transaction"):
                                self.reconfiguring.discard(node)
                except FAILURES as exc:
                    if self.storage_failed:
                        return
                    entry.update(apply_state="failed", error=str(exc))
                    if entry.get("transaction"):
                        try:
                            if node not in await self.read_nodes():
                                await self.finish_application(node, entry, rollback=True)
                        except FAILURES:
                            # Keep durable transaction for safe recovery.
                            pass
                if self.storage_failed:
                    return
                if json.dumps(entry, sort_keys=True) != before:
                    self.save()
                    self.audit("capacity_reconcile", entry.get("actor", "scheduler"), node,
                               entry["apply_state"] == "applied", result=entry)

    def project(self, row):
        """Add observed management fields without replacing native capacities."""
        node = row["node"]
        row["drain"] = {"manual_drained": self.manual_node_drained(node),
                        "manual_reason": self.state["nodes"].get(node, {}).get("reason"),
                        "native_drained": bool(set(row["state"].split("+")) & DRAIN)}
        entry = self.state["capacity"].get(node)
        if entry:
            row["capacity"] = {k: entry[k] for k in ("cpu_limit", "memory_limit_mib", "apply_state", "error") if k in entry}
            row["capacity"].update(actual_cpu=row["cpu"]["total"], actual_memory_mib=row["memory_mib"]["total"],
                                   applied=entry["apply_state"] == "applied"
                                   and row["cpu"]["total"] == entry["cpu_limit"]
                                   and row["memory_mib"]["total"] == entry["memory_limit_mib"])
        else:
            desired = self.configured_capacity.get(node, {})
            cpu, mem = row["cpu"]["total"], row["memory_mib"]["total"]
            row["capacity"] = {"cpu_limit": desired.get("cpu_limit"), "memory_limit_mib": desired.get("memory_limit_mib"),
                               "actual_cpu": cpu, "actual_memory_mib": mem,
                               "applied": bool(desired and (cpu, mem) == (desired["cpu_limit"], desired["memory_limit_mib"])),
                               "apply_state": "applied" if desired and (cpu, mem) == (desired["cpu_limit"], desired["memory_limit_mib"]) else "unknown"}
        for device in row["gpu"].get("devices", ()):
            device["manual_drained"] = self.manual_gpu_intent(node, device["index"])
            device["resume_pending"] = self.manual_gpu_drained(node, device["index"]) and not device["manual_drained"]
        return row
