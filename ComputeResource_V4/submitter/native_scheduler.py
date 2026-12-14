"""Institutional Slurm queues. The site, not the private scheduler, runs jobs."""
from __future__ import annotations

import asyncio
import base64
from collections import deque
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shlex
import tarfile
import tempfile

from archive_transfer import Archive_Extract
from allocation_ledger import utc_now
from slurm_config import Pool_MemoryMiB, Pool_SetCapacity
from submission_protocol import path_component

_TERMINAL = {"PASSED", "FAILED", "CANCELLED", "TIMEOUT", "INFRA_ERROR"}
_ERRORS = (OSError, ValueError, RuntimeError, TimeoutError, KeyError, TypeError, tarfile.TarError)


def Native_ssh_command(config, pool, *args):
    settings = config.native_pools[pool]
    return ["ssh", "-T", "-i", str(config.ssh_root / pool / "id_ed25519"),
            "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", settings.ssh_target,
            shlex.join([str(settings.executor_root / "executor/run.sh"), *args])]


class Native_Scheduler:
    """Manage independent pool admission, durable commitments and remote jobs."""

    def __init__(self, scheduler):
        self.scheduler = scheduler
        self.config = scheduler.config
        self.queues = {pool: deque() for pool in self.config.native_pools}
        self.root = self.config.core_root / "persistent/native_tasks"
        self.records = {}
        self.permission_client = None
        self.report_token_file = None
        if self.root.is_dir():
            for path in self.root.glob("*/*.json"):
                record = json.loads(path.read_text(encoding="utf-8"))
                self.records[(record["workflow_id"], record["task_id"])] = record

    def Scheduler_Reporter(self, client, token_file):
        self.permission_client = client
        self.report_token_file = Path(token_file).expanduser() if token_file else None

    def Scheduler_Enqueue(self, workflow):
        self.queues[workflow.context.pool].append(workflow.workflow_id)

    def Scheduler_Record(self, workflow_id, task_id):
        return self.records.get((workflow_id, task_id))

    def Workflow_Records(self, workflow):
        return [record for task in workflow.tasks
                if (record := self.Scheduler_Record(workflow.workflow_id, task["task_id"])) is not None]

    def Workflow_Index(self, workflow):
        return [self.Task_Snapshot(record) for record in self.Workflow_Records(workflow)
                if record["job_id"] is not None]

    def Task_Snapshot(self, record):
        usage = record.get("usage") or {}
        resources = record["resources"]
        result = self._task_result(record)
        state = record["state"]
        if record.get("cancel_requested") and not record["terminal"]:
            state = "CANCELLING"
        return {
            "pool": record["pool"], "task_id": record["task_id"],
            "job_id": record["job_id"], "executor_name": record["pool"] if record["job_id"] else "",
            "node": record.get("node"), "state": state,
            "requested_resources": {key: resources[key] for key in
                                    ("cpus", "gpus", "memory", "minutes", "partition", "gpu_type") if key in resources},
            "allocation": {"cpus": usage.get("cpus"), "gpus": sum(usage.get("gpus", {}).values()),
                           "memory_mib": usage.get("memory_mib")} if usage else {},
            "exit_code": record.get("exit_code"), "error": record.get("error"),
            "result_dir": str(result) if result is not None and result.is_dir() else None,
            "queue_seconds": record.get("queue_seconds"),
            "elapsed_seconds": usage.get("elapsed_seconds", record.get("progress", {}).get("elapsed_seconds")),
            "progress": record.get("progress", {}), "allocation_started_at": usage.get("started_at"),
            "allocation_ended_at": usage.get("ended_at"), "allocation_end_observed_at": record.get("ended_observed"),
            "worker_started_at": record.get("worker_started_at"),
            "deadline_epoch": None, "hard_deadline_epoch": None,
            "queue_reason": record.get("queue_reason") if state == "QUEUED" else None,
            "wait_reason": record.get("queue_reason") if state == "QUEUED" else None,
            "gpu_committed": usage.get("gpus", {}) if not record["terminal"] else {},
        }

    def Pool_Commitments(self, pool, partition):
        cpus = memory = gpus = 0
        for record in self.records.values():
            resources = record["resources"]
            if (record["pool"] == pool and record["source"] == "ci" and record["reserved"]
                    and resources["partition"] == partition):
                cpus += resources["cpus"]
                memory += Pool_MemoryMiB(resources["memory"])
                gpus += resources["gpus"]
        return {"cpus": cpus, "memory_mib": memory, "gpus": gpus}

    def Pool_Capacity(self, pool, partition, cpu_limit, memory_limit_mib, gpu_limit):
        if self.config.native_config_path is None:
            raise ValueError("institutional pool configuration is unavailable")
        value = Pool_SetCapacity(self.config.native_config_path, self.config.native_pools,
                                 pool, partition, cpu_limit, memory_limit_mib, gpu_limit)
        return {"type": "pool_capacity", "pool": pool, "partition": partition,
                "cpu_limit": value.cpus, "memory_limit_mib": value.memory_mib, "gpu_limit": value.gpus}

    async def Pool_Status(self, pool):
        configured = self.config.native_pools[pool]
        site, pending = await asyncio.gather(
            self.Scheduler_RPC(pool, {"type": "resources"}), self.Scheduler_Pending(pool),
            return_exceptions=True,
        )
        site = None if isinstance(site, Exception) else site
        pending_known = not isinstance(pending, Exception)
        pending = pending if pending_known else []
        partitions = {}
        for name, capacity in configured.partitions.items():
            committed = self.Pool_Commitments(pool, name)
            limit = {"cpus": capacity.cpus, "memory_mib": capacity.memory_mib, "gpus": capacity.gpus}
            partitions[name] = {"limit": limit, "committed": committed,
                                "remaining": {key: max(0, limit[key] - committed[key]) for key in limit},
                                "gpu_model": capacity.gpu_model, "ci": capacity.ci}
        jobs = []
        pending_tasks = {(row["workflow_id"], row["task_id"]) for row in pending}
        for row in pending:
            record = self.Scheduler_Record(row["workflow_id"], row["task_id"])
            if record is not None and record["pool"] == pool and not record["terminal"]:
                jobs.append({**row, "job_id": str(row["job_id"]), "state": "PENDING",
                             "partitions": [record["resources"]["partition"]]})
        for row in self.records.values():
            if (row["pool"] == pool and not row["terminal"] and row["job_id"] and row["state"] != "QUEUED"
                    and (row["workflow_id"], row["task_id"]) not in pending_tasks):
                jobs.append({"job_id": str(row["job_id"]), "state": row["state"],
                             "partitions": [row["resources"]["partition"]], "workflow_id": row["workflow_id"],
                             "task_id": row["task_id"]})
        return {"pool": pool, "observed_at": utc_now(), "partitions": partitions,
                "jobs": jobs, "nodes": (site or {}).get("nodes", []), "site": site,
                "executor_connected": site is not None, "pending_known": pending_known}

    async def Scheduler_Pending(self, pool):
        response = await self.Scheduler_RPC(pool, {"type": "pending_queue"})
        rows = response.get("jobs")
        if response.get("type") != "pending_queue" or not isinstance(rows, list):
            raise ValueError("invalid institutional Slurm queue")
        identities = set()
        for row in rows:
            if (not isinstance(row, dict) or set(row) != {"workflow_id", "task_id", "job_id", "reason"}
                    or type(row["job_id"]) is not int or row["job_id"] <= 0
                    or row["reason"] is not None and not isinstance(row["reason"], str)):
                raise ValueError("invalid institutional Slurm queue task")
            key = path_component(row["workflow_id"]), path_component(row["task_id"])
            if key in identities:
                raise ValueError("duplicate institutional Slurm queue task")
            identities.add(key)
        return rows

    async def Scheduler_Transfer(self, pool, *args, stdin=None, stdout=None, timeout=120):
        process = await asyncio.create_subprocess_exec(
            *Native_ssh_command(self.config, pool, *args),
            stdin=stdin if stdin is not None else asyncio.subprocess.DEVNULL,
            stdout=stdout if stdout is not None else asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE)
        try:
            output, error = await asyncio.wait_for(process.communicate(), timeout)
        except (asyncio.CancelledError, TimeoutError):
            if process.returncode is None:
                process.kill()
                await process.wait()
            raise
        if process.returncode:
            raise RuntimeError("institutional executor command failed: " + error.decode(errors="replace").strip()[:500])
        return output

    async def Scheduler_RPC(self, pool, request):
        with tempfile.TemporaryFile() as data:
            data.write(json.dumps(request, ensure_ascii=False).encode("utf-8"))
            data.seek(0)
            # Reconciliation can query both live jobs and accounting before
            # querying a recovered Job ID. Leave time for those site calls.
            output = await self.Scheduler_Transfer(pool, "rpc", stdin=data, timeout=150)
        result = json.loads(output)
        if not isinstance(result, dict):
            raise ValueError("invalid institutional executor response")
        if result.get("type") == "error":
            raise RuntimeError(result.get("error", "institutional executor refused request"))
        return result

    async def Scheduler_Run(self):
        self._resume_workflows()
        self.scheduler.start_background(self._report_usage())
        while True:
            for pool, queue in self.queues.items():
                while queue:
                    workflow = self.scheduler.workflows_by_id[queue.popleft()]
                    if workflow.cancelled or workflow.workflow_phase != "QUEUED":
                        continue
                    workflow.workflow_phase = "EXECUTING"
                    self.scheduler.start_background(self._run_workflow(workflow))
            await asyncio.sleep(self.config.poll_interval)

    async def Task_Cancel(self, workflow, task_id):
        record = self.Scheduler_Record(workflow.workflow_id, task_id)
        compute = workflow.compute_tasks.get(task_id)
        if record is not None and record["terminal"] or compute is not None and compute.quota_released:
            return
        if record is not None:
            self._update(record, cancel_requested=True)
        if compute is not None:
            compute.cancel_requested = True
            if record is None or not record.get("submitted_at") and record["job_id"] is None:
                self.scheduler.finish_unsubmitted_task(workflow, task_id, "CANCELLED")
        self.scheduler.append_event(workflow, "cancel_requested", task_id=task_id,
                                    job_id=record["job_id"] if record else None)

    async def Workflow_Cancel(self, workflow, reason, kind):
        if workflow.workflow_phase == "FINISHED":
            return
        if not workflow.cancelled:
            workflow.cancelled = True
            workflow.add_error(kind, reason)
            for task in workflow.tasks:
                await self.Task_Cancel(workflow, task["task_id"])
        if workflow.workflow_phase in {"REGISTERED", "QUEUED", "UPLOADING"}:
            workflow.submission_complete = True
            await self.Workflow_Finalize(workflow)

    async def Workflow_Finalize(self, workflow):
        if workflow.finalizing or workflow.workflow_phase == "FINISHED" or not workflow.submission_complete:
            return
        rows = self.Workflow_Records(workflow)
        if any(not row["terminal"] for row in rows):
            return
        if (workflow.source == "compute" and not workflow.journal_failed
                and not all(row.quota_released for row in workflow.compute_tasks.values())):
            return
        workflow.finalizing = True
        workflow.workflow_phase = "COLLECTING_REPORTS"
        if any(row.get("report_state") == "FAILED" for row in rows):
            workflow.report_states[workflow.context.pool] = "FAILED"
        elif any(row.get("report_state") == "COLLECTED" for row in rows):
            workflow.report_states[workflow.context.pool] = "COLLECTED"
        await self.scheduler.finalize_workflow(workflow)

    async def Console_Boundaries(self, workflow):
        ends = {}
        for record in self.Workflow_Records(workflow):
            if record["job_id"] is None:
                continue
            end = record.get("console_offset", 0)
            if not record["terminal"]:
                try:
                    message = await self.Scheduler_RPC(record["pool"], self._request(record, "console", offset=end))
                    end = max(end, message.get("end_offset", end + len(base64.b64decode(message.get("data", "")))))
                except _ERRORS:
                    pass
            ends[record["job_id"]] = end
        return ends

    def _update(self, record, **fields):
        data = {**record, **fields}
        key = (data["workflow_id"], data["task_id"])
        if key in self.records and data == record:
            return
        directory = self.root / path_component(data["workflow_id"])
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = directory / (path_component(data["task_id"]) + ".json")
        temporary = None
        try:
            with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=directory, delete=False) as stream:
                temporary = Path(stream.name)
                json.dump(data, stream, ensure_ascii=False, allow_nan=False)
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(path)
            self.scheduler.sync_directory(directory)
            self.scheduler.sync_directory(self.root)
            self.scheduler.sync_directory(self.root.parent)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        record.update(fields)
        self.records[(record["workflow_id"], record["task_id"])] = record

    def _new_record(self, workflow, task):
        record = {"pool": workflow.context.pool, "workflow_id": workflow.workflow_id,
                  "task_id": task["task_id"], "user": workflow.submitter, "source": workflow.source,
                  "resources": task["resources"], "result_root": str(workflow.workflow_result_dir),
                  "job_id": None, "terminal": False, "reserved": False,
                  "state": "PREPARING" if workflow.source == "compute" else "WAITING",
                  "cancel_requested": False, "console_offset": 0, "report_state": None,
                  "usage_reported": False, "cleanup_done": False}
        self._update(record)
        return record

    def _request(self, record, operation, **fields):
        request = {"type": operation, "workflow_id": record["workflow_id"], "task_id": record["task_id"]}
        if record["job_id"] is not None:
            request["job_id"] = record["job_id"]
        return {**request, **fields}

    def _task_result(self, record):
        if record["job_id"] is not None:
            return Path(record["result_root"]) / path_component(record["pool"]) / str(record["job_id"])
        return None

    def _try_reserve(self, record):
        requested = record["resources"]
        capacity = self.config.native_pools[record["pool"]].partitions[requested["partition"]]
        used = self.Pool_Commitments(record["pool"], requested["partition"])
        if (used["cpus"] + requested["cpus"] > capacity.cpus
                or used["memory_mib"] + Pool_MemoryMiB(requested["memory"]) > capacity.memory_mib
                or used["gpus"] + requested["gpus"] > capacity.gpus):
            return False
        self._update(record, reserved=True, state="SUBMITTING", submitted_at=utc_now())
        return True

    async def _state(self, workflow, record, **fields):
        old = record["state"]
        old_reason = record.get("queue_reason")
        self._update(record, **fields)
        compute = workflow.compute_tasks.get(record["task_id"])
        if compute is not None:
            compute.state = record["state"]
            compute.job_id = record["job_id"]
            compute.error = record.get("error")
        if record["job_id"] is not None and record["job_id"] not in workflow.slurm_job_ids:
            workflow.slurm_job_ids.append(record["job_id"])
        if (record["state"] != old or old_reason != record.get("queue_reason")
                or "job_id" in fields or fields.get("terminal")):
            try:
                self.scheduler.append_event(workflow, "task_state", task_id=record["task_id"],
                                            job_id=record["job_id"], state=record["state"],
                                            executor_name=record["pool"] if record["job_id"] else "",
                                            exit_code=record.get("exit_code"), error=record.get("error"))
            except OSError as exc:
                if not workflow.journal_failed:
                    workflow.add_error("infrastructure", f"cannot record institutional task state: {exc}")
                workflow.journal_failed = True
            await self.scheduler.log(workflow, f"{record['task_id']}: {record['state']}",
                                     event="job_state", job=self.Task_Snapshot(record))

    async def _unsubmitted(self, workflow, record, state, reason=None):
        await self._state(workflow, record, state=state, terminal=True, reserved=False, error=reason)
        compute = workflow.compute_tasks.get(record["task_id"])
        if compute is not None and not compute.quota_released:
            self.scheduler.finish_unsubmitted_task(workflow, record["task_id"], state, reason,
                                                   tolerate_journal_failure=True)
        if state != "PASSED":
            workflow.add_error("task", reason or f"{record['task_id']}: {state.lower()}",
                               task_id=record["task_id"], state=state)

    async def _run_workflow(self, workflow):
        rows = [self._new_record(workflow, task) for task in workflow.tasks]
        attempted = False
        try:
            await workflow.adapter.prepare_source(workflow)
            workflow.source_prepared = True
            if not workflow.cancelled:
                from scheduler import archive_repository
                with tempfile.TemporaryFile() as archive:
                    await asyncio.to_thread(archive_repository, workflow.repository_source_dir, archive)
                    attempted = True
                    await self.Scheduler_Transfer(workflow.context.pool, "receive-source",
                                                  workflow.source_name, workflow.workflow_id, stdin=archive)
        except _ERRORS as exc:
            workflow.add_error("infrastructure", f"source preparation/transfer failed: {exc}")
            for row in rows:
                await self._unsubmitted(workflow, row, "FAILED", "institutional source preparation failed")
        else:
            if workflow.source == "compute":
                async def submit():
                    for task, row in zip(workflow.tasks, rows):
                        await self._submit_task(workflow, task, row)

                try:
                    await self.scheduler.Compute_SubmitBatch(workflow, submit)
                except _ERRORS as exc:
                    for row in rows:
                        if not row["terminal"] and not row.get("submitted_at"):
                            cancelled = workflow.cancelled or row["cancel_requested"]
                            await self._unsubmitted(workflow, row, "CANCELLED" if cancelled else "FAILED",
                                                    None if cancelled else str(exc))
                for row in rows:
                    if not row["terminal"] and not row.get("submitted_at"):
                        await self._unsubmitted(workflow, row, "CANCELLED")
                await asyncio.gather(*(self._monitor(workflow, row) for row in rows if not row["terminal"]))
            else:
                await asyncio.gather(*(self._run_task(workflow, task, row)
                                       for task, row in zip(workflow.tasks, rows)))
        if attempted and all(row["job_id"] is None or row.get("report_state") == "COLLECTED" for row in rows):
            try:
                await self.Scheduler_Transfer(workflow.context.pool, "cleanup-source", workflow.workflow_id)
            except _ERRORS:
                self.scheduler.log_service("warning", "institutional source cleanup failed")
        workflow.submission_complete = True
        await self.Workflow_Finalize(workflow)

    async def _run_task(self, workflow, task, record):
        while not record["reserved"]:
            if workflow.journal_failed or workflow.cancelled or record["cancel_requested"]:
                await self._unsubmitted(workflow, record, "FAILED" if workflow.journal_failed else "CANCELLED")
                return
            if self._try_reserve(record):
                break
            await asyncio.sleep(self.config.poll_interval)
        await self._submit_task(workflow, task, record)
        if not record["terminal"]:
            await self._monitor(workflow, record)

    async def _submit_task(self, workflow, task, record):
        compute = workflow.compute_tasks.get(record["task_id"])
        if workflow.journal_failed:
            await self._unsubmitted(workflow, record, "FAILED", "workflow journal unavailable")
            return
        if workflow.cancelled or record["cancel_requested"] or (compute is not None and compute.cancel_requested):
            await self._unsubmitted(workflow, record, "CANCELLED")
            return
        await self._state(workflow, record, state="SUBMITTING", submitted_at=record.get("submitted_at") or utc_now())
        if workflow.journal_failed or workflow.cancelled or record["cancel_requested"]:
            await self._unsubmitted(workflow, record, "FAILED" if workflow.journal_failed else "CANCELLED")
            return
        request = self._request(record, "task", command=task["command"], env=task.get("env", {}),
                                resources=record["resources"], source=workflow.source,
                                python_path=workflow.context.python_path, task_inputs=task.get("task_inputs", {}),
                                pytest_event_file=task.get("pytest_event_file", "results/pytest-events.jsonl"))
        if compute is not None:
            request["compute_user"] = workflow.submitter
        try:
            response = await self.Scheduler_RPC(record["pool"], request)
            if (response.get("workflow_id"), response.get("task_id")) != (record["workflow_id"], record["task_id"]):
                raise ValueError("institutional task identity mismatch")
            if response.get("state") == "NOT_SUBMITTED" and response.get("submission_known"):
                await self._unsubmitted(workflow, record,
                                        "CANCELLED" if record["cancel_requested"] else "FAILED",
                                        response.get("error", "sbatch refused"))
                return
            if response.get("job_id") is not None:
                await self._bind(workflow, record, response)
                return
        except _ERRORS:
            pass  # An absent reply is not permission to submit again.
        if record["job_id"] is None:
            await self._state(workflow, record, state="RECONCILING")

    async def _bind(self, workflow, record, response):
        job_id = response["job_id"]
        if type(job_id) is not int or job_id <= 0 or record["job_id"] not in (None, job_id):
            raise ValueError("invalid institutional Job ID")
        if (response.get("workflow_id"), response.get("task_id")) != (record["workflow_id"], record["task_id"]):
            raise ValueError("institutional task identity mismatch")
        if record["job_id"] is None:
            await self._state(workflow, record, job_id=job_id, state="QUEUED")
            self.scheduler.allocation_ledger.note_allocation(
                workflow.workflow_id, record["task_id"], pool=record["pool"], source=record["source"],
                user=record["user"], job_id=job_id, node=None, observed_at=utc_now(),
                start_confirmed=False, end_confirmed=False, release_confirmed=False)

    async def _monitor(self, workflow, record):
        while not record["terminal"]:
            try:
                request = self._request(record, "query_task")
                if record["job_id"] is None:
                    request["settle_submission"] = True
                response = await self.Scheduler_RPC(record["pool"], request)
                if (response.get("workflow_id"), response.get("task_id")) != (record["workflow_id"], record["task_id"]):
                    raise ValueError("institutional task identity mismatch")
                if response.get("job_id") is not None:
                    await self._bind(workflow, record, response)
                if response.get("type") == "done" and record["job_id"] is not None:
                    await self._finish_job(workflow, record, response)
                    break
                state = response.get("state", "UNKNOWN")
                if state == "NOT_SUBMITTED" and response.get("submission_refused"):
                    await self._unsubmitted(workflow, record, "CANCELLED" if record["cancel_requested"] else "FAILED",
                                            response.get("error", "submission refused"))
                    return
                if record["job_id"] is not None:
                    if record.get("cancel_requested") or workflow.cancelled:
                        if not record.get("cancel_sent"):
                            cancelled = await self.Scheduler_RPC(record["pool"], self._request(record, "cancel_task"))
                            if cancelled.get("type") == "cancel_requested":
                                self._update(record, cancel_sent=True, cancel_requested=True)
                    try:
                        await self._console(workflow, record)
                    except _ERRORS:
                        pass
                if state in {"RUNNING", "COMPLETING", "SUSPENDED"}:
                    mapped = "RUNNING"
                    if not record.get("started"):
                        elapsed = max(0, (datetime.now(timezone.utc) -
                                          datetime.fromisoformat(record["submitted_at"])).total_seconds())
                        self._update(record, started=True, queue_seconds=round(elapsed, 1))
                elif state in {"PENDING", "CONFIGURING"}:
                    mapped = "QUEUED"
                else:
                    mapped = "RECONCILING" if record["job_id"] is None else "UNKNOWN"
                await self._state(workflow, record, state=mapped, node=response.get("node"),
                                  progress=response.get("progress", {}),
                                  queue_reason=response.get("queue_reason") if state == "PENDING" else None,
                                  usage=None if mapped == "QUEUED" else response.get("usage") or record.get("usage"))
                if record["progress"]:
                    await workflow.adapter.send_event(workflow, {"type": "progress", "workflow_id": workflow.workflow_id,
                                                                "jobs": [self.Task_Snapshot(record)]})
            except _ERRORS:
                if not record["terminal"]:
                    await self._state(workflow, record, state="RECONCILING" if record["job_id"] is None else "UNKNOWN")
            if not record["terminal"]:
                await asyncio.sleep(self.config.poll_interval)
        if record["job_id"] is not None:
            await self._report_task(workflow, record)

    async def _console(self, workflow, record):
        offset = record.get("console_offset", 0)
        response = await self.Scheduler_RPC(record["pool"], self._request(record, "console", offset=offset))
        data = base64.b64decode(response["data"], validate=True)
        if not data:
            return
        if response.get("offset") != offset:
            raise ValueError("invalid institutional console offset")
        folder = self._task_result(record)
        folder.mkdir(parents=True, exist_ok=True)
        # The offset is durable. A previous interrupted append must not duplicate bytes.
        fd = os.open(folder / "console.log", os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "a+b") as stream:
            stream.truncate(offset)
            stream.write(data)
        self._update(record, console_offset=offset + len(data))
        await workflow.adapter.send_event(workflow, {"type": "console", "workflow_id": workflow.workflow_id,
            "task_id": record["task_id"], "job_id": record["job_id"], "offset": offset,
            "data": response["data"]})

    async def _finish_job(self, workflow, record, response):
        code, _, sig = str(response["exit_code"]).partition(":")
        exit_code = int(code) or (128 + int(sig) if sig and int(sig) else 0)
        state = response["state"]
        conclusion = ("PASSED" if state == "COMPLETED" and exit_code == 0 else
                      "CANCELLED" if state == "CANCELLED" else "TIMEOUT" if state in {"TIMEOUT", "DEADLINE"} else
                      "FAILED" if state in {"COMPLETED", "FAILED", "OUT_OF_MEMORY"} else "INFRA_ERROR")
        try:
            await self._console(workflow, record)
        except _ERRORS:
            pass
        await self._state(workflow, record, terminal=True, reserved=False, state=conclusion,
                          exit_code=exit_code, error=None if conclusion == "PASSED" else state,
                          node=response.get("node"), usage=response.get("usage"),
                          progress=response.get("progress", record.get("progress", {})),
                          ended_observed=utc_now())
        try:
            self._ledger_record(record)
        except OSError as exc:
            # Native terminal facts are already durable. Keep the usage
            # record for the reporter to persist and retry independently.
            workflow.add_error("infrastructure", f"institutional allocation journal unavailable: {exc}")
        self.scheduler.release_task_quota(workflow, record["task_id"])
        if conclusion != "PASSED":
            workflow.add_error("task", f"{record['task_id']}: {state}", task_id=record["task_id"], state=conclusion)

    def _ledger_record(self, record):
        usage = record.get("usage") or {}
        def normalized(value):
            if not value or value in {"Unknown", "None", "N/A"}:
                return None
            try:
                stamp = datetime.fromisoformat(value)
                return stamp.astimezone(timezone.utc).isoformat()
            except (TypeError, ValueError, OSError, OverflowError):
                return None
        start, end = normalized(usage.get("started_at")), normalized(usage.get("ended_at"))
        self.scheduler.allocation_ledger.note_allocation(
            record["workflow_id"], record["task_id"], pool=record["pool"], source=record["source"],
            user=record["user"], job_id=record["job_id"], node=record.get("node"),
            cpus=usage.get("cpus"), gpu_model_counts=usage.get("gpus"),
            memory_mib=usage.get("memory_mib"), elapsed_seconds=usage.get("elapsed_seconds"),
            started_at=start, ended_at=end, start_confirmed=start is not None, end_confirmed=end is not None,
            end_observed_at=record.get("ended_observed"), release_confirmed=record["terminal"],
            never_allocated=bool(usage and usage.get("cpus") == 0 and usage.get("elapsed_seconds") == 0))

    async def _report_task(self, workflow, record):
        if record["report_state"] != "COLLECTED":
            for attempt in range(self.config.report_retry_attempts):
                try:
                    with tempfile.TemporaryFile() as archive:
                        await self.Scheduler_Transfer(record["pool"], "send-report", record["workflow_id"],
                                                      record["task_id"], stdout=archive)
                        archive.seek(0)
                        target = self._task_result(record)
                        target.parent.mkdir(parents=True, exist_ok=True)
                        with tempfile.TemporaryDirectory(dir=target.parent) as temp:
                            staging = Path(temp) / "archive"
                            staging.mkdir()
                            await asyncio.to_thread(Archive_Extract, archive, staging)
                            entries = list(staging.iterdir())
                            if len(entries) != 1 or entries[0].name != str(record["job_id"]) or not entries[0].is_dir() or entries[0].is_symlink():
                                raise ValueError("invalid institutional report archive")
                            # Sync the verified result before acknowledging
                            # remote deletion; never open archived links.
                            await asyncio.to_thread(self._sync_report, entries[0])
                            previous = Path(temp) / "previous"
                            if os.path.lexists(target):
                                if target.is_symlink() or not target.is_dir():
                                    raise ValueError("invalid institutional result directory")
                                target.rename(previous)
                            try:
                                entries[0].rename(target)
                            except OSError:
                                if previous.exists():
                                    previous.rename(target)
                                raise
                            self.scheduler.sync_directory(target.parent)
                    self._update(record, report_state="COLLECTED")
                    break
                except _ERRORS:
                    if attempt + 1 < self.config.report_retry_attempts:
                        await asyncio.sleep(self.config.report_retry_interval)
            else:
                self._update(record, report_state="FAILED")
                workflow.add_error("report", f"{record['task_id']}: institutional report transfer failed")
                return
        if not record["cleanup_done"]:
            try:
                await self.Scheduler_Transfer(record["pool"], "cleanup", record["workflow_id"], record["task_id"])
                self._update(record, cleanup_done=True)
            except _ERRORS:
                self.scheduler.log_service("warning", "institutional result cleanup failed")

    def _sync_report(self, root):
        for directory, _, files in os.walk(root, topdown=False, followlinks=False):
            for name in files:
                path = Path(directory) / name
                if path.is_symlink():
                    continue
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            self.scheduler.sync_directory(Path(directory))

    async def _report_usage(self):
        while True:
            for record in tuple(self.records.values()):
                if not record["terminal"] or not record["job_id"] or record["usage_reported"]:
                    continue
                try:
                    if record.get("usage") is None:
                        if record["pool"] not in self.config.native_pools:
                            continue
                        response = await self.Scheduler_RPC(record["pool"], self._request(record, "query_task"))
                        if response.get("type") != "done" or response.get("usage") is None:
                            continue
                        if any(response.get(key) != record[key] for key in ("workflow_id", "task_id", "job_id")):
                            raise ValueError("institutional accounting task identity mismatch")
                        self._update(record, usage=response["usage"], node=response.get("node"))
                    self._ledger_record(record)
                    if self.permission_client is None or self.report_token_file is None:
                        continue
                    token = self.report_token_file.read_text(encoding="utf-8").strip()
                    usage = record["usage"]
                    payload = {key: record[key] for key in ("user", "source", "pool", "workflow_id", "task_id", "job_id")}
                    payload.update(resources={key: usage[key] for key in ("cpus", "memory_mib", "gpus")},
                                   elapsed_seconds=usage["elapsed_seconds"])
                    await self.permission_client.report_usage(token, payload)
                    self._update(record, usage_reported=True)
                except _ERRORS:
                    self.scheduler.log_service("warning", "institutional usage report pending")
            await asyncio.sleep(self.config.poll_interval)

    def _resume_workflows(self):
        """Watch old submitted jobs; never replay a pre-restart submission."""
        from scheduler import ComputeTask, Workflow, WorkflowContext
        from compute.submitter import ComputeSubmission
        for directory in self.config.workflow_result_root.iterdir():
            journal = directory / "scheduler.jsonl"
            if not journal.is_file() or directory.is_symlink():
                continue
            with journal.open(encoding="utf-8") as stream:
                try:
                    registration = json.loads(stream.readline())
                except ValueError:
                    continue
                if not isinstance(registration, dict) or registration.get("event") != "registered":
                    continue
                pool = registration.get("pool", "local")
                if pool not in self.config.native_pools:
                    continue
                events = []
                for line in stream:
                    try:
                        events.append(json.loads(line))
                    except ValueError:
                        break
            if any(event.get("event") == "finished" for event in events):
                continue
            workflow_id = registration["workflow_id"]
            if workflow_id in self.scheduler.workflows_by_id:
                continue
            tasks = [{"task_id": task_id, "resources": registration["task_resources"][task_id]}
                     for task_id in registration["task_ids"]]
            workflow = Workflow(
                workflow_id, registration["source"], registration["submitter"],
                WorkflowContext("recovered", "", pool=pool), tasks,
                self.config.repository_source_root / workflow_id,
                Path(registration.get("result_dir", directory)),
                ComputeSubmission(self.scheduler) if registration["source"] == "compute" else _Recovered_Adapter(self.scheduler),
                directory, delivery=registration.get("delivery"),
            )
            workflow.workflow_phase = "EXECUTING"
            workflow.source_prepared = workflow.repository_source_dir.is_dir()
            if workflow.source == "compute":
                released = {event.get("task_id") for event in events if event.get("event") == "task_released"}
                workflow.compute_tasks = {task["task_id"]: ComputeTask(quota_released=task["task_id"] in released)
                                          for task in tasks}
                self.scheduler.recovered_workflows.pop(workflow_id, None)
            self.scheduler.workflows_by_id[workflow_id] = workflow
            self.scheduler.start_background(self._resume_workflow(workflow))

    async def _resume_workflow(self, workflow):
        async def resume(task):
            record = self.Scheduler_Record(workflow.workflow_id, task["task_id"])
            if record is None:
                record = self._new_record(workflow, task)
            if not record.get("submitted_at") and record["job_id"] is None and not record["terminal"]:
                await self._unsubmitted(workflow, record, "CANCELLED", "controller restarted before submission")
                return
            if record["terminal"]:
                await self._state(workflow, record, **record)
                self.scheduler.release_task_quota(workflow, record["task_id"])
                if record["job_id"] is not None:
                    try:
                        self._ledger_record(record)
                    except OSError as exc:
                        workflow.add_error("infrastructure", f"institutional allocation journal unavailable: {exc}")
                    await self._report_task(workflow, record)
            else:
                await self._state(workflow, record, **record)
                await self._monitor(workflow, record)
        await asyncio.gather(*(resume(task) for task in workflow.tasks))
        workflow.submission_complete = True
        rows = self.Workflow_Records(workflow)
        if all(row["job_id"] is None or row.get("report_state") == "COLLECTED" for row in rows):
            try:
                await self.Scheduler_Transfer(workflow.context.pool, "cleanup-source", workflow.workflow_id)
            except _ERRORS:
                pass
        await self.Workflow_Finalize(workflow)


class _Recovered_Adapter:
    """A restarted controller recovers files/accounting without replaying CI."""

    def __init__(self, scheduler):
        self.scheduler = scheduler

    async def send_event(self, workflow, message):
        pass

    async def infrastructure_failure(self, workflow, reason):
        await self.scheduler.cancel_workflow(workflow, reason)

    async def finalize_reports(self, workflow, index):
        from compute.report import write_job_index
        if workflow.source == "ci":
            workflow.add_error("infrastructure", "controller restarted during CI; raw job reports retained")
        write_job_index(workflow, index)
