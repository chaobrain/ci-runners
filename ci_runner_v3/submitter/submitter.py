#!/usr/bin/env python3
"""CI submitter and client for the in-process Slurm scheduler."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import signal
import socket
import sys
import tempfile
from contextlib import AsyncExitStack
from dataclasses import dataclass
from pathlib import Path

from ci_slurm_output import SlurmOutput
from compute_submitter import ComputeSubmitter
from submission_protocol import open_submission_socket
from scheduler import (
    JSON_LINE_LIMIT, Scheduler, SubmitterConfig, Workflow, WorkflowContext,
    collect_resource_status, device_feature, encode_message, load_submitter_config,
    path_component, read_message, send_message, slurm_resource_args,
)
from test_map_store import write_selection
from workflow_report import organize_report, validate_reporting


def device_filter_features(context: dict) -> frozenset[str]:
    labels = context.get("device_filter", [])
    if not isinstance(labels, list):
        raise ValueError("device_filter must be a list of device features")
    return frozenset(device_feature(label) for label in labels)


def workflow_id_prefix(context: dict) -> str:
    started_at = context["workflow_started_at"]
    if not re.fullmatch(r"[0-9]{8}-[0-9]{6}", started_at):
        raise ValueError("workflow_started_at must use YYYYMMDD-HHMMSS")
    repository = path_component(context["repository_name"])
    name = re.sub(r"[^A-Za-z0-9_.-]+", "-", context["workflow_name"]).strip("-.")
    return f"{started_at}-{repository}-{path_component(name)}"


@dataclass
class CISession:
    checkout: Path
    report_steps: list[dict]
    reporting: dict | None
    writer: asyncio.StreamWriter | None


class Submitter:
    """CI admission, client connection and reporting for the serve process."""

    def __init__(self, scheduler: Scheduler):
        self.config = scheduler.config
        self.scheduler = scheduler
        self.sessions: dict[str, CISession] = {}
        self.report_command_lock = asyncio.Lock()

    async def send_event(self, workflow: Workflow, message: dict) -> None:
        session = self.sessions.get(workflow.workflow_id)
        if session is None:
            return
        writer = session.writer
        if writer is not None:
            try:
                await send_message(writer, message)
            except (OSError, RuntimeError):
                session.writer = None
                writer.close()
        if message["type"] == "result":
            self.sessions.pop(workflow.workflow_id, None)
            if session.writer is not None:
                session.writer.close()

    async def prepare_source(self, workflow: Workflow) -> None:
        session = self.sessions[workflow.workflow_id]
        await asyncio.to_thread(prepare_repository_source, session.checkout, workflow.repository_source_dir)

    async def infrastructure_failure(self, workflow: Workflow, reason: str) -> None:
        await self.scheduler.cancel_workflow(workflow, reason)

    async def handle_submitter_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request = await read_message(reader)
            if request is None:
                return
            kind = request["type"]
            if kind == "submit":
                workflow = await self.enqueue_ci_task_list(
                    request["ci_task_list"], request["ci_workflow_context"], writer,
                )
                # The connection, not the one-shot stdin JSON, is held for
                # the whole workflow. Disconnecting it cancels that workflow.
                try:
                    while workflow.workflow_phase != "FINISHED":
                        message = await read_message(reader)
                        if message is None or message.get("type") == "cancel":
                            break
                finally:
                    if workflow.workflow_phase != "FINISHED":
                        await self.scheduler.cancel_workflow(workflow, "CI connection closed", kind="cancelled")
            elif kind == "status":
                # A fixed one-shot read operation, never a caller-supplied
                # Slurm command, task submission or state transition.
                if request != {"type": "status"}:
                    raise ValueError("status does not accept parameters")
                try:
                    snapshot = await collect_resource_status(self.scheduler.slurm)
                except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                    print(f"resource status query failed: {exc}", file=sys.stderr)
                    await send_message(writer, {"type": "status", "success": False,
                                                "error": "Slurm resource status unavailable"})
                else:
                    await send_message(writer, {"type": "status", "success": True, "snapshot": snapshot})
            else:
                raise ValueError(f"unknown submitter connection: {kind!r}")
        except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            try:
                await send_message(writer, {
                    "type": "result", "workflow_id": "", "success": False,
                    "report_dir": "", "job_count": 0, "errors": [str(exc)],
                })
            except OSError:
                pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def enqueue_ci_task_list(
        self, ci_task_list: list[dict], ci_workflow_context: dict, ci_return_stream: asyncio.StreamWriter,
    ) -> Workflow:
        if not isinstance(ci_task_list, list) or not ci_task_list:
            raise ValueError("CI task list is empty")
        task_ids = []
        for task in ci_task_list:
            task_ids.append(path_component(task["task_id"]))
            if not isinstance(task["command"], list) or not task["command"]:
                raise ValueError("CI task command is empty")
            if not all(isinstance(arg, str) for arg in task["command"]) or not task["command"][0]:
                raise ValueError("CI task command must contain a program and string arguments")
            slurm_resource_args(self.config, task["resources"])
        exclusive = any(task["resources"].get("exclusive") is True for task in ci_task_list)
        if exclusive and len(ci_task_list) != 1:
            raise ValueError("exclusive workflow must contain exactly one task")
        if len(set(task_ids)) != len(task_ids):
            raise ValueError("CI task IDs must be distinct")
        device_filter = device_filter_features(ci_workflow_context)
        checkout = Path(ci_workflow_context["ci_checkout_dir"]).resolve(strict=True)
        if not checkout.is_dir():
            raise ValueError("CI checkout is not a directory")
        repository_name = path_component(ci_workflow_context["repository_name"])
        reporting = validate_reporting(ci_task_list, ci_workflow_context, checkout)
        ci_task_list = [
            {**task, "pytest_event_file": task["reports"].get("pytest_events") if reporting is not None
             else "results/pytest-events.jsonl"}
            for task in ci_task_list
        ]
        context = WorkflowContext(workflow_id_prefix(ci_workflow_context), repository_name, device_filter)
        workflow = self.scheduler.register_workflow(
            source="ci", submitter="ci", context=context, tasks=ci_task_list, adapter=self,
        )
        self.sessions[workflow.workflow_id] = CISession(
            checkout, ci_workflow_context.get("workflow_report_steps", []), reporting, ci_return_stream,
        )
        await self.send_event(workflow, {
            "type": "submitted", "workflow_id": workflow.workflow_id, "report_dir": str(workflow.workflow_result_dir),
        })
        return workflow

    async def run_workflow_report_steps(self, workflow: Workflow, job_index_path: Path) -> None:
        # Legacy report scripts may install dependencies into the shared
        # controller Python. Serialize their complete command sequences only,
        # independently of scheduling and the scripts' own pip lock.
        async with self.report_command_lock:
            if not workflow.cancelled:
                await self.run_report_commands(workflow, job_index_path)

    async def run_report_commands(self, workflow: Workflow, job_index_path: Path) -> None:
        session = self.sessions[workflow.workflow_id]
        for step in session.report_steps:
            command = step["command"]
            await self.scheduler.log(workflow, "Generating workflow reports", event="report_step", state="RUNNING")
            env = {
                **os.environ, **step.get("env", {}),
                "CI_WORKFLOW_RESULT_DIR": str(workflow.workflow_result_dir),
                "CI_WORKFLOW_JOB_INDEX": str(job_index_path),
                "CI_WORKFLOW_ID": workflow.workflow_id,
            }
            try:
                process = await asyncio.create_subprocess_exec(
                    *command, cwd=session.checkout, env=env,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                )
                assert process.stdout is not None
                async for line in process.stdout:
                    await self.scheduler.log(workflow, line.decode(errors="replace").rstrip("\r\n"), event="report_output")
                exit_code = await process.wait()
                if exit_code:
                    workflow.add_error("report_command", f"report command {command!r} exited with {exit_code}",
                                       exit_code=exit_code)
                await self.scheduler.log(workflow, f"Report command exited with {exit_code}", event="report_step",
                                         state="FINISHED", exit_code=exit_code)
            except (OSError, ValueError, TypeError) as exc:
                workflow.add_error("report", f"report command {command!r}: {exc}")
                await self.scheduler.log(workflow, "Report command could not run", event="report_step", state="FAILED")

    async def finalize_reports(self, workflow: Workflow, index: list[dict]) -> None:
        session = self.sessions[workflow.workflow_id]
        try:
            if session.reporting is not None:
                groups = {task["task_id"]: task["group"] for task in workflow.tasks}
                for entry in index:
                    entry["group"] = groups[entry["task_id"]]
            job_index_path = workflow.workflow_result_dir / "job_index.json"
            job_index_path.write_text(json.dumps(index, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            if session.reporting is not None:
                await self.scheduler.log(workflow, "Generating workflow reports", event="report_step", state="RUNNING")
                summary = await asyncio.to_thread(
                    organize_report, workflow.workflow_result_dir, session.checkout,
                    workflow.tasks, index, session.reporting, cancelled=workflow.cancelled,
                )
                for error in summary["errors"]:
                    workflow.add_error("report", error)
                await self.scheduler.log(workflow, "Finished workflow reports", event="report_step", state="FINISHED",
                                         exit_code=int(bool(summary["errors"])))
            elif not workflow.cancelled:
                await self.run_workflow_report_steps(workflow, job_index_path)
        except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
            workflow.add_error("report", f"report processing failed: {exc}")

    async def serve_submitter(self, compute: ComputeSubmitter | None = None) -> None:
        endpoints = [(self.config.submitter_socket_path, self.handle_submitter_connection)]
        if compute is not None:
            if compute.socket_path.resolve() == self.config.submitter_socket_path.resolve():
                raise ValueError("compute and CI require separate sockets")
            endpoints.append((compute.socket_path, compute.handle_connection))
        for path, _ in endpoints:
            path.parent.mkdir(parents=True, exist_ok=True)
            if os.path.lexists(path):
                raise RuntimeError(f"submitter socket already exists: {path}")
        await self.scheduler.initialize()
        async with AsyncExitStack() as stack:
            servers = []
            for path, handler in endpoints:
                server = await open_submission_socket(path, handler)
                if not servers:
                    if compute is not None:
                        stack.callback(compute.close_pending_packages)
                    stack.push_async_callback(self.scheduler.shutdown)
                    if compute is not None:
                        stack.push_async_callback(compute.shutdown)
                # wait_closed also waits for connected clients. Release the
                # transports first, including idle and partially uploaded requests.
                stack.push_async_callback(server.wait_closed)
                stack.callback(server.abort_clients)
                stack.callback(server.close)
                servers.append(server)
            for server in servers:
                await server.start_serving()
            await self.scheduler.run()


def prepare_repository_source(ci_checkout_dir: Path, repository_source_dir: Path) -> None:
    if repository_source_dir.resolve().is_relative_to(ci_checkout_dir):
        raise ValueError("the staged source directory must not be inside its checkout")
    if os.path.lexists(repository_source_dir):
        raise FileExistsError(f"Workflow source already exists: {repository_source_dir}")
    repository_source_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=repository_source_dir.parent) as staging_dir:
        checkout = Path(staging_dir) / "checkout"
        # Collection on the controller can generate pytest-rewritten bytecode
        # retaining the controller's absolute source paths. Rebuild all Python
        # caches on the executor rather than transferring controller artifacts.
        shutil.copytree(ci_checkout_dir, checkout, symlinks=True,
                        ignore=shutil.ignore_patterns(".venv", "__pycache__", ".pytest_cache", "*.pyc", "*.pyo"))
        # The submitter starts preparation once for each reserved workflow ID.
        # Never remove an existing snapshot, even if a copy was interrupted.
        if os.path.lexists(repository_source_dir):
            raise FileExistsError(f"Workflow source already exists: {repository_source_dir}")
        checkout.rename(repository_source_dir)


def connect_submitter(config: SubmitterConfig) -> socket.socket:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        connection.connect(str(config.submitter_socket_path))
    except BaseException:
        connection.close()
        raise
    return connection


def query_resource_status(config: SubmitterConfig) -> dict:
    """Request the fixed snapshot through the existing local service socket."""
    with connect_submitter(config) as connection:
        connection.settimeout(60)
        connection.sendall(encode_message({"type": "status"}))
        with connection.makefile("rb") as stream:
            line = stream.readline(JSON_LINE_LIMIT + 1)
    if not line or len(line) > JSON_LINE_LIMIT:
        raise RuntimeError("Invalid resource status response")
    reply = json.loads(line)
    if not isinstance(reply, dict) or reply.get("type") != "status":
        raise RuntimeError("Submitter service does not support resource status; update the controller")
    if reply.get("success") is not True:
        raise RuntimeError("Slurm resource status unavailable")
    snapshot = reply.get("snapshot")
    if not isinstance(snapshot, dict) or snapshot.get("version") != 1:
        raise ValueError("Unsupported resource status version")
    return snapshot


def checked_report_dir(config: SubmitterConfig, message: dict) -> Path:
    report_dir = config.workflow_result_root / path_component(message["workflow_id"])
    if not report_dir.is_dir() or report_dir.resolve() != Path(message["report_dir"]).resolve():
        raise ValueError("unexpected workflow result directory")
    return report_dir


def write_actions_outputs(report_dir: Path) -> None:
    if path := os.environ.get("GITHUB_OUTPUT"):
        directory = str(report_dir)
        if "\n" in directory or "\r" in directory:
            raise ValueError("invalid workflow result directory")
        with open(path, "a", encoding="utf-8") as outputs:
            print(f"report_dir={directory}", file=outputs)
            for key, name in (("summary_report", "summary.json"), ("item_durations", "item_durations.json"),
                              ("artifacts_manifest", "artifacts.json"), ("coverage_report", "coverage.txt")):
                file = report_dir / name
                if file.is_file():
                    print(f"{key}={file}", file=outputs)


def submit_ci_task_list(config: SubmitterConfig, ci_task_list: list[dict], ci_workflow_context: dict,
                        output_format="jsonl") -> int:
    output = SlurmOutput(ci_task_list, ci_workflow_context) if output_format == "actions" else None

    def display(render, *args, **kwargs):
        try:
            render(*args, **kwargs)
        except (OSError, TypeError, ValueError, KeyError, AttributeError) as exc:
            # Presentation failures must not close the live connection and
            # accidentally cancel healthy compute jobs.
            print(f"submitter: output failed: {output.redact(exc)}", file=sys.stderr, flush=True)

    if output is not None:
        display(output.prepare)
    with connect_submitter(config) as connection:
        connection.sendall(encode_message({
            "type": "submit", "ci_task_list": ci_task_list, "ci_workflow_context": ci_workflow_context,
        }))
        with connection.makefile("rb") as stream:
            for line in stream:
                message = json.loads(line)
                # Persist at submission, even when a later task fails or is
                # cancelled. The client can do this with an already-running
                # controller; the socket protocol and daemon state need no change.
                if message.get("type") == "submitted" and "selection" in ci_workflow_context:
                    try:
                        report_dir = checked_report_dir(config, message)
                        write_selection(report_dir, ci_workflow_context["selection"])
                    except (OSError, ValueError, TypeError, KeyError) as error:
                        print(f"submitter: could not save selection.json: {error}", file=sys.stderr)
                if message.get("type") == "result":
                    if type(message.get("success")) is not bool:
                        raise ValueError("invalid workflow result status")
                    summary = {}
                    generic = "reporting" in ci_workflow_context
                    if output is not None or generic:
                        report_dir = None
                        if message.get("report_dir"):
                            report_dir = checked_report_dir(config, message)
                            try:
                                value = json.loads((report_dir / "summary.json").read_text(encoding="utf-8"))
                                if isinstance(value, dict):
                                    summary = value
                            except (OSError, ValueError):
                                pass
                        # An old daemon may accept the new request but not
                        # implement reporting. Verify this boundary without
                        # reprocessing any of the underlying reports.
                        if message["success"] and generic and (
                            report_dir is None or not isinstance(summary.get("tasks"), dict)
                            or summary.get("errors") != []
                            or not (report_dir / "item_durations.json").is_file()
                            or not (report_dir / "artifacts.json").is_file()
                        ):
                            message["success"] = False
                            message.setdefault("errors", []).append("3.1 workflow reports were not produced successfully")
                            line = encode_message(message)
                        elif message["success"] and report_dir is None:
                            raise ValueError("successful workflow result has no report directory")
                        if output is not None and report_dir is not None:
                            write_actions_outputs(report_dir)
                    if output is not None:
                        display(output.finish, message, summary=summary)
                    else:
                        sys.stdout.buffer.write(line)
                        sys.stdout.buffer.flush()
                    return 0 if message["success"] else 1
                if output is None:
                    sys.stdout.buffer.write(line)
                    sys.stdout.buffer.flush()
                else:
                    display(output.handle, message)
    print("submitter connection closed without a result", file=sys.stderr)
    return 1


async def run_submitter(config: SubmitterConfig, compute_config: Path | None = None) -> None:
    scheduler = Scheduler(config)
    compute = ComputeSubmitter(scheduler, compute_config) if compute_config is not None else None
    task = asyncio.create_task(Submitter(scheduler).serve_submitter(compute))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("submitter.toml"))
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--compute-config", type=Path, help="enable the compute socket using this configuration")
    commands.add_parser("status", help="read the resource snapshot from the Submitter service")
    submit = commands.add_parser("submit")
    submit.add_argument("--output-format", choices=("jsonl", "actions"), default="jsonl")
    args = parser.parse_args()
    try:
        config = load_submitter_config(args.config)
        if args.command == "serve":
            compute_config = args.compute_config
            adjacent = args.config.with_name("compute_submitter.toml")
            if compute_config is None and adjacent.is_file():
                compute_config = adjacent
            asyncio.run(run_submitter(config, compute_config))
        elif args.command == "status":
            print(json.dumps(query_resource_status(config), ensure_ascii=False))
        else:
            request = json.load(sys.stdin)
            return submit_ci_task_list(config, request["ci_task_list"], request["ci_workflow_context"], args.output_format)
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        print(f"submitter: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
