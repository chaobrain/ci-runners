#!/usr/bin/env python3
"""Submit CI shards and display workflow results through the controller's CI socket."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import sys
import tomllib

if not Path(__file__).with_name("submission_protocol.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "protocol"))
from ci_slurm_output import SlurmOutput
from submission_protocol import (
    ControllerPaths, JSON_LINE_LIMIT, Local_config_settings, Token_read, encode_message, path_component,
)
from test_map_store import write_selection


def connect_ci_server(config: ControllerPaths) -> socket.socket:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        connection.connect(str(config.ci_socket_path))
    except BaseException:
        connection.close()
        raise
    return connection


def query_ci_resource_status(config: ControllerPaths, pool="local") -> dict:
    """Request the fixed snapshot through the existing local service socket."""
    personal_config = os.environ.get("COMPUTE_SUBMITTER_CONFIG")
    config_path = Path(personal_config) if personal_config else Path.home() / ".config/compute/compute_submitter.toml"
    token = Token_read(Local_config_settings(config_path)["controller_host"])
    with connect_ci_server(config) as connection:
        connection.settimeout(60)
        request = {"type": "status", "token": token}
        if pool != "local":
            request["pool"] = path_component(pool)
        connection.sendall(encode_message(request))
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


def checked_report_dir(config: ControllerPaths, message: dict) -> Path:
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


def submit_ci_task_list(config: ControllerPaths, ci_task_list: list[dict], ci_workflow_context: dict,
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
    with connect_ci_server(config) as connection:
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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("submitter.toml"))
    commands = parser.add_subparsers(dest="command", required=True)
    status = commands.add_parser("status", help="read the administrator-only resource snapshot (requires ~/.netrc)")
    status.add_argument("--pool", default="local")
    submit = commands.add_parser("submit")
    submit.add_argument("--output-format", choices=("jsonl", "actions"), default="jsonl")
    args = parser.parse_args()
    try:
        with args.config.open("rb") as stream:
            settings = tomllib.load(stream)
        paths = ControllerPaths(Path(settings["core_root"]).expanduser().resolve())
        if args.command == "status":
            print(json.dumps(query_ci_resource_status(paths, args.pool), ensure_ascii=False))
            return 0
        request = json.load(sys.stdin)
        return submit_ci_task_list(paths, request["ci_task_list"], request["ci_workflow_context"], args.output_format)
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        print(f"ci_client: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
