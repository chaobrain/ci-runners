"""Serve CI submissions and administrator status requests on the CI socket."""
from __future__ import annotations

import asyncio

from scheduler import Scheduler
from compute_queries import query_status
from permission_client import PermissionClient
from submission_protocol import read_message, send_message

from .submitter import CISubmitter


class CIServer:
    def __init__(self, scheduler: Scheduler, permission_client=None):
        self.scheduler = scheduler
        self.socket_path = scheduler.config.ci_socket_path
        self.permission_client = permission_client if permission_client is not None else PermissionClient()
        self.submitter = CISubmitter(scheduler)

    async def handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request = await read_message(reader)
            if request is None:
                return
            kind = request["type"]
            if kind == "submit":
                workflow = await self.submitter.submit(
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
                # Same management authorization as the ordinary compute
                # socket; holding the CI socket is not an administrator role.
                await send_message(writer, await query_status(self.scheduler, self.permission_client, request))
            else:
                raise ValueError(f"unknown CI request: {kind!r}")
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
