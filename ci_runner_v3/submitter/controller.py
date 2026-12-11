#!/usr/bin/env python3
"""Serve the local CI socket and optional TLS compute listener with one scheduler."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
import os
from pathlib import Path
import signal
import sys

from scheduler import ControllerConfig, Scheduler, load_controller_config
from ci.server import CIServer
from compute.server import ComputeServer
from submission_protocol import JSON_LINE_LIMIT, open_submission_socket


TLS_HANDSHAKE_TIMEOUT = 10
TLS_SHUTDOWN_TIMEOUT = 5


async def serve_submission_sockets(ci_server: CIServer, compute_server: ComputeServer | None = None) -> None:
    scheduler = ci_server.scheduler
    if compute_server is not None:
        ci_server.permission_client = compute_server.permission_client
    path = ci_server.socket_path
    path.parent.mkdir(parents=True, exist_ok=True)
    if os.path.lexists(path):
        raise RuntimeError(f"submitter socket already exists: {path}")
    await scheduler.initialize()
    async with AsyncExitStack() as stack:
        if compute_server is not None:
            stack.callback(compute_server.submitter.close_pending_packages)
        stack.push_async_callback(scheduler.shutdown)
        if compute_server is not None:
            stack.push_async_callback(compute_server.shutdown)

        def _controller_track_listener(server):
            # wait_closed also waits for connected clients. Release the
            # transports first, including idle and partially uploaded requests.
            stack.push_async_callback(server.wait_closed)
            stack.callback(server.abort_clients)
            stack.callback(server.close)
            return server

        ci_listener = await open_submission_socket(path, ci_server.handle_connection)
        servers = [_controller_track_listener(ci_listener)]
        if compute_server is not None:
            network = compute_server.network
            compute_listener = await asyncio.start_server(
                compute_server.handle_connection, network.listen_host, network.listen_port,
                ssl=network.tls_context, ssl_handshake_timeout=TLS_HANDSHAKE_TIMEOUT,
                ssl_shutdown_timeout=TLS_SHUTDOWN_TIMEOUT, limit=JSON_LINE_LIMIT, start_serving=False,
            )
            servers.append(_controller_track_listener(compute_listener))
        for server in servers:
            await server.start_serving()
        await scheduler.run()


async def run_controller(config: ControllerConfig, compute_config: Path | None = None) -> None:
    scheduler = Scheduler(config)
    compute_server = ComputeServer(scheduler, compute_config) if compute_config is not None else None
    task = asyncio.create_task(serve_submission_sockets(CIServer(scheduler), compute_server))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass


def start_controller(config_path: Path, compute_config: Path | None) -> int:
    try:
        config = load_controller_config(config_path)
        adjacent = config_path.with_name("compute_submitter.toml")
        if compute_config is None and adjacent.is_file():
            compute_config = adjacent
        asyncio.run(run_controller(config, compute_config))
        return 0
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        print(f"controller: {exc}", file=sys.stderr)
        return 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("submitter.toml"))
    parser.add_argument("--compute-config", type=Path, help="enable the TLS compute service using this configuration")
    args = parser.parse_args()
    return start_controller(args.config, args.compute_config)


if __name__ == "__main__":
    raise SystemExit(main())
