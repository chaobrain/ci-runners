"""Forward user compute sessions between two Unix sockets."""
import argparse
import asyncio
import os
from pathlib import Path
import signal
import sys
import tomllib

if not Path(__file__).with_name("submission_protocol.py").is_file():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "protocol"))
from submission_protocol import open_submission_socket, send_message, socket_path

BUFFER_SIZE = 64 * 1024


async def copy_stream(reader, writer, first=None):
    chunk = first if first is not None else await reader.read(BUFFER_SIZE)
    while chunk:
        writer.write(chunk)
        await writer.drain()
        chunk = await reader.read(BUFFER_SIZE)
    writer.write_eof()


async def forward(client_reader, client_writer, controller_path):
    try:
        first = await client_reader.read(BUFFER_SIZE)
        if not first:
            return
        try:
            upstream_reader, upstream_writer = await asyncio.open_unix_connection(str(controller_path))
        except OSError as error:
            # The CLI finishes sending its JSON header before reading the reply.
            # Closing with the header still in flight can discard the error.
            while first and b"\n" not in first:
                first = await client_reader.read(BUFFER_SIZE)
            await send_message(client_writer, {"accepted": False, "error": f"compute controller unavailable: {error}"})
            return
        upload = asyncio.create_task(copy_stream(client_reader, upstream_writer, first))
        download = asyncio.create_task(copy_stream(upstream_reader, client_writer))
        try:
            completed, _ = await asyncio.wait((upload, download), return_when=asyncio.FIRST_COMPLETED)
            if upload in completed:
                # The client can finish sending the archive and still wait for output.
                await upload
            await download
        finally:
            for task in (upload, download):
                task.cancel()
            upstream_writer.close()
            await asyncio.gather(upload, download, return_exceptions=True)
            await upstream_writer.wait_closed()
    except ConnectionError:
        pass
    finally:
        client_writer.close()
        try:
            await client_writer.wait_closed()
        except ConnectionError:
            pass


async def serve(config_path):
    with config_path.open("rb") as stream:
        settings = tomllib.load(stream)
    listen = socket_path(settings, config_path)
    upstream = Path(settings["controller_socket_path"])
    if not upstream.is_absolute() or upstream.resolve() == listen.resolve():
        raise ValueError("controller_socket_path must be absolute and different from socket_path")
    listen.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    connections = set()

    async def handle(reader, writer):
        connection = asyncio.current_task()
        connections.add(connection)
        try:
            await forward(reader, writer, upstream)
        finally:
            connections.discard(connection)

    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    server = await open_submission_socket(listen, handle, limit=BUFFER_SIZE)
    try:
        loop.add_signal_handler(signal.SIGTERM, stopped.set)
        await server.start_serving()
        print(f"Listening on {listen}", file=sys.stderr, flush=True)
        await stopped.wait()
    finally:
        server.close()
        server.abort_clients()
        for task in connections:
            task.cancel()
        await asyncio.gather(*connections, return_exceptions=True)
        await server.wait_closed()
        loop.remove_signal_handler(signal.SIGTERM)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(os.environ.get(
        "COMPUTE_SUBMITTER_CONFIG", Path(__file__).with_name("compute_submitter.toml"))))
    args = parser.parse_args()
    try:
        asyncio.run(serve(args.config))
    except KeyboardInterrupt:
        pass
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f"local_server: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
