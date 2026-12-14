"""Unprivileged compute on a shared login in the controller's local queue."""
import asyncio
import os
from pathlib import Path
import signal
import time


def _session_stat(pid):
    # /proc/<pid>/stat fields 3, 5, 6 and 22. The command can contain ')' and spaces.
    fields = Path(f"/proc/{pid}/stat").read_text(errors="replace").rsplit(")", 1)[1].split()
    return fields[0], int(fields[2]), int(fields[3]), int(fields[19])


async def SharedDirect_Start(command, job_id, memory, limit):
    """Start a worker in its own session. No user payload is sent until it is ready."""
    pipes = dict(start_new_session=True, stdin=asyncio.subprocess.PIPE,
                 stdout=asyncio.subprocess.PIPE, limit=limit)
    scope = f"ci-job-{job_id}-{os.getpid()}.scope"
    worker = None
    if Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        try:
            worker = await asyncio.create_subprocess_exec(
                "systemd-run", "--user", "--scope", "--quiet", f"--unit={scope}",
                "-p", f"MemoryMax={memory}M", *command, "--shared-scope", **pipes)
            if await asyncio.wait_for(worker.stdout.readline(), 5) != b"shared-ready\n":
                raise RuntimeError("user scope did not start")
        except (OSError, RuntimeError, TimeoutError, asyncio.CancelledError) as error:
            # The worker has no job spec yet. Never retry an executed user command.
            if worker is not None:
                worker.stdin.close()
                if worker.returncode is None:
                    try:
                        worker.kill()
                    except ProcessLookupError:
                        pass
                await worker.wait()
            if isinstance(error, asyncio.CancelledError):
                raise
            worker = None
    if worker is None:
        scope = None
        worker = await asyncio.create_subprocess_exec(*command, **pipes)
    try:
        _, group, session, started = _session_stat(worker.pid)
        if session != worker.pid or group != session:
            raise RuntimeError("shared worker did not start an independent session")
        return worker, started, scope
    except (OSError, RuntimeError):
        worker.stdin.close()
        await worker.wait()
        raise


def SharedDirect_MemoryLimited(scope, memory):
    """Check the actual cgroup, since systemd may accept an ineffective MemoryMax."""
    if not scope:
        return False
    try:
        for line in Path("/proc/self/cgroup").read_text().splitlines():
            if line.startswith("0::/"):
                group = Path("/sys/fs/cgroup") / line[4:]
                return group.name == scope and int((group / "memory.max").read_text()) <= memory * 1024**2
    except (OSError, ValueError):
        pass
    return False


def SharedDirect_Stop(session, started):
    """After worker exit, stop remaining groups in its session, including orphaned children."""
    def _session_groups():
        groups = {}
        for entry in os.listdir("/proc"):
            if not entry.isdecimal():
                continue
            pid = int(entry)
            try:
                if os.getsid(pid) != session:
                    continue
                state, group, sid, birth = _session_stat(pid)
            except (FileNotFoundError, ProcessLookupError):
                continue
            if sid == session and state not in ("Z", "X"):
                if birth < started or pid == session:
                    raise RuntimeError("shared worker session ID was reused")
                groups[group] = (pid, birth)
        return groups

    for sig in (signal.SIGTERM, signal.SIGKILL):
        groups = _session_groups()
        if not groups:
            return
        for group, (pid, birth) in groups.items():
            try:
                # A process may exit while /proc is being enumerated. Recheck the
                # member's start time, group and session immediately before signalling.
                if _session_stat(pid)[1:] == (group, session, birth):
                    os.killpg(group, sig)
            except (FileNotFoundError, ProcessLookupError):
                pass
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if not _session_groups():
                return
            time.sleep(0.05)
    raise RuntimeError("shared worker session still has running processes")
