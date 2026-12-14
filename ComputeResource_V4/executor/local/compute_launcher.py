#!/usr/bin/python3 -I
"""Restricted system launcher. Install a separate root-owned copy as compute-launcher.

The privileged entry only manages named compute units. Paths, commands, task
inputs and environment are interpreted inside the unprivileged service.
"""
import json
import math
import os
from pathlib import Path
import pwd
import re
import shutil
import stat
import subprocess
import sys
import time


def Identity_Verify(identity, *, running=False):
    if (not isinstance(identity, dict) or set(identity) != {"linux_user", "uid", "gid", "groups"}
            or not isinstance(identity["linux_user"], str) or not isinstance(identity["groups"], list)
            or any(type(n) is not int or not 0 < n < 2**32-1
                   for n in (identity["uid"], identity["gid"], *identity["groups"]))):
        raise ValueError("missing or invalid task identity")
    account = pwd.getpwnam(identity["linux_user"])
    groups = set(identity["groups"]) - {identity["gid"]}
    if (account.pw_uid != identity["uid"] or account.pw_gid != identity["gid"]
            or groups != set(os.getgrouplist(account.pw_name, account.pw_gid)) - {account.pw_gid}):
        raise ValueError("task identity differs from node account")
    if running and (os.geteuid() != account.pw_uid or os.getegid() != account.pw_gid
                    or set(os.getgroups()) - {account.pw_gid} != groups):
        raise PermissionError("incorrect process identity")
    return account


def Launcher_Command():
    binary = shutil.which("compute-launcher")
    if not binary:
        raise RuntimeError("compute-launcher unavailable")
    return ["sudo", "-n", binary]


def Launcher_Request(request, timeout=30):
    result = subprocess.run(Launcher_Command(), input=json.dumps(request).encode(),
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if result.returncode:
        raise RuntimeError("compute launcher rejected " + request["operation"])
    return result.stdout


def _output_share(root, service_uid):
    """Grant access by descriptor, never by following a user-controlled path."""
    def _output_visit(directory):
        for name in os.listdir(directory):
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
            try:
                info = os.fstat(fd)
                folder = stat.S_ISDIR(info.st_mode)
                if (info.st_uid != os.geteuid() or (not folder and
                        (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1))):
                    raise PermissionError("unsafe or unowned result entry")
                if folder:
                    _output_visit(fd)
                access = "rwx" if folder else "r--"
                owner = "".join(c if info.st_mode & bit else "-"
                                for bit, c in ((0o400, "r"), (0o200, "w"), (0o100, "x")))
                acl = f"u::{owner},u:{service_uid}:{access},g::---,m::{access},o::---"
                subprocess.run(["/usr/bin/setfacl", "--set", acl, f"/proc/self/fd/{fd}"],
                               check=True, pass_fds=(fd,))
            finally:
                os.close(fd)
    fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _output_visit(fd)
    finally:
        os.close(fd)


def Launcher_Child(request):
    """Run only after systemd has switched to the exact account and group set."""
    account = Identity_Verify(request["identity"], running=True)
    output = Path(request["output"])
    if request["operation"] == "grant":
        _output_share(output, request["service_uid"])
        return 0
    if time.monotonic() >= request["deadline"]:
        print("timeout", flush=True)
        return 124
    os.chdir(request["source"])
    command, env = Compute_Command(request["python"], request["command"], request["env"],
                                   request["resources"], output, account)
    for name, value in request["inputs"].items():
        target = (output / name).resolve()
        if not target.is_relative_to(output.resolve()) or target == output.resolve():
            raise ValueError("invalid task input")
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(value, ensure_ascii=False) + "\n")
    if time.monotonic() >= request["deadline"]:
        print("timeout", flush=True)
        return 124
    # stdout is a private launch acknowledgement. User output goes to the log pipe.
    with subprocess.Popen(command, env=env, stdin=subprocess.DEVNULL, stdout=sys.stderr) as task:
        print("started", flush=True)
        code = task.wait()
    return code if code >= 0 else 128 - code


def Compute_Command(interpreter, argv, environment, resources, output, account):
    """Construct the unprivileged task environment without inheriting service credentials."""
    python = Path(interpreter)
    if not python.is_file() or not os.access(python, os.X_OK):
        raise PermissionError(f"compute interpreter is not executable: {python}")
    env = {"LANG": "C.UTF-8", **environment}
    env.update(HOME=account.pw_dir, LOGNAME=account.pw_name, USER=account.pw_name,
               PATH=str(python.parent) + os.pathsep + env.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
               CI_JOB_RESULT_DIR=str(output), CUDA_DEVICE_ORDER="PCI_BUS_ID",
               CUDA_VISIBLE_DEVICES=",".join(map(str, resources["cuda_device_ids"])))
    if (python.parent.parent / "pyvenv.cfg").is_file():
        env["VIRTUAL_ENV"] = str(python.parent.parent)
    command = list(argv)
    if command[0] in ("python", "python3"):
        command[0] = str(python)
    return command, env


def _unit_stop(unit):
    ctl = ["/usr/bin/systemctl", "--system"]
    subprocess.run([*ctl, "stop", unit], capture_output=True, timeout=15)
    response = subprocess.run([*ctl, "show", unit, "--property=LoadState,ActiveState,SubState"],
                              capture_output=True, text=True, timeout=5)
    state = dict(line.split("=", 1) for line in response.stdout.splitlines() if "=" in line)
    if (state.get("ActiveState") != "inactive" or state.get("SubState") != "dead"
            or (response.returncode and state.get("LoadState") != "not-found")):
        raise RuntimeError("cannot confirm compute unit stopped")


def Launcher_System(request):
    if os.geteuid() != 0 or not os.environ.get("SUDO_UID"):
        raise PermissionError("restricted launcher requires delegated service identity")
    operation = request["operation"]
    if operation == "probe":
        if (not Path("/run/systemd/system").is_dir() or not Path(__file__).with_suffix(".accounts.json").is_file()
                or not all(os.access("/usr/bin/" + name, os.X_OK) for name in ("setfacl", "systemctl", "systemd-run"))):
            raise RuntimeError("missing system manager or trusted accounts")
        print("compute_identity_v1")
        return 0
    unit = request["unit"]
    if not re.fullmatch(r"ci-job-[1-9][0-9]*-[1-9][0-9]*\.service", unit):
        raise ValueError("invalid compute unit")
    if operation == "stop":
        _unit_stop(unit)
        return 0
    if operation not in ("run", "grant"):
        raise ValueError("invalid compute operation")
    account = Identity_Verify(request["identity"])
    trusted = json.loads(Path(__file__).with_suffix(".accounts.json").read_bytes())
    entry = trusted.get(account.pw_name)
    caller = int(os.environ["SUDO_UID"])
    if (not entry or account.pw_uid in (0, caller) or entry["uid"] != account.pw_uid
            or entry["gid"] != account.pw_gid or set(entry["groups"]) - {account.pw_gid}
            != set(request["identity"]["groups"]) - {account.pw_gid}):
        raise PermissionError("unapproved execution identity")
    request["service_uid"] = caller
    cpus = request["resources"]["os_cpu_ids"]
    memory = request["resources"]["memory_limit"]
    if (not isinstance(cpus, list) or not cpus or any(type(n) is not int or n < 0 for n in cpus)
            or type(memory) is not int or memory <= 0):
        raise ValueError("invalid task resources")
    seconds = 120 if operation == "grant" else max(1, math.ceil(request["deadline"] - time.monotonic()))
    args = ["/usr/bin/systemd-run", "--system", "--quiet", "--wait", "--pipe", "--collect",
            "--service-type=exec", f"--unit={unit}", f"--uid={account.pw_uid}", f"--gid={account.pw_gid}",
            "-p", "NoNewPrivileges=yes", "-p", "KillMode=control-group", "-p", "TimeoutStopSec=5",
            "-p", f"RuntimeMaxSec={seconds + 2}", "-p", f"MemoryMax={memory}M",
            "-p", "AllowedCPUs=" + ",".join(map(str, cpus)),
            "/usr/bin/python3", "-I", str(Path(__file__).resolve()), "child"]
    return subprocess.run(args, input=json.dumps(request).encode(), cwd="/",
                          env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}).returncode


if __name__ == "__main__":
    try:
        payload = json.load(sys.stdin)
        if sys.argv[1:] == ["child"] and os.geteuid() != 0:
            sys.exit(Launcher_Child(payload))
        if len(sys.argv) == 1:
            sys.exit(Launcher_System(payload))
        sys.exit(1)
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Compute launcher: {error}", file=sys.stderr)
        sys.exit(1)
