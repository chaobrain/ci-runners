#!/usr/bin/python3 -I
"""Restricted system launcher. Install a separate root-owned copy as compute-launcher.

The privileged entry only manages named compute units. Paths, commands, task
inputs and environment are interpreted inside the unprivileged service.
"""
import errno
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


def Identity_Verify(identity, *, ci=False, running=False):
    """Personal jobs use the node's groups. Only the dedicated CI identity pins them."""
    fields = {"linux_user", "uid", "gid"}
    if ci:
        fields.add("groups")
    if (not isinstance(identity, dict) or set(identity) != fields
            or not isinstance(identity["linux_user"], str)
            or any(type(n) is not int or not 0 < n < 2**32-1 for n in (identity["uid"], identity["gid"]))):
        raise ValueError("missing or invalid task identity")
    account = pwd.getpwnam(identity["linux_user"])
    if (account.pw_name != identity["linux_user"] or account.pw_uid != identity["uid"]
            or account.pw_gid != identity["gid"]):
        raise ValueError("task identity differs from node account")
    if running and (os.geteuid() != account.pw_uid or os.getegid() != account.pw_gid):
        raise PermissionError("incorrect process identity")
    if ci:
        groups = identity["groups"]
        if not isinstance(groups, list) or any(type(n) is not int or not 0 < n < 2**32-1 for n in groups):
            raise ValueError("invalid CI groups")
        expected = set(groups) - {account.pw_gid}
        if set(os.getgrouplist(account.pw_name, account.pw_gid)) - {account.pw_gid} != expected:
            raise ValueError("CI groups differ from node account")
        if running and set(os.getgroups()) - {account.pw_gid} != expected:
            raise PermissionError("incorrect CI process groups")
    return account


_SYSTEM_ENV = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}
_ACCOUNTS = Path(__file__).with_suffix(".accounts.json")
_GPU_POLICY = Path(__file__).with_suffix(".gpu.json")
_GPU_ROOT = Path("/proc/driver/nvidia/gpus")
_GPU_CONTROL = ("/dev/nvidiactl", "/dev/nvidia-uvm")


def Launcher_Command(*, isolated=False):
    if isolated:
        return ["/usr/bin/sudo", "-n", "/usr/local/bin/compute-launcher"]
    binary = shutil.which("compute-launcher")
    if not binary:
        raise RuntimeError("compute-launcher unavailable")
    return ["sudo", "-n", binary]


def Launcher_Request(request, timeout=30, *, isolated=False):
    command = Launcher_Command(isolated=True) if isolated else Launcher_Command()
    result = subprocess.run(command, input=json.dumps(request).encode(), env=_SYSTEM_ENV if isolated else None,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if result.returncode:
        if isolated and request["operation"] == "gpu_probe":
            reason = result.stderr.decode(errors="replace").strip()[-512:]
            raise RuntimeError(f"GPU probe rejected ({reason})")
        raise RuntimeError("compute launcher rejected " + request["operation"])
    return result.stdout


def _gpu_inventory():
    """Read the driver's UUID and device minor together, in CUDA PCI order."""
    inventory = {}
    for device in _GPU_ROOT.iterdir():
        fields = {}
        for line in (device / "information").read_text().splitlines():
            key, _, value = line.partition(":")
            fields[key.strip()] = value.strip()
        pci = fields["Bus Location"].lower()
        uuid = fields["GPU UUID"]
        minor = int(fields["Device Minor"])
        if (not re.fullmatch(r"[\da-f]{4,8}:[\da-f]{2}:[\da-f]{2}\.[0-7]", pci)
                or pci != device.name.lower()
                or not re.fullmatch(r"GPU-[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}", uuid, re.I)
                or not 0 <= minor < 255):
            raise ValueError("invalid physical GPU identity")
        address = tuple(int(part, 16) for part in re.split("[:.]", pci))
        path = f"/dev/nvidia{minor}"
        node = os.stat(path, follow_symlinks=False)
        if (not stat.S_ISCHR(node.st_mode) or node.st_rdev != os.makedev(195, minor)
                or address in inventory):
            raise ValueError("ambiguous physical GPU device")
        inventory[address] = ("GPU-" + uuid[4:].lower(), path)
    devices = dict(inventory[address] for address in sorted(inventory))
    if not devices or len(devices) != len(inventory) or len(set(devices.values())) != len(inventory):
        raise ValueError("missing or duplicate physical GPU")
    return devices


def _gpu_accessCheck(denied, allowed=()):
    """Verify both sides of the device policy under the final task identity."""
    flags = os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC
    for path in denied:
        try:
            fd = os.open(path, flags)
        except PermissionError as error:
            if error.errno == errno.EPERM:
                continue
            raise
        os.close(fd)
        raise PermissionError(f"GPU device policy is ineffective for {path}")
    for path in allowed:
        os.close(os.open(path, flags))


def _gpu_service(account, arguments, *, properties=(), payload=b"", timeout=5):
    """Fixed diagnostics run outside the executor's SSH session, without root."""
    command = ["/usr/bin/systemd-run", "--system", "--wait", "--quiet", "--pipe", "--collect",
               f"--uid={account.pw_uid}", f"--gid={account.pw_gid}", "-p", "NoNewPrivileges=yes",
               "-p", f"RuntimeMaxSec={timeout}", *properties, *arguments]
    return subprocess.run(command, cwd="/", env=_SYSTEM_ENV, input=payload, stdout=subprocess.PIPE,
                          check=True, timeout=timeout + 1).stdout


def _gpu_diagnostics(operation, identity, caller, scope, *, include_process_names=False):
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        raise RuntimeError("GPU isolation requires unified cgroup v2")
    devices = _gpu_inventory()
    result = {"uuids": list(devices)}
    if operation == "gpu_probe":
        # The zero-card test is mandatory even when login sessions are unmanaged.
        account = Identity_Verify(identity, ci=True)
        checks = [["--slice=compute.slice", "-p", "DevicePolicy=closed"]]
        if scope == "strict":
            checks.insert(0, ["--slice=user.slice"])
        for properties in checks:
            _gpu_service(account, ["/usr/bin/python3", "-I", str(Path(__file__).resolve()), "check"],
                         properties=properties, payload=json.dumps(list(devices.values())).encode())
        result["identity"] = identity
    else:
        fields = "gpu_uuid,pid,process_name" if include_process_names else "gpu_uuid,pid"
        result["processes"] = _gpu_service(
            pwd.getpwuid(caller), ["/usr/bin/nvidia-smi", f"--query-compute-apps={fields}",
                                  "--format=csv,noheader,nounits"], timeout=2).decode()
        if include_process_names:
            result["process_names_included"] = True
    print(json.dumps(result))
    return 0


def _gpu_properties(request):
    devices = _gpu_inventory()
    allowed = []
    if request["operation"] == "gpu_run":
        resources = request["resources"]
        ids = resources["cuda_device_ids"]
        uuids = list(devices)
        if (not isinstance(ids, list) or any(type(i) is not int or not 0 <= i < len(devices) for i in ids)
                or len(set(ids)) != len(ids) or [uuids[i] for i in ids] != resources["gpu_uuids"]):
            raise ValueError("GPU assignment does not match the physical inventory")
        allowed = [devices[uuid] for uuid in resources["gpu_uuids"]]
    request["denied_devices"] = [path for path in devices.values() if path not in allowed]
    request["allowed_devices"] = [*_GPU_CONTROL, *allowed] if allowed else []
    properties = ["--slice=compute.slice", "-p", "DevicePolicy=closed"]
    for path in request["allowed_devices"]:
        if not stat.S_ISCHR(os.stat(path, follow_symlinks=False).st_mode):
            raise ValueError("missing GPU driver device")
        properties.extend(["-p", f"DeviceAllow={path} rw"])
    return properties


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
    """Run only after systemd has switched to the approved account."""
    ci = request.get("ci", False)
    account = Identity_Verify(request["identity"], ci=ci, running=True)
    output = Path(request["output"])
    if request.get("gpu_isolation"):
        _gpu_accessCheck(request["denied_devices"], request["allowed_devices"])
    if request["operation"] in ("grant", "gpu_grant"):
        if ci and (output / "scratch").exists():
            shutil.rmtree(output / "scratch")
        _output_share(output, request["service_uid"])
        return 0
    deadline = request["deadline"]
    if deadline is not None and time.monotonic() >= deadline:
        print("timeout", flush=True)
        return 124
    os.chdir(request["source"])
    if ci:
        command, env = request["command"], request["env"]
        env.update(HOME=account.pw_dir, LOGNAME=account.pw_name, USER=account.pw_name)
        directories = [output / name for name in ("scratch/bin", "temp", "results")]
        if "CI_PYTEST_EVENT_FILE" in env:
            directories.append(Path(env["CI_PYTEST_EVENT_FILE"]).parent)
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
    else:
        command, env = Compute_Command(request["python"], request["command"], request["env"],
                                       request["resources"], output, account)
    if request.get("gpu_isolation"):
        # Device filtering may renumber CUDA ordinals inside the task.
        env["CUDA_VISIBLE_DEVICES"] = ",".join(request["resources"]["gpu_uuids"])
    for name, value in request["inputs"].items():
        target = (output / name).resolve()
        if not target.is_relative_to(output.resolve()) or target == output.resolve():
            raise ValueError("invalid task input")
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(value, ensure_ascii=False) + "\n")
    if deadline is not None and time.monotonic() >= deadline:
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


def _launcher_registry(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or stat.S_IMODE(info.st_mode) != 0o600:
        raise PermissionError(f"{path.name} must be root-owned with mode 0600")
    return json.loads(path.read_bytes())


def Launcher_System(request):
    if os.geteuid() != 0 or not os.environ.get("SUDO_UID"):
        raise PermissionError("restricted launcher requires delegated service identity")
    operation = request["operation"]
    caller = int(os.environ["SUDO_UID"])
    if operation not in ("probe", "gpu_probe", "gpu_status"):
        unit = request["unit"]
        if not re.fullmatch(r"ci-job-[1-9][0-9]*-[1-9][0-9]*\.service", unit):
            raise ValueError("invalid compute unit")
        # Cleanup must remain available even if a policy file has been removed.
        if operation == "stop":
            _unit_stop(unit)
            return 0
        if operation not in ("run", "grant", "gpu_run", "gpu_grant"):
            raise ValueError("invalid compute operation")
    isolated = operation.startswith("gpu_")
    if not isolated and _GPU_POLICY.exists():
        raise PermissionError("node requires GPU isolation")
    if operation in ("probe", "gpu_probe"):
        if (not Path("/run/systemd/system").is_dir() or not _ACCOUNTS.is_file()
                or not all(os.access("/usr/bin/" + name, os.X_OK) for name in ("setfacl", "systemctl", "systemd-run"))):
            raise RuntimeError("missing system manager or trusted accounts")
        if operation == "probe":
            print("compute_identity_v1")
            return 0
    if isolated:
        trusted = _launcher_registry(_ACCOUNTS)
        ci_identity = _launcher_registry(_GPU_POLICY)
        # Only the root-owned policy selects the scope. Keep the original
        # strict behavior for installed policies without an explicit scope.
        if not isinstance(ci_identity, dict):
            raise ValueError("invalid GPU policy")
        scope = ci_identity.pop("scope", "strict")
        if scope not in ("strict", "tasks"):
            raise ValueError("invalid GPU policy scope")
        ci_uid = Identity_Verify(ci_identity, ci=True).pw_uid
        if ci_uid == caller or any(entry["uid"] == ci_uid for entry in trusted.values()):
            raise PermissionError("CI account must be separate from the executor and submitters")
        if operation in ("gpu_probe", "gpu_status"):
            return _gpu_diagnostics(operation, ci_identity, caller, scope,
                                    include_process_names=request.get("include_process_names") is True)
    else:
        trusted = json.loads(_ACCOUNTS.read_bytes())
    ci = request.get("ci", False)
    if (type(ci) is not bool or (ci and not isolated)
            or request.get("gpu_isolation", False) is not isolated):
        raise ValueError("invalid GPU isolation flags")
    account = Identity_Verify(request["identity"], ci=ci)
    if ci:
        approved = (ci_identity["linux_user"] == account.pw_name and ci_identity["uid"] == account.pw_uid
                    and ci_identity["gid"] == account.pw_gid and set(ci_identity["groups"]) - {account.pw_gid}
                    == set(request["identity"]["groups"]) - {account.pw_gid})
    else:
        approved = trusted.get(account.pw_name) == {"uid": account.pw_uid, "gid": account.pw_gid}
    if not approved or account.pw_uid in (0, caller):
        raise PermissionError("unapproved execution identity")
    request["service_uid"] = caller
    cpus = request["resources"]["os_cpu_ids"]
    memory = request["resources"]["memory_limit"]
    if (not isinstance(cpus, list) or not cpus or any(type(n) is not int or n < 0 for n in cpus)
            or type(memory) is not int or memory <= 0):
        raise ValueError("invalid task resources")
    limits = _gpu_properties(request) if isolated else []
    if operation in ("grant", "gpu_grant"):
        limits.extend(["-p", "RuntimeMaxSec=122"])
    elif not ci or request["deadline"] is not None:
        seconds = max(1, math.ceil(request["deadline"] - time.monotonic()))
        limits.extend(["-p", f"RuntimeMaxSec={seconds + 2}"])
    args = ["/usr/bin/systemd-run", "--system", "--quiet", "--wait", "--pipe", "--collect",
            "--service-type=exec", f"--unit={unit}", f"--uid={account.pw_uid}", f"--gid={account.pw_gid}",
            "-p", "NoNewPrivileges=yes", "-p", "KillMode=control-group", "-p", "TimeoutStopSec=5",
            *limits, "-p", f"MemoryMax={memory}M",
            "-p", "AllowedCPUs=" + ",".join(map(str, cpus)),
            "/usr/bin/python3", "-I", str(Path(__file__).resolve()), "child"]
    return subprocess.run(args, input=json.dumps(request).encode(), cwd="/", env=_SYSTEM_ENV).returncode


if __name__ == "__main__":
    try:
        payload = json.load(sys.stdin)
        if sys.argv[1:] == ["check"] and os.geteuid() != 0:
            _gpu_accessCheck(payload)
            sys.exit(0)
        if sys.argv[1:] == ["child"] and os.geteuid() != 0:
            sys.exit(Launcher_Child(payload))
        if len(sys.argv) == 1:
            sys.exit(Launcher_System(payload))
        sys.exit(1)
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Compute launcher: {error}", file=sys.stderr)
        sys.exit(1)
