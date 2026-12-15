"""Offline checks of the installed helper. Never invoke sudo, GPUs or systemd."""
import errno
import io
import json
import os
import stat
import subprocess
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from itertools import product
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import compute_launcher as launcher
import gpu_occupancy

_FIRST = "GPU-aaaaaaaa-1111-2222-3333-000000000001"
_SECOND = "GPU-bbbbbbbb-1111-2222-3333-000000000002"
_PERSON = dict(linux_user="fixture", uid=22101, gid=22101)
_CI = dict(linux_user="fixture-ci", uid=22102, gid=22102, groups=[])
_TASKS = {**_CI, "scope": "tasks"}


def _fixture_request(*, ci=False, operation="gpu_run"):
    return dict(operation=operation, gpu_isolation=True, ci=ci, unit="ci-job-4-22.service",
                identity=_CI if ci else _PERSON, deadline=None if ci else time.monotonic() + 100,
                resources=dict(os_cpu_ids=[1], memory_limit=1024, cuda_device_ids=[0], gpu_uuids=[_FIRST]))


class GPU_LauncherTests(unittest.TestCase):
    def setUp(self):
        # PCI order and /dev/nvidiaN intentionally disagree.
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for pci, uuid, minor in (("0000:02:00.0", _SECOND, 0), ("0000:01:00.0", _FIRST, 3)):
            directory = self.root / pci
            directory.mkdir()
            (directory / "information").write_text(
                f"GPU UUID: {uuid}\nBus Location: {pci}\nDevice Minor: {minor}\n")
        original = os.stat

        def _fixture_stat(name, **kwargs):
            if str(name).startswith("/dev/nvidia"):
                minor = 3 if str(name).endswith("3") else 0
                return SimpleNamespace(st_mode=stat.S_IFCHR, st_rdev=os.makedev(195, minor))
            return original(name, **kwargs)

        self.enterContext(patch.object(launcher, "_GPU_ROOT", self.root))
        self.enterContext(patch.object(os, "stat", side_effect=_fixture_stat))
        self.enterContext(patch.dict(os.environ, SUDO_UID="22999"))
        self.enterContext(patch.object(os, "geteuid", return_value=0))
        self.enterContext(patch.object(os, "getgrouplist", return_value=[]))
        self.enterContext(patch.object(launcher.pwd, "getpwnam", side_effect={
            i["linux_user"]: SimpleNamespace(pw_name=i["linux_user"], pw_uid=i["uid"], pw_gid=i["gid"])
            for i in (_PERSON, _CI)}.__getitem__))
        self.policy = self.enterContext(patch.object(launcher, "_GPU_POLICY"))
        self.policy.lstat.return_value = SimpleNamespace(st_mode=stat.S_IFREG | 0o600, st_uid=0)
        self.policy.read_bytes.return_value = json.dumps(_CI).encode()
        self.accounts = self.enterContext(patch.object(launcher, "_ACCOUNTS"))
        self.accounts.lstat.return_value = SimpleNamespace(st_mode=stat.S_IFREG | 0o600, st_uid=0)
        self.accounts.read_bytes.return_value = json.dumps({"fixture": {"uid": 22101, "gid": 22101}}).encode()
        self.run = self.enterContext(patch.object(subprocess, "run", return_value=Mock(returncode=0, stdout=b"")))

    def test_gpuDeviceSelection(self):
        for ci, policy in product((False, True), (_CI, _TASKS)):
            self.policy.read_bytes.return_value = json.dumps(policy).encode()
            request = _fixture_request(ci=ci)
            self.assertEqual(launcher.Launcher_System(request), 0)
            args = self.run.call_args.args[0]
            self.assertIn(f"--uid={request['identity']['uid']}", args)
            self.assertIn("--slice=compute.slice", args)
            self.assertIn("DevicePolicy=closed", args)
            self.assertEqual([a for a in args if a.startswith("DeviceAllow=")], [
                "DeviceAllow=/dev/nvidiactl rw", "DeviceAllow=/dev/nvidia-uvm rw", "DeviceAllow=/dev/nvidia3 rw"])
            self.assertEqual(json.loads(self.run.call_args.kwargs["input"])["denied_devices"], ["/dev/nvidia0"])
            self.assertEqual(any(a.startswith("RuntimeMaxSec=") for a in args), not ci)

    def test_personalRegistryRequiresExactAccount(self):
        invalid = ({"uid": 22103, "gid": 22101}, {"uid": 22101, "gid": 22103},
                   {"uid": 22101, "gid": 22101, "groups": []})
        for policy, record in product((_CI, _TASKS), invalid):
            self.policy.read_bytes.return_value = json.dumps(policy).encode()
            self.accounts.read_bytes.return_value = json.dumps({"fixture": record}).encode()
            with self.subTest(policy=policy, record=record), self.assertRaises(PermissionError):
                launcher.Launcher_System(_fixture_request())
        self.run.assert_not_called()

    def test_ciStillChecksGroups(self):
        with patch.object(os, "getgrouplist", return_value=[22103]), self.assertRaises(ValueError):
            launcher.Launcher_System(_fixture_request(ci=True))
        with patch.object(os, "geteuid", return_value=_CI["uid"]), patch.object(os, "getegid", return_value=_CI["gid"]), \
                patch.object(os, "getgroups", return_value=[22103]), self.assertRaises(PermissionError):
            launcher.Launcher_Child(_fixture_request(ci=True))
        self.run.assert_not_called()

    def test_cpuAndHandoff(self):
        for ci, policy, operation in product((False, True), (_CI, _TASKS), ("gpu_run", "gpu_grant")):
            self.policy.read_bytes.return_value = json.dumps(policy).encode()
            request = _fixture_request(ci=ci, operation=operation)
            if operation == "gpu_run":
                request["resources"].update(cuda_device_ids=[], gpu_uuids=[])
            launcher.Launcher_System(request)
            args = self.run.call_args.args[0]
            self.assertIn("DevicePolicy=closed", args)
            self.assertFalse(any(a.startswith("DeviceAllow=") for a in args))
            self.assertEqual(request["denied_devices"], ["/dev/nvidia3", "/dev/nvidia0"])

    def test_rejectChangedOrInvalidMapping(self):
        for ids, uuids in (([0], [_SECOND]), ([-1], [_SECOND]), ([True], [_SECOND]),
                           ([0, 0], [_FIRST, _FIRST]), ([2], [_FIRST]), ([0], [])):
            request = _fixture_request()
            request["resources"].update(cuda_device_ids=ids, gpu_uuids=uuids)
            with self.assertRaises(ValueError):
                launcher.Launcher_System(request)
        info = self.root / "0000:02:00.0/information"
        info.write_text(info.read_text().replace(_SECOND, _FIRST))
        with self.assertRaises(ValueError):
            launcher.Launcher_System(_fixture_request())
        self.run.assert_not_called()

    def test_rejectWrongRoleAndLegacyOperations(self):
        invalid = ({"ci": True}, {"identity": _CI}, {"gpu_isolation": False},
                   {"operation": "run", "gpu_isolation": False})
        for policy, changes in product((_CI, _TASKS), invalid):
            self.policy.read_bytes.return_value = json.dumps(policy).encode()
            with self.subTest(policy=policy, changes=changes), self.assertRaises((PermissionError, ValueError)):
                launcher.Launcher_System({**_fixture_request(), **changes})
        self.policy.lstat.return_value.st_mode = stat.S_IFREG | 0o644
        with self.assertRaises(PermissionError):
            launcher.Launcher_System(_fixture_request())
        self.policy.lstat.return_value.st_mode = stat.S_IFREG | 0o600
        self.accounts.lstat.return_value.st_uid = 500
        with self.assertRaises(PermissionError):
            launcher.Launcher_System(_fixture_request())
        self.run.assert_not_called()

    def _fixture_probe(self, **fields):
        with patch.object(Path, "is_dir", return_value=True), patch.object(Path, "is_file", return_value=True), \
                patch.object(os, "access", return_value=True), redirect_stdout(io.StringIO()) as output:
            launcher.Launcher_System({"operation": "gpu_probe", **fields})
        self.assertEqual(json.loads(output.getvalue()), {"identity": _CI, "uuids": [_FIRST, _SECOND]})

    def test_loginAndServiceProbe(self):
        # Requests cannot opt out of a root-configured login check.
        for policy in (_CI, {**_CI, "scope": "strict"}, _TASKS):
            self.run.reset_mock()
            self.policy.read_bytes.return_value = json.dumps(policy).encode()
            self._fixture_probe(scope="tasks")
            if policy == _TASKS:
                task, = self.run.call_args_list
            else:
                login, task = self.run.call_args_list
                self.assertIn("--slice=user.slice", login.args[0])
                self.assertNotIn("DevicePolicy=closed", login.args[0])
                self.assertEqual(json.loads(login.kwargs["input"]), ["/dev/nvidia3", "/dev/nvidia0"])
            self.assertIn("--slice=compute.slice", task.args[0])
            self.assertIn("DevicePolicy=closed", task.args[0])
            self.assertTrue(task.kwargs["check"])
            self.assertEqual(json.loads(task.kwargs["input"]), ["/dev/nvidia3", "/dev/nvidia0"])

    def test_tasksRequiresSuccessfulZeroCardProbe(self):
        self.policy.read_bytes.return_value = json.dumps(_TASKS).encode()
        self.run.side_effect = subprocess.CalledProcessError(1, "systemd-run")
        with self.assertRaises(subprocess.CalledProcessError):
            self._fixture_probe()
        self.assertIn("--slice=compute.slice", self.run.call_args.args[0])

    def test_invalidScopeRejectedBeforeLaunch(self):
        for scope in ("task", "", None, False):
            self.policy.read_bytes.return_value = json.dumps({**_CI, "scope": scope}).encode()
            with self.subTest(scope=scope), self.assertRaises(ValueError):
                launcher.Launcher_System(_fixture_request())
        self.run.assert_not_called()

    def test_fixedMonitorCommand(self):
        for include_names, fields in ((False, "gpu_uuid,pid"), (True, "gpu_uuid,pid,process_name")):
            with self.subTest(include_names=include_names), \
                    patch.object(launcher.pwd, "getpwuid", return_value=SimpleNamespace(pw_uid=22999, pw_gid=22999)), \
                    patch.object(Path, "is_file", return_value=True), redirect_stdout(io.StringIO()) as stdout:
                launcher.Launcher_System({"operation": "gpu_status", "command": ["ignored"],
                                          "include_process_names": include_names})
            args = self.run.call_args.args[0]
            self.assertIn("--uid=22999", args)
            self.assertEqual(args[-3:], ["/usr/bin/nvidia-smi", f"--query-compute-apps={fields}",
                                        "--format=csv,noheader,nounits"])
            self.assertIs(json.loads(stdout.getvalue()).get("process_names_included", False), include_names)


class GPU_AccessTests(unittest.TestCase):
    def test_accessRequiresKernelDenial(self):
        with patch.object(os, "open", side_effect=PermissionError(errno.EPERM, "denied")):
            launcher._gpu_accessCheck(["/dev/nvidia0"])
        with patch.object(os, "open", return_value=42), patch.object(os, "close") as close:
            with self.assertRaises(PermissionError):
                launcher._gpu_accessCheck(["/dev/nvidia0"])
            close.assert_called_once_with(42)
        with patch.object(os, "open", side_effect=PermissionError(errno.EACCES, "missing permission")):
            with self.assertRaises(PermissionError):
                launcher._gpu_accessCheck([], ["/dev/nvidia3"])

    def test_protectedMonitor(self):
        status = json.dumps({"uuids": [_FIRST, _SECOND], "processes": f"{_FIRST}, 42\n"})
        with patch.object(gpu_occupancy, "Launcher_Request", side_effect=[status, RuntimeError()]) as monitor, \
                patch.object(gpu_occupancy, "_process_scopes", return_value={"other"}), \
                patch.object(gpu_occupancy, "_query", side_effect=AssertionError("no unprotected fallback")):
            self.assertEqual(gpu_occupancy.check_gpu_occupancy({1: 0}, {}, isolated=True), {"1": "busy"})
            self.assertEqual(gpu_occupancy.check_gpu_occupancy({1: 0}, {}, isolated=True), {"1": "unknown"})
            self.assertTrue(monitor.call_args.kwargs["isolated"])

    def test_protected_monitor_exemption_uses_only_listed_processes(self):
        old_status = {"uuids": [_FIRST, _SECOND], "processes": f"{_FIRST}, 42\n"}
        named_status = {**old_status, "processes": f"{_FIRST}, 42, /opt/desktop-helper\n",
                        "process_names_included": True}
        exemptions = frozenset({("desktop-helper", "fixture-user")})
        replies = [json.dumps(old_status)] * 3 + [json.dumps(named_status)]
        names = [PermissionError(), f"{_SECOND}, 42, /opt/desktop-helper\n", named_status["processes"]]
        with patch.object(gpu_occupancy, "Launcher_Request", side_effect=replies) as monitor, \
                patch.object(gpu_occupancy, "_query", side_effect=names) as query, \
                patch.object(gpu_occupancy, "_process_scopes", return_value={"other"}), \
                patch.object(Path, "read_text", return_value="Uid:\t1000\t1000\t1000\t1000\n"), \
                patch.object(gpu_occupancy.pwd, "getpwuid", return_value=SimpleNamespace(pw_name="fixture-user")):
            for expected in ("busy", "busy", "free", "free"):
                self.assertEqual(gpu_occupancy.check_gpu_occupancy(
                    {1: 0}, {}, isolated=True, exemptions=exemptions), {"1": expected})
        self.assertEqual(query.call_count, 3)
        self.assertEqual(monitor.call_args.args, ({"operation": "gpu_status", "include_process_names": True},))

    def test_childEnvironment(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(launcher, "Identity_Verify") as verify, \
                patch.object(os, "chdir"), patch.object(subprocess, "Popen") as launch, redirect_stdout(io.StringIO()):
            verify.return_value = SimpleNamespace(pw_name="fixture", pw_dir=directory)
            launch.return_value.__enter__.return_value.wait.return_value = 0
            for ci in (True, False):
                request = _fixture_request(ci=ci)
                request.update(output=directory, source=directory, python="/usr/bin/python3", command=["python"],
                               env={"CUDA_VISIBLE_DEVICES": "all"}, denied_devices=[], allowed_devices=[], inputs={})
                self.assertEqual(launcher.Launcher_Child(request), 0)
                self.assertEqual(launch.call_args.kwargs["env"]["CUDA_VISIBLE_DEVICES"], _FIRST)
            self.assertTrue((Path(directory) / "scratch/bin").is_dir())
