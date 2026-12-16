"""Exercise isolated worker IPC locally, without sudo, systemd or GPU hardware."""
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

import job_worker


_LAUNCHER = """
import json, os, pathlib, pwd, sys
from unittest.mock import patch
sys.path.insert(0, sys.argv[1])
import compute_launcher

request = json.load(sys.stdin)
output = pathlib.Path(request["output"])
assert os.getcwd() == "/" and os.environ["PATH"] == "/usr/bin:/bin"
assert "SERVICE_SECRET" not in os.environ and "TASK_ONLY" not in os.environ
assert not output.exists()
output.parent.joinpath("request.json").write_text(json.dumps(request))
request["denied_devices"] = []
request["allowed_devices"] = []
output.mkdir()
with patch.object(compute_launcher, "Identity_Verify", return_value=pwd.getpwuid(os.geteuid())):
    sys.exit(compute_launcher.Launcher_Child(request))
"""

_TASK = """
import json, os, pathlib, sys
output = pathlib.Path(os.environ["CI_JOB_RESULT_DIR"])
assert json.loads((output / "temp/input.json").read_text()) == [1]
assert os.environ["TASK_ONLY"] == "ok" and "SERVICE_SECRET" not in os.environ
print("task log")
"""


class _Worker_IsolationTests(unittest.TestCase):
    def _worker_spec(self):
        directory = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        return {
            "gpu_isolation": True, "identity": {"uid": os.geteuid()},
            "workflow_id": "wf", "slurm_job_id": 12, "repository_source_dir": str(root),
            "job_result_dir": str(root / "job"), "shared_venv_python": str(root / "venv/bin/python"),
            "venv_scope": "workflow", "pip_lock_path": str(root / "pip.lock"),
            "task_inputs": {"temp/input.json": [1]}, "task_command": ["true"],
            "task_environment": {"TASK_ONLY": "ok", "PATH": "/task/bin", "CI_JOB_RESULT_DIR": "/ignored"},
            "local_job_resources": {"os_cpu_ids": [1], "cuda_device_ids": [2], "memory_limit": 128,
                                    "gpu_uuids": ["GPU-example"]},
        }

    def _worker_invoke(self, spec, script=""):
        output = io.StringIO()
        spec["task_command"] = [sys.executable, "-I", "-c", _TASK + script]
        launcher = [sys.executable, "-I", "-B", "-c", _LAUNCHER, str(Path(job_worker.__file__).parent)]
        with patch.dict(os.environ, SERVICE_SECRET="private"), redirect_stdout(output), \
                patch.object(job_worker, "read_job_spec_from_parent", return_value=spec), \
                patch.object(job_worker.signal, "signal"), patch.object(job_worker, "Launcher_Request") as stop, \
                patch.object(job_worker, "Launcher_Command", return_value=launcher) as command:
            job_worker.main()
        request = json.loads(Path(spec["job_result_dir"], "request.json").read_text())
        self.assertEqual(request["unit"], f"ci-job-12-{os.getpid()}.service")
        self.assertEqual(request["operation"], "gpu_run")
        self.assertIs(request["gpu_isolation"], True)
        self.assertEqual(request["identity"], spec["identity"])
        self.assertEqual(request["resources"], spec["local_job_resources"])
        self.assertEqual(request["command"], spec["task_command"])
        self.assertEqual(request["inputs"], spec["task_inputs"])
        command.assert_called_once_with(isolated=True)
        stop.assert_called_once_with({"operation": "stop", "unit": request["unit"]}, isolated=True)
        return request, [json.loads(line) for line in output.getvalue().splitlines()]

    def test_ci_environment_progress_and_console(self):
        spec = self._worker_spec() | {"pytest_event_file": "custom/events.jsonl"}
        request, messages = self._worker_invoke(spec, """
assert os.environ["CUDA_VISIBLE_DEVICES"] == "GPU-example"
assert (output / "scratch/bin").is_dir() and (output / "results").is_dir()
events = pathlib.Path(os.environ["CI_PYTEST_EVENT_FILE"])
events.write_text(json.dumps(dict(type="sessionfinish", session_id="a", counts=dict(passed=2, failed=0, skipped=0))) + "\\n")
sys.exit(7)
""")
        root = Path(spec["job_result_dir"])
        self.assertTrue(request["ci"])
        self.assertIsNone(request["deadline"])
        self.assertEqual(request["python"], spec["shared_venv_python"])
        env = request["env"]
        self.assertNotIn("SERVICE_SECRET", env)
        self.assertEqual(env["TASK_ONLY"], "ok")
        self.assertEqual(env["PATH"], str(Path(request["python"]).parent) + ":/task/bin")
        self.assertEqual(env["CI_PIP_LOCK"], spec["pip_lock_path"])
        self.assertEqual(env["CI_JOB_RESULT_DIR"], str(root / "output"))
        self.assertEqual(env["CI_PYTEST_EVENT_FILE"], str(root / "output/custom/events.jsonl"))
        self.assertEqual((root / "console.log").read_text(), "task log\n")
        self.assertEqual([m["type"] for m in messages], ["worker_ready", "progress", "progress", "done"])
        self.assertEqual(messages[-2]["progress"]["passed"], 2)
        self.assertEqual(messages[-1], {"type": "done", "exit_code": 7})

    def test_ci_without_events_or_gpu_converts_deadline(self):
        spec = self._worker_spec() | {"pytest_event_file": None, "exclusive": True, "deadline_epoch": time.time() + 60}
        spec["local_job_resources"]["cuda_device_ids"] = []
        spec["local_job_resources"]["gpu_uuids"] = []
        spec["task_environment"]["CI_PYTEST_EVENT_FILE"] = "/ignored"
        before = time.monotonic()
        request, messages = self._worker_invoke(spec, 'assert os.environ["CUDA_VISIBLE_DEVICES"] == ""')
        self.assertNotIn("CI_PYTEST_EVENT_FILE", request["env"])
        self.assertLessEqual(before, request["deadline"])
        self.assertLessEqual(request["deadline"], before + 61)
        self.assertEqual([m["type"] for m in messages], ["worker_ready", "started", "done"])
        self.assertEqual(messages[-1]["exit_code"], 0)

    def test_ci_pypi_defaults_reach_only_isolated_ci_and_keep_task_overrides(self):
        spec = self._worker_spec()
        config = Path(spec["repository_source_dir"]) / "ci-pypi.toml"
        config.write_text('index_url = "https://pypi.example.invalid/root/dev/+simple/"\n'
                          'ca_bundle = "/pypi/ca.pem"\nnetrc = "/pypi/reader.netrc"\n')
        with patch.object(job_worker, "CI_PYPI_CONFIG", config), patch.dict(os.environ, clear=True):
            request, messages = self._worker_invoke(spec)
            defaults = {
                "PIP_INDEX_URL": "https://pypi.example.invalid/root/dev/+simple/",
                "UV_DEFAULT_INDEX": "https://pypi.example.invalid/root/dev/+simple/",
                "PIP_CERT": "/pypi/ca.pem", "SSL_CERT_FILE": "/pypi/ca.pem", "NETRC": "/pypi/reader.netrc",
            }
            self.assertEqual({key: request["env"][key] for key in defaults}, defaults)
            self.assertEqual(messages[-1]["exit_code"], 0)
            explicit = {"PIP_INDEX_URL": "https://another.example.invalid/simple/", "UV_INDEX_URL": "custom",
                        "NETRC": "/custom/reader.netrc"}
            environment = job_worker.build_job_environment(spec | {"task_environment": explicit})
            self.assertEqual({key: environment[key] for key in explicit}, explicit)
            self.assertNotIn("UV_DEFAULT_INDEX", environment)
            for options in ({"source": "compute"}, {"gpu_isolation": False}):
                self.assertTrue(defaults.keys().isdisjoint(job_worker.build_job_environment(spec | options)))
            config.unlink()
            self.assertTrue(defaults.keys().isdisjoint(job_worker.build_job_environment(spec)))

    def test_ci_pypi_rejects_credentials_in_index_url(self):
        spec = self._worker_spec()
        config = Path(spec["repository_source_dir"]) / "ci-pypi.toml"
        config.write_text('index_url = "https://user:pass@pypi.example.invalid/simple/"\n'
                          'ca_bundle = "/pypi/ca.pem"\nnetrc = "/pypi/reader.netrc"\n')
        with patch.object(job_worker, "CI_PYPI_CONFIG", config), self.assertRaisesRegex(ValueError, "HTTPS index URL"):
            job_worker.build_job_environment(spec)

    def test_compute_keeps_verified_task_identity_and_environment(self):
        spec = self._worker_spec() | {"source": "compute", "python_path": sys.executable,
                                      "deadline_epoch": time.time() + 60}
        request, messages = self._worker_invoke(spec)
        self.assertFalse(request["ci"])
        self.assertEqual(request["python"], spec["python_path"])
        self.assertEqual(request["env"], spec["task_environment"])
        self.assertEqual(messages[-1], {"type": "done", "exit_code": 0})

    def test_ci_rejects_unsafe_event_paths_and_shared_direct(self):
        spec = self._worker_spec()
        with patch.object(job_worker, "Launcher_Command") as command:
            for change in ({"pytest_event_file": "../other"}, {"pytest_event_file": "/tmp/events"},
                           {"compute_mode": "shared_direct"}):
                with self.subTest(change=change), self.assertRaises(ValueError):
                    job_worker.run_job_worker(spec | change, threading.Event())
            command.assert_not_called()

    def test_ci_never_reads_links_in_the_event_path(self):
        for change in ('events.symlink_to(outside)', 'events.hardlink_to(outside)',
                       'events.parent.rmdir(); events.parent.symlink_to(output.parent)'):
            with self.subTest(change=change):
                spec = self._worker_spec()
                _, messages = self._worker_invoke(spec, """
events = pathlib.Path(os.environ["CI_PYTEST_EVENT_FILE"])
outside = output.parent / events.name
outside.write_text(json.dumps(dict(type="sessionfinish", session_id="a", counts=dict(passed=42, failed=0, skipped=0))) + "\\n")
""" + change)
                self.assertFalse(messages[-2]["progress"]["has_pytest"])
                self.assertEqual(messages[-1]["exit_code"], 0)

    def test_ci_early_stop_preserves_exit_codes(self):
        spec = self._worker_spec()
        cancelled = threading.Event()
        with patch.object(job_worker, "Launcher_Command") as command:
            self.assertEqual(job_worker.run_job_worker(spec | {"exclusive": True, "deadline_epoch": 1}, cancelled), 124)
            cancelled.set()
            self.assertEqual(job_worker.run_job_worker(spec, cancelled), 143)
            command.assert_not_called()

    def test_active_stop_uses_isolated_service(self):
        for timeout in (False, True):
            with self.subTest(timeout=timeout):
                process = Mock()
                process.poll.return_value = 0
                unit = "ci-job-12-123.service"
                signal = threading.Event()
                signal.set()
                with patch.object(job_worker.selectors, "DefaultSelector"), \
                        patch.object(job_worker, "Launcher_Request") as stop, \
                        self.assertRaises(job_worker.ComputeTimedOut if timeout else job_worker.ComputeCancelled):
                    job_worker.monitor_compute_process(process, unit, None,
                                                       threading.Event() if timeout else signal,
                                                       None, signal if timeout else None,
                                                       isolated_request={"ci": False})
                stop.assert_called_once_with({"operation": "stop", "unit": unit}, isolated=True)
