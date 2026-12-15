"""Check the controller job-start log masks without contacting GitHub or a Runner."""

import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path


RUNNER = Path(__file__).resolve().parent


def registered_masks(output):
    masks = []
    for line in output.splitlines():
        if not line.startswith("::add-mask::"):
            raise AssertionError(f"unexpected output: {line!r}")
        masks.append(line.removeprefix("::add-mask::").replace("%0D", "\r")
                     .replace("%0A", "\n").replace("%25", "%"))
    return masks


class PrivacyTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.environment = {"PATH": "/usr/bin:/bin", "HOME": str(self.root / "home")}

    def run_masks(self, extra):
        result = subprocess.run(["bash", str(RUNNER / "mask-job-paths.sh")], check=True,
                                capture_output=True, text=True, env={**self.environment, **extra})
        self.assertEqual(result.stderr, "")
        return result.stdout

    def test_masks_checkout_controller_and_resolved_python_paths(self):
        core = self.root / "private core %"
        core.mkdir()
        alias = self.root / "core alias"
        alias.symlink_to(core, target_is_directory=True)
        instance = alias / "gitrunner" / "control-01"
        work = self.root / "external work"
        workspace = work / "repo" / "repo"
        python_root = self.root / "private-python"
        base_python = python_root / "bin" / "python3"
        base_python.parent.mkdir(parents=True)
        base_python.write_text("#!/bin/sh\nexit 0\n")
        base_python.chmod(0o755)
        venv_python = core / "gitrunner" / ".venv" / "bin" / "python3"
        venv_python.parent.mkdir(parents=True)
        venv_python.symlink_to(base_python)
        submitter = alias / "runner" / "submitter"
        lock = self.root / "executor" / "pip.lock"
        output = self.run_masks({
            "PATH": f"{venv_python.parent}{os.pathsep}{self.environment['PATH']}",
            "CI_RUNNER_CORE_ROOT": str(alias), "CI_RUNNER_INSTANCE_DIR": str(instance),
            "CI_SUBMITTER_PATH": str(submitter / "ci_client.py"),
            "CI_SUBMITTER_CONFIG": str(submitter / "controller.toml"), "CI_PIP_LOCK": str(lock),
            "GITHUB_WORKSPACE": str(workspace), "RUNNER_TEMP": str(work / "_temp"),
            "RUNNER_TOOL_CACHE": str(work / "_tool"),
        })
        masks = registered_masks(output)
        for path in (core, alias, instance, workspace, work, work / "_temp", work / "_tool", submitter,
                     lock.parent, python_root, venv_python.parent.parent, Path(self.environment["HOME"])):
            self.assertIn(str(path), masks)
        self.assertEqual(len(set(masks)), len(masks))
        self.assertIn("%25", output)
        example = (f"Checkout in {workspace}\nFile \"{core}/runner/submitter/ci_client.py\", line 10\n"
                   f"File \"{python_root}/lib/python3.13/subprocess.py\", line 20\nRuntimeError: test error")
        for value in sorted(masks, key=len, reverse=True):
            example = example.replace(value, "***")
        for prefix in (core, workspace, python_root):
            self.assertNotIn(str(prefix), example)
        self.assertIn("RuntimeError: test error", example)

    def test_ignores_empty_relative_and_generic_system_paths(self):
        self.assertEqual(registered_masks(self.run_masks({"HOME": "/", "RUNNER_TEMP": "/tmp",
                                                        "CI_SUBMITTER_PATH": "relative.py"})), [])

    def runner_fixture(self, privacy_dir):
        core = self.root / "private controller"
        helper = core / "source" / "runner"
        helper.mkdir(parents=True)
        for name in ("common.sh", "mask-job-paths.sh", "run-instance.sh"):
            shutil.copy2(RUNNER / name, helper / name)
        (helper / "configure-python.sh").write_text("#!/bin/bash\nexit 0\n")
        instance = core / "gitrunner" / "controller-01"
        instance.mkdir(parents=True)
        (instance / ".runner").touch()
        (instance / ".path").write_text("/usr/bin:/bin\n")
        launcher = instance / "run.sh"
        launcher.write_text("""#!/bin/bash
set -eu
printf '%s\\n' "$ACTIONS_RUNNER_HOOK_JOB_STARTED" "${ACTIONS_RUNNER_HOOK_JOB_COMPLETED-unset}" "${ACTIONS_RUNNER_CONTAINER_HOOKS-unset}"
printf '%s\\n' "$CI_SUBMITTER_PATH"
export GITHUB_WORKSPACE="$CI_RUNNER_INSTANCE_DIR/_work/repo/repo"
export RUNNER_TEMP="$CI_RUNNER_INSTANCE_DIR/_work/_temp"
bash "$ACTIONS_RUNNER_HOOK_JOB_STARTED"
""")
        launcher.chmod(0o755)
        env = {**self.environment, "CORE_ROOT": str(core), "RUNNER_NAME_PREFIX": "controller",
               "RUNNER_PRIVACY_DIR": str(privacy_dir), "ACTIONS_RUNNER_HOOK_JOB_STARTED": "old-start",
               "ACTIONS_RUNNER_HOOK_JOB_COMPLETED": "old-completed", "ACTIONS_RUNNER_CONTAINER_HOOKS": "old-container"}
        process = subprocess.run(["bash", str(helper / "run-instance.sh"), instance.name],
                                 capture_output=True, text=True, env=env)
        return process, instance

    def test_launcher_installs_neutral_hook_and_masks_before_checkout(self):
        directory = self.root / "public-runtime"
        process, instance = self.runner_fixture(directory)
        self.assertEqual(process.returncode, 0, process.stderr)
        hook_path, completed, container, ci_client, output = process.stdout.split("\n", 4)
        self.assertEqual((completed, container), ("unset", "unset"))
        self.assertEqual(Path(ci_client), instance.parents[1] / "runner/submitter/ci_client.py")
        hook = Path(hook_path)
        self.assertEqual(hook, directory / "mask-job-paths.sh")
        self.assertEqual(hook.read_bytes(), (RUNNER / hook.name).read_bytes())
        self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(hook.stat().st_mode), 0o700)
        self.assertIn(str(instance / "_work/repo/repo"), registered_masks(output))

    def test_launcher_rejects_symlink_runtime_directory(self):
        target = self.root / "other-directory"
        target.mkdir(mode=0o700)
        alias = self.root / "public-runtime"
        alias.symlink_to(target, target_is_directory=True)
        process, _ = self.runner_fixture(alias)
        self.assertNotEqual(process.returncode, 0)
        self.assertFalse((target / "mask-job-paths.sh").exists())


if __name__ == "__main__":
    unittest.main()
