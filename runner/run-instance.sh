#!/usr/bin/env bash
# Entry point used by the user systemd service and foreground runs.
set -euo pipefail
source "$(dirname -- "$0")/common.sh"
[[ $# == 1 && "$1" == "$runner_name_prefix"-* && "$1" =~ ^[A-Za-z0-9_.-]+$ ]] ||
    { printf 'Usage: %s %s-NN\n' "$0" "$runner_name_prefix" >&2; exit 2; }
instance="$runner_root/$1"
[[ -f "$instance/.runner" && -x "$instance/run.sh" ]] || { echo "Unregistered runner: $instance" >&2; exit 1; }
bash "$helper_dir/configure-python.sh" "$instance"
IFS= read -r PATH < "$instance/.path"
export PATH
unset PYTHONHOME PYTHONPATH VIRTUAL_ENV
unset ACTIONS_RUNNER_HOOK_JOB_STARTED ACTIONS_RUNNER_HOOK_JOB_COMPLETED ACTIONS_RUNNER_CONTAINER_HOOKS
# The CI client connects to the controller's CI socket. The controller owns
# Slurm authentication and the SSH connections to executors.
export CI_RUNNER_CORE_ROOT="$core_root"
export CI_SUBMITTER_PATH="${CI_SUBMITTER_PATH:-$core_root/runner/submitter/ci_client.py}"
export CI_SUBMITTER_CONFIG="${CI_SUBMITTER_CONFIG:-$core_root/runner/submitter/controller.toml}"
# Controller report dependency installs use the root lock, independently of
# workflow test locks. Merely export the path; the executor owns that directory.
export CI_PIP_LOCK="${CI_PIP_LOCK:-$(dirname -- "$core_root")/ci_runner/pip.lock}"
# This hook only registers log masks. The legacy planning/execution hooks stay off.
export CI_RUNNER_INSTANCE_DIR="$instance"
privacy_hook="$(install_privacy_hook)"
export ACTIONS_RUNNER_HOOK_JOB_STARTED="$privacy_hook"
cd -- "$instance"
exec ./run.sh
