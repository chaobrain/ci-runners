#!/usr/bin/env bash
# Shared settings for helpers installed at ROOT/source/runner.
helper_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
core_root="$(realpath -m -- "${CORE_ROOT:-$helper_dir/../..}")"
gitrunner_dir="$core_root/gitrunner"
control_venv="$gitrunner_dir/.venv"

# The core deployment records its selected Python here. Keep user settings
# in a separate, persistent runner.conf which can override that default.
python_override="${RUNNER_CONTROL_PYTHON:-}"
if [[ -f "$gitrunner_dir/deployment.env" ]]; then
    source "$gitrunner_dir/deployment.env"
fi
if [[ -n "$python_override" ]]; then
    RUNNER_CONTROL_PYTHON="$python_override"
fi
if [[ -f "$gitrunner_dir/runner.conf" ]]; then
    source "$gitrunner_dir/runner.conf"
fi

runner_root="$(realpath -m -- "${RUNNER_ROOT:-$gitrunner_dir}")"
runner_template="$(realpath -m -- "${RUNNER_TEMPLATE:-$core_root/source/runner-template-2.338.2}")"
runner_count="${RUNNER_COUNT:-20}"
runner_name_prefix="${RUNNER_NAME_PREFIX:-$(hostname -s)-slurm}"
[[ "$runner_count" =~ ^[1-9][0-9]*$ ]] || { echo "RUNNER_COUNT must be a positive integer." >&2; exit 1; }
[[ "$runner_name_prefix" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] || {
    echo "Invalid RUNNER_NAME_PREFIX: $runner_name_prefix" >&2; exit 1;
}

runner_name() {
    printf '%s-%02d' "$runner_name_prefix" "$1"
}

control_path() {
    local current=$1 result="$control_venv/bin" entry
    local -a entries
    IFS=: read -r -a entries <<< "$current"
    for entry in "${entries[@]}"; do
        [[ -z "$entry" || "$entry" == "$control_venv/bin" ]] && continue
        result+=":$entry"
    done
    printf '%s\n' "$result"
}
