#!/usr/bin/env bash
# Shared settings for helpers installed at ROOT/source/runner.
helper_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
core_root="$(realpath -m -- "${CORE_ROOT:-$helper_dir/../..}")"
gitrunner_dir="$core_root/gitrunner"
control_venv="$gitrunner_dir/.venv"

# The core deployment records its selected Python here. Keep user settings
# in a separate, persistent runner.toml which can override that default.
python_override="${RUNNER_CONTROL_PYTHON:-}"
if [[ -f "$gitrunner_dir/deployment.env" ]]; then
    source "$gitrunner_dir/deployment.env"
fi
if [[ -n "$python_override" ]]; then
    RUNNER_CONTROL_PYTHON="$python_override"
fi
if [[ -f "$gitrunner_dir/runner.toml" ]]; then
    runner_settings="$("${RUNNER_CONTROL_PYTHON:-python3}" -I "$helper_dir/runner_config.py" "$gitrunner_dir/runner.toml")" || exit 1
    while IFS= read -r setting; do
        printf -v "${setting%%=*}" '%s' "${setting#*=}"
    done <<< "$runner_settings"
    unset runner_settings setting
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

# GitHub Runner prints the hook path before executing it. Install a copy at
# a neutral location rather than exposing the controller's deployment path.
install_privacy_hook() (
    set -euo pipefail
    local directory="${RUNNER_PRIVACY_DIR:-}" runtime="/run/user/$UID" temporary
    if [[ -z "$directory" ]]; then
        if [[ -d "$runtime" && ! -L "$runtime" && -O "$runtime" && -w "$runtime" ]]; then
            directory="$runtime/ci-v3-privacy"
        else
            directory="/tmp/ci-v3-privacy-$UID"
        fi
    fi
    directory="${directory%/}"
    if [[ "$directory" != /* ]]; then
        echo 'RUNNER_PRIVACY_DIR must be an absolute neutral path.' >&2
        return 1
    fi
    mkdir -m 700 -- "$directory" 2>/dev/null || true
    if [[ ! -d "$directory" || -L "$directory" || ! -O "$directory" ]] ||
       [[ "$(stat -c '%a' -- "$directory")" != 700 ]]; then
        echo 'The CI privacy hook directory must be private and owned by the Runner user.' >&2
        return 1
    fi
    temporary="$(mktemp -- "$directory/.mask-job-paths.XXXXXX")"
    trap 'rm -f -- "$temporary"' EXIT
    install -m 700 -- "$helper_dir/mask-job-paths.sh" "$temporary"
    mv -fT -- "$temporary" "$directory/mask-job-paths.sh"
    printf '%s\n' "$directory/mask-job-paths.sh"
)
