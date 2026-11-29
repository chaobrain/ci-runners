#!/usr/bin/env bash
# Reuse one Python 3.13 environment for the controller's GitHub Runner pool.
set -euo pipefail
source "$(dirname -- "$0")/common.sh"

mkdir -p -- "$gitrunner_dir"
[[ ! -L "$control_venv" ]] || { echo "Controller venv must not be a symlink: $control_venv" >&2; exit 1; }
exec 9<"$gitrunner_dir"
flock -x 9

valid_venv() {
    "$control_venv/bin/python" -I -c 'import sys; from pathlib import Path; assert sys.version_info[:2] == (3, 13) and Path(sys.prefix).resolve() == Path(sys.argv[1]).resolve()' "$control_venv" 2>/dev/null &&
        "$control_venv/bin/python" -m pip --version >/dev/null 2>&1
}

if ! valid_venv; then
    base="${RUNNER_CONTROL_PYTHON:-$(command -v python3.13 || true)}"
    [[ -n "$base" ]] || { echo "Set RUNNER_CONTROL_PYTHON to a Python 3.13 interpreter." >&2; exit 1; }
    "$base" -I -c 'import sys; assert sys.version_info[:2] == (3, 13), sys.version'
    "$base" -m venv "$control_venv"
fi
valid_venv
printf 'Control Python: %s\n' "$control_venv/bin/python"

# The official runner reads .path on startup. Refresh only registered
# instances; preparing the environment alone is also valid.
if [[ $# == 1 && $1 == --all ]]; then
    instances=()
    for ((i=1; i<=runner_count; i++)); do
        instance="$runner_root/$(runner_name "$i")"
        [[ ! -f "$instance/.runner" ]] || instances+=("$instance")
    done
    set -- "${instances[@]}"
fi
for instance in "$@"; do
    [[ -f "$instance/.runner" ]] || { echo "Unregistered runner: $instance" >&2; exit 1; }
    current=/usr/local/bin:/usr/bin:/bin
    if [[ -s "$instance/.path" ]]; then
        IFS= read -r current < "$instance/.path" || true
    fi
    updated="$(control_path "$current")"
    if [[ "$current" != "$updated" || ! -s "$instance/.path" ]]; then
        path_file="$(mktemp -- "$instance/.path.XXXXXX")"
        printf '%s\n' "$updated" > "$path_file"
        mv -- "$path_file" "$instance/.path"
    fi
done
