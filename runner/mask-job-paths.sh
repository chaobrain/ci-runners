#!/usr/bin/env bash
# Register known private controller paths with the Actions log masker before
# checkout or repository scripts run. Leave files, protocol and exit codes alone.
set +x
set -euo pipefail

masks=()
mask_literal() {
    local value=$1 previous escaped
    value="${value%/}"
    [[ "$value" == /* ]] || return 0
    # Do not hide ubiquitous system roots or a standard Python installation.
    case "$value" in
        /usr|/usr/bin|/usr/lib|/usr/lib64|/usr/local|/usr/local/bin|/usr/local/lib|/usr/local/lib64|\
        /bin|/sbin|/lib|/lib64|/etc|/dev|/proc|/sys|/tmp|/var|/var/tmp|/run|/home|/opt|/mnt|/media|/srv)
            return 0 ;;
    esac
    for previous in "${masks[@]}"; do
        [[ "$previous" != "$value" ]] || return 0
    done
    masks+=("$value")
    escaped="${value//%/%25}"
    escaped="${escaped//$'\r'/%0D}"
    escaped="${escaped//$'\n'/%0A}"
    printf '::add-mask::%s\n' "$escaped"
}

mask_path() {
    local value=$1 resolved
    [[ "$value" == /* ]] || return 0
    mask_literal "$value"
    if resolved="$(realpath -m -- "$value" 2>/dev/null)"; then
        mask_literal "$resolved"
    fi
}

mask_parent() {
    [[ "$1" == /* ]] || return 0
    mask_path "$(dirname -- "$1")"
}

for path in "${GITHUB_WORKSPACE:-}" "${RUNNER_TEMP:-}" "${RUNNER_TOOL_CACHE:-}" \
            "${CI_RUNNER_INSTANCE_DIR:-}" "${CI_RUNNER_CORE_ROOT:-}" \
            "${CI_SUBMITTER_PATH:-}" "${CI_SUBMITTER_CONFIG:-}" "${CI_PIP_LOCK:-}" "${HOME:-}"; do
    mask_path "$path"
done

# Include the workspace root and directories containing installed controller
# scripts and locks, so related paths and traceback frames are covered as well.
for path in "${RUNNER_TEMP:-}" "${CI_SUBMITTER_PATH:-}" "${CI_SUBMITTER_CONFIG:-}" "${CI_PIP_LOCK:-}"; do
    mask_parent "$path"
done

# The control venv can point to a separately installed base interpreter.
python="$(command -v python3 || true)"
if [[ "$python" == /* ]]; then
    mask_parent "$(dirname -- "$python")"
    if resolved="$(realpath -m -- "$python" 2>/dev/null)"; then
        mask_parent "$(dirname -- "$resolved")"
    fi
fi
