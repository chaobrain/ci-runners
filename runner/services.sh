#!/usr/bin/env bash
# Manage only this non-root account's GitHub Runner pool.
set -euo pipefail
source "$(dirname -- "$0")/common.sh"

usage() { echo "Usage: bash $0 {install|start|stop|status|uninstall}" >&2; exit 2; }
[[ $# == 1 ]] || usage
action=$1
case "$action" in install|start|stop|status|uninstall) ;; *) usage ;; esac
[[ $EUID != 0 ]] || { echo 'Run as the non-root controller account.' >&2; exit 1; }

units=()
instances=()
for ((i=1; i<=runner_count; i++)); do
    name="$(runner_name "$i")"
    instance="$runner_root/$name"
    if [[ "$action" == install || "$action" == start ]]; then
        [[ -f "$instance/.runner" && -x "$instance/run.sh" ]] ||
            { echo "Unregistered runner: $instance" >&2; exit 1; }
    fi
    units+=("chaobrain-ci-runner@$name.service")
    instances+=("$instance")
done

if [[ "$action" == install || "$action" == start ]]; then
    bash "$helper_dir/configure-python.sh" "${instances[@]}"
fi

# Render the installed absolute paths; no system-level service files or sudo.
if [[ "$action" == install ]]; then
    mkdir -p -- "$gitrunner_dir"
    unit_file="$gitrunner_dir/chaobrain-ci-runner@.service"
    quote_unit() {
        local value=$1
        value="${value//\\/\\\\}"
        value="${value//\"/\\\"}"
        value="${value//%/%%}"
        printf '"%s"' "$value"
    }
    cat > "$unit_file" <<EOF
[Unit]
Description=ChaosBrain CI GitHub Runner %i
After=network-online.target

[Service]
Type=simple
Environment=$(quote_unit "CORE_ROOT=$core_root")
ExecStart=/bin/bash $(quote_unit "$helper_dir/run-instance.sh") %i
Restart=always
RestartSec=5
KillSignal=SIGINT
TimeoutStopSec=30

[Install]
WantedBy=default.target
EOF
    systemctl --user link "$unit_file"
    systemctl --user daemon-reload
    systemctl --user enable "${units[@]}"
elif [[ "$action" == start ]]; then
    systemctl --user daemon-reload
    systemctl --user start "${units[@]}"
elif [[ "$action" == stop ]]; then
    systemctl --user stop "${units[@]}"
elif [[ "$action" == status ]]; then
    systemctl --user status --no-pager "${units[@]}"
else
    systemctl --user disable --now "${units[@]}"
fi
