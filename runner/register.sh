#!/usr/bin/env bash
# Register independent ordinary control Runners, but do not start them.
set -euo pipefail
set +x
source "$(dirname -- "$0")/common.sh"

die() { printf 'register: %s\n' "$*" >&2; exit 1; }
[[ $# == 0 ]] || die 'configure RUNNER_URL/RUNNER_COUNT in runner.conf; supply the token on stdin'
[[ $EUID != 0 ]] || die 'run as the non-root controller account'
url="${RUNNER_URL:?set RUNNER_URL in gitrunner/runner.conf or the environment}"
group="${RUNNER_GROUP:-}"
[[ "$url" == https://* && "$url" != *@* && "$url" != *\?* && "$url" != *\#* ]] ||
    die 'RUNNER_URL must be an HTTPS repository or organization URL without credentials'
[[ -x "$runner_template/config.sh" && -x "$runner_template/run.sh" &&
   -x "$runner_template/bin/Runner.Listener" ]] || die "Missing official Runner template: $runner_template"

check_fresh() {
    local directory=$1 item
    for item in .runner .credentials .credentials_rsaparams .service .env .path _work _diag; do
        [[ ! -e "$directory/$item" && ! -L "$directory/$item" ]] ||
            die "$directory is not a fresh template ($item exists)"
    done
}
check_fresh "$runner_template"
mkdir -p -- "$runner_root"
[[ "$runner_root" != "$runner_template" ]] || die 'runner root and template must be different'

registered=()
pending=()
for ((i=1; i<=runner_count; i++)); do
    name="$(runner_name "$i")"
    instance="$runner_root/$name"
    [[ ! -L "$instance" ]] || die "$instance must be an independent directory"
    if [[ -f "$instance/.runner" ]]; then
        registered+=("$instance")
        printf '%s is already registered; preserving it\n' "$name"
        continue
    fi
    if [[ -d "$instance" ]]; then
        [[ -x "$instance/config.sh" && -x "$instance/run.sh" && -x "$instance/bin/Runner.Listener" ]] ||
            die "$instance is incomplete"
        check_fresh "$instance"
    else
        mkdir -- "$instance"
        cp -a -- "$runner_template/." "$instance/"
    fi
    pending+=("$name")
done
bash "$helper_dir/configure-python.sh" "${registered[@]}"
if (("${#pending[@]}" == 0)); then
    echo "All $runner_count control Runners are already registered."
    exit 0
fi

# The token is deliberately not a command argument, file, or service setting.
token=
trap 'unset token' EXIT
if [[ -t 0 ]]; then
    printf 'GitHub Runner registration token: ' >&2
    IFS= read -rs token || true
    printf '\n' >&2
else
    IFS= read -r token || true
fi
[[ -n "$token" ]] || die 'no registration token supplied on stdin'

for name in "${pending[@]}"; do
    instance="$runner_root/$name"
    args=(--unattended --url "$url" --name "$name" --labels slurm --work "$instance/_work")
    [[ -z "$group" ]] || args+=(--runnergroup "$group")
    (
        cd -- "$instance"
        export PATH="$(control_path "$PATH")"
        unset PYTHONHOME PYTHONPATH VIRTUAL_ENV
        unset ACTIONS_RUNNER_HOOK_JOB_STARTED ACTIONS_RUNNER_HOOK_JOB_COMPLETED ACTIONS_RUNNER_CONTAINER_HOOKS
        export ACTIONS_RUNNER_INPUT_TOKEN="$token"
        exec ./config.sh "${args[@]}"
    )
    bash "$helper_dir/configure-python.sh" "$instance"
    printf 'Registered %s\n' "$name"
done
unset token
echo 'Registration complete. Start the Runners separately with services.sh.'
