#!/usr/bin/env bash
set -euo pipefail

# 用法：./cancel_task.sh WORKFLOW_ID TASK_ID
exec python3 -Bu "$(dirname -- "${BASH_SOURCE[0]}")/cancel_task.py" "$@"
