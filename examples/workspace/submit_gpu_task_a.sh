#!/usr/bin/env bash
set -euo pipefail

exec python3 -Bu "$(dirname -- "${BASH_SOURCE[0]}")/submit.py" A "$@"
