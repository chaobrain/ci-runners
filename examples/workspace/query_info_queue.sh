#!/usr/bin/env bash
set -euo pipefail

exec python3 -Bu - "$(dirname -- "${BASH_SOURCE[0]}")" "$@" <<'PY'
import argparse
import sys

sys.path.insert(0, sys.argv.pop(1))
import ComputeResource as CS
from query_queue import Queue_Query, Workspace_ComputeConfig

parser = argparse.ArgumentParser(prog="query_info_queue.sh", description="查询设备、额度和本人跨池排队任务。")
parser.add_argument("--pool", default="local", help="查询设备和额度的算例池，默认 local，也可指定 institution")
args = parser.parse_args()
try:
    CS.Device_Display(pool=args.pool, config=Workspace_ComputeConfig())
except (OSError, RuntimeError, ValueError) as error:
    raise SystemExit(f"查询设备失败：{error}") from None
print()
Queue_Query()
PY
