"""查询当前账号的排队任务。"""

from contextlib import suppress
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import ComputeResource as CS


def Workspace_ComputeConfig():
    config = Path(__file__).resolve().parent.parent / "local_server" / "compute_submitter.toml"
    return os.environ.get("COMPUTE_SUBMITTER_CONFIG", config if config.is_file() else None)


def Queue_Record(workflow_id, task_ids, entrypoint, called_at):
    """Keep the local identity of an accepted submission for subsequent queue queries."""
    if Path(workflow_id).name != workflow_id:
        return
    state_root = os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state"
    path = Path(state_root) / "ComputeResource" / "submissions" / f"{workflow_id}.json"
    record = {
        "called_at": called_at.isoformat(timespec="seconds"),
        "entrypoints": {task_id: str(entrypoint) for task_id in task_ids},
    }
    temporary = None
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            json.dump(record, stream, ensure_ascii=False)
        temporary.replace(path)
    except (OSError, ValueError):
        pass
    finally:
        if temporary is not None:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)


def Queue_Query():
    try:
        queue = CS.Queue_Display(config=Workspace_ComputeConfig())
    except (OSError, RuntimeError, ValueError) as error:
        raise SystemExit(f"查询队列失败：{error}") from None
    if queue["user_pending_count"] is None:
        raise SystemExit(1)


if __name__ == "__main__":
    Queue_Query()
