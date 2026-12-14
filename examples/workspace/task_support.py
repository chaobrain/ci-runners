"""将已核验的输入、结果和摘要写入当前任务的报告目录。"""

import hashlib
import json
import os
from pathlib import Path
import shutil
import tarfile

import numpy as np


def Task_Publish(local_path, results, summary):
    def _task_digest(path):
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    root = Path(os.environ["CI_JOB_RESULT_DIR"])
    source = root / "input" / local_path.name
    output = root / "result" / "results.npz"
    source.parent.mkdir(parents=True, exist_ok=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(local_path, source)
    np.savez(output, **results)
    report = {
        **summary,
        "input_sha256": {source.name: _task_digest(source)},
        "result_sha256": _task_digest(output),
    }
    summary_file = output.with_name("summary.json")
    summary_file.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    archive = root / "artifacts.tar.gz"
    with tarfile.open(archive, "w:gz") as bundle:
        for path in (source, output, summary_file):
            bundle.add(path, arcname=path.relative_to(root))
    print(f"已归档 {archive.name}，SHA-256 {_task_digest(archive)}", flush=True)
