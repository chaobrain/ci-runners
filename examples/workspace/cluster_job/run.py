"""计算 scale × (A × B)，将结果写入当前 Task 的结果目录。"""

import json
import os
from pathlib import Path
import sys


def main():
    result_dir = Path(os.environ["CI_JOB_RESULT_DIR"])
    scale = json.loads((result_dir / "parameters.json").read_text(encoding="utf-8"))["scale"]
    inputs = Path(__file__).with_name("data") / "matrix_input.json"
    matrices = json.loads(inputs.read_text(encoding="utf-8"))
    a, b = matrices["a"], matrices["b"]
    if not a or not b or not b[0] or any(len(row) != len(b[0]) for row in b):
        raise ValueError("需要两个非空矩阵，B 的每行列数必须一致")
    if any(len(row) != len(b) for row in a):
        raise ValueError("A 的列数必须等于 B 的行数")

    columns = list(zip(*b))
    product = [[scale * sum(x * y for x, y in zip(row, col)) for col in columns] for row in a]
    output = {"scale": scale, "result": product}
    (result_dir / "matrix_result.json").write_text(json.dumps(output) + "\n", encoding="utf-8")
    print(f"scale={scale} python={sys.executable} output=matrix_result.json", flush=True)


if __name__ == "__main__":
    main()
