"""为三个 JAX 算例生成可复现的输入，保留已有文件。"""

from pathlib import Path

import numpy as np


def Inputs_Generate():
    root = Path(__file__).resolve().parent
    rng = np.random.default_rng(42)

    def _inputs_matrix(*shape):
        return rng.standard_normal(shape, dtype=np.float32)

    def _inputs_save(folder, **arrays):
        path = root / folder / "local_data.npz"
        try:
            with path.open("xb") as stream:
                np.savez(stream, **arrays)
        except FileExistsError:
            print(f"保留已有输入  {path}")
        else:
            print(f"已生成输入    {path}")

    _inputs_save("GPU_task_A", lhs=_inputs_matrix(768, 1024), rhs=_inputs_matrix(1024, 512))

    # 三张卡各一份 CSR 矩阵。每行抽取 16 个不同的列号并升序排列。
    indices = np.stack([np.sort(rng.choice(1536, 16, replace=False)) for _ in range(3 * 1024)])
    _inputs_save("GPU_task_B", values=_inputs_matrix(3, 1024 * 16),
                 indices=indices.astype(np.int32).reshape(3, -1),
                 indptr=np.arange(1025, dtype=np.int32) * 16, rhs=_inputs_matrix(3, 1536, 8))

    _inputs_save("CPU_task_C", lhs=_inputs_matrix(768, 1024),
                 rhs=_inputs_matrix(1024, 512), bias=_inputs_matrix(512))


if __name__ == "__main__":
    Inputs_Generate()
