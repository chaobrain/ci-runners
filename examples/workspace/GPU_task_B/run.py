"""Verify JAX cuSPARSE matrix multiplication on all three allocated GPUs."""
import os
from pathlib import Path

os.environ["JAX_PLATFORMS"] = "cuda"
os.environ["XLA_PYTHON_CLIENT_PREALLOCATE"] = "false"

import jax
from jax.experimental import sparse
import numpy as np

from task_support import Task_Publish


ROWS = 1024
COLS = 1536
ROW_NNZ = 16
GPU_COUNT = 3
RHS_COLS = 8


def Task_Run():
    local_path = Path(__file__).with_name("local_data.npz")
    with np.load(local_path, allow_pickle=False) as data:
        values, indices, indptr = data["values"], data["indices"], data["indptr"]
        rhs = data["rhs"]

    if (values.shape != (GPU_COUNT, ROWS * ROW_NNZ)
            or indices.shape != values.shape or rhs.shape != (GPU_COUNT, COLS, RHS_COLS)
            or values.dtype != np.float32 or rhs.dtype != np.float32
            or indices.dtype != np.int32 or indptr.dtype != np.int32
            or not np.array_equal(indptr, np.arange(ROWS + 1) * ROW_NNZ)):
        raise ValueError("unexpected CSR or dense input layout")
    row_indices = indices.reshape(GPU_COUNT, ROWS, ROW_NNZ)
    if np.any(indices < 0) or np.any(indices >= COLS) or np.any(np.diff(row_indices, axis=2) <= 0):
        raise ValueError("CSR column indices must be in bounds, sorted, and unique within each row")

    devices = jax.devices()
    if len(devices) != GPU_COUNT or any(device.platform not in ("gpu", "cuda") for device in devices):
        raise RuntimeError(f"expected exactly {GPU_COUNT} CUDA devices, got {devices}")

    @jax.jit
    def _task_sparse_product(data, columns, offsets, dense):
        csr = sparse.CSR((data, columns, offsets), shape=(ROWS, COLS))
        return csr @ dense

    products = []
    used_devices = []
    cusparse_targets = []
    for index, device in enumerate(devices):
        operands = tuple(jax.device_put(array, device) for array in
                         (values[index], indices[index], indptr, rhs[index]))
        compiled = _task_sparse_product.lower(*operands).compile()
        target = "cusparse_csr_matmat_ffi"
        if target not in (compiled.as_text() or ""):
            raise RuntimeError(f"{device}: compiled JAX computation lacks {target}")
        result = compiled(*operands).block_until_ready()
        if result.devices() != {device}:
            raise RuntimeError(f"result was not computed on the requested device {device}")

        product = np.asarray(result)
        reference = np.einsum("ij,ijk->ik", values[index].reshape(ROWS, ROW_NNZ),
                              rhs[index][row_indices[index]])
        np.testing.assert_allclose(product, reference, rtol=2e-4, atol=2e-5)
        products.append(product)
        used_devices.append(str(device))
        cusparse_targets.append(target)
        print(f"{device}: {target}, verified {product.shape}", flush=True)

    product = np.stack(products)
    summary = {
        "verified": True,
        "backend": jax.default_backend(),
        "used_devices": used_devices,
        "cusparse_targets": cusparse_targets,
        "result_shape": list(product.shape),
    }
    Task_Publish(local_path, {"product": product}, summary)


if __name__ == "__main__":
    Task_Run()
