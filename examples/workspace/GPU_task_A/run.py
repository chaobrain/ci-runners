"""GPU_task_A: 仅使用随源码打包的本地矩阵进行单卡 JAX 计算。"""

import os
from pathlib import Path

os.environ["JAX_PLATFORMS"] = "cuda"
os.environ["XLA_PYTHON_CLIENT_PREALLOCATE"] = "false"

import jax
import jax.numpy as jnp
import numpy as np

from task_support import Task_Publish


def Task_Run():
    local_path = Path(__file__).with_name("local_data.npz")
    with np.load(local_path, allow_pickle=False) as arrays:
        lhs, rhs = arrays["lhs"], arrays["rhs"]
    if lhs.shape != (768, 1024) or rhs.shape != (1024, 512):
        raise ValueError("GPU_task_A 输入矩阵形状不匹配")
    if lhs.dtype != np.float32 or rhs.dtype != np.float32:
        raise ValueError("GPU_task_A 输入矩阵必须为 float32")

    devices = jax.local_devices()
    if len(devices) != 1 or devices[0].platform not in ("gpu", "cuda"):
        raise RuntimeError(f"GPU_task_A 必须恰好使用一张 GPU，当前设备：{devices}")

    @jax.jit
    def _task_calculate(a, b):
        product = jnp.matmul(a, b, precision=jax.lax.Precision.HIGHEST)
        row_norms = jnp.sqrt(jnp.sum(jnp.square(product), axis=1))
        return product, row_norms

    product, row_norms = _task_calculate(
        jax.device_put(lhs, devices[0]),
        jax.device_put(rhs, devices[0]),
    )
    product.block_until_ready()
    row_norms.block_until_ready()
    if product.devices() != {devices[0]} or row_norms.devices() != {devices[0]}:
        raise RuntimeError("GPU_task_A 计算结果未位于分配的 GPU")

    product_array = np.asarray(product)
    row_norms_array = np.asarray(row_norms)
    reference = lhs @ rhs
    np.testing.assert_allclose(product_array, reference, rtol=1e-4, atol=3e-3)
    np.testing.assert_allclose(
        row_norms_array, np.linalg.norm(reference, axis=1), rtol=1e-4, atol=3e-3
    )

    summary = {
        "verified": True,
        "backend": jax.default_backend(),
        "used_devices": [str(devices[0])],
        "result_shape": list(product_array.shape),
        "max_abs_error": float(np.max(np.abs(product_array - reference))),
    }
    Task_Publish(local_path, {"product": product_array, "row_norms": row_norms_array}, summary)
    print(f"GPU_task_A: {summary}", flush=True)


if __name__ == "__main__":
    Task_Run()
