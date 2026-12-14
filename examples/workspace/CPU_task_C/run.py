"""Run a CPU-only JAX matrix calculation with the uploaded input."""

import os
from pathlib import Path

# Select CPU before JAX initialization; cap reference BLAS and OpenMP threads
# at the requested CPU allocation (or the process's smaller affinity mask).
os.environ["JAX_PLATFORMS"] = "cpu"
_task_cpu_threads = max(1, min(10, len(os.sched_getaffinity(0))))
for _task_thread_env in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_task_thread_env] = str(_task_cpu_threads)

import jax
import jax.numpy as jnp
import numpy as np

from task_support import Task_Publish


def Task_Run() -> None:
    local_path = Path(__file__).with_name("local_data.npz")
    with np.load(local_path, allow_pickle=False) as data:
        lhs, rhs, bias = data["lhs"], data["rhs"], data["bias"]

    devices = jax.devices()
    if jax.default_backend() != "cpu" or any(device.platform != "cpu" for device in devices):
        raise RuntimeError("CPU_task_C requires the JAX CPU backend")
    device = devices[0]

    @jax.jit
    def _task_calculate(left, right, offset):
        product = jnp.matmul(left, right)
        transformed = jnp.tanh(product + offset)
        return {
            "product": product,
            "transformed": transformed,
            "row_rms": jnp.sqrt(jnp.mean(jnp.square(transformed), axis=1)),
            "column_mean": jnp.mean(transformed, axis=0),
        }

    # All production numerical operations use JAX; NumPy supplies an
    # independent reference and converts completed arrays for serialization.
    results = jax.device_get(_task_calculate(
        jax.device_put(lhs, device), jax.device_put(rhs, device), jax.device_put(bias, device)
    ))
    product = lhs @ rhs
    transformed = np.tanh(product + bias)
    reference = {
        "product": product,
        "transformed": transformed,
        "row_rms": np.sqrt(np.mean(np.square(transformed), axis=1)),
        "column_mean": np.mean(transformed, axis=0),
    }
    for name, expected in reference.items():
        np.testing.assert_allclose(results[name], expected, rtol=2e-4, atol=2e-3)

    summary = {
        "verified": True,
        "backend": jax.default_backend(),
        "used_devices": [str(device)],
        "cpu_thread_limit": _task_cpu_threads,
        "result_shape": list(results["product"].shape),
        "maximum_product_error": float(np.max(np.abs(results["product"] - product))),
    }
    Task_Publish(local_path, results, summary)


if __name__ == "__main__":
    Task_Run()
