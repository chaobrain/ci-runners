"""Run a single-GPU calculation and emit formatted console output."""

import json
import math
import os
import time


def Task_Run():
    print(
        "=== GPU_task_D | GPU 日志演示 ===\n"
        "  [初始化] 加载 JAX GPU 后端",
        flush=True,
    )
    os.environ["JAX_PLATFORMS"] = "cuda"
    os.environ["XLA_PYTHON_CLIENT_PREALLOCATE"] = "false"
    import jax
    import jax.numpy as jnp

    devices = jax.local_devices()
    if len(devices) != 1 or devices[0].platform not in ("gpu", "cuda"):
        raise RuntimeError(f"GPU_task_D 需要恰好一张 GPU，当前设备为 {devices}")
    device = devices[0]
    matrix_size = 1024
    sample_count = 6
    print(
        f"  [设备] {device.device_kind}，编号 {device.id}\n"
        f"  [输入] float32 矩阵 {matrix_size} × {matrix_size}\n"
        "  [预热] JIT 编译并执行首轮矩阵乘法",
        flush=True,
    )

    @jax.jit
    def _task_measure(lhs, rhs, scale):
        product = jnp.matmul(lhs, rhs, precision=jax.lax.Precision.HIGHEST) * scale
        return jnp.stack((jnp.mean(product), jnp.linalg.norm(product), jnp.max(jnp.abs(product))))

    coordinates = jnp.linspace(-1.0, 1.0, matrix_size, dtype=jnp.float32)
    row, column = coordinates[:, None], coordinates[None, :]
    lhs = jnp.sin(3 * row + column) + 0.25
    rhs = jnp.cos(row - 2 * column)
    warmup = _task_measure(lhs, rhs, 1.0).block_until_ready()
    if warmup.devices() != {device}:
        raise RuntimeError("GPU_task_D 的计算结果未位于分配的 GPU")

    header = f"{'Step':>4}  {'Elapsed ms':>10}  {'Mean':>12}  {'L2 norm':>12}  {'Max abs':>12}"
    separator = "-" * len(header)
    print(f"\n[采样] 矩阵乘法结果统计\n{header}\n{separator}", flush=True)
    for step in range(1, sample_count + 1):
        started_at = time.perf_counter()
        stats = _task_measure(lhs, rhs, 1.0 / step).block_until_ready()
        elapsed_ms = (time.perf_counter() - started_at) * 1000
        mean, norm, maximum = map(float, stats.tolist())
        if not all(map(math.isfinite, (mean, norm, maximum))):
            raise RuntimeError(f"第 {step} 轮 GPU 计算产生了非有限值")
        print(
            f"{step:>4d}  {elapsed_ms:>10.3f}  {mean:>12.5f}  {norm:>12.3f}  {maximum:>12.3f}",
            flush=True,
        )
        if step < sample_count:
            # Space out the rows so the client can show separate console events.
            time.sleep(1.2)

    summary = {
        "任务": "GPU_task_D",
        "设备": {"backend": jax.default_backend(), "name": device.device_kind, "id": device.id},
        "matrix_shape": [matrix_size, matrix_size],
        "samples": sample_count,
        "last_sample": {"mean": round(mean, 5), "l2_norm": round(norm, 3), "max_abs": round(maximum, 3)},
    }
    print(f"{separator}\n\n[完成] 计算摘要\n{json.dumps(summary, ensure_ascii=False, indent=2)}", flush=True)


if __name__ == "__main__":
    Task_Run()
