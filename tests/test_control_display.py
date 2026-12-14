"""Exercise the installed SDK without connecting to a controller."""

from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import ComputeResource as CS


class Display_ControlTest(unittest.TestCase):
    def setUp(self):
        self.output = StringIO()
        self.config = Path("fixture.toml")

    def _display_check(self, original, display, reply, *args, **kwargs):
        with patch.object(CS, original, return_value=reply) as call:
            result = display(*args, **kwargs, config=self.config, stream=self.output)
        call.assert_called_once_with(*args, **kwargs, config=self.config)
        self.assertIs(result, reply)
        return self.output.getvalue()

    def test_queue_entrypoint_time_and_position(self):
        task = {"workflow_id": "example", "task_id": "task-0", "job_id": 25, "state": "QUEUED",
                "pool": "local", "queue_reason": "Resources", "queue_position": 9}
        reply = {"user_pending_count": 1, "task_limit": 8, "task_remaining": 7, "task_list": [task]}
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, XDG_STATE_HOME=root):
            path = Path(root) / "ComputeResource/submissions/example.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps({"called_at": "2026-04-05T03:02:01+00:00",
                                        "entrypoints": {"task-0": "case/run.py"}}))
            text = self._display_check("user_queue", CS.Queue_Display, reply)
            for field in ("case/run.py", "调用时间", "example", "task-0", "local", "25", "Resources", "9"):
                self.assertIn(field, text)
            self.output.truncate(0)
            self.output.seek(0)
            task["workflow_id"] = "20260405-030201-compute-example"
            text = self._display_check("user_queue", CS.Queue_Display, reply)
            self.assertIn("未记录", text)
            self.assertIn("受理时间", text)

    def test_queue_missing_snapshot_is_not_empty(self):
        with patch.object(CS, "user_queue", return_value={"user_pending_count": None, "task_list": []}), \
                redirect_stdout(self.output):
            CS.Queue_Display()
        self.assertIn("无法获取", self.output.getvalue())
        self.assertNotIn("0 个", self.output.getvalue())

    def test_cancel_task_reports_pending_state(self):
        task = {"task_id": "task-3", "state": "CANCELLING", "job_id": 42}
        text = self._display_check("cancel_task", CS.Task_CancelAndDisplay, task, "example", "task-3")
        self.assertIn("example", text)
        self.assertIn("task-3", text)
        self.assertIn("CANCELLING", text)
        self.assertNotIn("已取消", text)

    def test_cancel_workflow_reports_each_outcome(self):
        reply = {"workflow_id": "batch", "accepted": False, "task_results": [
            {"task_id": "done", "state": "PASSED"},
            {"task_id": "pending", "state": "CANCELLED"},
            {"task_id": "other", "state": "RUNNING", "accepted": False, "error": "unavailable"}]}
        text = self._display_check("cancel_workflow", CS.Workflow_CancelAndDisplay, reply, "batch")
        for field in ("done", "PASSED", "pending", "CANCELLED", "other", "unavailable"):
            self.assertIn(field, text)

    def test_device_quota_preserves_zero_and_unknown(self):
        reply = {"user": "demo", "gpu_used": None, "gpu_limit": 4, "gpu_committed": 4,
                 "gpu_model_limits": {"Fixture": 4}, "gpu_model_committed": {"fixture": 4},
                 "gpu_dispatch_remaining": 0, "nodes": [
                     {"node": "node-a", "state": "IDLE", "executor_connected": True,
                      "gpu": {"total": 2, "free_indices": [0]}, "cpu": {"unallocated": 8}}]}
        text = self._display_check("user_device_status", CS.Device_Display, reply, pool="local")
        for field in ("未知", "可再派发 0", "Fixture · 已占额度 4/4", "node-a", "IDLE"):
            self.assertIn(field, text)

    def test_institution_displays_partition_limits(self):
        limit = {"cpus": 32, "memory_mib": 131072, "gpus": 0}
        reply = {"pool": "institution", "user": "demo", "gpu_limit": 8, "executor_connected": True,
                 "partitions": {"cpu": {"limit": limit, "remaining": dict(limit, cpus=24)}},
                 "nodes": [{"node": "external", "cpus": 200, "memory_mib": 262144}]}
        text = self._display_check("user_device_status", CS.Device_Display, reply, pool="institution")
        for field in ("cpu", "24", "32", "128 GiB", "GPU 0"):
            self.assertIn(field, text)
        self.assertNotIn("GPU 8", text)

    def test_history_separates_success_from_delivery(self):
        reply = [{"workflow_id": "example", "finished_at": "2026-04-05T03:02:01+00:00",
                  "success": True, "delivery": {"status": "failed", "error": "target exists"},
                  "task_list": [{"task_id": "task-4", "job_id": 123, "state": "PASSED"}]}]
        text = self._display_check("history", CS.History_Display, reply, days=2)
        for field in ("example", "计算成功", "交付失败", "target exists", "task-4", "123"):
            self.assertIn(field, text)

    def test_control_error_propagates_without_retry(self):
        with patch.object(CS, "cancel_task", side_effect=RuntimeError("lost reply")) as cancel:
            with self.assertRaisesRegex(RuntimeError, "lost reply"):
                CS.Task_CancelAndDisplay("example", "task-3", stream=self.output)
        cancel.assert_called_once()
        self.assertEqual("", self.output.getvalue())
