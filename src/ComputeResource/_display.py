"""Render the Compute event stream in a user's terminal."""

import base64
import codecs
import sys


class Compute_Display:
    """Display a workflow's status and console output as it arrives."""

    def __init__(self, stream=None):
        self._stream = sys.stdout if stream is None else stream
        self._console_streams = {}
        self._section = None

    def __call__(self, event):
        accepted = event.get("accepted")
        event_type = event.get("type")
        if accepted is True:
            tasks = len(event["task_ids"])
            self._display_line(f"[已受理] {event['workflow_id']} · {tasks} 个任务")
        elif accepted is False:
            self._display_line(f"[提交被拒绝] {event['error']}")
        elif event_type == "source_received":
            self._display_line("[上传] 源码包已收到")
        elif event_type == "console":
            self._display_console(event)
        elif event_type == "log":
            self._display_log(event)
        elif event_type == "progress":
            for job in event["jobs"]:
                self._display_job(job)
        elif event_type == "result":
            self._display_finish(event)
        elif event_type == "error":
            self._display_flush()
            self._display_line(f"[连接错误] {event['error']}")

    def _display_line(self, text):
        self._display_write(text + "\n", section="ComputeResource")

    def _display_write(self, text, *, section):
        if section != self._section:
            self._stream.write(f"────────── {section} ──────────\n")
            self._section = section
        self._stream.write(text)
        self._stream.flush()

    def _display_job(self, job):
        details = [job["state"]]
        if job.get("job_id") is not None:
            details.append(f"Job {job['job_id']}")
        if reason := job.get("queue_reason"):
            details.append(f"Slurm 排队 {reason}")
        if node := job.get("executor_name"):
            details.append(node)
        if (gpus := job.get("allocation", {}).get("gpus")) is not None:
            details.append(f"GPU {gpus}")
        if job.get("exit_code") is not None:
            details.append(f"退出码 {job['exit_code']}")
        self._display_line(f"[{job['task_id']}] " + " · ".join(details))

    def _display_log(self, event):
        name = event.get("event")
        if name == "job_state":
            self._display_job(event["job"])
        elif name == "workflow_status":
            self._display_line(f"[进度] {event['phase']} · 已完成 {event['finished']}/{event['job_count']}")
        elif name == "collecting_reports":
            self._display_line("[报告归集] " + ", ".join(event["nodes"]))
        elif name == "report_state":
            self._display_line(f"[报告归集] {event['node']} · {event['state']}")
        elif message := event.get("message"):
            self._display_line(f"[调度] {message}")

    def _display_console(self, event):
        key = (event["workflow_id"], event["task_id"], event["job_id"])
        offset = event["offset"]
        data = base64.b64decode(event["data"], validate=True)
        previous = self._console_streams.get(key)
        if previous is None:
            decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
            tail = ""
        else:
            position, decoder, tail = previous
            if offset > position:
                self._display_tail(decoder, tail)
                self._display_line(f"[{event['task_id']}] 控制台输出缺少 {offset - position} 字节")
                decoder.reset()
                tail = ""
            elif offset < position:
                # A repeated event may overlap output already displayed or buffered.
                data = data[position - offset:]
                if not data:
                    return
                offset = position

        text = tail + decoder.decode(data)
        end = text.rfind("\n") + 1
        if end:
            self._display_write(text[:end], section="用户程序")
        self._console_streams[key] = (offset + len(data), decoder, text[end:])

    def _display_tail(self, decoder, tail):
        if text := tail + decoder.decode(b"", final=True):
            self._display_write(text + "\n", section="用户程序")

    def _display_flush(self):
        for _, decoder, tail in self._console_streams.values():
            self._display_tail(decoder, tail)
        self._console_streams.clear()

    def _display_finish(self, event):
        self._display_flush()
        if event.get("cancelled"):
            status = "已取消"
        else:
            status = "成功" if event["success"] else "失败"
        details = [status]
        if event.get("elapsed_seconds") is not None:
            details.append(f"耗时 {event['elapsed_seconds']:.2f} 秒")
        self._display_line("[完成] " + " · ".join(details))
        for job in event.get("job_results", []):
            self._display_job(job)
        for node, state in event.get("report_states", {}).items():
            self._display_line(f"[报告归集] {node} · {state}")
        for error in event.get("errors", []):
            self._display_line(f"[错误] {error}")
        delivery = event.get("delivery") or {}
        if delivery.get("status") in {"failed", "unconfirmed"}:
            self._display_line(f"[结果交付] {delivery.get('error', '未确认')}")
        if result_dir := event.get("result_dir"):
            self._display_line(f"[报告输出目录] {result_dir}")
