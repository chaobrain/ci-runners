# Copyright 2026 BrainX Ecosystem Limited. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# ==============================================================================

"""Shared aggregation of pytest JSON events for workers and workflow reports."""

import json
from dataclasses import dataclass, field


PRIMARY = ("passed", "failed", "skipped")
EXTRA = ("errors", "xfailed", "xpassed")
CATEGORIES = {key: key for key in (*PRIMARY, "xfailed", "xpassed")} | {"error": "errors"}


@dataclass
class PytestProgress:
    last_nodeid: str = ""
    last_failed: str = ""
    sessions: dict = field(default_factory=dict)
    phases: dict = field(default_factory=dict)
    has_pytest: bool = False

    def record_event(self, event):
        kind = event.get("type")
        if kind not in ("sessionstart", "sessionfinish", "logstart", "report", "test_report"):
            return
        session_id = event.get("session_id")
        self.has_pytest = True
        counts = self.sessions.setdefault(session_id, dict.fromkeys((*PRIMARY, *EXTRA), 0))
        if kind == "sessionfinish":
            final = event.get("counts")
            if isinstance(final, dict) and all(type(final.get(key)) is int and final[key] >= 0 for key in PRIMARY):
                # The terminal reporter knows pytest's exact native counting,
                # including subtests, xfail and collection/setup/teardown errors.
                self.sessions[session_id] = {
                    key: final[key] if type(final.get(key)) is int and final[key] >= 0 else 0
                    for key in (*PRIMARY, *EXTRA)
                }
            return
        nodeid = event.get("nodeid")
        if not nodeid:
            return
        self.last_nodeid = nodeid
        if kind not in ("report", "test_report"):
            return
        outcome = event.get("outcome")
        if outcome == "failed":
            self.last_failed = nodeid
        if "summary_category" in event:
            category = CATEGORIES.get(event["summary_category"])
            if category and event.get("count_towards_summary", True):
                counts[category] += 1
            return

        # Earlier producers did not distinguish pytest subreports. Keep the
        # last call for the parent test, but retain preceding failed subreports.
        # Successful subtests are not ordinary passed tests in pytest's summary.
        key = session_id, nodeid
        phases = self.phases.setdefault(key, {})
        phase = event.get("when")
        if phase == "call" and phases.get("call") == "failed":
            counts["failed"] += 1
        phases[phase] = outcome
        if phase == "teardown":
            result = (
                "failed" if "failed" in phases.values() else "skipped" if "skipped" in phases.values() else "passed"
            )
            counts[result] += 1
            self.phases.pop(key, None)

    def counts(self):
        if not self.has_pytest:
            return {}
        totals = {key: sum(counts[key] for counts in self.sessions.values()) for key in (*PRIMARY, *EXTRA)}
        return {key: value for key, value in totals.items() if key in PRIMARY or value}

    @property
    def passed(self):
        return self.counts().get("passed", 0)

    @property
    def failed(self):
        return self.counts().get("failed", 0)

    @property
    def skipped(self):
        return self.counts().get("skipped", 0)

    def summary(self, elapsed_seconds):
        return {
            **dict.fromkeys(PRIMARY, 0),
            **self.counts(),
            "has_pytest": self.has_pytest,
            "last_nodeid": self.last_nodeid,
            "last_failed": self.last_failed,
            "elapsed_seconds": round(elapsed_seconds, 1),
        }


def read_job_pytest_events(event_file, offset, progress):
    if not event_file.is_file():
        return offset
    # Workers can sample while the pytest process is still writing a line.
    with event_file.open("rb") as stream:
        stream.seek(offset)
        while line := stream.readline():
            if not line.endswith(b"\n"):
                break
            offset = stream.tell()
            try:
                event = json.loads(line)
            except (ValueError, UnicodeError):
                continue
            if isinstance(event, dict):
                progress.record_event(event)
    return offset


def pytest_counts(path):
    progress = PytestProgress()
    read_job_pytest_events(path, 0, progress)
    return progress.counts()
