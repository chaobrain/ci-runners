"""Bounded, private service logs and idempotent Executor log collection.

This is a separate operational store, never a Task console or a Workflow journal.
A source generation and sequence identify records even across reconnects; the
central sequence is used only to order/query the merged log.
"""
from __future__ import annotations

import base64
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import uuid

MAX_PAGE = 1000
MAX_MESSAGE = 2048
SOURCES = {"scheduler", "executor"}
LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
MAX_SQL_INTEGER = (1 << 63) - 1


def utc_now():
    return datetime.now(timezone.utc)


def format_time(value):
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def read_time(value):
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError("invalid log time")
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("a timezone is required")
        return format_time(parsed)
    except (ValueError, OverflowError):
        raise ValueError("invalid log time") from None


def integer(value, lower=0, upper=MAX_SQL_INTEGER):
    return type(value) is int and lower <= value <= upper


def node_name(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", value) or value in {".", ".."}:
        raise ValueError("invalid log node")
    return value


def generation_id(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value) is not None


SCHEMA = """
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS logs(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    time TEXT NOT NULL,
    source TEXT NOT NULL,
    node TEXT NOT NULL,
    level TEXT NOT NULL,
    message TEXT NOT NULL,
    origin_generation TEXT NOT NULL,
    origin_seq INTEGER,
    UNIQUE(node, source, origin_generation, origin_seq)
);
CREATE INDEX IF NOT EXISTS log_time ON logs(time, seq);
CREATE TABLE IF NOT EXISTS collections(
    node TEXT PRIMARY KEY,
    generation TEXT,
    cursor INTEGER NOT NULL DEFAULT 0,
    collected_at TEXT,
    gap TEXT,
    error TEXT,
    pending INTEGER NOT NULL DEFAULT 0
);
"""


class ServiceLogStore:
    """Local durable log file; central instances additionally collect Executor pages."""

    def __init__(self, path, *, source="scheduler", node="controller",
                 retention_days=30, max_records=100000):
        if source not in SOURCES or not integer(retention_days, 1, 36500) or not integer(max_records, 1):
            raise ValueError("invalid service log configuration")
        self.path = Path(path)
        self.source, self.node = source, node_name(node)
        self.retention_days, self.max_records = retention_days, max_records
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
        with self._connection() as connection:
            connection.executescript(SCHEMA)
            connection.execute("INSERT OR IGNORE INTO metadata VALUES ('generation', ?)", (uuid.uuid4().hex,))
            self.generation = connection.execute(
                "SELECT value FROM metadata WHERE key='generation'").fetchone()[0]

    @contextmanager
    def _connection(self):
        # Threads and independent SSH invocations open independent connections;
        # transactions serialize the source sequence and collector cursor.
        with closing(sqlite3.connect(self.path, timeout=5)) as connection:
            connection.row_factory = sqlite3.Row
            with connection:
                yield connection

    def _cutoff(self):
        return format_time(utc_now() - timedelta(days=self.retention_days))

    def _prune(self, connection):
        connection.execute("DELETE FROM logs WHERE time < ?", (self._cutoff(),))
        connection.execute(
            "DELETE FROM logs WHERE seq < COALESCE((SELECT seq FROM logs ORDER BY seq DESC LIMIT 1 OFFSET ?), 0)",
            (self.max_records - 1,))

    def emit(self, level, message):
        """Write a service event. Callers must not supply user payloads or credentials."""
        if level not in LEVELS or not isinstance(message, str):
            raise ValueError("invalid service log event")
        with self._connection() as connection:
            sequence = connection.execute(
                "INSERT INTO logs(time,source,node,level,message,origin_generation) VALUES (?,?,?,?,?,?)",
                (format_time(utc_now()), self.source, self.node, level, message[:MAX_MESSAGE], self.generation)
            ).lastrowid
            self._prune(connection)
            return sequence

    @staticmethod
    def _public(row):
        return {name: row[name] for name in ("seq", "time", "source", "node", "level", "message")}

    def pull(self, cursor=0, limit=100, generation=None):
        """Fixed source protocol: read records after an inclusive source cursor."""
        if not integer(cursor) or not integer(limit, 1, MAX_PAGE) or (
                generation is not None and not generation_id(generation)):
            raise ValueError("invalid log collection request")
        if self.source != "executor":
            raise ValueError("only the Executor source is collectable")
        with self._connection() as connection:
            connection.execute("BEGIN")
            bounds = connection.execute(
                "SELECT MIN(seq), MAX(seq) FROM logs WHERE source=? AND node=? AND time>=?",
                (self.source, self.node, self._cutoff())).fetchone()
            oldest, newest = bounds
            # The sequence survives pruning, including a period when every
            # source row has expired. Never advertise an empty page as a
            # complete history if records were lost.
            source_max = connection.execute("SELECT seq FROM sqlite_sequence WHERE name='logs'").fetchone()
            source_max = source_max[0] if source_max else 0
            reset = generation is not None and generation != self.generation
            if reset:
                cursor = 0
            gap = reset or (oldest is not None and oldest > cursor + 1)
            rows = connection.execute(
                "SELECT seq,time,source,node,level,message FROM logs WHERE source=? AND node=? AND time>=? "
                "AND seq>? ORDER BY seq LIMIT ?",
                (self.source, self.node, self._cutoff(), cursor, limit + 1)).fetchall()
            page = rows[:limit]
            next_cursor = cursor
            for row in page:
                gap = gap or row["seq"] != next_cursor + 1
                next_cursor = row["seq"]
            if not page and source_max > cursor:
                gap, next_cursor = True, source_max
            return {"generation": self.generation, "records": [self._public(row) for row in page],
                    "next_cursor": next_cursor,
                    "oldest_cursor": oldest, "newest_cursor": newest, "has_more": source_max > next_cursor,
                    "gap": gap}

    def collector_state(self, node):
        node = node_name(node)
        with self._connection() as connection:
            row = connection.execute("SELECT generation,cursor FROM collections WHERE node=?", (node,)).fetchone()
            return dict(row) if row else {"generation": None, "cursor": 0}

    @staticmethod
    def _validate_page(node, page, previous):
        expected = {"generation", "records", "next_cursor", "oldest_cursor", "newest_cursor", "has_more", "gap"}
        if not isinstance(page, dict) or set(page) != expected or not generation_id(page["generation"]):
            raise ValueError("invalid Executor log page")
        records = page["records"]
        if not isinstance(records, list) or len(records) > MAX_PAGE or not integer(page["next_cursor"]):
            raise ValueError("invalid Executor log page")
        if not all(page[k] is None or integer(page[k], 1) for k in ("oldest_cursor", "newest_cursor")):
            raise ValueError("invalid Executor log page")
        oldest, newest = page["oldest_cursor"], page["newest_cursor"]
        if (oldest is None) != (newest is None) or (oldest is not None and oldest > newest):
            raise ValueError("invalid Executor log bounds")
        if type(page["has_more"]) is not bool or type(page["gap"]) is not bool:
            raise ValueError("invalid Executor log page")
        reset = previous["generation"] is not None and previous["generation"] != page["generation"]
        last = 0 if reset else previous["cursor"]
        normalized = []
        for record in records:
            if (not isinstance(record, dict) or set(record) != {"seq", "time", "source", "node", "level", "message"}
                    or not integer(record["seq"], 1) or record["source"] != "executor" or record["node"] != node
                    or not isinstance(record["level"], str) or record["level"] not in LEVELS
                    or not isinstance(record["message"], str)
                    or len(record["message"]) > MAX_MESSAGE):
                raise ValueError("invalid Executor log record")
            if (record["seq"] <= last or oldest is None or not oldest <= record["seq"] <= newest
                    or (record["seq"] != last + 1 and not page["gap"])):
                raise ValueError("out-of-order Executor log page")
            last = record["seq"]
            normalized.append({**record, "time": read_time(record["time"])})
        if not records and page["has_more"]:
            raise ValueError("empty Executor log page cannot have pending records")
        if last != page["next_cursor"] and not (
                not records and page["gap"] and page["next_cursor"] > last and not page["has_more"]):
            raise ValueError("invalid Executor log cursor")
        return normalized, reset

    def ingest_page(self, node, page):
        """Merge a validated page and remember its source cursor atomically."""
        node = node_name(node)
        if self.source != "scheduler":
            raise ValueError("Executor stores cannot collect other nodes")
        with self._connection() as connection:
            # Begin a write transaction before reading the cursor; overlapping
            # collection attempts cannot roll an already-advanced cursor back.
            connection.execute("BEGIN IMMEDIATE")
            previous = connection.execute("SELECT generation,cursor,gap FROM collections WHERE node=?",
                                          (node,)).fetchone()
            state = dict(previous) if previous else {"generation": None, "cursor": 0, "gap": None}
            # A retry of an acknowledged page is harmless, including after a
            # controller crash. No cursor moves backwards within a generation.
            if (isinstance(page, dict) and page.get("generation") == state["generation"]
                    and isinstance(page.get("records"), list) and page["records"]
                    and integer(page.get("next_cursor")) and page["next_cursor"] <= state["cursor"]):
                first = page["records"][0]
                if not isinstance(first, dict) or not integer(first.get("seq"), 1):
                    raise ValueError("invalid duplicate Executor log page")
                self._validate_page(node, page, {"generation": state["generation"], "cursor": first["seq"] - 1})
                return 0
            records, reset = self._validate_page(node, page, state)
            for record in records:
                connection.execute(
                    "INSERT OR IGNORE INTO logs(time,source,node,level,message,origin_generation,origin_seq) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (record["time"], "executor", node, record["level"], record["message"],
                     page["generation"], record["seq"]))
            gap = state["gap"]
            if reset or page["gap"]:
                gap = "source restarted or earlier log records no longer retained"
            connection.execute(
                "INSERT INTO collections(node,generation,cursor,collected_at,gap,error,pending) VALUES (?,?,?,?,?,NULL,?) "
                "ON CONFLICT(node) DO UPDATE SET generation=excluded.generation,cursor=excluded.cursor,"
                "collected_at=excluded.collected_at,gap=excluded.gap,error=NULL,pending=excluded.pending",
                (node, page["generation"], page["next_cursor"], format_time(utc_now()), gap, int(page["has_more"])))
            self._prune(connection)
            return len(records)

    def mark_collection_error(self, node):
        node = node_name(node)
        with self._connection() as connection:
            connection.execute(
                "INSERT INTO collections(node,error) VALUES (?, 'collection unavailable') "
                "ON CONFLICT(node) DO UPDATE SET error='collection unavailable'",
                (node,))

    @staticmethod
    def _cursor(data):
        return base64.urlsafe_b64encode(json.dumps(data, separators=(",", ":")).encode()).decode()

    @staticmethod
    def _decode_cursor(cursor):
        try:
            if not isinstance(cursor, str) or len(cursor) > 1024:
                raise ValueError("invalid cursor")
            value = json.loads(base64.b64decode(cursor.encode(), altchars=b"-_", validate=True))
            if not isinstance(value, dict) or set(value) != {"time", "seq", "watermark"}:
                raise ValueError("invalid cursor")
            if not integer(value["seq"], 1) or not integer(value["watermark"], value["seq"]):
                raise ValueError("invalid cursor")
            value["time"] = read_time(value["time"])
            return value
        except (ValueError, TypeError, UnicodeError, OverflowError):
            raise ValueError("invalid log query cursor") from None

    def query(self, start_time=None, end_time=None, limit=100, cursor=None):
        """Read a bounded, time-ordered page, excluding newly inserted rows on later pages."""
        if not integer(limit, 1, MAX_PAGE):
            raise ValueError("invalid log query limit")
        start = read_time(start_time) if start_time is not None else None
        end = read_time(end_time) if end_time is not None else None
        if start is not None and end is not None and start >= end:
            raise ValueError("invalid log time interval")
        after = self._decode_cursor(cursor) if cursor is not None else None
        cutoff = self._cutoff()
        filters, args = ["time>=?"], [max(cutoff, start) if start is not None else cutoff]
        if end is not None:
            filters.append("time<?")
            args.append(end)
        with self._connection() as connection:
            connection.execute("BEGIN")
            bounds = connection.execute("SELECT MIN(time), MAX(time), COALESCE(MAX(seq),0) FROM logs WHERE time>=?",
                                        (cutoff,)).fetchone()
            first, last, current_max = bounds
            watermark = after["watermark"] if after is not None else current_max
            if watermark > current_max:
                raise ValueError("log query cursor no longer available")
            filters.append("seq<=?")
            args.append(watermark)
            if after is not None:
                filters.append("(time>? OR (time=? AND seq>?))")
                args += [after["time"], after["time"], after["seq"]]
            rows = connection.execute("SELECT seq,time,source,node,level,message FROM logs WHERE "
                                      + " AND ".join(filters) + " ORDER BY time,seq LIMIT ?",
                                      (*args, limit + 1)).fetchall()
            last_row = rows[min(limit, len(rows)) - 1] if rows else None
            next_cursor = (self._cursor({"time": last_row["time"], "seq": last_row["seq"], "watermark": watermark})
                           if len(rows) > limit else None)
            collections = [dict(row) for row in connection.execute(
                "SELECT node,collected_at,gap,error,pending FROM collections ORDER BY node")]
        return {"logs": [self._public(row) for row in rows[:limit]], "next_cursor": next_cursor,
                "available_from": first, "available_until": last,
                "collected_at": max((row["collected_at"] for row in collections if row["collected_at"]), default=None),
                "gaps": [row for row in collections if row["gap"] or row["error"] or row["pending"] or not row["collected_at"]]}
