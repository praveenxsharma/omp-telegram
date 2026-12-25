#!/usr/bin/env python3
"""Offline, aggregate-only diagnostics for an omp-telegram store. Python 3.10+."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import stat
import sys
import time

SCHEMA = 28
STATES = {
    "inbox": ("pending", "submitted", "done", "cancelled", "failed", "ignored", "uncertain"),
    "outbox": ("pending", "sending", "done", "cancelled", "failed", "sent", "uncertain"),
}


class ReportError(Exception):
    """Static public explanation; never contains database values or paths."""


def permit(action, arg1, arg2, database, source):
    # Even if the SQL is changed, no reads of payloads, chat IDs, paths or views.
    if source is None:
        if action == sqlite3.SQLITE_SELECT:
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_FUNCTION and arg2 in {"count", "sum", "max"}:
            return sqlite3.SQLITE_OK
        if action == sqlite3.SQLITE_READ and database == "main":
            if arg1 in STATES and arg2 in {"state", "updated_at"}:
                return sqlite3.SQLITE_OK
            if arg1 == "outbox" and arg2 == "next_attempt_at":
                return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def queue_metrics(db, table, now, window, stall):
    # All identifiers and expressions originate here; data from the caller is bound.
    states = STATES[table]
    due = "1" if table == "inbox" else "next_attempt_at <= :now"
    last_ready = "updated_at" if table == "inbox" else "max(updated_at, next_attempt_at)"
    # Avoid grouping by raw state: even a malformed value has a fixed public name.
    cases = " ".join(f"WHEN :s{i} THEN {i}" for i in range(len(states)))
    sql = f"""SELECT CASE state COLLATE BINARY {cases} ELSE {len(states)} END AS bucket,
        count(1),
        sum(CASE WHEN state IN ('failed','uncertain') AND updated_at BETWEEN :cut AND :now
            THEN 1 ELSE 0 END),
        sum(CASE WHEN state='pending' AND updated_at > 0 AND {due}
            AND {last_ready} <= :cut_stall THEN 1 ELSE 0 END),
        sum(CASE WHEN state='pending' AND NOT ({due}) THEN 1 ELSE 0 END)
        FROM main.{table} GROUP BY 1"""
    params = {f"s{i}": value for i, value in enumerate(states)}
    params.update(now=now, cut=now-window, cut_stall=now-stall)
    counts = dict.fromkeys((*states, "other"), 0)
    recent = {"failed": 0, "uncertain": 0}
    stale = delayed = 0
    for index, n, exceptions, overdue, future in db.execute(sql, params):
        bucket = states[index] if index < len(states) else "other"
        counts[bucket] = n
        if bucket in recent:
            recent[bucket] = exceptions
        stale += overdue
        delayed += future
    result = {"states": counts, "recent": recent, "overdue_pending": stale}
    if table == "outbox":
        result["scheduled_pending"] = delayed
    return result


def inspect(path, *, now=None, recent_hours=24, stall_seconds=300, timeout=5):
    now = int(time.time()) if now is None else now
    end = time.monotonic() + timeout
    try:
        if not stat.S_ISREG(path.stat().st_mode):
            raise ReportError("Choose an existing regular bridge database file.")
        uri = path.absolute().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=timeout)) as db:
            db.set_progress_handler(lambda: int(time.monotonic() >= end), 1000)
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("BEGIN")
            schema, = db.execute("PRAGMA main.user_version").fetchone()
            if schema != SCHEMA:
                raise ReportError("Unsupported store schema; this tool supports schema 28 only.")
            # Reject views and virtual tables. pragma_table_list needs SQLite >= 3.37.
            for table in STATES:
                rows = db.execute("SELECT type FROM pragma_table_list "
                                  "WHERE schema='main' AND name=?", (table,)).fetchall()
                if rows != [("table",)]:
                    raise ReportError("Missing or unsupported queue table.")
            db.set_authorizer(permit)
            queues = {table: queue_metrics(db, table, now, recent_hours*3600, stall_seconds)
                      for table in STATES}
    except (sqlite3.Error, OSError, ValueError):
        raise ReportError("Cannot inspect store: check file, schema, permissions, lock or time budget.") from None

    flags = []
    for table, metrics in queues.items():
        for key in ("failed", "uncertain"):
            if metrics["recent"][key]:
                flags.append(f"{table}.recent_{key}")
        if metrics["overdue_pending"]:
            flags.append(f"{table}.overdue_pending")
        if metrics["states"]["other"]:
            flags.append(f"{table}.unrecognized_state")
    return {"report_version": 1, "schema_version": SCHEMA, "sampled_at_unix": now,
            "recent_hours": recent_hours, "stall_seconds": stall_seconds,
            "queues": queues, "attention": flags}


def render(report):
    print(f"Queue snapshot | schema {report['schema_version']} | Unix {report['sampled_at_unix']}")
    for table, metrics in report["queues"].items():
        states = "  ".join(f"{k}={v}" for k, v in metrics["states"].items() if v)
        print(f"{table:6}  {states or 'empty'}")
        recent = metrics["recent"]
        line = (f"        last {report['recent_hours']}h: failed={recent['failed']} "
                f"uncertain={recent['uncertain']} | overdue pending={metrics['overdue_pending']}")
        if table == "outbox":
            line += f" | scheduled pending={metrics['scheduled_pending']}"
        print(line)
    print("Attention: " + (", ".join(report["attention"]) or "none in this snapshot"))


def bounded(maximum):
    def parse(value):
        if not value.isascii() or not value.isdecimal() or len(value) > len(str(maximum)):
            raise argparse.ArgumentTypeError(f"choose 1 through {maximum}")
        n = int(value)
        if not 1 <= n <= maximum:
            raise argparse.ArgumentTypeError(f"choose 1 through {maximum}")
        return n
    return parse


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("database", type=Path, help="explicit path to the local omp-telegram.db")
    p.add_argument("--json", action="store_true", help="emit a stable machine-readable snapshot")
    p.add_argument("--recent-hours", type=bounded(8760), default=24, metavar="HOURS")
    p.add_argument("--stall-seconds", type=bounded(604800), default=300, metavar="SECONDS")
    p.add_argument("--timeout", type=bounded(60), default=5, metavar="SECONDS",
                   help="limits SQLite lock waits and query work (default: 5)")
    p.add_argument("--fail-on-attention", action="store_true", help="exit 1 if a rule is triggered")
    args = p.parse_args(argv)
    try:
        report = inspect(args.database, recent_hours=args.recent_hours,
                         stall_seconds=args.stall_seconds, timeout=args.timeout)
    except ReportError as error:
        print(f"Queue report unavailable: {error}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(report, sort_keys=True))
    else:
        render(report)
    return int(args.fail_on_attention and bool(report["attention"]))


if __name__ == "__main__":
    sys.exit(main())
