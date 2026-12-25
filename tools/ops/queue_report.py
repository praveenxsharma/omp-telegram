#!/usr/bin/env python3
"""Offline, aggregate-only diagnostics for an omp-telegram store. Python 3.10+."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import stat
import sys
import time

SCHEMAS = (28, 29)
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


def queue_metrics(db, table, now, window, stall, inflight=1800):
    # All identifiers and expressions originate here; data from the caller is bound.
    states = STATES[table]
    due = "1" if table == "inbox" else "next_attempt_at <= :now"
    last_ready = "updated_at" if table == "inbox" else "max(updated_at, next_attempt_at)"
    inflight_state = "submitted" if table == "inbox" else "sending"
    # Avoid grouping by raw state: even a malformed value has a fixed public name.
    cases = " ".join(f"WHEN :s{i} THEN {i}" for i in range(len(states)))
    sql = f"""SELECT CASE state COLLATE BINARY {cases} ELSE {len(states)} END AS bucket,
        count(1),
        sum(CASE WHEN state IN ('failed','uncertain') AND updated_at BETWEEN :cut AND :now
            THEN 1 ELSE 0 END),
        sum(CASE WHEN state='pending' AND updated_at > 0 AND {due}
            AND {last_ready} <= :cut_stall THEN 1 ELSE 0 END),
        sum(CASE WHEN state='pending' AND NOT ({due}) THEN 1 ELSE 0 END),
        sum(CASE WHEN state=:inflight_state AND updated_at > 0 AND updated_at <= :cut_inflight THEN 1 ELSE 0 END)
        FROM main.{table} GROUP BY 1"""
    params = {f"s{i}": value for i, value in enumerate(states)}
    params.update(now=now, cut=now-window, cut_stall=now-stall, inflight_state=inflight_state, cut_inflight=now-inflight)
    counts = dict.fromkeys((*states, "other"), 0)
    recent = {"failed": 0, "uncertain": 0}
    stale = delayed = aged = 0
    for index, n, exceptions, overdue, future, old_inflight in db.execute(sql, params):
        bucket = states[index] if index < len(states) else "other"
        counts[bucket] = n
        if bucket in recent:
            recent[bucket] = exceptions
        stale += overdue
        delayed += future
        aged += old_inflight
    result = {"states": counts, "recent": recent, "overdue_pending": stale,
              "aged_inflight": aged, "retained_uncertain": counts["uncertain"]}
    if table == "outbox":
        result["scheduled_pending"] = delayed
    return result


def inspect(path, *, now=None, recent_hours=24, stall_seconds=300, inflight_seconds=1800, timeout=5):
    now = int(time.time()) if now is None else now
    if sqlite3.sqlite_version_info < (3, 37, 0):
        raise ReportError("SQLite 3.37 or newer is required; check the SQLite linked to Python.")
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
            if schema not in SCHEMAS:
                raise ReportError("Unsupported store schema; this tool supports schemas 28 and 29.")
            # Reject views and virtual tables. pragma_table_list needs SQLite >= 3.37.
            for table in STATES:
                rows = db.execute("SELECT type FROM pragma_table_list "
                                  "WHERE schema='main' AND name=?", (table,)).fetchall()
                if rows != [("table",)]:
                    raise ReportError("Missing or unsupported queue table.")
            db.set_authorizer(permit)
            queues = {table: queue_metrics(db, table, now, recent_hours*3600, stall_seconds, inflight_seconds)
                      for table in STATES}
    except FileNotFoundError:
        raise ReportError("File not found. Use the local omp-telegram.db from storage.data_dir.") from None
    except PermissionError:
        raise ReportError("Access denied. Use the service account or an authorized read-only copy.") from None
    except sqlite3.Error as err:
        # Python 3.11+ provides SQLite codes; older Python safely falls back.
        code = (getattr(err, "sqlite_errorcode", 0) or 0) & 0xff
        if code in (5, 6, 9):  # SQLITE_BUSY, SQLITE_LOCKED, SQLITE_INTERRUPT
            raise ReportError("Store busy or work budget exhausted. Retry later or increase --timeout.") from None
        if code in (11, 26):  # SQLITE_CORRUPT, SQLITE_NOTADB
            raise ReportError("Not a readable SQLite store. Check the file or inspect a verified backup.") from None
        if code == 14:  # SQLITE_CANTOPEN
            raise ReportError("Cannot open store. Check authorized read access and matching WAL sidecars.") from None
        raise ReportError("Cannot inspect store. Verify the queue schema and local file access.") from None
    except (OSError, ValueError):
        raise ReportError("Cannot inspect store. Verify the local file and access permissions.") from None

    flags = []
    for table, metrics in queues.items():
        for key in ("failed", "uncertain"):
            if metrics["recent"][key]:
                flags.append(f"{table}.recent_{key}")
        if metrics["overdue_pending"]:
            flags.append(f"{table}.overdue_pending")
        if metrics["aged_inflight"]:
            flags.append(f"{table}.aged_inflight")
        if metrics["retained_uncertain"] > metrics["recent"]["uncertain"]:
            flags.append(f"{table}.older_uncertain")
        if metrics["states"]["other"]:
            flags.append(f"{table}.unrecognized_state")
    return {"report_version": 2, "schema_version": schema, "sampled_at_unix": now,
            "recent_hours": recent_hours, "stall_seconds": stall_seconds, "inflight_seconds": inflight_seconds,
            "queues": queues, "attention": flags}


def render(report):
    stamp = datetime.fromtimestamp(report["sampled_at_unix"], timezone.utc)
    print(f"Queue snapshot | {stamp:%Y-%m-%d %H:%M:%S} UTC | schema {report['schema_version']}")
    print("Review needed." if report["attention"] else "No attention flags in this snapshot.")
    print(f"Recent window: {report['recent_hours']}h. Pending threshold: {report['stall_seconds']}s. In-flight review threshold: {report['inflight_seconds']}s.")
    for table, label in (("inbox", "Inbox: received work"), ("outbox", "Outbox: deliveries")):
        metrics = report["queues"][table]
        states = ", ".join(f"{k}: {v}" for k, v in metrics["states"].items() if v)
        print(f"\n{label}")
        print(f"  Retained states: {states or 'empty'}")
        recent = metrics["recent"]
        print(f"  Recently failed: {recent['failed']}. Recently uncertain: {recent['uncertain']}.")
        print(f"  Overdue pending: {metrics['overdue_pending']}.")
        print(f"  Older in-flight work: {metrics['aged_inflight']}. Retained uncertain records: {metrics['retained_uncertain']}.")
        if table == "outbox":
            print(f"  Waiting for a scheduled retry: {metrics['scheduled_pending']}.")
    kinds = {flag.split(".", 1)[1] for flag in report["attention"]}
    if kinds.intersection({"recent_uncertain", "older_uncertain"}):
        kinds.add("uncertain")
    steps = {
        "uncertain": "Check the conversation and workspace before resending an uncertain task; it may already have run.",
        "aged_inflight": "Review older in-flight work with the operator. Age is not a heartbeat or evidence of failure.",
        "recent_failed": "Review the service logs around the failure before retrying.",
        "overdue_pending": "Check that the service is running and whether earlier work is still blocking the queue.",
        "unrecognized_state": "Confirm that this tool matches the store schema; do not edit state rows.",
    }
    if kinds:
        print("\nNext steps:")
        for kind, step in steps.items():
            if kind in kinds:
                print(f"  - {step}")
    print("\nCounts alone do not verify service health or Telegram delivery.")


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
    p = argparse.ArgumentParser(
        description=__doc__,
        epilog="Exit codes: 0 report available; 1 attention with --fail-on-attention; 2 no report.",
    )
    p.add_argument("database", type=Path, help="explicit path to the local omp-telegram.db")
    p.add_argument("--json", action="store_true", help="emit a stable machine-readable snapshot")
    p.add_argument("--recent-hours", type=bounded(8760), default=24, metavar="HOURS",
                   help="look back this far for failures and uncertain outcomes (default: %(default)s)")
    p.add_argument("--stall-seconds", type=bounded(604800), default=300, metavar="SECONDS",
                   help="flag eligible pending work after this delay (default: %(default)s)")
    p.add_argument("--inflight-seconds", type=bounded(604800), default=1800, metavar="SECONDS",
                   help="review older submitted/sending records (not a failure; default: %(default)s)")
    p.add_argument("--timeout", type=bounded(60), default=5, metavar="SECONDS",
                   help="limits SQLite lock waits and query work (default: %(default)s)")
    p.add_argument("--fail-on-attention", action="store_true", help="exit 1 if a rule is triggered")
    args = p.parse_args(argv)
    try:
        report = inspect(args.database, recent_hours=args.recent_hours,
                         stall_seconds=args.stall_seconds, inflight_seconds=args.inflight_seconds, timeout=args.timeout)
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
