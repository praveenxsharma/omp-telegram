"""Synthetic regression tests. Never reads a real Telegram store or starts the daemon."""
from contextlib import closing, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import queue_report as qr

NOW = 1_700_000_000
CANARY = "fixture-secret-never-render"
SCRIPT = Path(qr.__file__).resolve()


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name, "db?# " + CANARY + ".sqlite")
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA wal_autocheckpoint=0;
            PRAGMA user_version=28;
            CREATE TABLE inbox(id INTEGER PRIMARY KEY, raw BLOB, state TEXT, updated_at INTEGER);
            CREATE TABLE outbox(id INTEGER PRIMARY KEY, text TEXT, chat INTEGER, state TEXT,
                                updated_at INTEGER, next_attempt_at INTEGER);
            CREATE INDEX idx_inbox_state ON inbox(state,id);
            CREATE INDEX idx_outbox_state ON outbox(state,id);
        """)

    def add(self, queue, state, age=0, due=0):
        if queue == "inbox":
            self.db.execute("INSERT INTO inbox(raw,state,updated_at) VALUES (?,?,?)",
                            (CANARY, state, NOW-age))
        else:
            self.db.execute("INSERT INTO outbox(text,chat,state,updated_at,next_attempt_at) "
                            "VALUES (?,?,?,?,?)", (CANARY, 9938817737, state, NOW-age, due))

    def report(self):
        self.db.commit()
        return qr.inspect(self.path, now=NOW)

    def run_cli(self, *args):
        return subprocess.run([sys.executable, str(SCRIPT), str(self.path), *args],
                              capture_output=True, text=True, timeout=10)

    def test_empty_and_explicit_zero_buckets(self):
        r = self.report()
        self.assertEqual(r["attention"], [])
        for table in qr.STATES:
            self.assertEqual(r["queues"][table]["states"], dict.fromkeys((*qr.STATES[table], "other"), 0))

    def test_recent_window_and_long_running_not_overdue(self):
        for queue in qr.STATES:
            self.add(queue, "uncertain", 24*3600)
            self.add(queue, "failed", 24*3600+1)
            self.add(queue, "failed", -1)
        self.add("inbox", "submitted", 999)
        self.add("outbox", "sending", 999)
        r = self.report()
        for queue in qr.STATES:
            self.assertEqual(r["queues"][queue]["recent"], {"failed": 0, "uncertain": 1})
            self.assertEqual(r["queues"][queue]["states"]["failed"], 2)
        self.assertEqual(r["attention"], ["inbox.recent_uncertain", "outbox.recent_uncertain"])

    def test_retained_uncertain_and_aged_inflight_on_both_schemas(self):
        for version in (28, 29):
            with self.subTest(version=version):
                self.db.executescript(f"DELETE FROM inbox; DELETE FROM outbox; PRAGMA user_version={version};")
                self.add("inbox", "submitted", 1800)
                self.add("outbox", "sending", 1799)
                self.add("inbox", "uncertain", 25*3600)
                self.add("outbox", "uncertain", 25*3600)
                r = self.report()
                self.assertEqual(r["schema_version"], version)
                self.assertEqual(r["queues"]["inbox"]["aged_inflight"], 1)
                self.assertEqual(r["queues"]["outbox"]["aged_inflight"], 0)
                self.assertEqual(r["queues"]["outbox"]["retained_uncertain"], 1)
                self.assertEqual(r["attention"], ["inbox.aged_inflight", "inbox.older_uncertain", "outbox.older_uncertain"])
                self.assertEqual(r["queues"]["inbox"]["recent"]["uncertain"], 0)

    def test_retry_timing_and_stall_boundary(self):
        self.add("outbox", "pending", 999, NOW+1)
        self.add("outbox", "pending", 999, NOW-299)
        self.add("outbox", "pending", 999, NOW-300)
        self.add("outbox", "pending", 299)
        self.add("outbox", "pending", 300)
        self.add("outbox", "pending", NOW)
        self.add("inbox", "pending", 299)
        self.add("inbox", "pending", 300)
        r = self.report()
        self.assertEqual(r["queues"]["outbox"]["scheduled_pending"], 1)
        self.assertEqual(r["queues"]["outbox"]["overdue_pending"], 2)
        self.assertEqual(r["queues"]["inbox"]["overdue_pending"], 1)

    def test_unknown_values_are_never_rendered(self):
        self.add("inbox", CANARY)
        self.add("inbox", None)
        self.add("outbox", CANARY)
        r = self.report()
        self.assertEqual(r["queues"]["inbox"]["states"]["other"], 2)
        for flags in [(), ("--json",), ("--json", "--fail-on-attention")]:
            proc = self.run_cli(*flags)
            self.assertNotIn(CANARY, proc.stdout + proc.stderr)
            self.assertNotIn("9938817737", proc.stdout + proc.stderr)
            self.assertEqual(proc.returncode, int("--fail-on-attention" in flags))
        self.assertEqual(json.loads(self.run_cli("--json").stdout)["report_version"], 2)

    def test_missing_bad_and_future_schemas_fail_without_credential_or_path_disclosure(self):
        for version in (0, 27, 30):
            self.db.execute(f"PRAGMA user_version={version}")
            proc = self.run_cli("--json")
            self.assertEqual(proc.returncode, 2)
            self.assertEqual(proc.stdout, "")
            self.assertNotIn(CANARY, proc.stderr)
        missing = Path(self.temp.name, "missing-" + CANARY)
        with self.assertRaises(qr.ReportError) as ctx:
            qr.inspect(missing)
        self.assertFalse(missing.exists())
        self.assertNotIn(CANARY, str(ctx.exception))
        missing.write_bytes(b"not a database")
        with self.assertRaises(qr.ReportError):
            qr.inspect(missing)

    def test_rejects_view_and_missing_columns(self):
        self.db.executescript("ALTER TABLE inbox RENAME TO source; CREATE VIEW inbox AS SELECT * FROM source;")
        with self.assertRaises(qr.ReportError):
            self.report()
        self.db.executescript("DROP VIEW inbox; CREATE TABLE inbox(state TEXT);")
        with self.assertRaises(qr.ReportError):
            self.report()

    def test_unauthorized_column_or_mutation_denied(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.set_authorizer(qr.permit)
            for sql in ("SELECT raw FROM inbox", "SELECT chat FROM outbox",
                        "SELECT text FROM outbox", "DELETE FROM inbox",
                        "SELECT name FROM sqlite_schema", "SELECT hex(state) FROM inbox"):
                with self.subTest(sql=sql), self.assertRaises(sqlite3.DatabaseError):
                    db.execute(sql).fetchall()

    def test_snapshot_is_consistent_during_concurrent_wal_commit(self):
        existing = qr.queue_metrics
        def interleave(db, table, *args):
            result = existing(db, table, *args)
            if table == "inbox":
                self.add("inbox", "done")
                self.add("outbox", "done")
                self.db.commit()
            return result
        with patch.object(qr, "queue_metrics", side_effect=interleave):
            r = self.report()
        for table in qr.STATES:
            self.assertEqual(r["queues"][table]["states"]["done"], 0)
        later = self.report()
        for table in qr.STATES:
            self.assertEqual(later["queues"][table]["states"]["done"], 1)

    def test_read_only_uri_sees_committed_not_uncommitted_wal(self):
        self.add("outbox", "done")
        self.db.commit()
        self.add("outbox", "done")
        r = qr.inspect(self.path, now=NOW)
        self.assertEqual(r["queues"]["outbox"]["states"]["done"], 1)
        self.db.rollback()
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 1)

    def test_timeout_interrupt(self):
        self.db.executemany("INSERT INTO inbox(state,updated_at) VALUES ('pending',?)", [(NOW,)]*4000)
        self.db.commit()
        with patch.object(qr.time, "monotonic", side_effect=[0] + [99]*20000):
            with self.assertRaises(qr.ReportError):
                qr.inspect(self.path, now=NOW, timeout=1)

    def test_plain_text_guides_action_without_leaking_data(self):
        self.add("inbox", "uncertain")
        self.add("outbox", "uncertain")
        self.add("inbox", CANARY)
        out = StringIO()
        with redirect_stdout(out):
            qr.render(self.report())
        body = out.getvalue()
        self.assertIn("2023-11-14 22:13:20 UTC", body)
        self.assertIn("Review needed.", body)
        self.assertIn("Inbox: received work", body)
        self.assertIn("Outbox: deliveries", body)
        self.assertEqual(body.count("before resending an uncertain task"), 1)
        self.assertNotIn("service logs around the failure", body)
        self.assertNotIn(CANARY, body)
        self.assertNotIn("\x1b", body)

    def test_empty_report_and_help_explain_limits(self):
        proc = self.run_cli()
        self.assertEqual(proc.returncode, 0)
        self.assertIn("No attention flags in this snapshot.", proc.stdout)
        self.assertIn("Counts alone do not verify", proc.stdout)
        self.assertNotIn("Next steps:", proc.stdout)
        self.assertIn("Exit codes", self.run_cli("--help").stdout)

    def test_access_errors_are_actionable_and_do_not_disclose_paths(self):
        missing = Path(self.temp.name, "absent-" + CANARY)
        with self.assertRaisesRegex(qr.ReportError, "File not found"):
            qr.inspect(missing)
        with patch.object(Path, "stat", side_effect=PermissionError(CANARY)):
            with self.assertRaises(qr.ReportError) as denied:
                qr.inspect(missing)
            self.assertIn("Access denied", str(denied.exception))
            self.assertNotIn(CANARY, str(denied.exception))
        with patch.object(sqlite3, "sqlite_version_info", (3, 36, 0)):
            with self.assertRaisesRegex(qr.ReportError, "SQLite 3.37"):
                qr.inspect(self.path)

    def test_cli_threshold_validation(self):
        for opt, value in (("--recent-hours", "0"), ("--timeout", "61"), ("--stall-seconds", "-1")):
            with self.subTest(opt=opt):
                self.assertEqual(self.run_cli(opt, value).returncode, 2)
        self.assertEqual(self.run_cli("--fail-on-attention").returncode, 0)


if __name__ == "__main__":
    unittest.main()
