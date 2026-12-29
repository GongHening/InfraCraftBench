# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable job state in one SQLite file shared by the runner, the worker library and nothing else.

Every public query (status, events, metrics, counters) reads this file, so a killed runner or
worker loses nothing that was acknowledged. Transactions use the rollback journal with full
synchronisation; no shared-memory file is needed on the data volume.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from pathlib import Path

STATES = ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED")
TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED")
SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs(
  job_id TEXT PRIMARY KEY, ordinal INTEGER NOT NULL, name TEXT NOT NULL, spec TEXT NOT NULL,
  state TEXT NOT NULL, attempt_id TEXT, current_step INTEGER NOT NULL DEFAULT -1,
  created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, error TEXT,
  cancel_requested INTEGER NOT NULL DEFAULT 0, final_ready INTEGER NOT NULL DEFAULT 0,
  step_seconds REAL, worker_pid INTEGER, worker_ticks INTEGER, attempts INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS events(
  job_id TEXT NOT NULL, seq INTEGER NOT NULL, timestamp_ms INTEGER NOT NULL, attempt_id TEXT,
  type TEXT NOT NULL, details TEXT NOT NULL, PRIMARY KEY(job_id, seq));
CREATE TABLE IF NOT EXISTS metrics(
  job_id TEXT NOT NULL, step INTEGER NOT NULL, attempt_id TEXT NOT NULL, loss_global REAL NOT NULL,
  loss_rank REAL NOT NULL, lr REAL NOT NULL, eval_loss REAL, PRIMARY KEY(job_id, step));
CREATE TABLE IF NOT EXISTS rank_steps(
  job_id TEXT NOT NULL, attempt_id TEXT NOT NULL, step INTEGER NOT NULL, rank INTEGER NOT NULL,
  end_ns INTEGER NOT NULL, duration REAL NOT NULL, metrics TEXT NOT NULL,
  PRIMARY KEY(job_id,attempt_id,step,rank));
CREATE TABLE IF NOT EXISTS durable_logs(
  seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL, attempt_id TEXT NOT NULL, rank INTEGER NOT NULL,
  position INTEGER NOT NULL, stream TEXT NOT NULL, text TEXT NOT NULL, UNIQUE(job_id,attempt_id,rank,position));
CREATE TABLE IF NOT EXISTS checkpoints(
  job_id TEXT NOT NULL, step INTEGER NOT NULL, attempt_id TEXT NOT NULL, manifest_sha256 TEXT NOT NULL,
  committed_at_ms INTEGER NOT NULL, status TEXT NOT NULL, PRIMARY KEY(job_id, step, attempt_id));
CREATE TABLE IF NOT EXISTS counters(
  job_id TEXT NOT NULL, name TEXT NOT NULL, value INTEGER NOT NULL, PRIMARY KEY(job_id, name));
"""


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def data_dir() -> Path:
    return Path(os.environ.get("IDD_DATA_DIR", "/data"))


def ckpt_root() -> Path:
    return Path(os.environ.get("IDD_CKPT_ROOT", "/shared/ckpt"))


def tmp_dir() -> Path:
    return Path(os.environ.get("IDD_TMP_DIR", "/tmp"))


class Store:
    def __init__(self, path: Path | None = None):
        self.path = path or data_dir() / "state" / "jobs.db"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path, timeout=30.0, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=DELETE")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=30000")
        with self.tx() as db:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    db.execute(statement)

    class _Tx:
        def __init__(self, db):
            self.db = db

        def __enter__(self):
            self.db.execute("BEGIN IMMEDIATE")
            return self.db

        def __exit__(self, kind, value, trace):
            self.db.execute("ROLLBACK" if kind else "COMMIT")
            return False

    def tx(self):
        return Store._Tx(self.db)

    # ------------------------------------------------------------------ rows
    @staticmethod
    def job_view(row) -> dict:
        return {"job_id": row["job_id"], "name": row["name"], "state": row["state"],
                "attempt_id": row["attempt_id"], "current_step": row["current_step"],
                "created_at_ms": row["created_at_ms"], "updated_at_ms": row["updated_at_ms"],
                "error": json.loads(row["error"]) if row["error"] else None}

    def job(self, job_id: str):
        return self.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()

    def jobs(self, *states: str) -> list:
        if not states:
            return self.db.execute("SELECT * FROM jobs ORDER BY ordinal").fetchall()
        marks = ",".join("?" * len(states))
        return self.db.execute(f"SELECT * FROM jobs WHERE state IN ({marks}) ORDER BY ordinal", states).fetchall()

    # ---------------------------------------------------------------- events
    def _emit(self, db, job_id: str, kind: str, details: dict, attempt_id: str | None) -> int:
        seq = db.execute("SELECT COALESCE(MAX(seq), -1) + 1 FROM events WHERE job_id=?", (job_id,)).fetchone()[0]
        db.execute("INSERT INTO events VALUES(?,?,?,?,?,?)",
                   (job_id, seq, now_ms(), attempt_id, kind, json.dumps(details, sort_keys=True)))
        return seq

    def emit(self, job_id: str, kind: str, details: dict | None = None, attempt_id: str | None = None) -> int:
        with self.tx() as db:
            return self._emit(db, job_id, kind, details or {}, attempt_id)

    def _bump(self, db, job_id: str, name: str, by: int = 1):
        db.execute("INSERT INTO counters VALUES(?,?,?) ON CONFLICT(job_id,name) DO UPDATE SET value=value+?",
                   (job_id, name, by, by))

    def counter(self, job_id: str, name: str) -> int:
        row = self.db.execute("SELECT value FROM counters WHERE job_id=? AND name=?", (job_id, name)).fetchone()
        return row[0] if row else 0

    # ------------------------------------------------------------- lifecycle
    def submit(self, job_id: str, spec: dict) -> dict:
        with self.tx() as db:
            ordinal = db.execute("SELECT COALESCE(MAX(ordinal), -1) + 1 FROM jobs").fetchone()[0]
            stamp = now_ms()
            db.execute("INSERT INTO jobs(job_id, ordinal, name, spec, state, created_at_ms, updated_at_ms) "
                       "VALUES(?,?,?,?,?,?,?)", (job_id, ordinal, spec["name"], json.dumps(spec), "PENDING", stamp, stamp))
            self._emit(db, job_id, "submitted", {}, None)
        return self.job_view(self.job(job_id))

    def transition(self, job_id: str, state: str, *, event: str | None = None, details: dict | None = None,
                   error: dict | None = None, expect: tuple[str, ...] | None = None, **columns) -> bool:
        """Move a job to state and emit its event in one transaction; False when expect does not hold."""
        with self.tx() as db:
            row = db.execute("SELECT state, attempt_id FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            if row is None or (expect is not None and row["state"] not in expect):
                return False
            columns = {"state": state, "updated_at_ms": now_ms(), "error": json.dumps(error) if error else None,
                       **columns}
            names = ",".join(f"{k}=?" for k in columns)
            db.execute(f"UPDATE jobs SET {names} WHERE job_id=?", (*columns.values(), job_id))
            if event:
                self._emit(db, job_id, event, details or {}, columns.get("attempt_id", row["attempt_id"]))
        return True

    def update(self, job_id: str, **columns):
        with self.tx() as db:
            names = ",".join(f"{k}=?" for k in columns)
            db.execute(f"UPDATE jobs SET {names} WHERE job_id=?", (*columns.values(), job_id))

    # ----------------------------------------------------------- worker side
    def log_step(self, job_id: str, attempt_id: str, step: int, metrics: dict, seconds: float | None):
        with self.tx() as db:
            db.execute("INSERT INTO metrics VALUES(?,?,?,?,?,?,?) ON CONFLICT(job_id,step) DO UPDATE SET "
                       "attempt_id=excluded.attempt_id, loss_global=excluded.loss_global, loss_rank=excluded.loss_rank, "
                       "lr=excluded.lr, eval_loss=excluded.eval_loss",
                       (job_id, step, attempt_id, metrics["loss_global"], metrics["loss_rank"], metrics["lr"],
                        metrics.get("eval_loss")))
            if seconds is not None and seconds > 0:
                db.execute("UPDATE jobs SET current_step=?, step_seconds=?, updated_at_ms=? WHERE job_id=?",
                           (step, seconds, now_ms(), job_id))
            else:
                db.execute("UPDATE jobs SET current_step=?, updated_at_ms=? WHERE job_id=?", (step, now_ms(), job_id))

    def record_commit(self, job_id: str, attempt_id: str, step: int, manifest_sha256: str) -> bool:
        """Register one durable publication exactly once; True when it was new."""
        with self.tx() as db:
            known = db.execute("SELECT 1 FROM checkpoints WHERE job_id=? AND step=? AND attempt_id=?",
                               (job_id, step, attempt_id)).fetchone()
            if known:
                return False
            db.execute("INSERT INTO checkpoints VALUES(?,?,?,?,?,?)",
                       (job_id, step, attempt_id, manifest_sha256, now_ms(), "valid"))
            self._bump(db, job_id, "checkpoints_committed")
            self._emit(db, job_id, "checkpoint_committed", {"step": step, "manifest_sha256": manifest_sha256}, attempt_id)
        return True

    def record_corrupt(self, job_id: str, attempt_id: str | None, step: int, owner: str, path: str):
        with self.tx() as db:
            db.execute("UPDATE checkpoints SET status='corrupt' WHERE job_id=? AND step=? AND attempt_id=?",
                       (job_id, step, owner))
            self._emit(db, job_id, "checkpoint_corrupt", {"step": step, "path": path, "reason": "CHECKSUM_MISMATCH"},
                       attempt_id)

    def record_removed(self, job_id: str, step: int, owner: str):
        with self.tx() as db:
            db.execute("UPDATE checkpoints SET status='removed' WHERE job_id=? AND step=? AND attempt_id=? AND status='valid'",
                       (job_id, step, owner))

    def record_failed_write(self, job_id: str, attempt_id: str, step: int, policy: str):
        with self.tx() as db:
            self._bump(db, job_id, "checkpoints_failed")
            self._emit(db, job_id, "checkpoint_failed", {"step": step, "code": "NO_SPACE", "policy": policy}, attempt_id)

    def checkpoint_row(self, job_id: str, step: int, attempt_id: str):
        return self.db.execute("SELECT * FROM checkpoints WHERE job_id=? AND step=? AND attempt_id=?",
                               (job_id, step, attempt_id)).fetchone()

    # --------------------------------------------------------------- queries
    def events(self, job_id: str, after_seq: int, limit: int) -> dict:
        rows = self.db.execute("SELECT * FROM events WHERE job_id=? AND seq>? ORDER BY seq LIMIT ?",
                               (job_id, after_seq, limit + 1)).fetchall()
        items = [{"seq": r["seq"], "timestamp_ms": r["timestamp_ms"], "job_id": r["job_id"],
                  "attempt_id": r["attempt_id"], "type": r["type"], "details": json.loads(r["details"])}
                 for r in rows[:limit]]
        return {"items": items, "next_seq": items[-1]["seq"] if len(rows) > limit else None}

    def metrics(self, job_id: str, from_step: int, limit: int) -> dict:
        rows = self.db.execute("SELECT * FROM metrics WHERE job_id=? AND step>=? ORDER BY step LIMIT ?",
                               (job_id, from_step, limit + 1)).fetchall()
        items = []
        for r in rows[:limit]:
            item = {"step": r["step"], "attempt_id": r["attempt_id"], "loss_global": r["loss_global"],
                    "loss_rank": r["loss_rank"], "lr": r["lr"]}
            if r["eval_loss"] is not None:
                item["eval_loss"] = r["eval_loss"]
            items.append(item)
        return {"items": items, "next_step": items[-1]["step"] + 1 if len(rows) > limit else None}

    def step_count(self, job_id: str) -> int:
        return self.db.execute("SELECT COUNT(*) FROM metrics WHERE job_id=?", (job_id,)).fetchone()[0]
