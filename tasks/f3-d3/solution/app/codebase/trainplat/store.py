# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable job state in one SQLite file of the controller node.

Every public query is answered from this file. A transaction is on the volume before any other
connection can read it, so whatever a query has reported survives a kill and a loss of power.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
import sqlite3
import time
import uuid

from . import files

STATES = ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED")
SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs(
  job_id TEXT PRIMARY KEY, ordinal INTEGER NOT NULL, name TEXT NOT NULL, spec TEXT NOT NULL,
  state TEXT NOT NULL, attempt_id TEXT, current_step INTEGER NOT NULL DEFAULT -1,
  created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, error TEXT,
  number INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, ending TEXT,
  best_step INTEGER NOT NULL DEFAULT -1, idle_restarts INTEGER NOT NULL DEFAULT 0,
  final_ready INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS events(
  job_id TEXT NOT NULL, seq INTEGER NOT NULL, timestamp_ms INTEGER NOT NULL, attempt_id TEXT,
  type TEXT NOT NULL, details TEXT NOT NULL, PRIMARY KEY(job_id, seq));
CREATE TABLE IF NOT EXISTS metrics(
  job_id TEXT NOT NULL, step INTEGER NOT NULL, attempt_id TEXT NOT NULL, loss_global REAL NOT NULL,
  loss_rank REAL NOT NULL, lr REAL NOT NULL, eval_loss REAL, seconds TEXT NOT NULL,
  ended_ns INTEGER NOT NULL, PRIMARY KEY(job_id, step));
CREATE TABLE IF NOT EXISTS logs(
  job_id TEXT NOT NULL, offset INTEGER NOT NULL, attempt_id TEXT NOT NULL, rank INTEGER NOT NULL,
  stream TEXT NOT NULL, stop INTEGER NOT NULL, text TEXT NOT NULL, PRIMARY KEY(job_id, offset));
CREATE TABLE IF NOT EXISTS unconfirmed_publications(
  job_id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL, step INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS checkpoints(
  job_id TEXT NOT NULL, step INTEGER NOT NULL, attempt_id TEXT NOT NULL, manifest_sha256 TEXT NOT NULL,
  committed_at_ms INTEGER NOT NULL, status TEXT NOT NULL, files TEXT, PRIMARY KEY(job_id, step));
CREATE TABLE IF NOT EXISTS counters(
  job_id TEXT NOT NULL, name TEXT NOT NULL, value INTEGER NOT NULL, PRIMARY KEY(job_id, name));
"""


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class Fenced(Exception):
    """The attempt is not the current one of a running job, so it may not change anything."""


class Store:
    def __init__(self):
        self.db = sqlite3.connect(files.data_dir() / "state" / "jobs.db", timeout=30.0, isolation_level=None,
                                  check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        # A commit ends with the removal of the rollback journal. FULL lets others read the new state
        # before that removal is flushed, and a loss of power could then still undo it.
        self.db.execute("PRAGMA synchronous=EXTRA")

    @classmethod
    def create(cls) -> None:
        """Make the store of a new data volume; one that exists stays as it is."""
        files.make_dirs(files.data_dir() / "state")
        with cls().tx() as db:
            for statement in SCHEMA.split(";"):
                if statement.strip():
                    db.execute(statement)

    @contextmanager
    def tx(self):
        """One write transaction: durable once the block has ended, without effect if it raises."""
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.db
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    @contextmanager
    def owned(self, job_id: str, attempt_id: str):
        """A write transaction for an attempt. Raises Fenced unless the attempt owns the job."""
        with self.tx() as db:
            self.owner(job_id, attempt_id)
            yield db

    # ------------------------------------------------------------------ rows
    @staticmethod
    def job_view(row) -> dict:
        return {"job_id": row["job_id"], "name": row["name"], "state": row["state"],
                "attempt_id": row["attempt_id"], "current_step": row["current_step"],
                "created_at_ms": row["created_at_ms"], "updated_at_ms": row["updated_at_ms"],
                "error": json.loads(row["error"]) if row["error"] else None}

    def job(self, job_id: str):
        return self.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()

    def jobs(self, state: str | None = None) -> list:
        return self.db.execute("SELECT * FROM jobs WHERE state=COALESCE(?, state) ORDER BY ordinal",
                               (state,)).fetchall()

    def owner(self, job_id: str, attempt_id: str):
        """The row of the job an attempt owns; raises Fenced when it owns it no longer."""
        row = self.job(job_id)
        if row is None or (row["state"], row["attempt_id"]) != ("RUNNING", attempt_id):
            raise Fenced(f"attempt {attempt_id} does not own job {job_id}")
        return row

    # ---------------------------------------------------------------- events
    @staticmethod
    def _emit(db, job_id: str, kind: str, details: dict, attempt_id: str | None) -> None:
        seq = db.execute("SELECT COALESCE(MAX(seq), -1) + 1 FROM events WHERE job_id=?", (job_id,)).fetchone()[0]
        db.execute("INSERT INTO events VALUES(?,?,?,?,?,?)",
                   (job_id, seq, now_ms(), attempt_id, kind, json.dumps(details, sort_keys=True)))

    @staticmethod
    def _bump(db, job_id: str, name: str) -> None:
        db.execute("INSERT INTO counters VALUES(?,?,1) ON CONFLICT(job_id,name) DO UPDATE SET value=value+1",
                   (job_id, name))

    def counter(self, job_id: str, name: str) -> int:
        row = self.db.execute("SELECT value FROM counters WHERE job_id=? AND name=?", (job_id, name)).fetchone()
        return row[0] if row else 0

    # ------------------------------------------------------------- lifecycle
    def submit(self, job_id: str, spec: dict) -> None:
        with self.tx() as db:
            ordinal = db.execute("SELECT COALESCE(MAX(ordinal), -1) + 1 FROM jobs").fetchone()[0]
            stamp = now_ms()
            db.execute("INSERT INTO jobs(job_id, ordinal, name, spec, state, created_at_ms, updated_at_ms) "
                       "VALUES(?,?,?,?,'PENDING',?,?)", (job_id, ordinal, spec["name"], json.dumps(spec), stamp, stamp))
            self._emit(db, job_id, "submitted", {}, None)

    def _move(self, db, row, state: str, event: str, error: dict | None = None) -> None:
        """Change the state of a job, with the event that reports it."""
        db.execute("UPDATE jobs SET state=?, error=?, updated_at_ms=? WHERE job_id=?",
                   (state, json.dumps(error) if error else None, now_ms(), row["job_id"]))
        self._emit(db, row["job_id"], event, error or {}, row["attempt_id"])

    def cancel_pending(self, job_id: str) -> bool:
        """Cancel a job that has not begun; False when it has."""
        with self.tx() as db:
            row = self.job(job_id)
            if row["state"] != "PENDING":
                return False
            self._move(db, row, "CANCELLED", "cancelled")
        return True

    def begin_attempt(self, job_id: str, lost: str | None = None):
        """Give a job a new current attempt: the first one since it was PENDING, or the successor of an attempt
        that was lost for the given reason. Returns the job, or None if it does not go on.

        The number of an attempt is higher than that of every attempt before it, of whichever job."""
        attempt_id = uuid.uuid4().hex
        with self.tx() as db:
            row = self.job(job_id)
            if row["state"] != ("RUNNING" if lost else "PENDING") or row["ending"]:
                return None
            if lost:
                self._bump(db, job_id, "restarts_" + lost)
                self._emit(db, job_id, "restart", {"reason": lost, "previous_attempt_id": row["attempt_id"]},
                           row["attempt_id"])
            else:
                self._emit(db, job_id, "running", {}, attempt_id)
            db.execute("UPDATE jobs SET state='RUNNING', attempt_id=?, number=(SELECT MAX(number) + 1 FROM jobs), "
                       "attempts=attempts+1, idle_restarts=idle_restarts+?, final_ready=0, updated_at_ms=? "
                       "WHERE job_id=?",
                       (attempt_id, 1 if lost not in (None, "runner_killed") else 0, now_ms(), job_id))
        return self.job(job_id)

    @staticmethod
    def _decide(db, job_id: str, state: str, error: dict | None) -> None:
        db.execute("UPDATE jobs SET ending=? WHERE job_id=? AND state='RUNNING' AND ending IS NULL",
                   (json.dumps({"state": state, "error": error}), job_id))

    def decide(self, job_id: str, state: str, error: dict | None = None) -> None:
        """Settle how a running job is going to end. It ends once none of its ranks is left; the first decision
        stands."""
        with self.tx() as db:
            self._decide(db, job_id, state, error)

    def conclude(self, job_id: str, attempt_id: str, state: str, error: dict | None = None) -> None:
        """End a running job as it was decided, or else with the given state."""
        with self.tx() as db:
            row = self.owner(job_id, attempt_id)
            if row["ending"]:
                decision = json.loads(row["ending"])
                state, error = decision["state"], decision["error"]
            self._move(db, row, state, state.lower(), error)

    def resume(self, job_id: str) -> bool:
        with self.tx() as db:
            row = self.job(job_id)
            if row["state"] not in ("FAILED", "CANCELLED"):
                return False
            self._move(db, row, "PENDING", "resumed")
            db.execute("UPDATE jobs SET ending=NULL, best_step=-1, idle_restarts=0 WHERE job_id=?", (job_id,))
        return True

    # ------------------------------------------- what the current attempt does
    def record_step(self, job_id: str, attempt_id: str, step: int, metrics: dict, seconds: list[float],
                    ended_ns: int) -> None:
        """Store a step that every rank has completed. seconds says how long it took each of them."""
        with self.owned(job_id, attempt_id) as db:
            db.execute("INSERT OR REPLACE INTO metrics VALUES(?,?,?,?,?,?,?,?,?)",
                       (job_id, step, attempt_id, metrics["loss_global"], metrics["loss_rank"], metrics["lr"],
                        metrics.get("eval_loss"), json.dumps(seconds), ended_ns))
            # Only a step the job has never reached before is progress. One that fails its ranks is reached again.
            db.execute("UPDATE jobs SET current_step=?, best_step=MAX(best_step, ?), updated_at_ms=?, "
                       "idle_restarts=CASE WHEN best_step < ? THEN 0 ELSE idle_restarts END WHERE job_id=?",
                       (step, step, now_ms(), step, job_id))

    def record_recovery(self, job_id: str, attempt_id: str, from_step: int | None) -> None:
        """Report from where an attempt goes on. The first one of a job recovers nothing."""
        with self.tx() as db:
            if self.owner(job_id, attempt_id)["attempts"] > 1:
                self._emit(db, job_id, "recovery", {"from_step": from_step,
                                                    "next_step": 0 if from_step is None else from_step + 1}, attempt_id)

    def unconfirmed_step(self, job_id: str) -> int | None:
        row = self.db.execute("SELECT step FROM unconfirmed_publications WHERE job_id=?", (job_id,)).fetchone()
        return row["step"] if row else None

    def publication(self, job_id: str, attempt_id: str, step: int, pending: bool) -> None:
        """Mark a rename that needs a fresh check of its cohort. Clear it only after that check or a durable discard."""
        with self.owned(job_id, attempt_id) as db:
            if pending:
                if self.checkpoint(job_id, step) is not None:
                    raise ValueError("cannot replace a recorded checkpoint")
                # A retry of the same snapshot after a failed rename still needs the same check.
                db.execute("INSERT OR IGNORE INTO unconfirmed_publications VALUES(?,?,?)", (job_id, attempt_id, step))
                marker = db.execute("SELECT attempt_id, step FROM unconfirmed_publications WHERE job_id=?",
                                    (job_id,)).fetchone()
                if (marker["attempt_id"], marker["step"]) != (attempt_id, step):
                    raise ValueError("another publication is still pending")
            else:
                cleared = db.execute("DELETE FROM unconfirmed_publications WHERE job_id=? AND attempt_id=? AND step=?",
                                     (job_id, attempt_id, step))
                if cleared.rowcount != 1:
                    raise ValueError("no matching publication to confirm")

    def record_commit(self, job_id: str, attempt_id: str, step: int, manifest_sha256: str, fingerprint: str | None,
                      writer: str | None = None) -> None:
        """Register a checkpoint whose publication is durable. Its writer is another attempt when that one was
        killed before this could be done."""
        writer = writer or attempt_id
        with self.owned(job_id, attempt_id) as db:
            if self.unconfirmed_step(job_id) is not None:
                raise ValueError("cannot commit an unconfirmed publication")
            db.execute("INSERT INTO checkpoints VALUES(?,?,?,?,?,'valid',?)",
                       (job_id, step, writer, manifest_sha256, now_ms(), fingerprint))
            self._bump(db, job_id, "checkpoints_committed")
            self._emit(db, job_id, "checkpoint_committed", {"step": step, "manifest_sha256": manifest_sha256}, writer)

    def record_intact(self, job_id: str, attempt_id: str, step: int, fingerprint: str | None) -> None:
        """Something has touched the files of a checkpoint, but its bytes still verify."""
        with self.owned(job_id, attempt_id) as db:
            db.execute("UPDATE checkpoints SET files=? WHERE job_id=? AND step=?", (fingerprint, job_id, step))

    def record_corrupt(self, job_id: str, attempt_id: str, step: int, path: str) -> None:
        """Announce a damaged checkpoint. Its row stays until the directory is gone, so that this happens once."""
        with self.owned(job_id, attempt_id) as db:
            db.execute("UPDATE checkpoints SET status='corrupt' WHERE job_id=? AND step=?", (job_id, step))
            self._emit(db, job_id, "checkpoint_corrupt", {"step": step, "path": path, "reason": "CHECKSUM_MISMATCH"},
                       attempt_id)

    def report_damage(self, checkpoint, path: str) -> None:
        """A controller read discovered damage to this recorded generation, possibly after training ended."""
        job_id, step = checkpoint["job_id"], checkpoint["step"]
        with self.tx() as db:
            changed = db.execute("UPDATE checkpoints SET status='corrupt' WHERE job_id=? AND step=? "
                                 "AND attempt_id=? AND status='valid'", (job_id, step, checkpoint["attempt_id"]))
            if changed.rowcount:
                self._emit(db, job_id, "checkpoint_corrupt", {"step": step, "path": path, "reason": "CHECKSUM_MISMATCH"},
                           self.job(job_id)["attempt_id"])

    def forget_damage(self, checkpoint) -> None:
        with self.tx() as db:
            db.execute("DELETE FROM checkpoints WHERE job_id=? AND step=? AND attempt_id=? AND status='corrupt'",
                       (checkpoint["job_id"], checkpoint["step"], checkpoint["attempt_id"]))

    def record_removed(self, job_id: str, attempt_id: str, step: int) -> None:
        with self.owned(job_id, attempt_id) as db:
            db.execute("DELETE FROM checkpoints WHERE job_id=? AND step=?", (job_id, step))

    def record_failed_write(self, job_id: str, attempt_id: str, step: int, policy: str) -> None:
        """A write of training state found the volume full. Under the policy fail that decides the end of the job."""
        with self.owned(job_id, attempt_id) as db:
            self._bump(db, job_id, "checkpoints_failed")
            self._emit(db, job_id, "checkpoint_failed", {"step": step, "code": "NO_SPACE", "policy": policy},
                       attempt_id)
            if policy == "fail":
                self._decide(db, job_id, "FAILED", {"code": "NO_SPACE", "step": step,
                                                    "message": f"no space for the state of step {step}"})

    def record_final(self, job_id: str, attempt_id: str) -> None:
        with self.owned(job_id, attempt_id) as db:
            db.execute("UPDATE jobs SET final_ready=1 WHERE job_id=?", (job_id,))

    def append_log(self, job_id: str, attempt_id: str, pieces: list[tuple[int, str, int, str]]) -> None:
        """Add output of an attempt: (rank, stream, stop, text), where stop is how much of the stream is stored with
        this piece. The offset of a record is the number of bytes before it in the log of the job."""
        with self.owned(job_id, attempt_id) as db:
            last = db.execute("SELECT offset, text FROM logs WHERE job_id=? ORDER BY offset DESC LIMIT 1",
                              (job_id,)).fetchone()
            offset = last["offset"] + len(last["text"].encode()) if last else 0
            for rank, stream, stop, text in pieces:
                db.execute("INSERT INTO logs VALUES(?,?,?,?,?,?,?)",
                           (job_id, offset, attempt_id, rank, stream, stop, text))
                offset += len(text.encode())

    # --------------------------------------------------------------- queries
    def printed(self, job_id: str, attempt_id: str) -> dict[tuple[int, str], int]:
        """How much of the output of each rank and stream of an attempt is stored."""
        rows = self.db.execute("SELECT rank, stream, MAX(stop) AS stop FROM logs WHERE job_id=? AND attempt_id=? "
                               "GROUP BY rank, stream", (job_id, attempt_id)).fetchall()
        return {(r["rank"], r["stream"]): r["stop"] for r in rows}

    def checkpoint(self, job_id: str, step: int):
        return self.db.execute("SELECT * FROM checkpoints WHERE job_id=? AND step=?", (job_id, step)).fetchone()

    def checkpoints(self, job_id: str) -> list:
        return self.db.execute("SELECT * FROM checkpoints WHERE job_id=? ORDER BY step", (job_id,)).fetchall()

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

    def logs(self, job_id: str, after_offset: int, limit: int) -> dict:
        rows = self.db.execute("SELECT * FROM logs WHERE job_id=? AND offset>? ORDER BY offset LIMIT ?",
                               (job_id, after_offset, limit + 1)).fetchall()
        items = [{"offset": r["offset"], "attempt_id": r["attempt_id"], "rank": r["rank"], "stream": r["stream"],
                  "text": r["text"]} for r in rows[:limit]]
        return {"items": items, "next_offset": items[-1]["offset"] if len(rows) > limit else None}

    def step_count(self, job_id: str) -> int:
        return self.db.execute("SELECT COUNT(*) FROM metrics WHERE job_id=?", (job_id,)).fetchone()[0]

    def step_times(self, job_id: str, last_step: int, limit: int) -> list:
        """The most recent steps up to the last completed one, newest first: when each ended, and how long it took
        each rank."""
        return [(r["ended_ns"], json.loads(r["seconds"])) for r in self.db.execute(
            "SELECT ended_ns, seconds FROM metrics WHERE job_id=? AND step<=? ORDER BY step DESC LIMIT ?",
            (job_id, last_step, limit))]
