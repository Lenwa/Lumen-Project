"""Small operational FIFO for candidates awaiting HISTORY head binding.

The ordinal is local scheduling metadata only. It conveys no HISTORY sequence,
semantic identity, priority, or authority.
"""

from contextlib import contextmanager
from pathlib import Path
import sqlite3
import time


class HistoryHopper:
    def __init__(self, db_path):
        self.db_path = str(Path(db_path))
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self):
        conn = sqlite3.connect(
            self.db_path,
            timeout=5,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    @contextmanager
    def _transaction(self):
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _row(row):
        return dict(row) if row is not None else None

    def _initialize(self):
        conn = self._connect()
        try:
            mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
            if str(mode).lower() != "wal":
                deadline = time.monotonic() + 5
                while True:
                    try:
                        conn.execute("PRAGMA journal_mode=WAL")
                        break
                    except sqlite3.OperationalError as exc:
                        if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                            raise
                        time.sleep(0.01)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """CREATE TABLE IF NOT EXISTS history_hopper (
                    o_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    transition_id TEXT NOT NULL UNIQUE,
                    candidate_id TEXT NOT NULL,
                    adjudication_id TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'READY'
                        CHECK (state IN ('READY','DONE'))
                )"""
            )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def stage(self, *, transition_id, candidate_id, adjudication_id):
        for value, field in (
            (transition_id, "transition_id"),
            (candidate_id, "candidate_id"),
            (adjudication_id, "adjudication_id"),
        ):
            if not isinstance(value, str) or not value:
                raise ValueError(f"{field} is required")

        with self._transaction() as conn:
            conn.execute(
                """INSERT OR IGNORE INTO history_hopper
                   (transition_id, candidate_id, adjudication_id)
                   VALUES (?, ?, ?)""",
                (transition_id, candidate_id, adjudication_id),
            )
            row = conn.execute(
                """SELECT o_seq, transition_id, candidate_id, adjudication_id, state
                   FROM history_hopper WHERE transition_id = ?""",
                (transition_id,),
            ).fetchone()
            staged = self._row(row)
            if (staged["candidate_id"], staged["adjudication_id"]) != (
                candidate_id,
                adjudication_id,
            ):
                raise ValueError("transition already staged with different identities")
            return staged

    def peek_next(self):
        conn = self._connect()
        try:
            row = conn.execute(
                """SELECT o_seq, transition_id, candidate_id, adjudication_id, state
                   FROM history_hopper WHERE state = 'READY'
                   ORDER BY o_seq LIMIT 1"""
            ).fetchone()
            return self._row(row)
        finally:
            conn.close()

    def mark_done(self, transition_id):
        with self._transaction() as conn:
            changed = conn.execute(
                """UPDATE history_hopper SET state = 'DONE'
                   WHERE transition_id = ? AND state = 'READY'""",
                (transition_id,),
            ).rowcount
            if changed == 0:
                row = conn.execute(
                    "SELECT state FROM history_hopper WHERE transition_id = ?",
                    (transition_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(transition_id)
