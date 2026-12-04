"""Durable transport receipts. Caller bytes are data, never host control records."""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import sqlite3
from uuid import uuid4

from .durable_files import write_once

MAX_SUBMISSION_BYTES = 8 * 1024 * 1024
STATUSES = {"received", "processing", "blocked", "rejected", "complete"}


class ReceiptConflict(ValueError):
    pass


def validate_batch_id(value: str) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", value) is None:
        raise ValueError("Batch ID must be 1â€“80 ASCII letters, digits, underscores or hyphens")
    if value.upper() in {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(10)), *(f"LPT{i}" for i in range(10))}:
        raise ValueError("Batch ID is a reserved Windows name")
    return value


def strict_json(raw: bytes):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError(f"Duplicate JSON key: {key}")
            result[key] = value
        return result
    def constant(value):
        raise ValueError(f"Non-finite JSON number: {value}")
    def finite(value):
        number=float(value)
        if not math.isfinite(number):
            raise ValueError('JSON number exceeds finite range')
        return number
    return json.loads(raw.decode("utf-8", "strict"), object_pairs_hook=pairs, parse_constant=constant,parse_float=finite)


def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class IntakeStore:
    def __init__(self, root: Path):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.path = self.root / "intake.sqlite"
        with closing(self._connect()) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS batch (
                queue_no INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id TEXT NOT NULL UNIQUE, scope_id TEXT NOT NULL UNIQUE,
                raw BLOB NOT NULL, actor TEXT NOT NULL,
                received_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('received','processing','blocked','rejected','complete')),
                code TEXT, message TEXT, result_json TEXT
            ) STRICT""")
            db.execute("CREATE VIEW IF NOT EXISTS quarantined_batch AS SELECT * FROM batch WHERE status='rejected'")
            # Keep idle queue checks out of the large retained payload table.
            # SQLite maintains membership as receipt status/order changes.
            db.execute("CREATE INDEX IF NOT EXISTS batch_pending_queue ON batch(queue_no) WHERE status NOT IN ('complete','rejected')")

    def _connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=5)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        return db

    def batch_dir(self, batch_id):
        # Public IDs are case-sensitive; Windows paths are not. The assigned
        # scope UUID is the physical identity for every retained batch artifact.
        return self.root / "batches" / self.get(batch_id)['scope_id']

    def submit(self, batch_id: str, raw: bytes, actor: str) -> dict:
        validate_batch_id(batch_id)
        if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_SUBMISSION_BYTES:
            raise ValueError("Submission must contain 1 byte through 8 MiB of exact bytes")
        if not isinstance(actor, str) or not actor.strip():
            raise ValueError("Submission needs an authenticated owner")
        actor = actor.strip().casefold()
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                old = db.execute("SELECT raw, actor FROM batch WHERE batch_id=?", (batch_id,)).fetchone()
                if old:
                    if bytes(old[0]) != raw or old[1] != actor:
                        raise ReceiptConflict("Batch ID is already bound to different bytes or another owner")
                else:
                    now = timestamp()
                    db.execute("INSERT INTO batch(batch_id,scope_id,raw,actor,received_at,updated_at,status) VALUES(?,?,?,?,?,?,'received')",
                               (batch_id, 'local-'+str(uuid4()), raw, actor, now, now))
                db.commit()
            except BaseException:
                db.rollback()
                raise
        # SQLite already retains the original bytes if file publication fails.
        # An acknowledgment is returned only once the stable file mirror exists too.
        self.ensure_file(batch_id)
        return self.get(batch_id)

    def ensure_file(self, batch_id):
        write_once(self.batch_dir(batch_id) / "submission.json", self.raw(batch_id))

    def raw(self, batch_id):
        with closing(self._connect()) as db:
            row = db.execute("SELECT raw FROM batch WHERE batch_id=?", (batch_id,)).fetchone()
        if row is None:
            raise KeyError(batch_id)
        return bytes(row[0])

    def get(self, batch_id):
        validate_batch_id(batch_id)
        with closing(self._connect()) as db:
            row = db.execute("SELECT batch_id,scope_id,actor,received_at,updated_at,status,code,message,result_json FROM batch WHERE batch_id=?", (batch_id,)).fetchone()
        if row is None:
            raise KeyError(batch_id)
        result = dict(row)
        encoded = result.pop("result_json")
        result["result"] = json.loads(encoded) if encoded else None
        result["quarantined"] = result["status"] == "rejected"
        result["receipt_recorded"] = True
        return result

    def update(self, batch_id, status, *, code=None, message=None, result=None):
        if status not in STATUSES:
            raise ValueError("Unknown intake state")
        encoded = json.dumps(result, ensure_ascii=False, allow_nan=False) if result is not None else None
        with closing(self._connect()) as db:
            changed = db.execute("UPDATE batch SET status=?,updated_at=?,code=?,message=?,result_json=? WHERE batch_id=?",
                                 (status, timestamp(), code, message, encoded, batch_id)).rowcount
        if changed != 1:
            raise KeyError(batch_id)

    def pending(self):
        with closing(self._connect()) as db:
            return [row[0] for row in db.execute("SELECT batch_id FROM batch WHERE status NOT IN ('complete','rejected') ORDER BY queue_no")]

    def move_to_next(self, batch_id):
        """Permute waiting slots only; preserve the head, recovery barriers and receipts.

        Reusing the existing queue slots also works with already-running FIFO workers.
        BEGIN IMMEDIATE serializes selection/status changes with this permutation.
        """
        validate_batch_id(batch_id)
        with closing(self._connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                rows=db.execute("SELECT queue_no,batch_id,status FROM batch WHERE status NOT IN ('complete','rejected') ORDER BY queue_no").fetchall()
                selected=next((r for r in rows if r['batch_id']==batch_id),None)
                if selected is None or selected['status']!='received':
                    raise ValueError('Only waiting batches can move to next')
                # Head may already be in preflight before its processing status is published.
                barrier=max([rows[0]['queue_no']]+[r['queue_no'] for r in rows if r['status']!='received'])
                tail=[r for r in rows if r['status']=='received' and r['queue_no']>barrier]
                if selected['queue_no']<=barrier:
                    raise ValueError('The current batch or a recovery barrier cannot be moved')
                ordered=[selected]+[r for r in tail if r['batch_id']!=batch_id]
                slots=[r['queue_no'] for r in tail]
                for row in tail:
                    db.execute('UPDATE batch SET queue_no=? WHERE batch_id=?',(-row['queue_no'],row['batch_id']))
                for slot,row in zip(slots,ordered):
                    db.execute('UPDATE batch SET queue_no=? WHERE batch_id=?',(slot,row['batch_id']))
                db.commit()
            except BaseException:
                db.rollback(); raise
        return {'batch_id':batch_id,'status':'MOVED_TO_NEXT','message':'Queued after the current batch and any pending recovery.'}

    def quarantined(self):
        """Retained terminal rejections; never included in the processing queue."""
        with closing(self._connect()) as db:
            ids=[row[0] for row in db.execute('SELECT batch_id FROM quarantined_batch ORDER BY queue_no')]
        return [self.get(batch_id) for batch_id in ids]
