"""SQLite workflow machinery for Trigger + Sidecar v0.1.2.

This module has no destination adapter and performs no HISTORY, CURRENT,
canonical-store, native-memory, or interpretive-ledger writes.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional

from .contracts import AdmitOutcome, BoundNomination, CandidatePacket, NominationOutcome, Receipt, ReceiptOutcome
from .enums import (
    CandidateStatus,
    DeliveryState,
    DownstreamResult,
    FinalDisposition,
    TransitionKind,
    TriggerClass,
    TriggerResult,
)
from .hashing import canonical_json, canonical_payload_and_digest
from .ingress_binding import (
    BINDING_METADATA_KEY, IngressBindingError, IngressBindingRequiredError,
    IngressBindingStaleError, IngressPayloadMismatchError, validate_admission_payload,
    verify_bound_nomination, verify_persisted_candidate_binding,
)
from .models import (
    DEFAULT_CANDIDATE_TTL_SECONDS,
    MAX_DEFER_COUNT,
    SCHEMA_NAME,
    SCHEMA_VERSION,
    CandidateExpiredError,
    DuplicateSemanticIdentityError,
    ImmutableTransitionConflictError,
    InjectedFailure,
    InvalidTransitionError,
    ReceiptMismatchError,
    SchemaMismatchError,
)


Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def isoformat(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("timestamps must be timezone-aware")
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class SidecarStore:
    """Transactional sidecar store with one connection per operation."""

    def __init__(self, db_path: str | Path, *, clock: Clock = utc_now, busy_timeout_ms: int = 5000, evidence_resolver=None):
        self.db_path = str(db_path)
        self.clock = clock
        self.busy_timeout_ms = busy_timeout_ms
        self.evidence_resolver = evidence_resolver
        self._schema_path = Path(__file__).with_name("schema.sql")
        self._schema_v011_path = Path(__file__).with_name("schema_v0_1_1.sql")

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=self.busy_timeout_ms / 1000,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout_ms)}")
        return conn

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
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

    def initialize(self) -> None:
        created_at = isoformat(self.clock())
        conn = self._connect()
        try:
            existing = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' LIMIT 1"
            ).fetchone()
            if existing is None:
                conn.executescript(self._schema_path.read_text(encoding="utf-8"))
                expected = self._expected_schema_fingerprint()
                actual = self._schema_fingerprint(conn)
                if actual != expected:
                    raise SchemaMismatchError("fresh schema does not match packaged schema fingerprint")
                conn.execute(
                    """INSERT INTO schema_meta
                       (schema_name, schema_version, schema_fingerprint, created_at)
                       VALUES (?,?,?,?)""",
                    (SCHEMA_NAME, SCHEMA_VERSION, expected, created_at),
                )
            else:
                try:
                    row = conn.execute(
                        "SELECT * FROM schema_meta WHERE schema_name = ?", (SCHEMA_NAME,)
                    ).fetchone()
                except sqlite3.DatabaseError as exc:
                    raise SchemaMismatchError("schema_meta is structurally incompatible") from exc
                if row is not None and row["schema_version"] == "v0.1.1":
                    self._migrate_v011_to_v012(conn, migrated_at=created_at)
                self._validate_existing_schema(conn)
            conn.execute("PRAGMA journal_mode = WAL")
        finally:
            conn.close()

    def schema_identity(self) -> Dict[str, Any]:
        with closing(self._connect()) as conn:
            return self._validate_existing_schema(conn)

    @staticmethod
    def _schema_fingerprint(conn: sqlite3.Connection) -> str:
        rows = conn.execute(
            """SELECT type, name, tbl_name, sql
                 FROM sqlite_master
                WHERE name NOT LIKE 'sqlite_%'
                ORDER BY type, name, tbl_name"""
        ).fetchall()
        canonical = canonical_json([
            {"type": row["type"], "name": row["name"], "table": row["tbl_name"], "sql": row["sql"]}
            for row in rows
        ])
        return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def _expected_schema_fingerprint_for(self, schema_path: Path) -> str:
        conn = sqlite3.connect(":memory:", isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.executescript(schema_path.read_text(encoding="utf-8"))
            return self._schema_fingerprint(conn)
        finally:
            conn.close()

    def _expected_schema_fingerprint(self) -> str:
        return self._expected_schema_fingerprint_for(self._schema_path)

    def _migrate_v011_to_v012(self, conn: sqlite3.Connection, *, migrated_at: str) -> None:
        row = conn.execute(
            "SELECT * FROM schema_meta WHERE schema_name = ?", (SCHEMA_NAME,)
        ).fetchone()
        if row is None or row["schema_version"] != "v0.1.1":
            raise SchemaMismatchError("v0.1.2 migration requires exact v0.1.1 schema identity")
        old_expected = self._expected_schema_fingerprint_for(self._schema_v011_path)
        old_actual = self._schema_fingerprint(conn)
        if row["schema_fingerprint"] != old_expected or old_actual != old_expected:
            raise SchemaMismatchError("v0.1.1 database fingerprint mismatch before migration")
        open_rows = conn.execute(
            "SELECT COUNT(*) FROM review_candidates WHERE status IN ('ACTIVE','DEFERRED','ADMIT_PENDING','ADMIT_BLOCKED')"
        ).fetchone()[0]
        if open_rows:
            raise SchemaMismatchError("cannot migrate v0.1.1 with nonterminal unbound candidates")
        # Reapply the packaged v0.1.2 DDL after exact v0.1.1 fingerprint
        # validation. Existing IF-NOT-EXISTS objects remain byte-identical while
        # the new ingress-block objects are created from the exact packaged SQL,
        # avoiding sqlite_master fingerprint drift from retyped migration DDL.
        conn.executescript(self._schema_path.read_text(encoding="utf-8"))
        new_expected = self._expected_schema_fingerprint()
        new_actual = self._schema_fingerprint(conn)
        if new_actual != new_expected:
            raise SchemaMismatchError("v0.1.2 migrated schema fingerprint mismatch")
        conn.execute(
            "UPDATE schema_meta SET schema_version=?, schema_fingerprint=?, migrated_at=? WHERE schema_name=?",
            (SCHEMA_VERSION, new_expected, migrated_at, SCHEMA_NAME),
        )

    def _validate_existing_schema(self, conn: sqlite3.Connection) -> Dict[str, Any]:
        table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_meta'"
        ).fetchone()
        if table is None:
            raise SchemaMismatchError("existing database has no schema_meta authority")
        try:
            row = conn.execute(
                "SELECT * FROM schema_meta WHERE schema_name = ?", (SCHEMA_NAME,)
            ).fetchone()
        except sqlite3.DatabaseError as exc:
            raise SchemaMismatchError("schema_meta is structurally incompatible") from exc
        try:
            found = None if row is None else row["schema_version"]
            declared_fingerprint = None if row is None else row["schema_fingerprint"]
        except (IndexError, KeyError, sqlite3.DatabaseError) as exc:
            raise SchemaMismatchError("schema_meta is structurally incompatible") from exc
        if row is None or found != SCHEMA_VERSION:
            raise SchemaMismatchError(f"expected {SCHEMA_NAME} {SCHEMA_VERSION}, found {found}")
        expected = self._expected_schema_fingerprint()
        actual = self._schema_fingerprint(conn)
        if declared_fingerprint != expected or actual != expected:
            raise SchemaMismatchError("declared schema version does not match safety-critical schema")
        return dict(row)

    @staticmethod
    def _evidence_identity(source_ref: str, source_hash: str, evidence_summary: str) -> str:
        _, digest = canonical_payload_and_digest({
            "source_ref": source_ref,
            "source_hash": source_hash,
            "evidence_summary": evidence_summary,
        })
        return digest

    @staticmethod
    def _required(value: str, field: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} is required")
        return value

    def _insert_trigger(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_class: TriggerClass,
        observed_at: str,
        source_ref: Optional[str],
        candidate_id: Optional[str],
        result: TriggerResult,
        metadata: Mapping[str, Any],
    ) -> str:
        trigger_id = str(uuid.uuid4())
        conn.execute(
            """INSERT INTO trigger_events
               (trigger_id, trigger_class, observed_at, source_ref, candidate_id, result, metadata_json)
               VALUES (?,?,?,?,?,?,?)""",
            (
                trigger_id,
                trigger_class.value,
                observed_at,
                source_ref,
                candidate_id,
                result.value,
                canonical_json(metadata),
            ),
        )
        return trigger_id

    def record_no_candidate(
        self,
        trigger_class: TriggerClass,
        *,
        source_ref: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[datetime] = None,
    ) -> str:
        at = isoformat(observed_at or self.clock())
        with self._transaction() as conn:
            return self._insert_trigger(
                conn,
                trigger_class=trigger_class,
                observed_at=at,
                source_ref=source_ref,
                candidate_id=None,
                result=TriggerResult.NO_CANDIDATE,
                metadata=metadata or {},
            )

    def nominate(self, *args, **kwargs):
        raise IngressBindingRequiredError(
            "raw CandidatePacket nomination is disabled; use nominate_bound(BoundNomination)"
        )

    def nominate_bound(
        self,
        bound: BoundNomination,
        *,
        ttl_seconds: int = DEFAULT_CANDIDATE_TTL_SECONDS,
        nominated_at: Optional[datetime] = None,
    ) -> NominationOutcome:
        if self.evidence_resolver is None:
            raise IngressBindingRequiredError("Sidecar has no deterministic evidence resolver")
        at_dt = nominated_at or self.clock()
        binding, _ = verify_bound_nomination(bound, resolver=self.evidence_resolver, now=at_dt)
        expires = datetime.fromisoformat(bound.expires_at.replace("Z", "+00:00"))
        ttl_to_expiry = int((expires - at_dt.astimezone(timezone.utc)).total_seconds())
        if ttl_to_expiry <= 0:
            raise IngressBindingStaleError("bound nomination expired before Sidecar nomination")
        effective_ttl = min(ttl_seconds, ttl_to_expiry)
        metadata = dict(bound.draft.metadata)
        metadata[BINDING_METADATA_KEY] = binding
        packet = CandidatePacket(
            candidate_id=bound.draft.candidate_id,
            semantic_identity=bound.draft.semantic_identity,
            source_ref=bound.manifest_ref,
            source_hash=bound.manifest_hash,
            trigger_class=bound.draft.trigger_class,
            evidence_summary=bound.draft.evidence_summary,
            metadata=metadata,
        )
        return self._nominate_verified(packet, ttl_seconds=effective_ttl, nominated_at=at_dt)

    def _nominate_verified(
        self,
        packet: CandidatePacket,
        *,
        ttl_seconds: int = DEFAULT_CANDIDATE_TTL_SECONDS,
        nominated_at: Optional[datetime] = None,
    ) -> NominationOutcome:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        for field in ("candidate_id", "semantic_identity", "source_ref", "source_hash", "evidence_summary"):
            self._required(getattr(packet, field), field)
        at_dt = nominated_at or self.clock()
        at = isoformat(at_dt)
        expires = isoformat(at_dt + timedelta(seconds=ttl_seconds))
        evidence_identity = self._evidence_identity(
            packet.source_ref, packet.source_hash, packet.evidence_summary
        )
        with self._transaction() as conn:
            active = conn.execute(
                "SELECT candidate_id, semantic_identity FROM review_candidates WHERE semantic_identity = ?",
                (packet.semantic_identity,),
            ).fetchone()
            if active:
                self._insert_trigger(
                    conn,
                    trigger_class=packet.trigger_class,
                    observed_at=at,
                    source_ref=packet.source_ref,
                    candidate_id=active["candidate_id"],
                    result=TriggerResult.DUPLICATE,
                    metadata=packet.metadata,
                )
                return NominationOutcome("DUPLICATE", active["candidate_id"], packet.semantic_identity)

            residue = conn.execute(
                """SELECT candidate_id, final_disposition FROM review_residue
                   WHERE semantic_identity = ? ORDER BY reviewed_at DESC LIMIT 1""",
                (packet.semantic_identity,),
            ).fetchone()
            if residue:
                self._insert_trigger(
                    conn,
                    trigger_class=packet.trigger_class,
                    observed_at=at,
                    source_ref=packet.source_ref,
                    candidate_id=residue["candidate_id"],
                    result=TriggerResult.DUPLICATE,
                    metadata=packet.metadata,
                )
                return NominationOutcome(
                    "DUPLICATE",
                    residue["candidate_id"],
                    packet.semantic_identity,
                    residue["final_disposition"],
                )

            conn.execute(
                """INSERT INTO review_candidates
                   (candidate_id, semantic_identity, source_ref, source_hash, evidence_identity, trigger_class,
                    nominated_at, evidence_summary, status, defer_count, next_review_after,
                    expires_at, parent_candidate_id, reconsideration_reason, admit_transition_id,
                    metadata_json, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,'ACTIVE',0,NULL,?,NULL,NULL,NULL,?,?)""",
                (
                    packet.candidate_id,
                    packet.semantic_identity,
                    packet.source_ref,
                    packet.source_hash,
                    evidence_identity,
                    packet.trigger_class.value,
                    at,
                    packet.evidence_summary,
                    expires,
                    canonical_json(packet.metadata),
                    at,
                ),
            )
            self._insert_trigger(
                conn,
                trigger_class=packet.trigger_class,
                observed_at=at,
                source_ref=packet.source_ref,
                candidate_id=packet.candidate_id,
                result=TriggerResult.NOMINATED,
                metadata=packet.metadata,
            )
            return NominationOutcome("NOMINATED", packet.candidate_id, packet.semantic_identity)

    def list_reviewable(self, *, effective_now: Optional[datetime] = None) -> List[Dict[str, Any]]:
        now = isoformat(effective_now or self.clock())
        with closing(self._connect()) as conn:
            rows = conn.execute(
                """SELECT * FROM review_candidates
                   WHERE expires_at > ? AND (
                       status = 'ACTIVE'
                       OR (status = 'DEFERRED' AND next_review_after IS NOT NULL AND next_review_after <= ?)
                   ) ORDER BY nominated_at, candidate_id""",
                (now, now),
            ).fetchall()
            return [dict(row) for row in rows]

    def _expire_row_if_due(self, conn: sqlite3.Connection, row: sqlite3.Row, now: str) -> bool:
        """Close an expired reviewable row while the disposition writer lock is held."""
        if row["status"] in (CandidateStatus.ACTIVE.value, CandidateStatus.DEFERRED.value) and row["expires_at"] <= now:
            self._move_to_residue(
                conn,
                row,
                disposition=FinalDisposition.EXPIRED,
                reason_codes=["TTL_EXPIRED"],
                reviewed_at=now,
            )
            return True
        return False

    @staticmethod
    def _expired_error(candidate_id: str) -> CandidateExpiredError:
        return CandidateExpiredError(f"candidate {candidate_id} expired before disposition")

    def defer(
        self,
        candidate_id: str,
        *,
        next_review_after: datetime,
        effective_now: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        now_dt = effective_now or self.clock()
        if next_review_after.tzinfo is None:
            raise ValueError("next_review_after must be timezone-aware")
        if next_review_after <= now_dt:
            raise ValueError("next_review_after must be in the future")
        now = isoformat(now_dt)
        next_at = isoformat(next_review_after)
        expired = False
        result: Optional[Dict[str, Any]] = None
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT * FROM review_candidates WHERE candidate_id = ?", (candidate_id,)
            ).fetchone()
            if row and self._expire_row_if_due(conn, row, now):
                expired = True
            elif not row or row["status"] != CandidateStatus.ACTIVE.value:
                raise InvalidTransitionError("DEFER requires an ACTIVE candidate")
            elif row["defer_count"] >= MAX_DEFER_COUNT:
                raise InvalidTransitionError("maximum defer count reached")
            else:
                conn.execute(
                    """UPDATE review_candidates
                       SET status='DEFERRED', defer_count=defer_count+1,
                           next_review_after=?, updated_at=?
                       WHERE candidate_id=?""",
                    (next_at, now, candidate_id),
                )
                result = dict(conn.execute(
                    "SELECT * FROM review_candidates WHERE candidate_id = ?", (candidate_id,)
                ).fetchone())
        if expired:
            raise self._expired_error(candidate_id)
        assert result is not None
        return result

    @staticmethod
    def _residue_metadata(row: sqlite3.Row, metadata: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
        try:
            base = json.loads(row["metadata_json"])
        except Exception as exc:
            raise InvalidTransitionError("candidate metadata is malformed before residue move") from exc
        if not isinstance(base, dict):
            raise InvalidTransitionError("candidate metadata is not an object before residue move")
        extra = dict(metadata or {})
        if BINDING_METADATA_KEY in extra:
            raise InvalidTransitionError("terminal metadata cannot replace ingress binding authority")
        base.update(extra)
        return base

    def _move_to_residue(
        self,
        conn: sqlite3.Connection,
        row: sqlite3.Row,
        *,
        disposition: FinalDisposition,
        reason_codes: List[str],
        reviewed_at: str,
        replacement_candidate_id: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> None:
        conn.execute(
            """INSERT INTO review_residue
               (candidate_id, semantic_identity, final_disposition, reason_codes,
                source_ref, source_hash, evidence_identity, reviewed_at, reconsideration_rule,
                parent_candidate_id, replacement_candidate_id, metadata_json)
               VALUES (?,?,?,?,?,?,?,?,'EXPLICIT_FRESH_EVIDENCE_REQUIRED',?,?,?)""",
            (
                row["candidate_id"],
                row["semantic_identity"],
                disposition.value,
                canonical_json(reason_codes),
                row["source_ref"],
                row["source_hash"],
                row["evidence_identity"],
                reviewed_at,
                row["parent_candidate_id"],
                replacement_candidate_id,
                canonical_json(self._residue_metadata(row, metadata)),
            ),
        )
        conn.execute("DELETE FROM review_candidates WHERE candidate_id = ?", (row["candidate_id"],))

    def reject(
        self,
        candidate_id: str,
        *,
        reason_codes: List[str],
        effective_now: Optional[datetime] = None,
        _failure_point: Optional[str] = None,
    ) -> None:
        if not reason_codes:
            raise ValueError("reason_codes are required")
        now = isoformat(effective_now or self.clock())
        expired = False
        with self._transaction() as conn:
            row = conn.execute("SELECT * FROM review_candidates WHERE candidate_id=?", (candidate_id,)).fetchone()
            if row and self._expire_row_if_due(conn, row, now):
                expired = True
            elif not row or row["status"] not in (CandidateStatus.ACTIVE.value, CandidateStatus.DEFERRED.value):
                raise InvalidTransitionError("REJECT requires ACTIVE or DEFERRED")
            else:
                self._move_to_residue(
                    conn, row, disposition=FinalDisposition.REJECTED, reason_codes=reason_codes, reviewed_at=now
                )
                if _failure_point == "before_commit":
                    raise InjectedFailure("reject before commit")
        if expired:
            raise self._expired_error(candidate_id)

    def expire_due(
        self,
        *,
        effective_now: Optional[datetime] = None,
        _failure_point: Optional[str] = None,
    ) -> List[str]:
        now = isoformat(effective_now or self.clock())
        expired: List[str] = []
        with self._transaction() as conn:
            rows = conn.execute(
                """SELECT * FROM review_candidates
                   WHERE status IN ('ACTIVE','DEFERRED') AND expires_at <= ?
                   ORDER BY expires_at, candidate_id""",
                (now,),
            ).fetchall()
            for row in rows:
                self._move_to_residue(
                    conn,
                    row,
                    disposition=FinalDisposition.EXPIRED,
                    reason_codes=["TTL_EXPIRED"],
                    reviewed_at=now,
                )
                expired.append(row["candidate_id"])
            if _failure_point == "before_commit" and expired:
                raise InjectedFailure("expiry before commit")
        return expired

    def reconsider_candidate(self, *args, **kwargs):
        raise IngressBindingRequiredError(
            "reconsideration cannot mint an unbound replacement; use reconsider_bound"
        )

    def reconsider_bound(
        self,
        prior_candidate_id: str,
        bound: BoundNomination,
        *,
        reconsideration_reason: str,
        ttl_seconds: int = DEFAULT_CANDIDATE_TTL_SECONDS,
        nominated_at: Optional[datetime] = None,
    ) -> NominationOutcome:
        self._required(reconsideration_reason, "reconsideration_reason")
        if self.evidence_resolver is None:
            raise IngressBindingRequiredError("Sidecar has no deterministic evidence resolver")
        at_dt = nominated_at or self.clock()
        binding, _ = verify_bound_nomination(bound, resolver=self.evidence_resolver, now=at_dt)
        expires_bound = datetime.fromisoformat(bound.expires_at.replace("Z", "+00:00"))
        ttl_to_expiry = int((expires_bound - at_dt.astimezone(timezone.utc)).total_seconds())
        if ttl_to_expiry <= 0:
            raise IngressBindingStaleError("reconsideration binding already stale")
        effective_ttl = min(ttl_seconds, ttl_to_expiry)
        if effective_ttl <= 0:
            raise ValueError("ttl_seconds must be positive")
        at = isoformat(at_dt)
        expires = isoformat(at_dt + timedelta(seconds=effective_ttl))
        metadata = dict(bound.draft.metadata)
        metadata[BINDING_METADATA_KEY] = binding
        evidence_identity = self._evidence_identity(
            bound.manifest_ref, bound.manifest_hash, bound.draft.evidence_summary
        )
        with self._transaction() as conn:
            prior = conn.execute(
                "SELECT * FROM review_residue WHERE candidate_id=?", (prior_candidate_id,)
            ).fetchone()
            if not prior:
                raise InvalidTransitionError("reconsideration requires terminal residue")
            if bound.draft.semantic_identity != prior["semantic_identity"]:
                raise InvalidTransitionError("reconsideration semantic identity must match terminal residue")
            existing = conn.execute(
                "SELECT candidate_id FROM review_candidates WHERE semantic_identity=?",
                (prior["semantic_identity"],),
            ).fetchone()
            if existing:
                raise DuplicateSemanticIdentityError("semantic identity already has an active nomination")
            try:
                prior_meta = json.loads(prior["metadata_json"])
                prior_manifest = prior_meta[BINDING_METADATA_KEY]["evidence_manifest"]
            except Exception as exc:
                raise InvalidTransitionError("terminal residue lacks prior bound evidence lineage") from exc
            new_manifest = binding["evidence_manifest"]
            prior_sources = sorted((b["source_ref"], b["source_hash"]) for b in prior_manifest["source_bindings"])
            new_sources = sorted((b["source_ref"], b["source_hash"]) for b in new_manifest["source_bindings"])
            if new_sources == prior_sources or evidence_identity == prior["evidence_identity"]:
                raise InvalidTransitionError("reconsideration requires fresh underlying evidence, not a rebound/reworded copy")
            conn.execute(
                """INSERT INTO review_candidates
                   (candidate_id, semantic_identity, source_ref, source_hash, evidence_identity, trigger_class,
                    nominated_at, evidence_summary, status, defer_count, next_review_after,
                    expires_at, parent_candidate_id, reconsideration_reason, metadata_json, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,'ACTIVE',0,NULL,?,?,?,?,?)""",
                (
                    bound.draft.candidate_id, prior["semantic_identity"], bound.manifest_ref,
                    bound.manifest_hash, evidence_identity, bound.draft.trigger_class.value,
                    at, bound.draft.evidence_summary, expires, prior_candidate_id,
                    reconsideration_reason, canonical_json(metadata), at,
                ),
            )
            self._insert_trigger(
                conn, trigger_class=bound.draft.trigger_class, observed_at=at,
                source_ref=bound.manifest_ref, candidate_id=bound.draft.candidate_id,
                result=TriggerResult.RECONSIDERED,
                metadata={**metadata, "reconsiders": prior_candidate_id},
            )
            return NominationOutcome("RECONSIDERED", bound.draft.candidate_id, prior["semantic_identity"])

    def supersede(self, *args, **kwargs):
        raise IngressBindingRequiredError(
            "supersession cannot mint an unbound replacement; use supersede_bound"
        )

    def supersede_bound(
        self,
        old_candidate_id: str,
        replacement: BoundNomination,
        *,
        reason: str,
        ttl_seconds: int = DEFAULT_CANDIDATE_TTL_SECONDS,
        effective_now: Optional[datetime] = None,
    ) -> NominationOutcome:
        self._required(reason, "reason")
        if self.evidence_resolver is None:
            raise IngressBindingRequiredError("Sidecar has no deterministic evidence resolver")
        now_dt = effective_now or self.clock()
        binding, _ = verify_bound_nomination(replacement, resolver=self.evidence_resolver, now=now_dt)
        expires_bound = datetime.fromisoformat(replacement.expires_at.replace("Z", "+00:00"))
        ttl_to_expiry = int((expires_bound - now_dt.astimezone(timezone.utc)).total_seconds())
        effective_ttl = min(ttl_seconds, ttl_to_expiry)
        if effective_ttl <= 0:
            raise IngressBindingStaleError("replacement binding already stale")
        now = isoformat(now_dt)
        expires = isoformat(now_dt + timedelta(seconds=effective_ttl))
        metadata = dict(replacement.draft.metadata)
        metadata[BINDING_METADATA_KEY] = binding
        replacement_evidence_identity = self._evidence_identity(
            replacement.manifest_ref, replacement.manifest_hash, replacement.draft.evidence_summary
        )
        expired = False
        outcome: Optional[NominationOutcome] = None
        with self._transaction() as conn:
            old = conn.execute("SELECT * FROM review_candidates WHERE candidate_id=?", (old_candidate_id,)).fetchone()
            if old and self._expire_row_if_due(conn, old, now):
                expired = True
            elif not old or old["status"] not in (CandidateStatus.ACTIVE.value, CandidateStatus.DEFERRED.value):
                raise InvalidTransitionError("SUPERSEDE requires ACTIVE or DEFERRED")
            elif replacement.draft.candidate_id == old_candidate_id:
                raise ValueError("replacement requires a new candidate_id")
            else:
                conflicting = conn.execute(
                    "SELECT candidate_id FROM review_candidates WHERE semantic_identity=? AND candidate_id<>?",
                    (replacement.draft.semantic_identity, old_candidate_id),
                ).fetchone()
                if conflicting:
                    raise DuplicateSemanticIdentityError("replacement semantic identity is already active")
                self._move_to_residue(
                    conn, old, disposition=FinalDisposition.SUPERSEDED,
                    reason_codes=[reason], reviewed_at=now,
                    replacement_candidate_id=replacement.draft.candidate_id,
                )
                conn.execute(
                    """INSERT INTO review_candidates
                       (candidate_id, semantic_identity, source_ref, source_hash, evidence_identity, trigger_class,
                        nominated_at, evidence_summary, status, defer_count, next_review_after,
                        expires_at, parent_candidate_id, reconsideration_reason, admit_transition_id,
                        metadata_json, updated_at)
                       VALUES (?,?,?,?,?,?,?,?,'ACTIVE',0,NULL,?,NULL,NULL,NULL,?,?)""",
                    (
                        replacement.draft.candidate_id, replacement.draft.semantic_identity,
                        replacement.manifest_ref, replacement.manifest_hash,
                        replacement_evidence_identity, replacement.draft.trigger_class.value,
                        now, replacement.draft.evidence_summary, expires,
                        canonical_json(metadata), now,
                    ),
                )
                self._insert_trigger(
                    conn, trigger_class=replacement.draft.trigger_class, observed_at=now,
                    source_ref=replacement.manifest_ref, candidate_id=replacement.draft.candidate_id,
                    result=TriggerResult.NOMINATED,
                    metadata={**metadata, "supersedes": old_candidate_id},
                )
                outcome = NominationOutcome(
                    "NOMINATED", replacement.draft.candidate_id, replacement.draft.semantic_identity
                )
        if expired:
            raise self._expired_error(old_candidate_id)
        assert outcome is not None
        return outcome

    def admit(
        self,
        candidate_id: str,
        semantic_payload: Mapping[str, Any],
        *,
        destination_hint: str,
        transition_kind: TransitionKind = TransitionKind.CONTINUITY_ADMIT,
        effective_now: Optional[datetime] = None,
        _failure_point: Optional[str] = None,
    ) -> AdmitOutcome:
        self._required(destination_hint, "destination_hint")
        if not isinstance(semantic_payload, Mapping):
            raise ValueError("semantic admission payload must be a mapping")
        if destination_hint == "STANDING_HISTORY_JOURNAL_V0_3_3":
            if semantic_payload.get("decision") != "ADMIT":
                raise ValueError("standing HISTORY semantic admission requires decision ADMIT")
            if semantic_payload.get("admission_basis") != "LUMEN_REVIEW_ADMIT":
                raise ValueError("standing HISTORY semantic admission requires LUMEN_REVIEW_ADMIT basis")
        payload, digest = canonical_payload_and_digest(semantic_payload)
        now = isoformat(effective_now or self.clock())
        outcome: Optional[AdmitOutcome] = None
        expired = False
        with self._transaction() as conn:
            candidate = conn.execute(
                "SELECT * FROM review_candidates WHERE candidate_id=?", (candidate_id,)
            ).fetchone()
            if not candidate:
                residue = conn.execute(
                    "SELECT final_disposition FROM review_residue WHERE candidate_id=?", (candidate_id,)
                ).fetchone()
                if residue and residue["final_disposition"] == FinalDisposition.EXPIRED.value:
                    raise self._expired_error(candidate_id)
                raise InvalidTransitionError("candidate does not exist or is terminal residue")
            if self.evidence_resolver is None:
                raise IngressBindingRequiredError("Sidecar has no deterministic evidence resolver")
            if "history_record" in semantic_payload or "evidence_coverage" in semantic_payload:
                validate_admission_payload(
                    dict(candidate), semantic_payload, resolver=self.evidence_resolver,
                    now=effective_now or self.clock(),
                )
            else:
                verify_persisted_candidate_binding(
                    dict(candidate), resolver=self.evidence_resolver,
                    now=effective_now or self.clock(),
                )
            existing = conn.execute(
                "SELECT * FROM orchestration_outbox WHERE candidate_id=? AND transition_kind=?",
                (candidate_id, transition_kind.value),
            ).fetchone()
            if existing:
                if (
                    existing["payload_digest"] != digest
                    or existing["payload"] != payload
                    or existing["destination_hint"] != destination_hint
                    or existing["semantic_identity"] != candidate["semantic_identity"]
                ):
                    raise ImmutableTransitionConflictError("ADMIT retry changed immutable transition semantics")
                outcome = AdmitOutcome(existing["transition_id"], digest, True)
            elif self._expire_row_if_due(conn, candidate, now):
                expired = True
            else:
                if candidate["status"] not in (CandidateStatus.ACTIVE.value, CandidateStatus.DEFERRED.value):
                    raise InvalidTransitionError("ADMIT requires ACTIVE or DEFERRED")
                transition_id = str(uuid.uuid4())
                conn.execute(
                    """UPDATE review_candidates
                       SET status='ADMIT_PENDING', admit_transition_id=?, updated_at=?
                       WHERE candidate_id=?""",
                    (transition_id, now, candidate_id),
                )
                conn.execute(
                    """INSERT INTO orchestration_outbox
                       (transition_id, candidate_id, semantic_identity, transition_kind,
                        payload, payload_digest, destination_hint, created_at, delivery_state,
                        next_attempt_at, attempt_count, acknowledged_at, downstream_status, downstream_receipt)
                       VALUES (?,?,?,?,?,?,?,?,'READY',NULL,0,NULL,NULL,NULL)""",
                    (
                        transition_id,
                        candidate_id,
                        candidate["semantic_identity"],
                        transition_kind.value,
                        payload,
                        digest,
                        destination_hint,
                        now,
                    ),
                )
                outcome = AdmitOutcome(transition_id, digest, False)
            if _failure_point == "before_commit":
                raise InjectedFailure("admit before commit")
        if _failure_point == "after_commit":
            raise InjectedFailure("admit after commit")
        if expired:
            raise self._expired_error(candidate_id)
        assert outcome is not None
        return outcome

    def list_ready_outbox(self, *, effective_now: Optional[datetime] = None, limit: int = 100) -> List[Dict[str, Any]]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        now = isoformat(effective_now or self.clock())
        with closing(self._connect()) as conn:
            rows = conn.execute(
                """SELECT o.* FROM orchestration_outbox o
                   JOIN review_candidates c
                     ON c.candidate_id=o.candidate_id
                    AND c.semantic_identity=o.semantic_identity
                    AND c.admit_transition_id=o.transition_id
                   LEFT JOIN ingress_blocks b ON b.transition_id=o.transition_id
                   WHERE b.transition_id IS NULL AND c.status='ADMIT_PENDING' AND (
                       o.delivery_state='READY'
                       OR (o.delivery_state='RETRY_WAIT' AND o.next_attempt_at IS NOT NULL AND o.next_attempt_at <= ?)
                   ) ORDER BY o.created_at, o.transition_id LIMIT ?""",
                (now, limit),
            ).fetchall()
            return [dict(row) for row in rows]

    def verify_transition_ingress_binding(self, transition_id: str, *, effective_now: Optional[datetime] = None) -> Dict[str, Any]:
        if self.evidence_resolver is None:
            raise IngressBindingRequiredError("Sidecar has no deterministic evidence resolver")
        with closing(self._connect()) as conn:
            row = conn.execute(
                """SELECT c.* FROM review_candidates c JOIN orchestration_outbox o
                   ON o.candidate_id=c.candidate_id AND o.semantic_identity=c.semantic_identity
                   WHERE o.transition_id=? AND c.admit_transition_id=o.transition_id""",
                (transition_id,),
            ).fetchone()
            if not row:
                raise InvalidTransitionError("transition has no bound candidate")
            return verify_persisted_candidate_binding(
                dict(row), resolver=self.evidence_resolver, now=effective_now or self.clock()
            )

    def record_ingress_block(self, transition_id: str, *, reason: str, details: Mapping[str, Any],
                             effective_now: Optional[datetime] = None) -> Dict[str, Any]:
        allowed = {"STALE_UNCONSUMED", "SOURCE_UNRESOLVABLE", "SOURCE_HASH_MISMATCH",
                   "BINDING_INVALID", "PAYLOAD_BINDING_MISMATCH"}
        if reason not in allowed:
            raise ValueError("unsupported ingress block reason")
        at = isoformat(effective_now or self.clock())
        with self._transaction() as conn:
            row = conn.execute(
                """SELECT o.candidate_id,c.metadata_json FROM orchestration_outbox o
                   JOIN review_candidates c ON c.candidate_id=o.candidate_id
                   WHERE o.transition_id=?""", (transition_id,),
            ).fetchone()
            if not row:
                raise KeyError(transition_id)
            binding = json.loads(row["metadata_json"])[BINDING_METADATA_KEY]["bound_nomination"]
            digest = binding["binding_digest"]
            existing = conn.execute("SELECT * FROM ingress_blocks WHERE transition_id=?", (transition_id,)).fetchone()
            canonical_details = canonical_json(dict(details))
            if existing:
                expected = (row["candidate_id"], digest, reason, canonical_details)
                actual = (existing["candidate_id"], existing["binding_digest"], existing["reason"], existing["details_json"])
                if actual != expected:
                    raise ImmutableTransitionConflictError("ingress block replay changed immutable meaning")
                return dict(existing)
            conn.execute(
                """INSERT INTO ingress_blocks
                   (transition_id,candidate_id,binding_digest,reason,observed_at,details_json)
                   VALUES (?,?,?,?,?,?)""",
                (transition_id,row["candidate_id"],digest,reason,at,canonical_details),
            )
            return dict(conn.execute("SELECT * FROM ingress_blocks WHERE transition_id=?", (transition_id,)).fetchone())

    def get_ingress_block(self, transition_id: str) -> Optional[Dict[str, Any]]:
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM ingress_blocks WHERE transition_id=?", (transition_id,)).fetchone()
            return dict(row) if row else None

    def get_transition(self, transition_id: str) -> Optional[Dict[str, Any]]:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT * FROM orchestration_outbox WHERE transition_id=?", (transition_id,)
            ).fetchone()
            return dict(row) if row else None

    def mark_delivery_metadata(
        self,
        transition_id: str,
        *,
        delivery_state: DeliveryState,
        next_attempt_at: Optional[datetime] = None,
        increment_attempt: bool = True,
    ) -> Dict[str, Any]:
        if delivery_state not in (DeliveryState.READY, DeliveryState.RETRY_WAIT):
            raise ValueError("dispatcher metadata may only mark READY or RETRY_WAIT")
        next_at = isoformat(next_attempt_at) if next_attempt_at else None
        with self._transaction() as conn:
            if not conn.execute(
                "SELECT 1 FROM orchestration_outbox WHERE transition_id=?", (transition_id,)
            ).fetchone():
                raise KeyError(transition_id)
            conn.execute(
                """UPDATE orchestration_outbox
                   SET delivery_state=?, next_attempt_at=?, attempt_count=attempt_count+?
                   WHERE transition_id=?""",
                (delivery_state.value, next_at, 1 if increment_attempt else 0, transition_id),
            )
            return dict(conn.execute(
                "SELECT * FROM orchestration_outbox WHERE transition_id=?", (transition_id,)
            ).fetchone())

    def apply_downstream_receipt(self, receipt: Receipt) -> ReceiptOutcome:
        self._required(receipt.receipt_ref, "receipt_ref")
        with self._transaction() as conn:
            outbox = conn.execute(
                "SELECT * FROM orchestration_outbox WHERE transition_id=?", (receipt.transition_id,)
            ).fetchone()
            if not outbox or outbox["payload_digest"] != receipt.payload_digest:
                raise ReceiptMismatchError("transition_id or payload_digest mismatch")
            existing = conn.execute(
                "SELECT * FROM downstream_receipts WHERE transition_id=?", (receipt.transition_id,)
            ).fetchone()
            if existing:
                same = (
                    existing["payload_digest"] == receipt.payload_digest
                    and existing["downstream_result"] == receipt.downstream_result.value
                    and existing["receipt_ref"] == receipt.receipt_ref
                )
                if not same:
                    raise ReceiptMismatchError("conflicting receipt for stable transition")
                candidate = conn.execute(
                    "SELECT status FROM review_candidates WHERE candidate_id=?", (outbox["candidate_id"],)
                ).fetchone()
                return ReceiptOutcome(receipt.transition_id, candidate["status"], True)

            candidate = conn.execute(
                "SELECT * FROM review_candidates WHERE candidate_id=?", (outbox["candidate_id"],)
            ).fetchone()
            if not candidate or candidate["status"] != CandidateStatus.ADMIT_PENDING.value:
                raise InvalidTransitionError("receipt requires ADMIT_PENDING")
            conn.execute(
                """INSERT INTO downstream_receipts
                   (transition_id, payload_digest, downstream_result, receipt_ref, observed_at)
                   VALUES (?,?,?,?,?)""",
                (
                    receipt.transition_id,
                    receipt.payload_digest,
                    receipt.downstream_result.value,
                    receipt.receipt_ref,
                    receipt.observed_at,
                ),
            )
            applied = conn.execute(
                "SELECT status FROM review_candidates WHERE candidate_id=?", (candidate["candidate_id"],)
            ).fetchone()
            return ReceiptOutcome(receipt.transition_id, applied["status"], False)

    def get_candidate(self, candidate_id: str) -> Optional[Dict[str, Any]]:
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM review_candidates WHERE candidate_id=?", (candidate_id,)).fetchone()
            return dict(row) if row else None

    def get_residue(self, candidate_id: str) -> Optional[Dict[str, Any]]:
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT * FROM review_residue WHERE candidate_id=?", (candidate_id,)).fetchone()
            return dict(row) if row else None

    def count(self, table: str) -> int:
        allowed = {
            "schema_meta", "trigger_events", "review_candidates", "review_residue",
            "orchestration_outbox", "downstream_receipts", "ingress_blocks",
        }
        if table not in allowed:
            raise ValueError("unknown table")
        with closing(self._connect()) as conn:
            return int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])

    def verify_integrity(self) -> Dict[str, int]:
        """Mechanically verify safety-critical lifecycle/transition/receipt bindings."""
        checks = {
            "candidate_outbox_mismatches": """SELECT COUNT(*) FROM review_candidates c
                LEFT JOIN orchestration_outbox o ON o.transition_id=c.admit_transition_id
                WHERE (c.status IN ('ACTIVE','DEFERRED') AND c.admit_transition_id IS NOT NULL)
                   OR (c.status IN ('ADMIT_PENDING','ADMIT_BLOCKED','CLOSED_ADMITTED') AND
                       (o.transition_id IS NULL OR o.candidate_id<>c.candidate_id OR
                        o.semantic_identity<>c.semantic_identity))""",
            "ingress_block_mismatches": """SELECT COUNT(*) FROM ingress_blocks b
                LEFT JOIN orchestration_outbox o ON o.transition_id=b.transition_id
                LEFT JOIN review_candidates c ON c.candidate_id=b.candidate_id AND c.admit_transition_id=b.transition_id
                WHERE o.transition_id IS NULL OR c.candidate_id IS NULL""",
            "terminal_receipt_mismatches": """SELECT COUNT(*) FROM orchestration_outbox o
                JOIN review_candidates c ON c.admit_transition_id=o.transition_id
                LEFT JOIN downstream_receipts r ON r.transition_id=o.transition_id
                WHERE (c.status='CLOSED_ADMITTED' AND
                       (o.delivery_state<>'ACKNOWLEDGED' OR r.downstream_result<>'COMPLETED'))
                   OR (c.status='ADMIT_BLOCKED' AND
                       (o.delivery_state NOT IN ('BLOCKED','FAILED_STABLE') OR
                        r.downstream_result NOT IN ('BLOCKED','FAILED_STABLE')))
                   OR (o.delivery_state IN ('ACKNOWLEDGED','BLOCKED','FAILED_STABLE') AND
                       (r.transition_id IS NULL OR r.payload_digest<>o.payload_digest))""",
        }
        with closing(self._connect()) as conn:
            result = {name: int(conn.execute(sql).fetchone()[0]) for name, sql in checks.items()}
        if any(result.values()):
            raise InvalidTransitionError(f"sidecar integrity mismatch: {result}")
        return result
