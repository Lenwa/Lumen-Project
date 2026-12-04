import hashlib
import json

from lumen_trigger_sidecar_v0_1.hashing import canonical_json
from lumen_trigger_sidecar_v0_1.ingress_binding import (
    IngressBindingError,
    IngressBindingSourceError,
    IngressBindingStaleError,
)
from lumen_trigger_sidecar_v0_1.models import SCHEMA_NAME, SCHEMA_VERSION
from tam.trust import canonical_utc, parse_utc

from .identity import stable_id
from .wire import VerifiedHandoff


class HandoffRejected(RuntimeError):
    """Base class for fail-closed Sidecar handoff rejection."""


class RowHandoffRejected(HandoffRejected):
    """One persisted transition is invalid and may be quarantined before T0."""


class SystemHandoffRejected(HandoffRejected):
    """Producer/package contract is incompatible; supervisor must stop."""


class SidecarHandoffGate:
    def __init__(self, store):
        self.store = store

    @staticmethod
    def _block_reason(exc: Exception) -> str:
        if isinstance(exc, IngressBindingStaleError):
            return "STALE_UNCONSUMED"
        if isinstance(exc, IngressBindingSourceError):
            text = str(exc).lower()
            if "hash mismatch" in text:
                return "SOURCE_HASH_MISMATCH"
            return "SOURCE_UNRESOLVABLE"
        return "BINDING_INVALID"

    def verify(self, row):
        if SCHEMA_NAME != "lumen_trigger_sidecar" or SCHEMA_VERSION != "v0.1.2":
            raise SystemHandoffRejected("unsupported producer schema identity")
        required = {"transition_id", "candidate_id", "semantic_identity", "transition_kind", "payload",
                    "payload_digest", "destination_hint", "created_at", "delivery_state"}
        if not isinstance(row, dict) or not required.issubset(row):
            raise SystemHandoffRejected("unsupported producer structure")
        persisted = self.store.get_transition(row["transition_id"])
        if persisted != row:
            raise RowHandoffRejected("handoff differs from immutable persisted transition")
        candidate = self.store.get_candidate(row["candidate_id"])
        if not candidate:
            raise RowHandoffRejected("candidate missing")
        if self.store.get_ingress_block(row["transition_id"]):
            raise RowHandoffRejected("transition is blocked before authenticated T0 ingress")
        if candidate["status"] != "ADMIT_PENDING" or row["delivery_state"] not in {"READY", "RETRY_WAIT"}:
            raise RowHandoffRejected("producer lifecycle is not dispatch eligible")
        if row["delivery_state"] == "RETRY_WAIT":
            due = row.get("next_attempt_at")
            now = self.store.clock()
            parsed = parse_utc(due) if due else None
            if parsed is None or parsed > parse_utc(now):
                raise RowHandoffRejected("retry transition is not due")
        if candidate["admit_transition_id"] != row["transition_id"]:
            raise RowHandoffRejected("candidate/transition relation mismatch")
        if candidate["semantic_identity"] != row["semantic_identity"]:
            raise RowHandoffRejected("candidate/transition semantic identity mismatch")
        if row["transition_kind"] != "CONTINUITY_ADMIT":
            raise RowHandoffRejected("unsupported transition kind")
        try:
            payload = json.loads(row["payload"])
        except json.JSONDecodeError as exc:
            raise RowHandoffRejected("payload is not JSON") from exc
        if canonical_json(payload) != row["payload"]:
            raise RowHandoffRejected("payload is not canonical")
        actual = "sha256:" + hashlib.sha256(row["payload"].encode("utf-8")).hexdigest()
        if actual != row["payload_digest"]:
            raise RowHandoffRejected("payload digest mismatch")

        # v0.1.2 hard boundary: freshness and authoritative evidence bytes are
        # re-resolved immediately before the authenticated T0 handoff.
        try:
            self.store.verify_transition_ingress_binding(row["transition_id"])
        except IngressBindingError as exc:
            reason = self._block_reason(exc)
            self.store.record_ingress_block(
                row["transition_id"],
                reason=reason,
                details={"error": str(exc), "stage": "SIDECAR_EGRESS_PRE_T0"},
            )
            raise RowHandoffRejected(f"ingress binding rejected before T0: {reason}") from exc

        self.store.verify_integrity()
        return VerifiedHandoff(
            source_schema=SCHEMA_NAME, source_version=SCHEMA_VERSION,
            transition_id=row["transition_id"], candidate_id=row["candidate_id"],
            semantic_identity=row["semantic_identity"], transition_kind=row["transition_kind"],
            payload=payload, payload_digest=row["payload_digest"], source_ref=candidate["source_ref"],
            source_hash=candidate["source_hash"], trigger_class=candidate["trigger_class"],
            created_at=canonical_utc(row["created_at"]), correlation_id=stable_id("corr", row["transition_id"]),
        )
