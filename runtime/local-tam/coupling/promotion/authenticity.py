from __future__ import annotations

from typing import Any, Callable

from tam.adapters import AdapterError

from coupling.standing_history.journal import validate_journal_snapshot
from coupling.durable_store import (
    DurableObjectRef, DurableStoreRefError, durable_ref_from_record_descriptor, legacy_library_ref,
)


CURRENT_CANDIDACY_INELIGIBLE = "NOT_ELIGIBLE_FOR_CURRENT_CANDIDACY"
ELIGIBLE = "ELIGIBLE_FOR_CURRENT_CANDIDACY"
GRANDFATHERED = "GRANDFATHERED_H1_H10"
GOVERNED = "GOVERNED_COMMITTED_RECONCILED"


class CurrentCandidateAuthenticityRejected(RuntimeError):
    pass


def _reject(reason: str) -> None:
    raise CurrentCandidateAuthenticityRejected(f"{CURRENT_CANDIDACY_INELIGIBLE}: {reason}")


def _hex64(value: Any, field: str) -> str:
    text = str(value).lower()
    if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
        _reject(f"{field} must be an exact SHA-256 identity")
    return text


def _event_hash(record: dict[str, Any]) -> str | None:
    event = record.get("event") if isinstance(record, dict) else None
    if not isinstance(event, dict):
        return None
    value = event.get("event_hash")
    return value if isinstance(value, str) else None


def _event_id(record: dict[str, Any]) -> str | None:
    event = record.get("event") if isinstance(record, dict) else None
    if not isinstance(event, dict):
        return None
    direct = event.get("event_id")
    if isinstance(direct, str):
        return direct
    body = event.get("body")
    value = body.get("event_id") if isinstance(body, dict) else None
    return value if isinstance(value, str) else None


def _event_sequence(record: dict[str, Any]) -> int | None:
    event = record.get("event") if isinstance(record, dict) else None
    if not isinstance(event, dict):
        return None
    value = event.get("sequence")
    if isinstance(value, int):
        return value
    body = event.get("body")
    value = body.get("sequence") if isinstance(body, dict) else None
    return value if isinstance(value, int) else None


class HistoryCurrentCandidateAuthenticityGate:
    """Content-blind authenticity gate before HISTORY material may enter CURRENT candidacy.

    The trusted inputs are supplied by the runtime, not by the candidate artifact:
    a complete authoritative journal snapshot, the pinned standing-HISTORY grant,
    the admission-lineage verifier, and a TAM authorization-state resolver.

    Exact H1-H10 identities are grandfathered only because they are reconstructed
    from the pinned H10 ancestry.  Post-H10 artifacts must be exact authoritative
    chain members and their bound TAM authorization must already be CONSUMED,
    which is the trusted lifecycle state reached after readback/reconciliation.
    """

    LEGACY_ARTIFACT_FIELDS = {
        "event_hash", "event_id", "library_file_id", "library_path", "file_sha256"
    }
    DURABLE_ARTIFACT_FIELDS = {
        "event_hash", "event_id", "durable_ref", "file_sha256"
    }

    def __init__(
        self,
        *,
        grant: dict[str, Any],
        admission_authority,
        snapshot_provider: Callable[[], dict[str, Any]],
        tam_auth_state_resolver: Callable[[str], str | None],
    ):
        self.grant = grant
        self.admission_authority = admission_authority
        self.snapshot_provider = snapshot_provider
        self.tam_auth_state_resolver = tam_auth_state_resolver

    def _artifact_ref(self, artifact: dict[str, Any]) -> DurableObjectRef:
        keys = set(artifact) if isinstance(artifact, dict) else set()
        try:
            if keys == self.LEGACY_ARTIFACT_FIELDS:
                return legacy_library_ref(
                    library_file_id=artifact["library_file_id"],
                    library_path=artifact["library_path"],
                )
            if keys == self.DURABLE_ARTIFACT_FIELDS:
                return DurableObjectRef.from_dict(artifact["durable_ref"])
        except DurableStoreRefError as exc:
            _reject(f"candidate durable artifact ref malformed: {exc}")
        _reject("candidate artifact identity envelope malformed")

    def verify(self, artifact: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(artifact, dict):
            _reject("candidate artifact identity envelope malformed")
        event_hash = _hex64(artifact.get("event_hash"), "event_hash")
        file_sha256 = _hex64(artifact.get("file_sha256"), "file_sha256")
        if not isinstance(artifact.get("event_id"), str) or not artifact["event_id"]:
            _reject("event_id missing from exact artifact identity")
        artifact_ref = self._artifact_ref(artifact)

        snapshot = self.snapshot_provider()
        try:
            state = validate_journal_snapshot(
                snapshot,
                self.grant,
                admission_authority=self.admission_authority,
            )
        except AdapterError as exc:
            _reject(f"authoritative HISTORY identity cannot be established: {exc}")

        records = snapshot.get("records") if isinstance(snapshot, dict) else None
        if not isinstance(records, list):
            _reject("authoritative HISTORY listing unavailable")
        matches = [r for r in records if _event_hash(r) == event_hash]
        if len(matches) != 1:
            _reject("authoritative event identity is ambiguous or absent")
        record = matches[0]

        authoritative_hashes = tuple(state.get("authoritative_event_hashes") or ())
        if event_hash not in authoritative_hashes:
            _reject("artifact is not a member of the authoritative HISTORY chain")

        try:
            authoritative_ref = durable_ref_from_record_descriptor(record)
        except DurableStoreRefError as exc:
            _reject(f"authoritative artifact durable ref malformed: {exc}")
        exact = {
            "event_hash": event_hash,
            "event_id": _event_id(record),
            "durable_ref": authoritative_ref.to_dict(),
            "file_sha256": record.get("file_sha256"),
        }
        claimed = {
            "event_hash": event_hash,
            "event_id": artifact["event_id"],
            "durable_ref": artifact_ref.to_dict(),
            "file_sha256": file_sha256,
        }
        if exact != claimed:
            _reject("exact authoritative artifact identity mismatch")

        base_receipt = {
            "status": ELIGIBLE,
            "event_hash": event_hash,
            "event_id": artifact["event_id"],
            "durable_ref": artifact_ref.to_dict(),
            "file_sha256": file_sha256,
            "sequence": _event_sequence(record),
            "canonical_readback_verified": True,
            "promotion_authority_granted": False,
        }
        # Preserve legacy receipt aliases for callers that are still consuming
        # Library-era artifact envelopes.  They are compatibility metadata only.
        if set(artifact) == self.LEGACY_ARTIFACT_FIELDS:
            base_receipt["library_file_id"] = artifact["library_file_id"]
            base_receipt["library_path"] = artifact["library_path"]

        grandfathered_hashes = frozenset(state.get("grandfathered_event_hashes") or ())
        if event_hash in grandfathered_hashes:
            return {
                **base_receipt,
                "authority_class": GRANDFATHERED,
                "membership_basis": "PINNED_H10_ANCESTRY_EXACT_IDENTITY",
            }

        # Post-H10 exact membership already implies that canonical event hash/file hash,
        # authenticated lineage, parent linkage, and durable location passed journal validation.
        event = record["event"]
        body = event.get("body") if isinstance(event, dict) else None
        if not isinstance(body, dict):
            _reject("modern governed event body unavailable")
        authorization_id = body.get("authorization_id")
        if not isinstance(authorization_id, str) or not authorization_id:
            _reject("modern governed event lacks bound TAM authorization identity")
        state_value = self.tam_auth_state_resolver(authorization_id)
        if state_value != "CONSUMED":
            _reject("modern governed event reconciliation is not terminal/CONSUMED")

        return {
            **base_receipt,
            "authority_class": GOVERNED,
            "authorization_id": authorization_id,
            "tam_authorization_state": state_value,
            "membership_basis": "AUTHENTICATED_POST_H10_CHAIN_MEMBER",
            "reconciliation_verified": True,
        }

