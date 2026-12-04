from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import re
import threading
from typing import Any

from tam.adapters import AdapterError, mutation_payload_digest
from tam.enums import Destination, FinalityStatus
from tam.finality import committed, non_committed, inconclusive
from coupling.atomic_files import atomic_write_once_exact
from coupling.durable_store import (
    DurableObjectRef, DurableStoreRefError, DurableStoreTarget,
    PROVIDER_CHATGPT_LIBRARY, durable_ref_from_record_descriptor,
    join_target_path, validate_ref_under_target,
)

from coupling.live_production.destination import ExternalWriteRequired
from .evidence import EvidenceCoverageError, validate_evidence_coverage
from .lineage import (
    AdmissionAuthority,
    BODY_SCHEMA,
    EFFECT_SCHEMA,
    LINEAGE_SCHEMA,
    LineageError,
    canonical_bytes as lineage_canonical_bytes,
    sha256_ref as lineage_sha256_ref,
)


LEGACY_SNAPSHOT_SCHEMA = "LUMEN-HISTORY-JOURNAL-SNAPSHOT-1"
SNAPSHOT_SCHEMA = "LUMEN-HISTORY-JOURNAL-SNAPSHOT-2"
LEGACY_EVENT_SCHEMA = "LUMEN-HISTORY-JOURNAL-EVENT-1"
EVENT_V2_SCHEMA = "LUMEN-HISTORY-JOURNAL-EVENT-2"
EVENT_SCHEMA = "LUMEN-HISTORY-JOURNAL-EVENT-3"
LEGACY_READBACK_SCHEMA = "LUMEN-HISTORY-JOURNAL-READBACK-1"
READBACK_SCHEMA = "LUMEN-HISTORY-JOURNAL-READBACK-2"
LEGACY_INTENT_SCHEMA = "LUMEN-HISTORY-JOURNAL-CREATE-INTENT-2"
INTENT_SCHEMA = "LUMEN-HISTORY-JOURNAL-CREATE-INTENT-3"

V3_BODY_FIELDS = {
    "schema", "sequence", "event_id", "parent", "baseline", "destination_instance_ref",
    "effect_id", "payload_identity", "transition_id", "candidate_id", "semantic_identity",
    "source_ref", "source_hash", "provenance_ref", "authorization_id", "attempt_id",
    "precondition_digest", "delegation_ref", "delegation_sha256", "recorded_at",
    "history_record", "evidence_coverage", "materialization_plan", "chain_precondition_digest",
}


def _canon(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha_canon(value: Any) -> str:
    return _sha_bytes(_canon(value).encode("utf-8"))


def canonical_event_bytes(event: dict[str, Any]) -> bytes:
    return (json.dumps(event, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")


def _baseline_from_grant(grant: dict[str, Any]) -> dict[str, Any]:
    d = grant["destination"]
    return {
        "library_file_id": d["baseline_library_file_id"],
        "library_path": d["baseline_library_path"],
        "library_version": d["baseline_library_version"],
        "sha256": d["baseline_sha256"],
    }


def _active_store_from_grant(grant: dict[str, Any]) -> DurableStoreTarget:
    try:
        return DurableStoreTarget.from_dict(grant["destination"]["journal_store"])
    except (KeyError, DurableStoreRefError) as exc:
        raise AdapterError(f"HISTORY durable store target invalid: {exc}") from exc


def _snapshot_store(snapshot: dict[str, Any], grant: dict[str, Any]) -> DurableStoreTarget:
    schema = snapshot.get("schema") if isinstance(snapshot, dict) else None
    if schema == SNAPSHOT_SCHEMA:
        try:
            return DurableStoreTarget.from_dict(snapshot["journal_store"])
        except (KeyError, DurableStoreRefError) as exc:
            raise AdapterError(f"HISTORY journal snapshot durable store malformed: {exc}") from exc
    if schema == LEGACY_SNAPSHOT_SCHEMA:
        folder = snapshot.get("journal_folder_path")
        if not isinstance(folder, str) or not folder.startswith("/"):
            raise AdapterError("legacy HISTORY journal folder malformed")
        return DurableStoreTarget(provider=PROVIDER_CHATGPT_LIBRARY, root_path=folder)
    raise AdapterError("HISTORY journal snapshot schema mismatch")


def _record_ref(item: dict[str, Any]) -> DurableObjectRef:
    try:
        return durable_ref_from_record_descriptor(item)
    except DurableStoreRefError as exc:
        raise AdapterError(str(exc)) from exc


def _legacy_filename(event: dict[str, Any]) -> str:
    filename = event.get("file_name")
    if not isinstance(filename, str) or not re.fullmatch(r"\d{6}__[A-Za-z0-9_.:-]+__[0-9a-f]{16}\.json", filename):
        raise AdapterError("HISTORY journal filename malformed")
    return filename


def v3_event_filename(event: dict[str, Any]) -> str:
    body = event["body"]
    transition_id = body.get("transition_id")
    sequence = body.get("sequence")
    event_hash = event.get("event_hash")
    if not isinstance(sequence, int) or sequence < 1:
        raise AdapterError("HISTORY v0.3.3 sequence malformed")
    if not isinstance(transition_id, str) or not transition_id:
        raise AdapterError("HISTORY v0.3.3 transition identity missing")
    if not isinstance(event_hash, str) or len(event_hash) != 64:
        raise AdapterError("HISTORY v0.3.3 event hash malformed")
    safe_transition = re.sub(r"[^A-Za-z0-9_.:-]", "_", transition_id)[-64:]
    return f"{sequence:06d}__{safe_transition}__{event_hash[:16]}.json"


def build_event_body(*, subject: str, payload_identity: str, value_fields: dict[str, Any],
                     preconditions: dict[str, Any], destination_instance_ref: str,
                     baseline: dict[str, Any]) -> dict[str, Any]:
    sequence = int(preconditions["journal_head_sequence"]) + 1
    transition_id = value_fields.get("transition_id")
    if not isinstance(transition_id, str) or not transition_id:
        raise AdapterError("HISTORY journal event requires transition identity")
    body = {
        "schema": BODY_SCHEMA,
        "sequence": sequence,
        "event_id": f"HJ-{sequence:06d}:{transition_id}",
        "parent": {"kind": "EVENT", "sha256": preconditions["journal_head_hash"]},
        "baseline": baseline,
        "destination_instance_ref": destination_instance_ref,
        "effect_id": subject,
        "payload_identity": payload_identity,
        "transition_id": transition_id,
        "candidate_id": value_fields.get("candidate_id"),
        "semantic_identity": value_fields.get("semantic_identity"),
        "source_ref": value_fields.get("source_ref"),
        "source_hash": value_fields.get("source_hash"),
        "provenance_ref": value_fields.get("provenance_ref"),
        "authorization_id": value_fields.get("authorization_id"),
        "attempt_id": value_fields.get("attempt_id"),
        "precondition_digest": value_fields.get("precondition_digest"),
        "delegation_ref": value_fields.get("delegation_ref"),
        "delegation_sha256": value_fields.get("delegation_sha256"),
        "recorded_at": value_fields.get("recorded_at"),
        "history_record": value_fields.get("history_record"),
        "evidence_coverage": value_fields.get("evidence_coverage"),
        "materialization_plan": value_fields.get("write_plan"),
        "chain_precondition_digest": preconditions.get("chain_digest"),
    }
    if set(body) != V3_BODY_FIELDS:
        raise AdapterError("HISTORY v0.3.3 body shape mismatch")
    return body


def build_journal_event(*, body: dict[str, Any], lineage: dict[str, Any]) -> dict[str, Any]:
    envelope = {"body": body, "lineage": lineage}
    return {"body": body, "lineage": lineage, "event_hash": _sha_canon(envelope)}


def _validate_legacy_event_descriptor(item: dict[str, Any], *, store: DurableStoreTarget,
                                      expected_baseline: dict[str, Any], grant: dict[str, Any]):
    if not isinstance(item, dict):
        raise AdapterError("HISTORY journal record descriptor shape mismatch")
    ref = _record_ref(item)
    event = item.get("event")
    try:
        validate_ref_under_target(ref, store)
    except DurableStoreRefError as exc:
        # The immutable H1-H10 activation ancestry predates the Drive cutover.
        # Preserve its original Library object IDs/paths; only those exact
        # package-pinned legacy paths and sequences may cross the provider seam.
        legacy_roots = grant["destination"].get("legacy_journal_folder_paths") or []
        activation_sequence = int(grant.get("pipeline_exclusivity_activation_sequence", 10))
        legacy_ref_ok = (
            ref.provider == PROVIDER_CHATGPT_LIBRARY
            and any(ref.path.startswith(root.rstrip("/") + "/") for root in legacy_roots)
            and isinstance(event, dict)
            and isinstance(event.get("sequence"), int)
            and event["sequence"] <= activation_sequence
        )
        if not legacy_ref_ok:
            raise AdapterError(f"HISTORY record durable-store binding mismatch: {exc}") from exc
    folder = store.root_path
    if not isinstance(event, dict) or event.get("schema") not in {LEGACY_EVENT_SCHEMA, EVENT_V2_SCHEMA}:
        raise AdapterError("not a legacy HISTORY event")
    seq = event.get("sequence")
    if not isinstance(seq, int) or seq < 1:
        raise AdapterError("HISTORY journal sequence malformed")
    cutoff = int(grant.get("legacy_event_v1_cutoff_sequence", 0))
    if event.get("schema") == LEGACY_EVENT_SCHEMA and seq > cutoff:
        raise AdapterError("legacy HISTORY journal event schema exceeds pinned cutoff")
    if event.get("schema") == EVENT_V2_SCHEMA and seq <= cutoff:
        raise AdapterError("HISTORY v2 event appears before pinned v1 cutoff")
    if event.get("schema") == EVENT_V2_SCHEMA:
        try:
            validate_evidence_coverage(
                event.get("history_record"), event.get("evidence_coverage"),
                handoff_source_ref=event.get("source_ref"), handoff_source_hash=event.get("source_hash"),
            )
        except EvidenceCoverageError as exc:
            raise AdapterError(f"HISTORY journal evidence coverage invalid: {exc}") from exc
    event_hash = event.get("event_hash")
    if not isinstance(event_hash, str) or len(event_hash) != 64:
        raise AdapterError("HISTORY journal event hash malformed")
    body = dict(event)
    body.pop("event_hash", None)
    if _sha_canon(body) != event_hash:
        raise AdapterError("HISTORY journal event hash mismatch")
    if _sha_bytes(canonical_event_bytes(event)) != item.get("file_sha256"):
        raise AdapterError("HISTORY journal canonical file hash mismatch")
    filename = _legacy_filename(event)
    if ref.provider == PROVIDER_CHATGPT_LIBRARY:
        matching_legacy_roots = [
            root for root in (grant["destination"].get("legacy_journal_folder_paths") or [])
            if ref.path.startswith(root.rstrip("/") + "/")
        ]
        if len(matching_legacy_roots) != 1:
            raise AdapterError("HISTORY legacy Library path is not uniquely allowlisted")
        expected_path = matching_legacy_roots[0].rstrip("/") + "/" + filename
    else:
        expected_path = folder.rstrip("/") + "/" + filename
    if ref.path != expected_path:
        raise AdapterError("HISTORY journal path/filename mismatch")
    if event.get("baseline") != expected_baseline:
        raise AdapterError("HISTORY journal event baseline mismatch")
    return event_hash, event


def _validate_v3_event_descriptor(item: dict[str, Any], *, store: DurableStoreTarget,
                                  expected_baseline: dict[str, Any], admission_authority: AdmissionAuthority):
    if not isinstance(item, dict):
        raise AdapterError("HISTORY v0.3.3 record descriptor shape mismatch")
    ref = _record_ref(item)
    try:
        validate_ref_under_target(ref, store)
    except DurableStoreRefError as exc:
        raise AdapterError(f"HISTORY v0.3.3 durable-store binding mismatch: {exc}") from exc
    folder = store.root_path
    event = item.get("event")
    if not isinstance(event, dict) or set(event) != {"body", "lineage", "event_hash"}:
        raise AdapterError("not a v0.3.3 HISTORY event envelope")
    body = event.get("body")
    lineage = event.get("lineage")
    if not isinstance(body, dict) or set(body) != V3_BODY_FIELDS or body.get("schema") != BODY_SCHEMA:
        raise AdapterError("HISTORY v0.3.3 body shape/schema mismatch")
    if not isinstance(lineage, dict) or lineage.get("schema") != LINEAGE_SCHEMA:
        raise AdapterError("HISTORY v0.3.3 lineage malformed")
    event_hash = event.get("event_hash")
    if not isinstance(event_hash, str) or len(event_hash) != 64:
        raise AdapterError("HISTORY v0.3.3 event hash malformed")
    if _sha_canon({"body": body, "lineage": lineage}) != event_hash:
        raise AdapterError("HISTORY v0.3.3 event hash mismatch")
    if _sha_bytes(canonical_event_bytes(event)) != item.get("file_sha256"):
        raise AdapterError("HISTORY v0.3.3 canonical file hash mismatch")
    filename = v3_event_filename(event)
    if ref.path != folder.rstrip("/") + "/" + filename:
        raise AdapterError("HISTORY v0.3.3 path/filename mismatch")
    if body.get("baseline") != expected_baseline:
        raise AdapterError("HISTORY v0.3.3 baseline mismatch")
    if not isinstance(body.get("sequence"), int) or body["sequence"] < 11:
        raise AdapterError("HISTORY v0.3.3 sequence must be post-H10")
    try:
        validate_evidence_coverage(
            body.get("history_record"), body.get("evidence_coverage"),
            handoff_source_ref=body.get("source_ref"), handoff_source_hash=body.get("source_hash"),
        )
        verified = admission_authority.verify_event_lineage(body=body, lineage=lineage)
        admission_authority.validate_body_against_t0(body=body, t0_body=verified["t0"])
    except (EvidenceCoverageError, LineageError) as exc:
        raise AdapterError(f"HISTORY v0.3.3 lineage/body validation failed: {exc}") from exc
    if verified["tam"].get("authorization_id") != body.get("authorization_id"):
        raise AdapterError("HISTORY v0.3.3 TAM authorization identity mismatch")
    return event_hash, body, verified


def validate_journal_snapshot(snapshot: dict[str, Any], grant: dict[str, Any],
                              admission_authority: AdmissionAuthority | None = None,
                              *, require_active_store: bool = False) -> dict[str, Any]:
    if not isinstance(snapshot, dict):
        raise AdapterError("HISTORY journal snapshot schema mismatch")
    store = _snapshot_store(snapshot, grant)
    active_store = _active_store_from_grant(grant)
    if require_active_store and store != active_store:
        raise AdapterError("HISTORY journal snapshot is not from the active durable store")
    if store != active_store:
        legacy_paths = grant["destination"].get("legacy_journal_folder_paths") or []
        if not (store.provider == PROVIDER_CHATGPT_LIBRARY and store.root_path in legacy_paths):
            raise AdapterError("HISTORY journal snapshot store is neither active nor approved legacy provenance")
    folder = store.root_path
    if snapshot.get("listing_complete") is not True:
        raise AdapterError("HISTORY journal snapshot must assert complete folder listing")
    baseline = snapshot.get("baseline")
    expected_baseline = _baseline_from_grant(grant)
    if baseline != expected_baseline:
        raise AdapterError("HISTORY journal baseline/root mismatch")
    records = snapshot.get("records")
    if not isinstance(records, list):
        raise AdapterError("HISTORY journal records list missing")
    if snapshot.get("reported_file_count") != len(records):
        raise AdapterError("HISTORY journal file count mismatch")

    ignored = []
    legacy_by_hash: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
    v3_by_hash: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = {}
    boundary = grant.get('history_import_boundary') if store.provider == 'LOCAL_SQLITE' else None
    for item in records:
        event = item.get("event") if isinstance(item, dict) else None
        try:
            event_body = event.get('body',event) if isinstance(event,dict) else {}
            descriptor_store = store
            if boundary and type(event_body.get('sequence')) is int and event_body['sequence'] <= boundary['sequence']:
                descriptor_store = DurableStoreTarget.from_dict(boundary['journal_store'])
            if isinstance(event, dict) and event.get("schema") in {LEGACY_EVENT_SCHEMA, EVENT_V2_SCHEMA}:
                event_hash, ev = _validate_legacy_event_descriptor(
                    item, store=descriptor_store, expected_baseline=expected_baseline, grant=grant)
                existing = legacy_by_hash.get(event_hash)
                if existing is not None:
                    if existing[1] != ev:
                        raise AdapterError("conflicting duplicate legacy event hash")
                    continue
                legacy_by_hash[event_hash] = (item, ev)
            elif isinstance(event, dict) and set(event) == {"body", "lineage", "event_hash"}:
                if admission_authority is None:
                    raise AdapterError("HISTORY v0.3.3 admission authority unavailable")
                event_hash, body, verified = _validate_v3_event_descriptor(
                    item, store=descriptor_store, expected_baseline=expected_baseline,
                    admission_authority=admission_authority)
                existing = v3_by_hash.get(event_hash)
                if existing is not None:
                    if existing[1] != body:
                        raise AdapterError("conflicting duplicate v0.3.3 event hash")
                    continue
                v3_by_hash[event_hash] = (item, body, verified)
            else:
                raise AdapterError("unrecognized journal artifact")
        except Exception as exc:
            try:
                ignored_path = _record_ref(item).path if isinstance(item, dict) else None
            except Exception:
                ignored_path = item.get("library_path") if isinstance(item, dict) else None
            ignored.append({
                "durable_path": ignored_path,
                "reason": str(exc),
            })

    activation_hash = grant.get("pipeline_exclusivity_activation_event_hash")
    activation_sequence = int(grant.get("pipeline_exclusivity_activation_sequence", 10))
    if not isinstance(activation_hash, str) or len(activation_hash) != 64:
        raise AdapterError("pipeline-exclusivity activation hash missing/malformed")
    activation = legacy_by_hash.get(activation_hash)
    if activation is None:
        raise AdapterError("pinned H10 activation event missing or invalid")
    if activation[1].get("sequence") != activation_sequence or activation[1].get("schema") != EVENT_V2_SCHEMA:
        raise AdapterError("pinned H10 activation event identity/schema mismatch")

    # Reconstruct the frozen predecessor chain by following hashes backward from pinned H10.
    pre_chain_rev = []
    cursor_hash = activation_hash
    expected_sequence = activation_sequence
    seen = set()
    while True:
        if cursor_hash in seen:
            raise AdapterError("legacy HISTORY chain cycle detected")
        seen.add(cursor_hash)
        node = legacy_by_hash.get(cursor_hash)
        if node is None:
            raise AdapterError("pinned H10 ancestry is incomplete")
        event = node[1]
        if event.get("sequence") != expected_sequence:
            raise AdapterError("pinned H10 ancestry sequence mismatch")
        pre_chain_rev.append((cursor_hash, event))
        parent = event.get("parent")
        if expected_sequence == 1:
            if parent != {"kind": "BASELINE", "sha256": expected_baseline["sha256"]}:
                raise AdapterError("legacy HISTORY root does not reach immutable baseline")
            break
        if not isinstance(parent, dict) or parent.get("kind") != "EVENT" or not isinstance(parent.get("sha256"), str):
            raise AdapterError("legacy HISTORY parent malformed")
        cursor_hash = parent["sha256"]
        expected_sequence -= 1
    pre_chain = list(reversed(pre_chain_rev))

    authoritative = [(h, ev, None) for h, ev in pre_chain]
    head_hash = activation_hash
    head_sequence = activation_sequence
    used_effects = {ev.get("effect_id") for _, ev in pre_chain}
    used_transitions = {ev.get("transition_id") for _, ev in pre_chain}
    used_t0 = set()

    # Post-H10 authority is a forward graph walk by parent linkage. Filename/sequence order never chooses the chain.
    children_by_parent = {}
    for event_hash, (_item, body, verified) in v3_by_hash.items():
        parent = body.get("parent")
        # Preserve exact parent matching; extra keys never select a chain edge.
        if (isinstance(parent, dict) and set(parent) == {"kind", "sha256"}
                and parent.get("kind") == "EVENT" and isinstance(parent.get("sha256"), str)):
            children_by_parent.setdefault(parent["sha256"], []).append((event_hash, body, verified))
    while True:
        candidates = children_by_parent.get(head_hash, [])
        # An identical physical duplicate was collapsed above by event_hash. Distinct valid siblings are a fork.
        if not candidates:
            break
        if len(candidates) > 1:
            raise AdapterError("FORK_REQUIRES_MANUAL_DIAGNOSIS")
        event_hash, body, verified = candidates[0]
        if body.get("sequence") != head_sequence + 1:
            raise AdapterError("HISTORY v0.3.3 sequence is not contiguous with authoritative head")
        effect = body.get("effect_id")
        transition = body.get("transition_id")
        t0_id = verified["t0"].get("t0_id")
        if not isinstance(effect, str) or not effect or effect in used_effects:
            raise AdapterError("HISTORY v0.3.3 duplicate/malformed effect identity")
        if not isinstance(transition, str) or not transition or transition in used_transitions:
            raise AdapterError("HISTORY v0.3.3 duplicate/malformed transition identity")
        if not isinstance(t0_id, str) or not t0_id or t0_id in used_t0:
            raise AdapterError("HISTORY v0.3.3 T0 replay detected")
        used_effects.add(effect)
        used_transitions.add(transition)
        used_t0.add(t0_id)
        authoritative.append((event_hash, body, verified))
        head_hash = event_hash
        head_sequence = body["sequence"]

    event_hashes = [x[0] for x in authoritative]
    if boundary and not any(h == boundary['event_hash'] and body['sequence'] == boundary['sequence'] for h,body,_ in authoritative):
        raise AdapterError('Imported HISTORY does not reach the exact selected cutover head')
    chain_digest = _sha_canon({"baseline": expected_baseline, "event_hashes": event_hashes})
    return {
        "baseline": expected_baseline,
        "journal_store": store.to_dict(),
        "journal_folder_path": folder,
        "journal_count": len(authoritative),
        "journal_head_sequence": head_sequence,
        "journal_head_hash": head_hash,
        "journal_head_kind": "EVENT",
        "chain_digest": chain_digest,
        "effects": used_effects,
        "transitions": used_transitions,
        "t0_ids": used_t0,
        "ignored_artifacts": ignored,
        "ignored_artifact_count": len(ignored),
        "activation_event_hash": activation_hash,
        # Exact authority identities exposed for the separate HISTORY->CURRENT
        # authenticity gate. Sequence numbers are never authority by themselves.
        "authoritative_event_hashes": event_hashes,
        "grandfathered_event_hashes": event_hashes[:activation_sequence],
    }


class AppendOnlyHistoryJournalDestination:
    """Create-only governed HISTORY destination with post-H10 pipeline-exclusive lineage."""

    _PROTECTED = {"_lease_authority", "_binding", "_lineage_authority", "_state_provider"}

    def __init__(self, *, grant: dict[str, Any], snapshot_path, readback_path, write_intent_path,
                 lineage_authority: AdmissionAuthority, state_provider=None):
        object.__setattr__(self, "_initializing", True)
        d = grant["destination"]
        store = _active_store_from_grant(grant)
        folder = store.root_path
        binding = {
            "route_kind": "APPEND_ONLY_HISTORY_JOURNAL",
            "journal_store": store.to_dict(),
            "journal_folder_path": folder,
            "baseline_library_file_id": d["baseline_library_file_id"],
            "baseline_library_path": d["baseline_library_path"],
            "baseline_library_version": d["baseline_library_version"],
            "baseline_sha256": d["baseline_sha256"],
            "destination_instance_ref": "HISTORY:journal:" + _sha_bytes(folder.encode("utf-8"))[:24],
            "live": True,
            "mutation_mode": "EXTERNAL_DURABLE_CREATE_ONLY_APPEND",
        }
        object.__setattr__(self, "_grant", grant)
        object.__setattr__(self, "_binding", binding)
        object.__setattr__(self, "_lease_authority", None)
        object.__setattr__(self, "_lineage_authority", lineage_authority)
        if state_provider is not None and _active_store_from_grant(grant).provider != 'LOCAL_SQLITE':
            raise ValueError('Head-based state provider requires the local SQLite destination')
        object.__setattr__(self, "_state_provider", state_provider)
        object.__setattr__(self, "_snapshot_path", Path(snapshot_path))
        object.__setattr__(self, "_readback_path", Path(readback_path))
        object.__setattr__(self, "_intent_path", Path(write_intent_path))
        object.__setattr__(self, "_lock", threading.RLock())
        object.__setattr__(self, "_initializing", False)

    def __setattr__(self, name, value):
        if not getattr(self, "_initializing", False) and name in self._PROTECTED:
            raise AttributeError("HISTORY journal governance/binding is immutable")
        object.__setattr__(self, name, value)

    @property
    def destination(self): return Destination.HISTORY

    @property
    def destination_instance_ref(self): return self._binding["destination_instance_ref"]

    @property
    def is_live(self): return True

    @property
    def lease_authority(self): return self._lease_authority

    @property
    def governed_mode(self): return self._lease_authority is not None

    def binding_attestation(self): return dict(self._binding)

    @contextmanager
    def transition_guard(self):
        with self._lock:
            yield

    def _bind_governance_authority_once(self, ledgers):
        existing = self._lease_authority
        if existing is not None and existing is not ledgers:
            raise AdapterError("HISTORY journal already bound to another TAM ledger")
        if existing is None:
            object.__setattr__(self, "_lease_authority", ledgers)

    @staticmethod
    def _load(path: Path, *, required=True):
        if not path.exists():
            if required:
                raise AdapterError(f"required supervised evidence missing: {path.name}")
            return None
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise AdapterError(f"supervised evidence malformed: {path.name}") from exc

    def _snapshot_state(self):
        if self._state_provider is not None:
            return self._state_provider(self._grant,self._lineage_authority)
        return validate_journal_snapshot(
            self._load(self._snapshot_path), self._grant,
            admission_authority=self._lineage_authority, require_active_store=True)

    def read_preconditions(self, subject):
        state = self._snapshot_state()
        return {
            "journal_store": state["journal_store"],
            "journal_folder_path": state["journal_folder_path"],
            "baseline_library_file_id": state["baseline"]["library_file_id"],
            "baseline_library_path": state["baseline"]["library_path"],
            "baseline_library_version": state["baseline"]["library_version"],
            "baseline_sha256": state["baseline"]["sha256"],
            "journal_count": state["journal_count"],
            "journal_head_sequence": state["journal_head_sequence"],
            "journal_head_hash": state["journal_head_hash"],
            "journal_head_kind": state["journal_head_kind"],
            "chain_digest": state["chain_digest"],
            "spent_t0_digest": _sha_canon(sorted(state["t0_ids"])),
            "effect_absent": subject not in state["effects"],
        }

    def sealed_pending_effect_status(self, subject, payload_identity, value):
        """Inspect an already-emitted immutable create intent without rebuilding it.

        Once conditional_write has produced the exact post-TAM event, that event is the
        sealed effect.  A later authoritative NON_COMMITTED result may make the same
        effect eligible for re-dispatch, but must not mint a new T0, lease-bound TAM
        receipt, event hash, or canonical byte stream.
        """
        with self._lock:
            intent = self._load(self._intent_path, required=False)
            if intent is None:
                return None
            if intent.get("schema") != INTENT_SCHEMA or intent.get("operation") != "CREATE_IMMUTABLE_DURABLE_OBJECT":
                raise AdapterError("sealed HISTORY intent schema/operation mismatch")
            if intent.get("durable_store") != self._binding["journal_store"]:
                raise AdapterError("sealed HISTORY durable-store binding mismatch")
            if intent.get("effect_id") != subject or intent.get("payload_identity") != payload_identity:
                raise AdapterError("sealed HISTORY intent identity mismatch")
            if intent.get("destination_instance_ref") != self.destination_instance_ref:
                raise AdapterError("sealed HISTORY intent destination mismatch")
            event = intent.get("event")
            if not isinstance(event, dict) or set(event) != {"body", "lineage", "event_hash"}:
                raise AdapterError("sealed HISTORY event malformed")
            raw = canonical_event_bytes(event)
            canonical_json = intent.get("canonical_json")
            if not isinstance(canonical_json, str) or canonical_json.encode("utf-8") != raw:
                raise AdapterError("sealed HISTORY canonical bytes mismatch")
            if intent.get("file_sha256") != _sha_bytes(raw):
                raise AdapterError("sealed HISTORY file hash mismatch")
            if _sha_canon({"body": event["body"], "lineage": event["lineage"]}) != event.get("event_hash"):
                raise AdapterError("sealed HISTORY event hash mismatch")
            if not isinstance(value, dict) or value.get("schema") != EFFECT_SCHEMA:
                raise AdapterError("sealed HISTORY expected effect malformed")
            if event["body"] != value.get("body"):
                raise AdapterError("sealed HISTORY body differs from authorized effect")
            expected_precommit = value.get("precommit_lineage")
            if not isinstance(expected_precommit, dict):
                raise AdapterError("sealed HISTORY precommit lineage missing")
            lineage = event["lineage"]
            for key in ("schema", "t0", "sidecar_receipt", "coupling_receipt", "effect_commitment"):
                if lineage.get(key) != expected_precommit.get(key):
                    raise AdapterError(f"sealed HISTORY lineage differs from authorized effect: {key}")
            try:
                verified = self._lineage_authority.verify_event_lineage(body=event["body"], lineage=lineage)
                self._lineage_authority.validate_body_against_t0(body=event["body"], t0_body=verified["t0"])
            except LineageError as exc:
                raise AdapterError(f"sealed HISTORY lineage invalid: {exc}") from exc

            rb = self._readback()
            if rb is not None and rb.get("authoritative_absence") is not True:
                observed = self.read(subject)
                if observed and observed[0] == payload_identity and observed[1] == value:
                    return {
                        "status": "COMMITTED",
                        "event_hash": event["event_hash"],
                        "file_sha256": intent["file_sha256"],
                        "destination_path": intent["destination_path"],
                        "transaction_ref": intent["transaction_ref"],
                    }
                return {
                    "status": "READBACK_CONFLICT",
                    "event_hash": event["event_hash"],
                    "file_sha256": intent["file_sha256"],
                }

            current = self.read_preconditions(subject)
            expected = intent.get("expected_preconditions")
            if not isinstance(expected, dict):
                raise AdapterError("sealed HISTORY intent lacks expected preconditions")
            if current != expected:
                return {
                    "status": "STALE_HEAD",
                    "event_hash": event["event_hash"],
                    "file_sha256": intent["file_sha256"],
                    "expected_parent_hash": intent.get("expected_parent_hash"),
                    "expected_parent_sequence": intent.get("expected_parent_sequence"),
                    "observed_head_hash": current.get("journal_head_hash"),
                    "observed_head_sequence": current.get("journal_head_sequence"),
                }
            if not current.get("effect_absent", False):
                return {
                    "status": "STALE_HEAD",
                    "event_hash": event["event_hash"],
                    "file_sha256": intent["file_sha256"],
                    "expected_parent_hash": intent.get("expected_parent_hash"),
                    "expected_parent_sequence": intent.get("expected_parent_sequence"),
                    "observed_head_hash": current.get("journal_head_hash"),
                    "observed_head_sequence": current.get("journal_head_sequence"),
                }
            return {
                "status": "READY",
                "event_hash": event["event_hash"],
                "file_sha256": intent["file_sha256"],
                "destination_path": intent["destination_path"],
                "transaction_ref": intent["transaction_ref"],
                "t0_id": intent["t0_id"],
                "execution_lease_ref": intent["execution_lease_ref"],
            }

    def conditional_write(self, subject, payload_identity, value, *, expected_preconditions,
                          execution_lease_ref=None):
        with self._lock:
            current = self.read_preconditions(subject)
            if current != dict(expected_preconditions):
                raise AdapterError("HISTORY journal chain/precondition snapshot changed")
            if not current["effect_absent"]:
                existing = self.read(subject)
                if existing and existing[0] == payload_identity and existing[1] == value:
                    return existing[2]
                raise AdapterError("HISTORY journal effect identity already committed")
            if self._lease_authority is None or not execution_lease_ref:
                raise AdapterError("HISTORY journal append requires TAM execution lease")
            if not isinstance(value, dict) or set(value) != {"schema", "precondition_digest", "body", "precommit_lineage"} or value.get("schema") != EFFECT_SCHEMA:
                raise AdapterError("HISTORY v0.3.3 effect envelope malformed")
            body = value["body"]
            precommit = value["precommit_lineage"]
            try:
                t0_body = self._lineage_authority.verify_precommit_lineage(body=body, precommit=precommit)
                self._lineage_authority.validate_body_against_t0(body=body, t0_body=t0_body)
            except LineageError as exc:
                raise AdapterError(f"HISTORY v0.3.3 precommit lineage rejected: {exc}") from exc
            # Exact parent equality at the physical mutation boundary.
            if not (
                body.get("parent") == {"kind": "EVENT", "sha256": current["journal_head_hash"]}
                and t0_body.get("expected_parent_hash") == current["journal_head_hash"]
                and t0_body.get("expected_parent_sequence") == current["journal_head_sequence"]
            ):
                raise AdapterError("HISTORY v0.3.3 body/T0/current-head equality failed")
            state = self._snapshot_state()
            if t0_body["t0_id"] in state["t0_ids"]:
                raise AdapterError("HISTORY v0.3.3 T0 already spent")
            self._lease_authority.claim_execution_lease(
                execution_lease_ref,
                actual_destination=Destination.HISTORY,
                actual_destination_instance_ref=self.destination_instance_ref,
                actual_destination_is_live=True,
                actual_subject=subject,
                actual_payload_identity=payload_identity,
                actual_operation_payload_digest=mutation_payload_digest(value),
                actual_preconditions=current,
            )
            authorization = self._lease_authority.authorization_record(body["authorization_id"])
            auth_digest = self._lease_authority.authorization_record_digest(body["authorization_id"])
            tam_receipt = self._lineage_authority.tam_receipt(
                t0=precommit["t0"],
                sidecar_receipt=precommit["sidecar_receipt"],
                coupling_receipt=precommit["coupling_receipt"],
                authorization=authorization,
                authorization_record_digest=auth_digest,
                execution_lease_ref=execution_lease_ref,
                effect_commitment=precommit["effect_commitment"],
            )
            lineage = {
                "schema": LINEAGE_SCHEMA,
                "t0": precommit["t0"],
                "sidecar_receipt": precommit["sidecar_receipt"],
                "coupling_receipt": precommit["coupling_receipt"],
                "tam_receipt": tam_receipt,
                "effect_commitment": precommit["effect_commitment"],
            }
            event = build_journal_event(body=body, lineage=lineage)
            file_bytes = canonical_event_bytes(event)
            filename = v3_event_filename(event)
            store = DurableStoreTarget.from_dict(current["journal_store"])
            destination_path = join_target_path(store, filename)
            tx = "history-journal-create:" + event["event_hash"]
            intent = {
                "schema": INTENT_SCHEMA,
                "operation": "CREATE_IMMUTABLE_DURABLE_OBJECT",
                "durable_store": current["journal_store"],
                "journal_folder_path": current["journal_folder_path"],
                "destination_path": destination_path,
                "expected_object_absent": True,
                "expected_parent_hash": current["journal_head_hash"],
                "expected_parent_sequence": current["journal_head_sequence"],
                "effect_id": subject,
                "t0_id": t0_body["t0_id"],
                "payload_identity": payload_identity,
                "destination_instance_ref": self.destination_instance_ref,
                "transaction_ref": tx,
                "event": event,
                "canonical_json": file_bytes.decode("utf-8"),
                "file_sha256": _sha_bytes(file_bytes),
                "execution_lease_ref": execution_lease_ref,
                "expected_preconditions": current,
                "dispatch_boundary": "SUPERVISOR_DURABLE_STORE_CREATE_CALL",
                "uncertain_from_dispatch": True,
            }
            if self._intent_path.exists():
                if self._load(self._intent_path) != intent:
                    raise AdapterError("HISTORY journal create intent conflicts with replay")
            else:
                atomic_write_once_exact(
                    self._intent_path,
                    (json.dumps(intent, sort_keys=True, indent=2) + "\n").encode("utf-8"),
                    conflict_error=AdapterError,
                )
            # LocalAdapter marks this authorization RESERVED_UNCERTAIN before returning to the supervisor.
            raise ExternalWriteRequired("TAM-authorized pipeline-exclusive HISTORY journal create intent emitted")

    def _readback(self):
        rb = self._load(self._readback_path, required=False)
        if rb is None:
            return None
        schema = rb.get("schema")
        if schema == READBACK_SCHEMA:
            try:
                store = DurableStoreTarget.from_dict(rb.get("journal_store"))
            except DurableStoreRefError as exc:
                raise AdapterError(f"HISTORY journal readback durable store malformed: {exc}") from exc
            if store.to_dict() != self._binding["journal_store"]:
                raise AdapterError("HISTORY journal readback durable-store mismatch")
        elif schema == LEGACY_READBACK_SCHEMA:
            # Legacy readback remains parseable only when the active destination is
            # itself ChatGPT Library.  A Drive-backed successor must not accept a
            # Library readback as proof of a Drive effect.
            store = DurableStoreTarget(
                provider=PROVIDER_CHATGPT_LIBRARY,
                root_path=rb.get("journal_folder_path"),
            )
            active = DurableStoreTarget.from_dict(self._binding["journal_store"])
            if store != active:
                raise AdapterError("legacy Library readback cannot prove active durable-store effect")
        else:
            raise AdapterError("HISTORY journal readback schema mismatch")

        if rb.get("authoritative_absence") is True:
            if "event" in rb or "durable_ref" in rb:
                raise AdapterError("HISTORY journal authoritative absence must not include event/object ref")
            return rb

        event = rb.get("event")
        if not isinstance(event, dict) or set(event) != {"body", "lineage", "event_hash"}:
            raise AdapterError("HISTORY v0.3.3 journal readback event malformed")
        if _sha_canon({"body": event["body"], "lineage": event["lineage"]}) != event.get("event_hash"):
            raise AdapterError("HISTORY v0.3.3 readback event hash mismatch")
        if _sha_bytes(canonical_event_bytes(event)) != rb.get("file_sha256"):
            raise AdapterError("HISTORY journal readback file hash mismatch")
        try:
            verified = self._lineage_authority.verify_event_lineage(body=event["body"], lineage=event["lineage"])
            self._lineage_authority.validate_body_against_t0(body=event["body"], t0_body=verified["t0"])
        except LineageError as exc:
            raise AdapterError(f"HISTORY v0.3.3 readback lineage invalid: {exc}") from exc

        expected_path = join_target_path(
            DurableStoreTarget.from_dict(self._binding["journal_store"]),
            v3_event_filename(event),
        )
        if rb.get("destination_path") != expected_path:
            raise AdapterError("HISTORY journal readback path mismatch")
        if schema == READBACK_SCHEMA:
            try:
                ref = DurableObjectRef.from_dict(rb.get("durable_ref"))
                validate_ref_under_target(ref, DurableStoreTarget.from_dict(self._binding["journal_store"]))
            except DurableStoreRefError as exc:
                raise AdapterError(f"HISTORY journal readback durable object ref invalid: {exc}") from exc
            if ref.path != expected_path:
                raise AdapterError("HISTORY journal readback object/path mismatch")
        return rb

    def read(self, subject):
        rb = self._readback()
        if rb is None or rb.get("authoritative_absence") is True:
            return None
        event = rb["event"]
        body = event["body"]
        if body.get("effect_id") != subject:
            return None
        if body.get("destination_instance_ref") != self.destination_instance_ref:
            raise AdapterError("HISTORY journal readback destination mismatch")
        lineage = event["lineage"]
        value = {
            "schema": EFFECT_SCHEMA,
            "precondition_digest": body.get("precondition_digest"),
            "body": body,
            "precommit_lineage": {
                "schema": lineage["schema"],
                "t0": lineage["t0"],
                "sidecar_receipt": lineage["sidecar_receipt"],
                "coupling_receipt": lineage["coupling_receipt"],
                "effect_commitment": lineage["effect_commitment"],
            },
        }
        return body.get("payload_identity"), value, rb.get("transaction_ref") or ("history-journal-create:" + event["event_hash"])

    def committed_receipt(self, subject, expected_value, *, route_id, authority_instance_ref,
                          semantic_identity_ref, reservation_epoch_ref, issuer_ref,
                          transaction_ref=None):
        observed = self.read(subject)
        if not observed or observed[1] != expected_value:
            return inconclusive(route_id, f"journal-no-commit:{subject}", authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
                issuer_ref=issuer_ref, observation_ref=f"journal-readback-miss:{subject}")
        tx = observed[2]
        return committed(route_id, f"journal-commit:{tx}", authority_instance_ref=authority_instance_ref,
            semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
            destination_transaction_ref=tx, issuer_ref=issuer_ref,
            observation_ref=f"history-journal-event:{subject}:{tx}")

    def finality(self, subject, expected_value, *, route_id, authority_instance_ref,
                 semantic_identity_ref, reservation_epoch_ref, issuer_ref):
        rb = self._readback()
        if rb is None:
            return inconclusive(route_id, f"journal-no-readback:{subject}", authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
                issuer_ref=issuer_ref, observation_ref=f"journal-readback-unavailable:{subject}")
        if rb.get("authoritative_absence") is True:
            if self._binding['journal_store']['provider']=='LOCAL_SQLITE' and rb.get('effect_id')!=subject:
                return inconclusive(route_id, f"journal-unbound-absence:{subject}", authority_instance_ref=authority_instance_ref,
                    semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
                    issuer_ref=issuer_ref, observation_ref=f"journal-unbound-absence:{subject}")
            return non_committed(route_id, f"journal-authoritative-absence:{subject}", authoritative=True,
                authority_instance_ref=authority_instance_ref, semantic_identity_ref=semantic_identity_ref,
                reservation_epoch_ref=reservation_epoch_ref, issuer_ref=issuer_ref,
                observation_ref=f"history-journal-absence:{subject}")
        observed = self.read(subject)
        if observed and observed[1] == expected_value:
            return committed(route_id, f"journal-readback:{subject}", authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
                destination_transaction_ref=observed[2], issuer_ref=issuer_ref,
                observation_ref=f"history-journal-event:{subject}:{observed[2]}")
        return inconclusive(route_id, f"journal-conflict:{subject}", authority_instance_ref=authority_instance_ref,
            semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
            issuer_ref=issuer_ref, observation_ref=f"history-journal-conflict:{subject}")

    def verify_finality_evidence(self, evidence, *, subject, expected_value):
        if evidence.route_id != Destination.HISTORY.value:
            return False
        rb = self._readback()
        if rb and rb.get("authoritative_absence") is True:
            bound=self._binding['journal_store']['provider']!='LOCAL_SQLITE' or rb.get('effect_id')==subject
            return bound and evidence.finality_status == FinalityStatus.NON_COMMITTED
        observed = self.read(subject)
        if evidence.finality_status == FinalityStatus.COMMITTED:
            return bool(observed and observed[1] == expected_value and
                        evidence.destination_transaction_ref == observed[2] and
                        evidence.observation_ref == f"history-journal-event:{subject}:{observed[2]}")
        if evidence.finality_status == FinalityStatus.NON_COMMITTED:
            return False
        return False
