"""Resumable Work-host coordinator for the current literal Chatâ†’Work handoff.

This module owns transport verification and operational coordination only. Drive
operations are capabilities supplied by the Work host; this process never gets
credentials. Semantic review, Sidecar validation, T0, Coupling, TAM, the hopper,
and HISTORY reconciliation remain in their existing implementations.
"""
from __future__ import annotations

import copy
import hashlib
import json
import re
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

from lumen_trigger_sidecar_v0_1.enums import TriggerClass
from lumen_trigger_sidecar_v0_1.hashing import canonical_json
from lumen_trigger_sidecar_v0_1.ingress_binding import (
    GROUNDING_BASIS,
    MANIFEST_SCHEMA,
    NominationDraft,
    bind_nomination,
    sha256_ref,
    verify_bound_nomination,
)
from lumen_trigger_sidecar_v0_1.models import DEFAULT_CANDIDATE_TTL_SECONDS

from coupling.durable_surface_config import load_durable_surface_config
from coupling.durable_store import DurableObjectRef
from coupling.standing_history.evidence import (
    EVIDENCE_COVERAGE_SCHEMA,
    EVIDENCE_FIELDS,
    EvidenceCoverageError,
    source_ids_from_record,
    validate_evidence_coverage,
)
from coupling.standing_history.workbook_plan import build_history_write_plan
from .runtime_checkpoint import capture_runtime_workspace, inspect_runtime_workspace
from .transaction_paths import (dispatch_absence_path, dispatch_attempt_path, dispatch_attempt_prefix,
                                pending_effect_path, reconciled_checkpoint_path,
                                related_effect_path)


HANDOFF_SCHEMA = "LUMEN-CHAT-WORK-HANDOFF-1"
CHECKPOINT_SCHEMA = "LUMEN-WORK-EXECUTION-CHECKPOINT-2"
READBACK_SCHEMA = "LUMEN-HISTORY-JOURNAL-READBACK-2"
DISPATCH_BOUNDARY = "SUPERVISOR_DURABLE_STORE_CREATE_CALL"


class HandoffRejected(ValueError):
    """Frozen transport or ingress material failed a concrete verification."""


class ExecutorBlocked(RuntimeError):
    """The existing runtime or host serialization boundary prevents dispatch."""


def _shape(value: Any, keys: set[str], label: str) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != keys:
        raise HandoffRejected(f"{label} shape mismatch")
    return value


def _sha(value: Any, label: str) -> str:
    if not isinstance(value, str) or re.fullmatch(r"sha256:[0-9a-f]{64}", value) is None:
        raise HandoffRejected(f"{label} must be sha256:<64 lowercase hex>")
    return value


def canonical_history_bytes(candidate: Mapping[str, Any]) -> tuple[bytes, str]:
    """Return canonical RFC-8259 bytes for a candidate's frozen HISTORY object."""
    admission = _shape(candidate.get("history_admission_inputs"),
                       {"history_record", "evidence_coverage_assessment"}, "history_admission_inputs")
    record = _shape(admission["history_record"], {"encoding", "object", "sha256", "byte_length"}, "history_record")
    if record["encoding"] != "CANONICAL_JSON":
        raise HandoffRejected("history_record encoding must be CANONICAL_JSON")
    if not isinstance(record["object"], dict):
        raise HandoffRejected("history_record.object must be an object")
    try:
        raw = canonical_json(record["object"]).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise HandoffRejected(f"history_record cannot be canonically serialized: {exc}") from exc
    digest = sha256_ref(raw)
    if type(record["byte_length"]) is not int or record["byte_length"] != len(raw) or record["sha256"] != digest:
        raise HandoffRejected("history_record canonical hash or byte length mismatch")
    return raw, digest


def _preflight_source_bindings(bindings: Any, resolver: Any, manifest_source_id: str) -> list[dict[str, Any]]:
    if not isinstance(bindings, list):
        raise HandoffRejected("source_bindings must be a list")
    result, seen = [], set()
    for binding in bindings:
        item = _shape(binding, {"source_id", "source_ref", "source_hash", "role", "ranges"}, "source binding")
        sid = item["source_id"]
        if not isinstance(sid, str) or re.fullmatch(r"SRC-\d{3,}", sid) is None or sid in seen:
            raise HandoffRejected("source binding ID malformed or duplicated")
        if sid == manifest_source_id:
            raise HandoffRejected("manifest source ID is duplicated in underlying sources")
        if item["role"] not in {"PRIMARY_SEMANTIC_SUPPORT", "SUPPORTING", "IMPLEMENTATION_EVIDENCE", "AUDIT_EVIDENCE"}:
            raise HandoffRejected("source binding role invalid")
        _sha(item["source_hash"], "source_hash")
        if not isinstance(item["source_ref"], str) or not item["source_ref"].strip():
            raise HandoffRejected("source_ref missing")
        try:
            raw = resolver.resolve(item["source_ref"]) if hasattr(resolver, "resolve") else resolver(item["source_ref"])
        except Exception as exc:
            raise HandoffRejected("underlying source is not resolvable") from exc
        if not isinstance(raw, bytes) or sha256_ref(raw) != item["source_hash"]:
            raise HandoffRejected("underlying source hash mismatch")
        ranges = item["ranges"]
        if not isinstance(ranges, list) or not ranges:
            raise HandoffRejected("every source binding requires byte ranges")
        for part in ranges:
            span = _shape(part, {"start", "end", "sha256"}, "source range")
            start, end = span["start"], span["end"]
            if type(start) is not int or type(end) is not int or start < 0 or end <= start or end > len(raw):
                raise HandoffRejected("source range is out of bounds")
            if sha256_ref(raw[start:end]) != span["sha256"]:
                raise HandoffRejected("source range hash mismatch")
        seen.add(sid)
        result.append(copy.deepcopy(item))
    return result


def _verify_assessment(assessment: Any, record: dict[str, Any], source_ids: set[str]) -> dict[str, Any]:
    obj = _shape(assessment,
                 {"coverage_status", "promotion_evidence_status", "field_coverage", "assessment_summary"},
                 "evidence_coverage_assessment")
    record_type = record.get("record_type")
    if record_type not in EVIDENCE_FIELDS:
        raise HandoffRejected("HISTORY record type has no activated evidence-coverage contract")
    if obj["coverage_status"] not in {"SUFFICIENT", "PARTIAL"}:
        raise HandoffRejected("evidence coverage status invalid")
    if obj["promotion_evidence_status"] not in {"ELIGIBLE_FOR_PROMOTION_REVIEW", "INELIGIBLE_PENDING_SOURCE_REPAIR"}:
        raise HandoffRejected("promotion evidence status invalid")
    if not isinstance(obj["assessment_summary"], str) or not obj["assessment_summary"].strip():
        raise HandoffRejected("assessment summary missing")
    fields = obj["field_coverage"]
    if not isinstance(fields, list) or len(fields) != len(EVIDENCE_FIELDS[record_type]):
        raise HandoffRejected("field-level evidence coverage is incomplete")
    seen = set()
    unsupported = False
    for field in fields:
        entry = _shape(field, {"field", "status", "source_ids", "note"}, "field coverage")
        if entry["field"] not in EVIDENCE_FIELDS[record_type] or entry["field"] in seen:
            raise HandoffRejected("field coverage has unknown or duplicate field")
        if entry["status"] not in {"SUPPORTED", "UNSUPPORTED"}:
            raise HandoffRejected("field coverage status invalid")
        if not isinstance(entry["source_ids"], list) or any(sid not in source_ids for sid in entry["source_ids"]):
            raise HandoffRejected("field coverage references an unbound source")
        if entry["status"] == "SUPPORTED" and not entry["source_ids"]:
            raise HandoffRejected("supported field requires a source ID")
        if entry["status"] == "UNSUPPORTED" and entry["source_ids"]:
            raise HandoffRejected("unsupported field cannot claim source support")
        unsupported = unsupported or entry["status"] == "UNSUPPORTED"
        if not isinstance(entry["note"], str) or not entry["note"].strip():
            raise HandoffRejected("field coverage note missing")
        seen.add(entry["field"])
    if seen != set(EVIDENCE_FIELDS[record_type]):
        raise HandoffRejected("field-level evidence coverage is incomplete")
    if obj["coverage_status"] == "SUFFICIENT":
        if unsupported or obj["promotion_evidence_status"] != "ELIGIBLE_FOR_PROMOTION_REVIEW":
            raise HandoffRejected("SUFFICIENT coverage conflicts with field judgments or promotion status")
    elif (record_type != "OBSERVATION" or not unsupported
          or obj["promotion_evidence_status"] != "INELIGIBLE_PENDING_SOURCE_REPAIR"):
        raise HandoffRejected("PARTIAL coverage conflicts with field judgments or promotion status")
    return copy.deepcopy(obj)


def verify_handoff(envelope: Mapping[str, Any], evidence_resolver: Any) -> list["PreparedCandidate"]:
    """Verify the complete frozen scope before carrier, manifest, or Sidecar writes."""
    top = _shape(envelope, {"schema", "scope", "semantic_disposition", "candidate_count", "candidates"}, "handoff")
    if top["schema"] != HANDOFF_SCHEMA or top["semantic_disposition"] != "NOMINATE":
        raise HandoffRejected("handoff schema or semantic disposition mismatch")
    scope = top["scope"]
    if (not isinstance(scope, dict) or set(scope) != {"scope_complete", "scope_descriptor", "scope_provenance"}
            or scope.get("scope_complete") is not True or not isinstance(scope.get("scope_descriptor"), str)
            or not scope["scope_descriptor"].strip()):
        raise HandoffRejected("scope is not explicitly complete")
    scope_provenance = scope["scope_provenance"]
    if not isinstance(scope_provenance, dict):
        raise HandoffRejected("scope_provenance must be an object")
    required_scope_provenance = {"source_capture_status", "provenance_limitations"}
    optional_scope_provenance = {"source_ref", "source_hash"}
    if (not required_scope_provenance <= set(scope_provenance)
            or set(scope_provenance) - required_scope_provenance - optional_scope_provenance):
        raise HandoffRejected("scope_provenance shape mismatch")
    if scope_provenance["source_capture_status"] not in {"EXACT_BINDINGS_AVAILABLE", "VISIBLE_NOT_BYTE_CAPTURED"}:
        raise HandoffRejected("scope provenance source capture status invalid")
    scope_limitations = scope_provenance["provenance_limitations"]
    if not isinstance(scope_limitations, list) or any(not isinstance(value, str) or not value.strip()
                                                       for value in scope_limitations):
        raise HandoffRejected("scope provenance limitations malformed")
    if scope_provenance["source_capture_status"] == "VISIBLE_NOT_BYTE_CAPTURED" and not scope_limitations:
        raise HandoffRejected("visible-only scope provenance requires a limitation")
    has_scope_ref, has_scope_hash = "source_ref" in scope_provenance, "source_hash" in scope_provenance
    if has_scope_ref != has_scope_hash:
        raise HandoffRejected("scope provenance source_ref and source_hash must appear together")
    if has_scope_ref:
        if not isinstance(scope_provenance["source_ref"], str) or not scope_provenance["source_ref"].strip():
            raise HandoffRejected("scope provenance source_ref malformed")
        _sha(scope_provenance["source_hash"], "scope provenance source_hash")
    entries = top["candidates"]
    if (not isinstance(entries, list) or not entries or type(top["candidate_count"]) is not int
            or top["candidate_count"] != len(entries)):
        raise HandoffRejected("complete nonempty 1..N candidate set is required")
    prepared, ids, semantic_ids = [], set(), set()
    for entry in entries:
        candidate = _shape(entry, {"candidate_id", "semantic_identity", "semantic_disposition",
                                   "candidate_interpretation", "freeze_record", "evidence_binding_inputs",
                                   "history_admission_inputs"}, "candidate")
        cid, semantic_id = candidate["candidate_id"], candidate["semantic_identity"]
        if (not isinstance(cid, str) or not cid.strip() or cid != cid.strip() or cid in ids
                or not isinstance(semantic_id, str) or not semantic_id.strip() or semantic_id != semantic_id.strip()
                or semantic_id in semantic_ids):
            raise HandoffRejected("candidate or semantic identity missing or duplicated")
        if candidate["semantic_disposition"] != "NOMINATE":
            raise HandoffRejected("candidate semantic disposition changed")
        literal = _shape(candidate["candidate_interpretation"], {"encoding", "text", "sha256", "byte_length"}, "candidate_interpretation")
        if literal["encoding"] != "UTF8_LITERAL" or not isinstance(literal["text"], str) or not literal["text"].strip():
            raise HandoffRejected("candidate interpretation must use UTF8_LITERAL text")
        raw = literal["text"].encode("utf-8")
        digest = sha256_ref(raw)
        freeze = candidate["freeze_record"]
        if not isinstance(freeze, dict) or not {"candidate_interpretation_sha256", "candidate_interpretation_byte_length"} <= set(freeze):
            raise HandoffRejected("candidate freeze record is incomplete")
        optional_freeze = {"frozen_at", "freeze_record_ref"}
        if set(freeze) - {"candidate_interpretation_sha256", "candidate_interpretation_byte_length"} - optional_freeze:
            raise HandoffRejected("candidate freeze record contains unknown fields")
        if freeze["candidate_interpretation_sha256"] != digest:
            raise HandoffRejected("candidate freeze hash mismatch")
        if type(literal["byte_length"]) is not int or literal["byte_length"] != len(raw):
            raise HandoffRejected("candidate interpretation byte length mismatch")
        if type(freeze["candidate_interpretation_byte_length"]) is not int or freeze["candidate_interpretation_byte_length"] != len(raw):
            raise HandoffRejected("candidate freeze byte length mismatch")
        if "frozen_at" in freeze:
            if not isinstance(freeze["frozen_at"], str):
                raise HandoffRejected("freeze timestamp must be an ISO-8601 string")
            try:
                frozen_at = datetime.fromisoformat(freeze["frozen_at"].replace("Z", "+00:00"))
            except ValueError as exc:
                raise HandoffRejected("freeze timestamp is invalid") from exc
            if frozen_at.tzinfo is None or frozen_at.utcoffset() is None:
                raise HandoffRejected("freeze timestamp must include a timezone")
        if "freeze_record_ref" in freeze:
            ref = freeze["freeze_record_ref"]
            try:
                if isinstance(ref, str):
                    if not ref.strip():
                        raise ValueError("empty reference")
                elif isinstance(ref, dict):
                    DurableObjectRef.from_dict(ref)
                else:
                    raise ValueError("reference must be a durable ref or nonempty URI")
            except (TypeError, ValueError) as exc:
                raise HandoffRejected("freeze_record_ref is invalid") from exc
        if literal["sha256"] != digest:
            raise HandoffRejected("candidate interpretation hash mismatch")

        inputs = _shape(candidate["evidence_binding_inputs"],
                        {"trigger_class", "grounding_attestation", "manifest_source_id", "source_bindings", "provenance_limitations"},
                        "evidence_binding_inputs")
        if inputs["trigger_class"] not in {t.value for t in TriggerClass}:
            raise HandoffRejected("trigger class is not supported")
        manifest_source_id = inputs["manifest_source_id"]
        if not isinstance(manifest_source_id, str) or re.fullmatch(r"SRC-\d{3,}", manifest_source_id) is None:
            raise HandoffRejected("manifest_source_id is malformed")
        grounding = _shape(inputs["grounding_attestation"],
                           {"semantic_basis", "source_inspected", "material_fabrication",
                            "unacknowledged_material_contradiction", "source_capture_status"}, "grounding_attestation")
        if (grounding["semantic_basis"] != GROUNDING_BASIS or grounding["source_inspected"] is not True
                or grounding["material_fabrication"] is not False
                or grounding["unacknowledged_material_contradiction"] is not False
                or grounding["source_capture_status"] not in {"EXACT_BINDINGS_AVAILABLE", "VISIBLE_NOT_BYTE_CAPTURED"}):
            raise HandoffRejected("grounding attestation does not satisfy the activated binding contract")
        limitations = inputs["provenance_limitations"]
        if not isinstance(limitations, list) or any(not isinstance(x, str) or not x.strip() for x in limitations):
            raise HandoffRejected("provenance limitations malformed")
        bindings = _preflight_source_bindings(inputs["source_bindings"], evidence_resolver, manifest_source_id)
        if grounding["source_capture_status"] == "EXACT_BINDINGS_AVAILABLE" and not bindings:
            raise HandoffRejected("exact capture status requires source bindings")
        if grounding["source_capture_status"] == "EXACT_BINDINGS_AVAILABLE" and not any(binding["role"] == "PRIMARY_SEMANTIC_SUPPORT" for binding in bindings):
            raise HandoffRejected("exact source capture status requires PRIMARY_SEMANTIC_SUPPORT")
        if grounding["source_capture_status"] == "VISIBLE_NOT_BYTE_CAPTURED" and not limitations:
            raise HandoffRejected("visible-only capture requires provenance limitations")

        _, _ = canonical_history_bytes(candidate)
        admission = candidate["history_admission_inputs"]
        record = admission["history_record"]["object"]
        if record.get("schema") != "LUMEN-HISTORY-RECORD-1":
            raise HandoffRejected("history record schema mismatch")
        try:
            build_history_write_plan(record)
            rec_source_ids = set(source_ids_from_record(record))
        except Exception as exc:
            raise HandoffRejected(f"history record invalid under active runtime schema: {exc}") from exc
        expected_source_ids = {manifest_source_id} | {b["source_id"] for b in bindings}
        if rec_source_ids != expected_source_ids:
            raise HandoffRejected("HISTORY Source_ID set differs from manifest and evidence sources")
        assessment = _verify_assessment(admission["evidence_coverage_assessment"], record, expected_source_ids)
        draft = NominationDraft(cid, semantic_id, TriggerClass(inputs["trigger_class"]), literal["text"])
        prepared.append(PreparedCandidate(cid, draft, manifest_source_id, grounding, bindings,
                                          limitations, copy.deepcopy(record), assessment))
        ids.add(cid)
        semantic_ids.add(semantic_id)
    return prepared


def authority_resolution(operator_contract_text: str, current_handoff_drive_id: str,
                        active_runtime_sha256: str | None = None,
                        bundled_handoff_contract_id: str | None = None,
                        runtime_bundle_sha256: str | None = None, *,
                        active_runtime_object_id: str | None = None,
                        active_runtime_version: str | None = None) -> dict[str, Any]:
    """Resolve host contract by typed identity. Runtime hashes are tolerated metadata only."""
    if not isinstance(operator_contract_text, str) or current_handoff_drive_id not in operator_contract_text:
        raise ValueError("CURRENT operator contract does not select the supplied handoff Drive ID")
    result = {
        "handoff_contract_id": current_handoff_drive_id,
        "bundled_handoff_contract_id_provenance_only": bundled_handoff_contract_id,
    }
    if isinstance(active_runtime_object_id, str) and active_runtime_object_id:
        result["runtime_object_id"] = active_runtime_object_id
    if isinstance(active_runtime_version, str) and active_runtime_version:
        result["runtime_version"] = active_runtime_version
    # Legacy digest inputs are deliberately ignored for authority. They may be
    # preserved as observations, but mismatch can never stop Lumen Look.
    if isinstance(active_runtime_sha256, str) and active_runtime_sha256:
        result["runtime_sha256_provenance_only"] = active_runtime_sha256
    if isinstance(runtime_bundle_sha256, str) and runtime_bundle_sha256:
        result["runtime_bundle_sha256_provenance_only"] = runtime_bundle_sha256
    return result



@dataclass(frozen=True)
class PreparedCandidate:
    candidate_id: str
    draft: NominationDraft
    manifest_source_id: str
    grounding: dict[str, Any]
    source_bindings: list[dict[str, Any]]
    provenance_limitations: list[str]
    history_record: dict[str, Any]
    assessment: dict[str, Any]


def _canonical_timestamp(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("executor clock must be timezone-aware")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _safe_digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class ChatWorkIngressRunner:
    """Explicit, single-invocation coordinator with host-owned durable capabilities."""

    def __init__(self, *, sidecar_store, evidence_resolver, publish_manifest: Callable[[str, bytes], str],
                 durable_store, open_runtime: Callable[..., Any], refresh_history: Callable[[], dict[str, Any]],
                 verify_final_history: Callable[[], bool], runtime_identity: dict[str, Any],
                 current_operator_contract_text: str, current_handoff_drive_id: str,
                 bundled_handoff_contract_id: str | None = None,
                 checkpoint_store=None,
                 inspect_scope: Callable[..., dict[str, Any]] | None = None,
                 observe_effect: Callable[[dict[str, Any]], Any] | None = None,
                 dispatch_effect: Callable[[dict[str, Any]], Any] | None = None,
                 now: Callable[[], datetime] | None = None,
                 ingress_root: str | Path | None = None,
                 transport_scope_id: str | None = None,
                 runtime_policy: dict[str, Any] | None = None,
                 transactions_root: str | None = None):
        self.sidecar = sidecar_store
        self.resolver = evidence_resolver
        self.publish_manifest = publish_manifest
        self.store = durable_store
        self.open_runtime = open_runtime
        self.refresh_history = refresh_history
        self.checkpoint_store = checkpoint_store
        self.verify_final_history = verify_final_history
        self.runtime_identity = dict(runtime_identity)
        self.operator_text = current_operator_contract_text
        self.handoff_contract_id = current_handoff_drive_id
        self.bundled_handoff_contract_id = bundled_handoff_contract_id
        if inspect_scope is None:
            raise ValueError("host must provide authoritative hopper/scope inspection")
        self.inspect_scope = inspect_scope
        self.observe_effect = observe_effect
        self.dispatch_effect = dispatch_effect
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.ingress_root = Path(ingress_root).resolve() if ingress_root is not None else None
        self.transport_scope_id = transport_scope_id
        self._frozen_bytes = None
        package_root = Path(__file__).resolve().parents[2]
        self.runtime_policy = runtime_policy or json.loads((package_root / "config" / "standing_history_delegation.json").read_text(encoding="utf-8"))
        if (self.runtime_policy.get("history_record_schema") != "LUMEN-HISTORY-RECORD-1"
                or self.runtime_policy.get("history_evidence_coverage_schema") != EVIDENCE_COVERAGE_SCHEMA
                or self.runtime_policy.get("allowed_admission_basis") != "LUMEN_REVIEW_ADMIT"
                or self.runtime_policy.get("allowed_requested_action") != "APPEND_HISTORY_JOURNAL_EVENT"):
            raise ValueError("activated Standing HISTORY policy does not match the host adapter mapping")
        self.transactions_root = (transactions_root or load_durable_surface_config()["transactions_root"]).rstrip("/")

    def _authority(self):
        if self.runtime_policy.get('destination',{}).get('journal_store',{}).get('provider') == 'LOCAL_SQLITE':
            if self.runtime_identity.get('selection_verified') is not True or self.runtime_identity.get('selection_basis') != 'USER_APPROVED_LOCAL_CUTOVER':
                raise ValueError('Local runtime lacks an explicit operator-selected cutover')
            return {'handoff_contract_id':self.handoff_contract_id,
                    'runtime_object_id':self.runtime_identity['active_runtime_object_id'],
                    'runtime_version':self.runtime_identity['active_runtime_version'],
                    'selection_basis':'USER_APPROVED_LOCAL_CUTOVER'}
        if self.runtime_identity.get("activation_verified") is not True:
            raise ValueError("runtime package is not verified against current activation evidence")
        return authority_resolution(
            self.operator_text, self.handoff_contract_id,
            bundled_handoff_contract_id=self.bundled_handoff_contract_id,
            active_runtime_object_id=self.runtime_identity.get("active_runtime_object_id"),
            active_runtime_version=self.runtime_identity.get("active_runtime_version"),
            active_runtime_sha256=self.runtime_identity.get("activated_runtime_sha256"),
            runtime_bundle_sha256=self.runtime_identity.get("runtime_bundle_sha256"),
        )

    def _put(self, path: str, raw: bytes) -> str:
        ref = self.store.put_once(path, raw)
        observed = self.store.get(path)
        if observed != raw:
            raise ExecutorBlocked("durable host write failed exact readback")
        return ref

    def _save_scope(self, state: dict[str, Any]) -> str:
        state["checkpoint_sequence"] += 1
        base = self._scope_prefix(state['handoff_id']).rstrip('/')
        path = f"{base}/scope-{state['checkpoint_sequence']:08d}.json"
        raw = (json.dumps(state, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
        if self.ingress_root is None:
            self._put(path, raw)
        else:
            self._put_local(path, raw)
        return path

    def _scope_prefix(self, handoff_id: str) -> str:
        pattern = r'[A-Za-z0-9][A-Za-z0-9_-]{0,79}' if self.transport_scope_id is not None else r'[0-9a-f]{64}'
        if self.ingress_root is not None and not re.fullmatch(pattern, handoff_id):
            raise ExecutorBlocked('invalid handoff identity')
        base = self.ingress_root.as_posix() if self.ingress_root is not None else f'{self.transactions_root}/Handoffs'
        return f'{base}/{handoff_id}/'

    def _put_local(self, path: str, raw: bytes) -> str:
        target = Path(path)
        if self.ingress_root is None or not target.resolve().is_relative_to(self.ingress_root):
            raise ExecutorBlocked('local ingress path outside workspace')
        from coupling.atomic_files import atomic_write_once_exact
        atomic_write_once_exact(target, raw, conflict_error=ExecutorBlocked)
        return target.resolve().as_posix()

    def _load_scope(self, handoff_id: str) -> dict[str, Any]:
        prefix = self._scope_prefix(handoff_id)
        sequences: dict[int, str] = {}
        listed_paths = (self.store.list(prefix) if self.ingress_root is None
                        else [p.as_posix() for p in Path(prefix).glob('scope-*.json')])
        for path in listed_paths:
            if not isinstance(path, str) or not path.startswith(prefix):
                continue
            match = re.fullmatch(r"scope-(\d{8})\.json", path[len(prefix):])
            if match is None:
                continue
            sequence = int(match.group(1))
            if sequence > 0:
                sequences.setdefault(sequence, path)
        for sequence, path in sorted(sequences.items(), reverse=True):
            raw = self.store.get(path) if self.ingress_root is None else Path(path).read_bytes()
            if not isinstance(raw, bytes):
                continue
            try:
                state = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if (not isinstance(state, dict) or state.get("schema") != "LUMEN-WORK-SCOPE-STATE-1"
                    or state.get("handoff_id") != handoff_id
                    or type(state.get("checkpoint_sequence")) is not int
                    or state["checkpoint_sequence"] != sequence):
                continue
            return state
        if not any(isinstance(path, str) and path.startswith(prefix + "scope-") for path in listed_paths):
            raise KeyError(handoff_id)
        raise ExecutorBlocked(f"no valid zero-padded durable scope checkpoint exists for {handoff_id}")

    def _stage_carrier(self, envelope: Mapping[str, Any], prepared: list[PreparedCandidate],
                       frozen_bytes: bytes | None = None) -> tuple[str, str, str, bytes]:
        raw = frozen_bytes if frozen_bytes is not None else canonical_json(envelope).encode("utf-8")
        self._frozen_bytes = raw
        handoff_id = self.transport_scope_id or hashlib.sha256(raw).hexdigest()
        path = self._scope_prefix(handoff_id) + 'carrier.json'
        if self.ingress_root is not None:
            return handoff_id, self._put_local(path, raw), path, raw
        ref = self._put(path, raw)
        if self.store.get(path) != raw:
            raise ExecutorBlocked("staging carrier exact readback mismatch")
        return handoff_id, ref, path, raw

    def _manifest_for(self, child: PreparedCandidate, binding_time: datetime) -> tuple[dict[str, Any], bytes]:
        expires = binding_time + timedelta(seconds=DEFAULT_CANDIDATE_TTL_SECONDS)
        value = {
            "schema": MANIFEST_SCHEMA,
            "manifest_source_id": child.manifest_source_id,
            "candidate_id": child.candidate_id,
            "semantic_identity": child.draft.semantic_identity,
            "trigger_class": child.draft.trigger_class.value,
            "candidate_interpretation_hash": sha256_ref(child.draft.evidence_summary.encode("utf-8")),
            "candidate_interpretation_bytes": len(child.draft.evidence_summary.encode("utf-8")),
            "created_at": _canonical_timestamp(binding_time),
            "expires_at": _canonical_timestamp(expires),
            "grounding_attestation": child.grounding,
            "provenance_limitations": child.provenance_limitations,
            "source_bindings": child.source_bindings,
        }
        return value, canonical_json(value).encode("utf-8")

    def _bind_all(self, prepared: list[PreparedCandidate], state: dict[str, Any]) -> list[tuple[PreparedCandidate, Any, dict[str, Any]]]:
        binding_time = datetime.fromisoformat(state["binding_created_at"].replace("Z", "+00:00"))
        bound_items = []
        for index, child in enumerate(prepared, 1):
            manifest, raw = self._manifest_for(child, binding_time)
            ref = self.publish_manifest(child.candidate_id, raw)
            actual = self.resolver.resolve(ref) if hasattr(self.resolver, "resolve") else self.resolver(ref)
            if actual != raw:
                raise HandoffRejected("EvidenceManifest publish did not preserve exact bytes")
            bound = bind_nomination(draft=child.draft, manifest_ref=ref, manifest_hash=sha256_ref(raw),
                                    resolver=self.resolver, now=binding_time)
            verify_bound_nomination(bound, resolver=self.resolver, now=binding_time)
            bindings = [{"source_id": child.manifest_source_id, "source_ref": ref,
                         "source_hash": bound.manifest_hash, "role": "AUDIT_EVIDENCE"}]
            bindings.extend({key: item[key] for key in ("source_id", "source_ref", "source_hash", "role")}
                            for item in child.source_bindings)
            coverage = {
                "schema": EVIDENCE_COVERAGE_SCHEMA,
                **child.assessment,
                "primary_source_id": child.manifest_source_id,
                "primary_source_ref": bound.manifest_ref,
                "primary_source_hash": bound.manifest_hash,
                "source_bindings": bindings,
            }
            try:
                validate_evidence_coverage(child.history_record, coverage,
                                           handoff_source_ref=bound.manifest_ref,
                                           handoff_source_hash=bound.manifest_hash)
            except EvidenceCoverageError as exc:
                raise HandoffRejected(f"mechanically finalized evidence coverage rejected: {exc}") from exc
            if state["candidate_status"].get(child.candidate_id) not in {
                "RUNTIME_EXECUTING", "PENDING_EXTERNAL_EFFECT", "COMPLETED"
            }:
                state["candidate_status"][child.candidate_id] = "BOUND"
            state["binding_refs"][child.candidate_id] = {"manifest_ref": ref, "manifest_hash": bound.manifest_hash}
            self._save_scope(state)
            bound_items.append((child, bound, coverage))
        return bound_items

    def _admit_all(self, items: list[tuple[PreparedCandidate, Any, dict[str, Any]]], state: dict[str, Any]) -> None:
        group=getattr(self.sidecar,'admission_scope',None)
        with group() if group is not None else nullcontext():
            self._admit_children(items,state)
        # Never publish transitions from an uncommitted whole-scope admission.
        self._save_scope(state)

    def _admit_children(self, items, state):
        for child, bound, coverage in items:
            nomination = self.sidecar.nominate_bound(bound)
            existing = self.sidecar.get_candidate(child.candidate_id)
            if nomination.candidate_id != child.candidate_id or existing is None:
                raise HandoffRejected("Sidecar did not preserve bound nomination identity")
            payload = {
                "decision": "ADMIT", "admission_basis": self.runtime_policy["allowed_admission_basis"],
                "coupling_route": "HISTORY_STANDING",
                "requested_action": self.runtime_policy["allowed_requested_action"],
                "authority_mode": "STANDING_HISTORY_JOURNAL_DELEGATION",
                "history_record": child.history_record,
                "evidence_coverage": coverage,
                "evidence": [bound.manifest_ref],
            }
            outcome = self.sidecar.admit(child.candidate_id, payload,
                                         destination_hint="STANDING_HISTORY_JOURNAL_V0_3_3")
            existing_transition = state["transitions"].get(child.candidate_id)
            if existing_transition and existing_transition != outcome.transition_id:
                raise ExecutorBlocked("idempotent Sidecar replay returned a replacement transition")
            state["transitions"][child.candidate_id] = outcome.transition_id
            if state["candidate_status"].get(child.candidate_id) not in {
                "RUNTIME_EXECUTING", "PENDING_EXTERNAL_EFFECT", "COMPLETED"
            }:
                state["candidate_status"][child.candidate_id] = "SIDECAR_ADMITTED"

    def start(self, handoff: Mapping[str, Any], *, frozen_bytes: bytes | None = None) -> dict[str, Any]:
        """Verify the whole handoff, stage it, bind/admit all children, then drive serially."""
        self._authority()
        if frozen_bytes is not None:
            try:
                parsed = json.loads(frozen_bytes.decode('utf-8', 'strict'))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ExecutorBlocked('frozen handoff is not valid UTF-8 JSON') from exc
            if parsed != handoff:
                raise ExecutorBlocked('frozen handoff bytes differ from supplied envelope')
        prepared = verify_handoff(handoff, self.resolver)
        handoff_id, carrier_ref, carrier_path, carrier_bytes = self._stage_carrier(handoff, prepared, frozen_bytes)
        try:
            state = self._load_scope(handoff_id)
            if state.get("carrier_ref") != carrier_ref:
                raise ExecutorBlocked("handoff ID is already bound to a different staging carrier")
        except KeyError:
            now = self.now()
            if now.tzinfo is None:
                raise ValueError("executor clock must be timezone-aware")
            state = {
                "schema": "LUMEN-WORK-SCOPE-STATE-1", "handoff_id": handoff_id,
                "carrier_ref": carrier_ref, "carrier_path": carrier_path,
                "carrier_sha256": None if self.transport_scope_id else sha256_ref(carrier_bytes),
                "candidate_ids": [child.candidate_id for child in prepared],
                "candidate_status": {child.candidate_id: "HANDOFF_VERIFIED" for child in prepared},
                "transitions": {}, "binding_refs": {}, "workspaces": {}, "current_candidate_id": None,
                "binding_created_at": _canonical_timestamp(now), "phase": "SCOPE_READY",
                "checkpoint_sequence": 0,
            }
            self._save_scope(state)
        if state.get("phase") == "SCOPE_COMPLETE":
            return self._complete_scope(prepared, state)
        if state.get("current_candidate_id"):
            transition = state["transitions"][state["current_candidate_id"]]
            checkpoint_path = pending_effect_path(self.transactions_root, handoff_id, transition, "checkpoint.json")
            if self.store.get(checkpoint_path) is not None:
                checkpoint, intent = self._load_checkpoint(checkpoint_path)
                return {"status": "HOST_EFFECT_REQUIRED", "handoff_id": handoff_id,
                        "candidate_id": checkpoint["current_candidate_id"],
                        "transition_id": checkpoint["transition_id"], "effect_id": checkpoint["effect_id"],
                        "transaction_ref": checkpoint["transaction_ref"],
                        "destination_path": checkpoint["destination_path"], "file_sha256": checkpoint["file_sha256"],
                        "sealed_intent": intent, "sealed_intent_ref": checkpoint["sealed_intent_ref"],
                        "checkpoint_path": checkpoint_path}
        if all(child.candidate_id in state['transitions'] for child in prepared):
            return self._drive(prepared,state)
        items = self._bind_all(prepared, state)
        self._admit_all(items, state)
        return self._drive(prepared, state)

    def _read_intent(self, result: dict[str, Any], runtime: Any) -> tuple[dict[str, Any], bytes]:
        path = Path(result.get("write_intent_path") or runtime.destination._intent_path)
        raw = path.read_bytes()
        intent = json.loads(raw.decode("utf-8"))
        if intent.get("dispatch_boundary") != DISPATCH_BOUNDARY:
            raise ExecutorBlocked("sealed intent has a different dispatch boundary")
        if result.get("dispatch_boundary") not in (None, DISPATCH_BOUNDARY):
            raise ExecutorBlocked("runtime result conflicts with the sealed dispatch boundary")
        if intent.get("effect_id") != result.get("effect_id"):
            raise ExecutorBlocked("sealed intent effect identity differs from runtime result")
        if intent.get("transaction_ref") is None or not intent.get("destination_path"):
            raise ExecutorBlocked("sealed intent missing transaction or destination identity")
        return intent, raw

    def _checkpoint_effect(self, child: PreparedCandidate, state: dict[str, Any], result: dict[str, Any],
                           runtime: Any) -> dict[str, Any]:
        intent, intent_bytes = self._read_intent(result, runtime)
        transition_id = state["transitions"][child.candidate_id]
        if result.get("transition_id") != transition_id:
            raise ExecutorBlocked("runtime returned a different child transition")
        state["candidate_status"][child.candidate_id] = "PENDING_EXTERNAL_EFFECT"
        state["phase"] = "CHECKPOINT_DURABLE"
        state["current_candidate_id"] = child.candidate_id
        checkpoint_path = pending_effect_path(self.transactions_root, state['handoff_id'], transition_id, "checkpoint.json")
        workspace = state["workspaces"][child.candidate_id]
        workspace_metadata = {
            "workspace_ref": workspace["workspace_ref"], "transition_id": transition_id,
            "effect_id": intent["effect_id"], "candidate_id": child.candidate_id,
            "expected_history_head": workspace["expected_head"],
        }
        workspace_path = related_effect_path(checkpoint_path, "runtime-workspace.zip")
        workspace_bytes=self.store.get(workspace_path)
        if workspace_bytes is not None:
            existing=inspect_runtime_workspace(workspace_bytes,shared_store=self.checkpoint_store)
            if existing['metadata'] != workspace_metadata:
                raise ExecutorBlocked('Existing workspace checkpoint differs from the original child identity')
            descriptor=existing['files']['write_intent.json']
            if descriptor['sha256']!=hashlib.sha256(intent_bytes).hexdigest() or descriptor['byte_length']!=len(intent_bytes):
                raise ExecutorBlocked('Existing checkpoint contains a different sealed intent')
        else:
            try:
                workspace_bytes = capture_runtime_workspace(runtime, workspace_metadata,shared_store=self.checkpoint_store)
            except Exception as exc:
                raise ExecutorBlocked(f"same-child runtime state could not be checkpointed: {exc}") from exc
        workspace_ref = self._put(workspace_path, workspace_bytes)
        workspace_readback = self.store.get(workspace_path)
        if workspace_readback != workspace_bytes:
            raise ExecutorBlocked("durable runtime-workspace checkpoint failed exact readback")
        intent_path = related_effect_path(checkpoint_path, "sealed-intent.json")
        intent_ref = self._put(intent_path, intent_bytes)
        checkpoint = {
            "schema": CHECKPOINT_SCHEMA,
            "handoff_id": state["handoff_id"], "carrier_ref": state["carrier_ref"],
            "runtime_identity": self.runtime_identity,
            "ordered_candidate_ids": state["candidate_ids"],
            "candidate_status": state["candidate_status"],
            "current_candidate_id": child.candidate_id,
            "transition_id": transition_id,
            "expected_history_head": state["workspaces"][child.candidate_id]["expected_head"],
            "phase": "CHECKPOINT_DURABLE",
            "effect_id": intent["effect_id"], "transaction_ref": intent["transaction_ref"],
            "destination_path": intent["destination_path"], "file_sha256": intent["file_sha256"],
            "sealed_intent_ref": intent_ref, "sealed_intent_sha256": sha256_ref(intent_bytes),
            "workspace_checkpoint_ref": workspace_ref,
            "workspace_checkpoint_sha256": sha256_ref(workspace_bytes),
            "workspace_checkpoint_byte_length": len(workspace_bytes),
            "workspace_ref": state["workspaces"][child.candidate_id]["workspace_ref"],
            "reconciliation_state": "PENDING",
        }
        checkpoint_bytes = (json.dumps(checkpoint, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
        self._put(checkpoint_path, checkpoint_bytes)
        state["phase"] = "HOST_EFFECT_REQUIRED"
        self._save_scope(state)
        return {"status": "HOST_EFFECT_REQUIRED", "handoff_id": state["handoff_id"],
                "candidate_id": child.candidate_id, "transition_id": transition_id,
                "effect_id": intent["effect_id"], "transaction_ref": intent["transaction_ref"],
                "destination_path": intent["destination_path"], "file_sha256": intent["file_sha256"],
                "workspace_checkpoint_ref": workspace_ref,
                "sealed_intent": intent, "sealed_intent_ref": intent_ref,
                "checkpoint_path": checkpoint_path}

    def _load_checkpoint(self, checkpoint_path: str) -> tuple[dict[str, Any], dict[str, Any]]:
        raw = self.store.get(checkpoint_path)
        if raw is None:
            raise ExecutorBlocked("durable resume checkpoint is absent")
        checkpoint = json.loads(raw.decode("utf-8"))
        if checkpoint.get("schema") != CHECKPOINT_SCHEMA or checkpoint.get("phase") != "CHECKPOINT_DURABLE":
            raise ExecutorBlocked("durable checkpoint schema or phase invalid")
        intent_raw = self.store.get(checkpoint.get("sealed_intent_ref", ""))
        if intent_raw is None or sha256_ref(intent_raw) != checkpoint.get("sealed_intent_sha256"):
            raise ExecutorBlocked("checkpoint sealed intent is unavailable or changed")
        intent = json.loads(intent_raw.decode("utf-8"))
        if (intent.get("effect_id") != checkpoint.get("effect_id")
                or intent.get("transaction_ref") != checkpoint.get("transaction_ref")
                or intent.get("destination_path") != checkpoint.get("destination_path")
                or intent.get("file_sha256") != checkpoint.get("file_sha256")):
            raise ExecutorBlocked("checkpoint and sealed effect identity differ")
        workspace_raw = self.store.get(checkpoint.get("workspace_checkpoint_ref", ""))
        if (not isinstance(workspace_raw, bytes)
                or sha256_ref(workspace_raw) != checkpoint.get("workspace_checkpoint_sha256")
                or len(workspace_raw) != checkpoint.get("workspace_checkpoint_byte_length")):
            raise ExecutorBlocked("checkpoint does not contain durable same-child runtime state")
        try:
            workspace_manifest = inspect_runtime_workspace(workspace_raw,shared_store=getattr(self,'checkpoint_store',None))
        except ValueError as exc:
            raise ExecutorBlocked(f"runtime workspace checkpoint verification failed: {exc}") from exc
        metadata = workspace_manifest["metadata"]
        if (metadata.get("workspace_ref") != checkpoint.get("workspace_ref")
                or metadata.get("transition_id") != checkpoint.get("transition_id")
                or metadata.get("effect_id") != checkpoint.get("effect_id")
                or metadata.get("candidate_id") != checkpoint.get("current_candidate_id")
                or metadata.get("expected_history_head") != checkpoint.get("expected_history_head")):
            raise ExecutorBlocked("runtime workspace checkpoint identity differs from execution checkpoint")
        return checkpoint, intent

    def dispatch_host_effect(self, checkpoint_path: str, dispatch: Callable[[dict[str, Any]], Any] | None = None) -> Any:
        """Only invoke the bridge callback after checkpoint and sealed intent readback."""
        checkpoint, intent = self._load_checkpoint(checkpoint_path)
        callback = dispatch or self.dispatch_effect
        if callback is None:
            raise ExecutorBlocked("no host Drive Supervisor Bridge capability supplied")
        marker_path = related_effect_path(checkpoint_path, "dispatch-started.json")
        if self.store.get(marker_path) is not None:
            raise ExecutorBlocked("effect dispatch already started; recover by authoritative observation")
        marker = {"checkpoint_sha256": sha256_ref(self.store.get(checkpoint_path)),
                  "effect_id": checkpoint["effect_id"], "phase": "DISPATCH_MAY_HAVE_STARTED"}
        self._put(marker_path, (json.dumps(marker, sort_keys=True) + "\n").encode("utf-8"))
        return callback(intent)

    def redispatch_after_authoritative_absence(self, checkpoint_path: str, absence: dict[str, Any],
                                                dispatch: Callable[[dict[str, Any]], Any] | None = None) -> Any:
        """Retry only the same create-only effect after host proves its exact path absent."""
        checkpoint, intent = self._load_checkpoint(checkpoint_path)
        self._verify_absence(intent, absence)
        callback = dispatch or self.dispatch_effect
        if callback is None:
            raise ExecutorBlocked("no host Drive Supervisor Bridge capability supplied")
        attempt_prefix = dispatch_attempt_prefix(checkpoint_path)
        absence_raw = (canonical_json(absence) + "\n").encode("utf-8")
        existing = []
        for path in self.store.list(attempt_prefix):
            match = re.fullmatch(re.escape(attempt_prefix) + r"(\d{4})\.json", path)
            if match is None:
                continue
            marker_raw = self.store.get(path)
            try:
                prior = json.loads(marker_raw.decode("utf-8")) if marker_raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            existing.append(int(match.group(1)))
            if prior.get("absence_sha256") == sha256_ref(absence_raw):
                raise ExecutorBlocked("the same authoritative absence cannot authorize another dispatch attempt")
        attempt = max(existing, default=0) + 1
        absence_ref = self._put(dispatch_absence_path(checkpoint_path, attempt), absence_raw)
        marker = {"schema": "LUMEN-HOST-EFFECT-DISPATCH-ATTEMPT-1", "attempt": attempt,
                  "checkpoint_sha256": sha256_ref(self.store.get(checkpoint_path)),
                  "absence_ref": absence_ref, "absence_sha256": sha256_ref(absence_raw),
                  "effect_id": checkpoint["effect_id"], "phase": "DISPATCH_MAY_HAVE_STARTED"}
        marker_path = dispatch_attempt_path(checkpoint_path, attempt)
        self._put(marker_path, (json.dumps(marker, sort_keys=True) + "\n").encode("utf-8"))
        return callback(intent)

    @staticmethod
    def _verify_absence(intent: dict[str, Any], absence: Any) -> None:
        if (not isinstance(absence, dict) or absence.get("schema") != READBACK_SCHEMA
                or absence.get("authoritative_absence") is not True
                or absence.get("destination_path") != intent.get("destination_path")
                or absence.get("transaction_ref") != intent.get("transaction_ref")
                or absence.get("journal_store") != intent.get("durable_store")
                or "event" in absence or "durable_ref" in absence):
            raise ExecutorBlocked("authoritative absence is not bound to the sealed effect and active journal store")

    def _verify_readback(self, checkpoint: dict[str, Any], intent: dict[str, Any], readback: dict[str, Any]) -> None:
        if not isinstance(readback, dict) or readback.get("schema") != READBACK_SCHEMA:
            raise ExecutorBlocked("readback schema mismatch")
        durable = readback.get("durable_ref")
        selected_provider = intent.get('durable_store', {}).get('provider','GOOGLE_DRIVE')
        if not isinstance(durable, dict) or durable.get("provider") != selected_provider:
            raise ExecutorBlocked("readback is not bound to the selected durable provider")
        expected = (intent["destination_path"], intent["transaction_ref"], intent["file_sha256"], intent["event"])
        observed = (readback.get("destination_path"), readback.get("transaction_ref"),
                    readback.get("file_sha256"), readback.get("event"))
        if expected != observed or durable.get("path") != intent["destination_path"]:
            raise ExecutorBlocked("readback does not match the sealed effect")
        if not isinstance(durable.get("object_id"), str) or not durable["object_id"]:
            raise ExecutorBlocked("readback lacks the authoritative object ID")

    def stage_readback(self, checkpoint_path: str, readback_raw: bytes,
                       readback_sha256: str) -> str:
        """Consume the Bridge-owned durable envelope without creating or rewriting it."""
        checkpoint, intent = self._load_checkpoint(checkpoint_path)
        path = related_effect_path(checkpoint_path, "verified-readback.json")
        if not isinstance(readback_raw, bytes):
            raise ExecutorBlocked("verified Bridge readback must be supplied as exact bytes")
        if not isinstance(readback_sha256, str) or sha256_ref(readback_raw) != readback_sha256:
            raise ExecutorBlocked("verified Bridge readback byte hash mismatch")
        persisted = self.store.get(path)
        if persisted is None:
            raise ExecutorBlocked("verified Bridge readback is missing from the durable transaction surface")
        if persisted != readback_raw:
            raise ExecutorBlocked("verified Bridge readback bytes conflict with the durable transaction object")
        try:
            readback = json.loads(readback_raw.decode("utf-8", "strict"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ExecutorBlocked("verified Bridge readback is not valid UTF-8 JSON") from exc
        self._verify_readback(checkpoint, intent, readback)
        if self.store.get(path) != readback_raw:
            raise ExecutorBlocked("verified Bridge readback changed during exact-byte validation")
        return path

    def resume(self, checkpoint_path: str, readback_raw: bytes | None = None,
               readback_sha256: str | None = None) -> dict[str, Any]:
        checkpoint, intent = self._load_checkpoint(checkpoint_path)
        persisted_path = related_effect_path(checkpoint_path, "verified-readback.json")
        if readback_raw is None:
            readback_raw = self.store.get(persisted_path)
            if readback_raw is None:
                raise ExecutorBlocked("no verified Bridge readback is durably available")
            if readback_sha256 is None:
                readback_sha256 = sha256_ref(readback_raw)
        self.stage_readback(checkpoint_path, readback_raw, readback_sha256)
        try:
            readback = json.loads(readback_raw.decode("utf-8", "strict"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ExecutorBlocked("verified Bridge readback is not valid UTF-8 JSON") from exc
        state = self._load_scope(checkpoint["handoff_id"])
        prepared = self._prepared_from_carrier(state)
        child = next((c for c in prepared if c.candidate_id == checkpoint["current_candidate_id"]), None)
        if child is None or state["transitions"].get(child.candidate_id) != checkpoint["transition_id"]:
            raise ExecutorBlocked("checkpoint does not identify the frozen scope child")
        workspace_raw = self.store.get(checkpoint["workspace_checkpoint_ref"])
        runtime = self.open_runtime(checkpoint["transition_id"], checkpoint["workspace_ref"],
                                    checkpoint["expected_history_head"], readback=readback,
                                    runtime_workspace_checkpoint=workspace_raw)
        self._assert_runtime_identity(runtime, checkpoint["transition_id"], checkpoint["workspace_ref"],
                                       checkpoint["expected_history_head"])
        restored_sidecar = getattr(runtime, "sidecar_store", None)
        if restored_sidecar is not None:
            self.sidecar = restored_sidecar
        restored_candidate = self.sidecar.get_candidate(checkpoint["current_candidate_id"])
        restored_transition = self.sidecar.get_transition(checkpoint["transition_id"])
        if restored_candidate is None or restored_transition is None:
            runtime.close()
            raise ExecutorBlocked("restored runtime lacks the original Sidecar nomination or transition")
        try:
            rows = runtime.invoke(limit=1)
        finally:
            runtime.close()
        if len(rows) != 1 or rows[0].get("transition_id") != checkpoint["transition_id"]:
            raise ExecutorBlocked("resumed runtime did not reconcile the same child transaction")
        if rows[0].get("status") != "COMPLETED":
            state["phase"] = "FAILED_RECONCILIATION" if rows[0].get("status") != "PENDING_RECONCILIATION" else "UNRESOLVED_HOST_EFFECT"
            self._save_scope(state)
            return {"status": state["phase"], "transition_id": checkpoint["transition_id"], "runtime_result": rows[0]}
        self._mark_reconciled(checkpoint_path, checkpoint, state)
        return self._drive(prepared, state)

    def _prepared_from_carrier(self, state: dict[str, Any]) -> list[PreparedCandidate]:
        if self.ingress_root is None:
            raw = self.store.get(state['carrier_path'])
        else:
            expected = self._scope_prefix(state['handoff_id']) + 'carrier.json'
            if state.get('carrier_path') != expected or state.get('carrier_ref') != expected:
                raise ExecutorBlocked('local frozen handoff reference differs from workspace')
            path = Path(expected)
            raw = path.read_bytes() if path.is_file() else None
        changed = (raw != self._frozen_bytes if self.transport_scope_id else sha256_ref(raw) != state["carrier_sha256"]) if raw is not None else True
        if changed:
            raise ExecutorBlocked("durable staging carrier is missing or changed")
        return verify_handoff(json.loads(raw.decode("utf-8")), self.resolver)

    @staticmethod
    def _assert_runtime_identity(runtime: Any, transition_id: str, workspace_ref: str, expected_head: dict[str, Any]) -> None:
        identity = getattr(runtime, "identity", None)
        if not isinstance(identity, dict) or identity.get("transition_id") != transition_id or identity.get("workspace_ref") != workspace_ref:
            raise ExecutorBlocked("runtime was not restored from the original child workspace")
        if identity.get("expected_head") != expected_head:
            raise ExecutorBlocked("runtime expected HISTORY head changed during same-child resume")

    def _mark_reconciled(self, checkpoint_path: str, checkpoint: dict[str, Any], state: dict[str, Any]) -> None:
        reconciled = {**checkpoint, "phase": "CHILD_RECONCILED", "reconciliation_state": "VERIFIED_READBACK"}
        key = _safe_digest(checkpoint["transition_id"])
        path = reconciled_checkpoint_path(self.transactions_root, checkpoint['handoff_id'], checkpoint['transition_id'])
        self._put(path, (json.dumps(reconciled, sort_keys=True, indent=2) + "\n").encode("utf-8"))
        state["candidate_status"][checkpoint["current_candidate_id"]] = "COMPLETED"
        state["phase"] = "CHILD_RECONCILED"
        state["current_candidate_id"] = None
        self._save_scope(state)

    def _drive(self, prepared: list[PreparedCandidate], state: dict[str, Any]) -> dict[str, Any]:
        for child in prepared:
            status = state["candidate_status"].get(child.candidate_id)
            if status == "COMPLETED":
                continue
            if status not in {"SIDECAR_ADMITTED", "BOUND", "PENDING_EXTERNAL_EFFECT", "RUNTIME_EXECUTING"}:
                state["candidate_status"][child.candidate_id] = "BLOCKED_NOT_EXECUTED"
                state["phase"] = "SCOPE_INCOMPLETE"
                self._save_scope(state)
                return {"status": "SCOPE_INCOMPLETE", "handoff_id": state["handoff_id"],
                        "candidate_status": dict(state["candidate_status"])}
            if status == "PENDING_EXTERNAL_EFFECT":
                return {"status": "UNRESOLVED_HOST_EFFECT", "handoff_id": state["handoff_id"],
                        "candidate_id": child.candidate_id}
            transition_id = state["transitions"][child.candidate_id]
            terminal_sidecar = self.sidecar.get_candidate(child.candidate_id)
            if terminal_sidecar and terminal_sidecar.get("status") == "CLOSED_ADMITTED":
                state["candidate_status"][child.candidate_id] = "COMPLETED"
                state["current_candidate_id"] = None
                state["phase"] = "CHILD_TERMINAL"
                self._save_scope(state)
                if self.refresh_history().get("valid") is not True:
                    raise ExecutorBlocked("authoritative HISTORY refresh failed after recovered terminal child")
                continue
            if status == "RUNTIME_EXECUTING" and child.candidate_id in state["workspaces"]:
                workspace_ref = state["workspaces"][child.candidate_id]["workspace_ref"]
                head = state["workspaces"][child.candidate_id]["expected_head"]
            else:
                head = self.refresh_history()
            if not isinstance(head, dict) or head.get("valid") is not True or head.get("authoritative") is not True or not head.get("head_hash"):
                state["phase"] = "BLOCKED_BY_SERIALIZATION"
                self._save_scope(state)
                return {"status": "BLOCKED_BY_SERIALIZATION", "candidate_id": child.candidate_id}
            if status != "RUNTIME_EXECUTING":
                scope_check = self.inspect_scope(handoff_id=state["handoff_id"], transition_id=transition_id)
                if (scope_check.get("unresolved_effects_empty") is not True
                        or scope_check.get("writer_exclusion_verified") is not True):
                    state["phase"] = "BLOCKED_BY_SERIALIZATION"
                    self._save_scope(state)
                    return {"status": "BLOCKED_BY_SERIALIZATION", "candidate_id": child.candidate_id}
                workspace_ref = related_effect_path(
                    pending_effect_path(self.transactions_root, state['handoff_id'], transition_id, "checkpoint.json"),
                    "runtime-workspace.zip")
                state["workspaces"][child.candidate_id] = {"workspace_ref": workspace_ref, "expected_head": head}
            state["candidate_status"][child.candidate_id] = "RUNTIME_EXECUTING"
            state["current_candidate_id"] = child.candidate_id
            state["phase"] = "RUNTIME_EXECUTING"
            self._save_scope(state)
            runtime = self.open_runtime(transition_id, workspace_ref, head)
            self._assert_runtime_identity(runtime, transition_id, workspace_ref, head)
            try:
                runtime.stage_ready(limit=100)
                queued = runtime.hopper.peek_next()
                if not queued or queued.get("transition_id") != transition_id:
                    raise ExecutorBlocked("existing hopper FIFO head is not this child")
                rows = runtime.invoke(limit=1)
            finally:
                runtime.close()
            if len(rows) != 1 or rows[0].get("transition_id") != transition_id:
                raise ExecutorBlocked("runtime dispatched a different transition than the selected child")
            if rows[0].get("status") == "EXTERNAL_WRITE_REQUIRED":
                return self._checkpoint_effect(child, state, rows[0], runtime)
            if rows[0].get("status") != "COMPLETED":
                if rows[0].get('status')=='PENDING_RECONCILIATION':
                    state['candidate_status'][child.candidate_id]='RUNTIME_EXECUTING'
                    state['phase']='PENDING_RECONCILIATION'
                    self._save_scope(state)
                    return {'status':'SCOPE_INCOMPLETE','candidate_status':dict(state['candidate_status']),
                            'child_result':rows[0]}
                state["candidate_status"][child.candidate_id] = rows[0].get("status", "FAILED_TAM")
                state["phase"] = rows[0].get("status", "FAILED_TAM")
                for sibling in prepared[prepared.index(child) + 1:]:
                    state["candidate_status"][sibling.candidate_id] = "BLOCKED_NOT_EXECUTED"
                self._save_scope(state)
                return {"status": "SCOPE_INCOMPLETE", "candidate_status": dict(state["candidate_status"]),
                        "child_result": rows[0]}
            after = self.sidecar.get_candidate(child.candidate_id)
            if not after or after.get("status") != "CLOSED_ADMITTED":
                raise ExecutorBlocked("runtime completion lacks terminal Sidecar state")
            state["candidate_status"][child.candidate_id] = "COMPLETED"
            state["current_candidate_id"] = None
            state["phase"] = "CHILD_TERMINAL"
            self._save_scope(state)
            if self.refresh_history().get("valid") is not True:
                raise ExecutorBlocked("authoritative HISTORY refresh failed after terminal child")
        return self._complete_scope(prepared, state)

    def _complete_scope(self, prepared: list[PreparedCandidate], state: dict[str, Any]) -> dict[str, Any]:
        if any(state["candidate_status"].get(c.candidate_id) != "COMPLETED" for c in prepared):
            state["phase"] = "SCOPE_INCOMPLETE"
            self._save_scope(state)
            return {"status": "SCOPE_INCOMPLETE", "candidate_status": dict(state["candidate_status"])}
        check = self.inspect_scope(handoff_id=state["handoff_id"], transition_ids=list(state["transitions"].values()))
        final_head = self.refresh_history()
        if (check.get("hopper_empty") is not True or check.get("children_terminal") is not True
                or check.get("unresolved_effects_empty") is not True
                or final_head.get("valid") is not True or final_head.get("authoritative") is not True
                or final_head.get("independently_refreshed") is not True or not self.verify_final_history()):
            state["phase"] = "SCOPE_INCOMPLETE"
            self._save_scope(state)
            return {"status": "SCOPE_INCOMPLETE", "candidate_status": dict(state["candidate_status"]),
                    "final_head": final_head, "scope_inspection": check}
        state["phase"] = "SCOPE_COMPLETE"
        state["final_head"] = {k: final_head[k] for k in ("head_hash", "sequence") if k in final_head}
        self._save_scope(state)
        return {"status": "SCOPE_COMPLETE", "handoff_id": state["handoff_id"],
                "candidate_status": dict(state["candidate_status"]), "final_head": state["final_head"]}

    def status(self, handoff_id: str) -> dict[str, Any]:
        state = self._load_scope(handoff_id)
        return {"handoff_id": handoff_id, "phase": state["phase"],
                "candidate_status": dict(state["candidate_status"]),
                "current_candidate_id": state.get("current_candidate_id"),
                "transitions": dict(state.get("transitions", {}))}

    def recover(self, handoff_id: str) -> dict[str, Any]:
        state = self._load_scope(handoff_id)
        if not state.get("current_candidate_id"):
            return {"status": state["phase"], "handoff_id": handoff_id}
        transition_id = state["transitions"][state["current_candidate_id"]]
        checkpoint_path = pending_effect_path(self.transactions_root, handoff_id, transition_id, "checkpoint.json")
        checkpoint, intent = self._load_checkpoint(checkpoint_path)
        persisted_path = related_effect_path(checkpoint_path, "verified-readback.json")
        persisted = self.store.get(persisted_path)
        if persisted is not None:
            try:
                return self.resume(checkpoint_path, persisted, sha256_ref(persisted))
            except ExecutorBlocked:
                return {"status": "UNRESOLVED_HOST_EFFECT", "handoff_id": handoff_id,
                        "transition_id": transition_id, "reason": "persisted readback is invalid"}
        if self.observe_effect is None:
            return {"status": "UNRESOLVED_HOST_EFFECT", "handoff_id": handoff_id,
                    "transition_id": transition_id, "reason": "no authoritative effect observer is available"}
        observation = self.observe_effect(intent)
        if isinstance(observation, dict) and observation.get("authoritative_absence") is True:
            try:
                self._verify_absence(intent, observation)
            except ExecutorBlocked:
                return {"status": "UNRESOLVED_HOST_EFFECT", "handoff_id": handoff_id,
                        "transition_id": transition_id, "reason": "authoritative absence is not bound to exact effect"}
            return {"status": "SAFE_TO_REDISPATCH_SAME_EFFECT", "checkpoint_path": checkpoint_path,
                    "transition_id": checkpoint["transition_id"], "effect_id": checkpoint["effect_id"],
                    "absence": observation}
        if isinstance(observation, dict) and observation.get("schema") == READBACK_SCHEMA:
            return {"status": "UNRESOLVED_HOST_EFFECT", "handoff_id": handoff_id,
                    "transition_id": transition_id,
                    "reason": "Bridge readback observation is not durably persisted"}
        return {"status": "UNRESOLVED_HOST_EFFECT", "handoff_id": handoff_id,
                "transition_id": transition_id, "reason": "authoritative outcome not established"}


# Scope of state that is explicitly operational. Candidate interpretation,
# history_record, and semantic coverage are intentionally absent.
