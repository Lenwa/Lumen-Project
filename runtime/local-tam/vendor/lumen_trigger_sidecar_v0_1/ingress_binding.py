"""Deterministic Trigger-egress candidate binding for Lumen Sidecar v0.1.2.

Semantic Continuity Review may create a NominationDraft, but only a verified
BoundNomination may cross into Sidecar. The mandatory byte-level integrity
object is the exact candidate interpretation emitted by Continuity Review.
Exact source-byte bindings remain valuable provenance when available, but lack
of exact transcript capture is not itself an ingress failure when Continuity
Review directly inspected the source and attested reasonable grounding.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Optional, Protocol

from .hashing import canonical_json

MANIFEST_SCHEMA_V1 = "LUMEN-EVIDENCE-MANIFEST-1"
MANIFEST_SCHEMA = "LUMEN-EVIDENCE-MANIFEST-2"
BOUND_SCHEMA = "LUMEN-BOUND-NOMINATION-1"
BINDING_METADATA_KEY = "_lumen_ingress_binding"
MAX_MANIFEST_BYTES = 262_144
MAX_RANGE_BYTES = 1_048_576

GROUNDING_BASIS = "REASONABLY_GROUNDED"
SOURCE_CAPTURE_EXACT = "EXACT_BINDINGS_AVAILABLE"
SOURCE_CAPTURE_VISIBLE = "VISIBLE_NOT_BYTE_CAPTURED"


class IngressBindingError(RuntimeError):
    """Base Trigger-egress binding failure."""


class IngressBindingRequiredError(IngressBindingError):
    """A raw semantic nomination attempted to enter Sidecar."""


class IngressBindingStaleError(IngressBindingError):
    """A previously bound nomination is no longer fresh."""


class IngressBindingSourceError(IngressBindingError):
    """A durable evidence reference cannot be resolved or hash-verified."""


class IngressBindingGroundingError(IngressBindingError):
    """Continuity Review did not attest the minimum semantic-grounding threshold."""


class IngressPayloadMismatchError(IngressBindingError):
    """The post-review admission payload no longer matches the frozen binding."""


class EvidenceResolver(Protocol):
    def resolve(self, source_ref: str) -> bytes: ...


def sha256_ref(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def text_sha256(value: str) -> str:
    return sha256_ref(value.encode("utf-8"))


def candidate_bytes(draft: "NominationDraft") -> bytes:
    """Exact UTF-8 bytes of the Continuity Review candidate interpretation."""
    return draft.evidence_summary.encode("utf-8")


def candidate_sha256(draft: "NominationDraft") -> str:
    return sha256_ref(candidate_bytes(draft))


def _parse_time(value: str, field_name: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise IngressBindingError(f"{field_name} must be a nonempty RFC3339 timestamp")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise IngressBindingError(f"{field_name} is not a valid RFC3339 timestamp") from exc
    if dt.tzinfo is None:
        raise IngressBindingError(f"{field_name} must be timezone-aware")
    return dt.astimezone(timezone.utc)


def _now_utc(now: Optional[datetime]) -> datetime:
    dt = now or datetime.now(timezone.utc)
    if dt.tzinfo is None:
        raise IngressBindingError("binding clock must be timezone-aware")
    return dt.astimezone(timezone.utc)


def _canonical_time(value: str | datetime, field_name: str) -> str:
    text = value if isinstance(value, str) else value.isoformat()
    return _parse_time(text, field_name).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _resolve(resolver: EvidenceResolver | Callable[[str], bytes], source_ref: str) -> bytes:
    try:
        raw = resolver.resolve(source_ref) if hasattr(resolver, "resolve") else resolver(source_ref)
    except Exception as exc:
        raise IngressBindingSourceError(f"unresolvable durable source_ref: {source_ref}") from exc
    if not isinstance(raw, (bytes, bytearray)):
        raise IngressBindingSourceError(f"resolver returned non-bytes for {source_ref}")
    return bytes(raw)


def _is_sha256(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", value) is not None


@dataclass(frozen=True)
class NominationDraft:
    candidate_id: str
    semantic_identity: str
    trigger_class: Any
    # Historical field name retained for wire/storage compatibility. At Trigger
    # egress this field MUST contain the exact candidate interpretation emitted
    # by Continuity Review; it is not a regenerated source summary.
    evidence_summary: str
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        from .enums import TriggerClass
        for name in ("candidate_id", "semantic_identity", "evidence_summary"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} is required")
        if not isinstance(self.trigger_class, TriggerClass):
            raise TypeError("trigger_class must be TriggerClass")
        if not isinstance(self.metadata, Mapping):
            raise TypeError("metadata must be a mapping")
        if BINDING_METADATA_KEY in self.metadata:
            raise ValueError("reserved ingress binding metadata key is not caller-controlled")

    @property
    def candidate_interpretation(self) -> str:
        return self.evidence_summary

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": self.candidate_id,
            "semantic_identity": self.semantic_identity,
            "trigger_class": self.trigger_class.value,
            "evidence_summary": self.evidence_summary,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class BoundNomination:
    draft: NominationDraft
    manifest_ref: str
    manifest_hash: str
    bound_at: str
    expires_at: str
    binding_digest: str

    def __post_init__(self) -> None:
        if not isinstance(self.draft, NominationDraft):
            raise TypeError("BoundNomination requires NominationDraft")
        if not isinstance(self.manifest_ref, str) or not self.manifest_ref.strip():
            raise ValueError("manifest_ref is required")
        if not _is_sha256(self.manifest_hash):
            raise ValueError("manifest_hash must be sha256:<64hex>")
        if not _is_sha256(self.binding_digest):
            raise ValueError("binding_digest must be sha256:<64hex>")
        _parse_time(self.bound_at, "bound_at")
        _parse_time(self.expires_at, "expires_at")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": BOUND_SCHEMA,
            "draft": self.draft.to_dict(),
            "manifest_ref": self.manifest_ref,
            "manifest_hash": self.manifest_hash,
            "bound_at": self.bound_at,
            "expires_at": self.expires_at,
            "binding_digest": self.binding_digest,
        }


def _binding_projection(*, draft: NominationDraft, manifest_ref: str, manifest_hash: str,
                        bound_at: str, expires_at: str) -> dict[str, Any]:
    return {
        "schema": BOUND_SCHEMA,
        "draft": draft.to_dict(),
        "manifest_ref": manifest_ref,
        "manifest_hash": manifest_hash,
        "bound_at": bound_at,
        "expires_at": expires_at,
    }


def _manifest_from_bytes(raw: bytes) -> dict[str, Any]:
    if len(raw) > MAX_MANIFEST_BYTES:
        raise IngressBindingSourceError("evidence manifest exceeds serialized-byte limit")
    try:
        text = raw.decode("utf-8")
        obj = json.loads(text)
    except Exception as exc:
        raise IngressBindingSourceError("evidence manifest is not valid UTF-8 JSON") from exc
    if not isinstance(obj, dict):
        raise IngressBindingSourceError("evidence manifest must be a JSON object")
    canonical = canonical_json(obj).encode("utf-8")
    if raw != canonical:
        raise IngressBindingSourceError("evidence manifest bytes are not canonical JSON")
    return obj


def _validate_common_identity(manifest: dict[str, Any], draft: NominationDraft, *, now: datetime) -> str:
    if manifest["candidate_id"] != draft.candidate_id:
        raise IngressBindingSourceError("manifest candidate_id does not match nomination draft")
    if manifest["semantic_identity"] != draft.semantic_identity:
        raise IngressBindingSourceError("manifest semantic_identity does not match nomination draft")
    if manifest["trigger_class"] != draft.trigger_class.value:
        raise IngressBindingSourceError("manifest trigger_class does not match nomination draft")
    source_id = manifest.get("manifest_source_id")
    if not isinstance(source_id, str) or re.fullmatch(r"SRC-\d{3,}", source_id) is None:
        raise IngressBindingSourceError("manifest_source_id must be canonical SRC identifier")
    created = _parse_time(manifest["created_at"], "manifest.created_at")
    expires = _parse_time(manifest["expires_at"], "manifest.expires_at")
    if expires <= created:
        raise IngressBindingSourceError("manifest expires_at must be after created_at")
    if now < created:
        raise IngressBindingSourceError("manifest is not yet valid")
    if now >= expires:
        raise IngressBindingStaleError("evidence manifest is expired")
    return source_id


def _validate_source_bindings(bindings: Any, manifest_source_id: str, *, require_primary: bool) -> None:
    if not isinstance(bindings, list):
        raise IngressBindingSourceError("evidence manifest source_bindings must be a list")
    if require_primary and not bindings:
        raise IngressBindingSourceError("exact source capture status requires source_bindings")
    seen: set[str] = set()
    primary_count = 0
    for binding in bindings:
        if not isinstance(binding, dict) or set(binding) != {"source_id", "source_ref", "source_hash", "role", "ranges"}:
            raise IngressBindingSourceError("evidence manifest source binding malformed")
        sid = binding.get("source_id")
        if not isinstance(sid, str) or re.fullmatch(r"SRC-\d{3,}", sid) is None or sid in seen:
            raise IngressBindingSourceError("evidence manifest source_id invalid or duplicated")
        if sid == manifest_source_id:
            raise IngressBindingSourceError("manifest source id cannot collide with underlying evidence source")
        seen.add(sid)
        if not isinstance(binding.get("source_ref"), str) or not binding["source_ref"].strip():
            raise IngressBindingSourceError("evidence source_ref missing")
        if not _is_sha256(binding.get("source_hash")):
            raise IngressBindingSourceError("evidence source_hash malformed")
        role = binding.get("role")
        if role not in {"PRIMARY_SEMANTIC_SUPPORT", "SUPPORTING", "IMPLEMENTATION_EVIDENCE", "AUDIT_EVIDENCE"}:
            raise IngressBindingSourceError("evidence source role invalid")
        if role == "PRIMARY_SEMANTIC_SUPPORT":
            primary_count += 1
        ranges = binding.get("ranges")
        if not isinstance(ranges, list) or not ranges:
            raise IngressBindingSourceError("bound evidence source requires at least one byte range")
        for r in ranges:
            if not isinstance(r, dict) or set(r) != {"start", "end", "sha256"}:
                raise IngressBindingSourceError("evidence byte range malformed")
            start, end = r.get("start"), r.get("end")
            if not isinstance(start, int) or not isinstance(end, int) or start < 0 or end <= start:
                raise IngressBindingSourceError("evidence byte range bounds invalid")
            if end - start > MAX_RANGE_BYTES:
                raise IngressBindingSourceError("evidence byte range exceeds serialized-byte policy limit")
            if not _is_sha256(r.get("sha256")):
                raise IngressBindingSourceError("evidence byte range hash malformed")
    if require_primary and primary_count == 0:
        raise IngressBindingSourceError("exact source capture status requires PRIMARY_SEMANTIC_SUPPORT")


def _validate_manifest_v1(manifest: dict[str, Any], draft: NominationDraft, *, now: datetime) -> None:
    """Compatibility verifier for already-bound v0.3.10 nominations."""
    required = {
        "schema", "manifest_source_id", "candidate_id", "semantic_identity", "trigger_class",
        "evidence_summary_hash", "created_at", "expires_at", "source_bindings",
    }
    if set(manifest) != required:
        raise IngressBindingSourceError("legacy evidence manifest shape mismatch")
    source_id = _validate_common_identity(manifest, draft, now=now)
    if manifest["evidence_summary_hash"] != text_sha256(draft.evidence_summary):
        raise IngressBindingSourceError("legacy manifest candidate binding mismatch")
    _validate_source_bindings(manifest.get("source_bindings"), source_id, require_primary=True)


def _validate_manifest_v2(manifest: dict[str, Any], draft: NominationDraft, *, now: datetime) -> None:
    required = {
        "schema", "manifest_source_id", "candidate_id", "semantic_identity", "trigger_class",
        "candidate_interpretation_hash", "candidate_interpretation_bytes", "created_at", "expires_at",
        "grounding_attestation", "provenance_limitations", "source_bindings",
    }
    if set(manifest) != required:
        raise IngressBindingSourceError("candidate-binding manifest shape mismatch")
    for field_name in ("created_at", "expires_at"):
        value = manifest.get(field_name)
        if _canonical_time(value, f"manifest.{field_name}") != value:
            raise IngressBindingSourceError(
                f"manifest.{field_name} must use canonical UTC form YYYY-MM-DDTHH:MM:SS.ffffffZ"
            )
    source_id = _validate_common_identity(manifest, draft, now=now)
    expected_bytes = candidate_bytes(draft)
    if manifest["candidate_interpretation_hash"] != sha256_ref(expected_bytes):
        raise IngressBindingSourceError("manifest candidate interpretation hash mismatch")
    if manifest["candidate_interpretation_bytes"] != len(expected_bytes):
        raise IngressBindingSourceError("manifest candidate interpretation byte length mismatch")

    grounding = manifest.get("grounding_attestation")
    required_grounding = {
        "source_inspected", "semantic_basis", "material_fabrication",
        "unacknowledged_material_contradiction", "source_capture_status",
    }
    if not isinstance(grounding, dict) or set(grounding) != required_grounding:
        raise IngressBindingGroundingError("grounding attestation shape mismatch")
    if grounding.get("source_inspected") is not True:
        raise IngressBindingGroundingError("Continuity Review did not attest direct source inspection")
    if grounding.get("semantic_basis") != GROUNDING_BASIS:
        raise IngressBindingGroundingError("candidate lacks reasonable semantic-basis attestation")
    if grounding.get("material_fabrication") is not False:
        raise IngressBindingGroundingError("candidate is materially fabricated relative to reviewed material")
    if grounding.get("unacknowledged_material_contradiction") is not False:
        raise IngressBindingGroundingError("candidate materially contradicts reviewed material without acknowledgement")
    capture_status = grounding.get("source_capture_status")
    if capture_status not in {SOURCE_CAPTURE_EXACT, SOURCE_CAPTURE_VISIBLE}:
        raise IngressBindingGroundingError("source_capture_status is invalid")

    limitations = manifest.get("provenance_limitations")
    if not isinstance(limitations, list) or any(not isinstance(x, str) or not x.strip() for x in limitations):
        raise IngressBindingGroundingError("provenance_limitations must be a list of nonempty strings")
    if capture_status == SOURCE_CAPTURE_VISIBLE and not limitations:
        raise IngressBindingGroundingError("missing exact source capture must be recorded as a provenance limitation")

    _validate_source_bindings(
        manifest.get("source_bindings"), source_id,
        require_primary=(capture_status == SOURCE_CAPTURE_EXACT),
    )


def _validate_manifest_shape(manifest: dict[str, Any], draft: NominationDraft, *, now: datetime) -> None:
    schema = manifest.get("schema")
    if schema == MANIFEST_SCHEMA_V1:
        _validate_manifest_v1(manifest, draft, now=now)
        return
    if schema == MANIFEST_SCHEMA:
        _validate_manifest_v2(manifest, draft, now=now)
        return
    raise IngressBindingSourceError("evidence manifest schema mismatch")


def _verify_manifest_sources(manifest: dict[str, Any], resolver: EvidenceResolver | Callable[[str], bytes]) -> None:
    for binding in manifest["source_bindings"]:
        raw = _resolve(resolver, binding["source_ref"])
        if sha256_ref(raw) != binding["source_hash"]:
            raise IngressBindingSourceError(f"source hash mismatch: {binding['source_ref']}")
        for r in binding["ranges"]:
            if r["end"] > len(raw):
                raise IngressBindingSourceError(f"evidence range exceeds source length: {binding['source_ref']}")
            if sha256_ref(raw[r["start"]:r["end"]]) != r["sha256"]:
                raise IngressBindingSourceError(f"evidence range hash mismatch: {binding['source_ref']}")


def resolve_and_verify_manifest(*, draft: NominationDraft, manifest_ref: str, manifest_hash: str,
                                resolver: EvidenceResolver | Callable[[str], bytes],
                                now: Optional[datetime] = None) -> dict[str, Any]:
    clock = _now_utc(now)
    raw = _resolve(resolver, manifest_ref)
    if sha256_ref(raw) != manifest_hash:
        raise IngressBindingSourceError("manifest hash mismatch")
    manifest = _manifest_from_bytes(raw)
    _validate_manifest_shape(manifest, draft, now=clock)
    _verify_manifest_sources(manifest, resolver)
    return manifest


def bind_nomination(*, draft: NominationDraft, manifest_ref: str, manifest_hash: str,
                    resolver: EvidenceResolver | Callable[[str], bytes],
                    now: Optional[datetime] = None) -> BoundNomination:
    clock = _now_utc(now)
    manifest = resolve_and_verify_manifest(
        draft=draft, manifest_ref=manifest_ref, manifest_hash=manifest_hash,
        resolver=resolver, now=clock,
    )
    bound_at = _canonical_time(clock, "bound_at")
    expires_at = _canonical_time(manifest["expires_at"], "manifest.expires_at")
    projection = _binding_projection(
        draft=draft, manifest_ref=manifest_ref, manifest_hash=manifest_hash,
        bound_at=bound_at, expires_at=expires_at,
    )
    return BoundNomination(
        draft=draft,
        manifest_ref=manifest_ref,
        manifest_hash=manifest_hash,
        bound_at=bound_at,
        expires_at=expires_at,
        binding_digest=sha256_ref(canonical_json(projection).encode("utf-8")),
    )


def verify_bound_nomination(bound: BoundNomination, *, resolver: EvidenceResolver | Callable[[str], bytes],
                            now: Optional[datetime] = None) -> tuple[dict[str, Any], dict[str, Any]]:
    if not isinstance(bound, BoundNomination):
        raise IngressBindingRequiredError("Sidecar requires BoundNomination")
    clock = _now_utc(now)
    bound_at = _parse_time(bound.bound_at, "bound_at")
    expires = _parse_time(bound.expires_at, "expires_at")
    if clock < bound_at:
        raise IngressBindingError("bound nomination is not yet valid")
    if clock >= expires:
        raise IngressBindingStaleError("bound nomination is stale/unconsumed")
    expected = sha256_ref(canonical_json(_binding_projection(
        draft=bound.draft, manifest_ref=bound.manifest_ref, manifest_hash=bound.manifest_hash,
        bound_at=bound.bound_at, expires_at=bound.expires_at,
    )).encode("utf-8"))
    if expected != bound.binding_digest:
        raise IngressBindingError("bound nomination digest mismatch")
    manifest = resolve_and_verify_manifest(
        draft=bound.draft, manifest_ref=bound.manifest_ref, manifest_hash=bound.manifest_hash,
        resolver=resolver, now=clock,
    )
    if _parse_time(manifest["expires_at"], "manifest.expires_at") != expires:
        raise IngressBindingError("bound nomination expiry does not equal manifest expiry")
    metadata = {
        "bound_nomination": bound.to_dict(),
        "evidence_manifest": manifest,
    }
    return metadata, manifest


def binding_metadata_from_candidate(candidate: Mapping[str, Any]) -> dict[str, Any]:
    try:
        metadata = json.loads(candidate["metadata_json"])
    except Exception as exc:
        raise IngressBindingError("candidate binding metadata is malformed") from exc
    if not isinstance(metadata, dict) or BINDING_METADATA_KEY not in metadata:
        raise IngressBindingRequiredError("candidate lacks verified ingress binding metadata")
    binding = metadata[BINDING_METADATA_KEY]
    if not isinstance(binding, dict) or set(binding) != {"bound_nomination", "evidence_manifest"}:
        raise IngressBindingError("candidate binding metadata shape mismatch")
    return binding


def bound_from_dict(obj: Mapping[str, Any]) -> BoundNomination:
    if not isinstance(obj, Mapping) or obj.get("schema") != BOUND_SCHEMA:
        raise IngressBindingError("bound nomination schema mismatch")
    draft_obj = obj.get("draft")
    if not isinstance(draft_obj, Mapping):
        raise IngressBindingError("bound nomination draft missing")
    from .enums import TriggerClass
    draft = NominationDraft(
        candidate_id=draft_obj.get("candidate_id"),
        semantic_identity=draft_obj.get("semantic_identity"),
        trigger_class=TriggerClass(draft_obj.get("trigger_class")),
        evidence_summary=draft_obj.get("evidence_summary"),
        metadata=draft_obj.get("metadata") or {},
    )
    return BoundNomination(
        draft=draft,
        manifest_ref=obj.get("manifest_ref"),
        manifest_hash=obj.get("manifest_hash"),
        bound_at=obj.get("bound_at"),
        expires_at=obj.get("expires_at"),
        binding_digest=obj.get("binding_digest"),
    )


def verify_persisted_candidate_binding(candidate: Mapping[str, Any], *,
                                       resolver: EvidenceResolver | Callable[[str], bytes],
                                       now: Optional[datetime] = None) -> dict[str, Any]:
    binding = binding_metadata_from_candidate(candidate)
    bound = bound_from_dict(binding["bound_nomination"])
    metadata, manifest = verify_bound_nomination(bound, resolver=resolver, now=now)
    if canonical_json(metadata["evidence_manifest"]) != canonical_json(binding["evidence_manifest"]):
        raise IngressBindingError("persisted manifest differs from resolved bound manifest")
    if candidate.get("source_ref") != bound.manifest_ref or candidate.get("source_hash") != bound.manifest_hash:
        raise IngressBindingError("candidate primary source does not equal bound manifest")
    return {"bound": bound, "manifest": manifest}


def validate_admission_payload(candidate: Mapping[str, Any], payload: Mapping[str, Any], *,
                               resolver: EvidenceResolver | Callable[[str], bytes],
                               now: Optional[datetime] = None) -> dict[str, Any]:
    verified = verify_persisted_candidate_binding(candidate, resolver=resolver, now=now)
    bound: BoundNomination = verified["bound"]
    manifest: dict[str, Any] = verified["manifest"]
    if not isinstance(payload, Mapping):
        raise IngressPayloadMismatchError("admission payload must be a mapping")
    coverage = payload.get("evidence_coverage")
    if not isinstance(coverage, Mapping):
        raise IngressPayloadMismatchError("bound admission payload requires evidence_coverage")
    expected_manifest_binding = {
        "source_id": manifest["manifest_source_id"],
        "source_ref": bound.manifest_ref,
        "source_hash": bound.manifest_hash,
        "role": "AUDIT_EVIDENCE",
    }
    actual_bindings = coverage.get("source_bindings")
    if not isinstance(actual_bindings, list):
        raise IngressPayloadMismatchError("evidence_coverage.source_bindings missing")
    expected_underlying = [
        {k: b[k] for k in ("source_id", "source_ref", "source_hash", "role")}
        for b in manifest["source_bindings"]
    ]
    expected_by_id = {b["source_id"]: b for b in [expected_manifest_binding, *expected_underlying]}
    try:
        actual_by_id = {b["source_id"]: dict(b) for b in actual_bindings if isinstance(b, Mapping)}
    except Exception as exc:
        raise IngressPayloadMismatchError("evidence source bindings malformed") from exc
    if actual_by_id != expected_by_id:
        raise IngressPayloadMismatchError("admission evidence source bindings differ from frozen manifest")
    if coverage.get("primary_source_id") != manifest["manifest_source_id"]:
        raise IngressPayloadMismatchError("admission primary source id must be the frozen manifest source")
    if coverage.get("primary_source_ref") != bound.manifest_ref or coverage.get("primary_source_hash") != bound.manifest_hash:
        raise IngressPayloadMismatchError("admission primary source identity differs from frozen manifest")
    return verified
