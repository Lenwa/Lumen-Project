"""Strict deterministic wire objects owned by the Coupling boundary."""

from dataclasses import asdict, dataclass, fields
from datetime import datetime, timedelta
import json
import re
from pathlib import Path


from tam.trust import TrustError, require_canonical_utc

from .identity import canonical_json


SCHEMA_DIR = Path(__file__).resolve().parents[1] / "schemas"


class WireError(ValueError):
    pass


def _validate_bundled_schema(value, schema, *, ignored_patterns=()):
    """Validate the fixed local wire-schema subset without runtime dependencies.

    These schemas deliberately use only object/array/string/null, required and
    additionalProperties, minLength/minItems, enum/const, and regex patterns.
    Keeping this small validator here makes the production wire boundary usable
    with Python's standard library alone.
    """
    def reject(message):
        raise WireError(message)

    if schema.get("type") == "object":
        if not isinstance(value, dict):
            reject("wire value must be an object")
        required = set(schema.get("required", ()))
        if not required <= set(value):
            reject("wire object is missing required fields")
        if schema.get("additionalProperties") is False and set(value) - set(schema.get("properties", {})):
            reject("wire object has unknown fields")
        for name, item in value.items():
            rule = schema.get("properties", {}).get(name)
            if rule is not None:
                _validate_bundled_schema(item, rule, ignored_patterns=ignored_patterns)
        return
    types = schema.get("type")
    types = [types] if isinstance(types, str) else types
    if types:
        good = False
        for kind in types:
            if kind == "string" and isinstance(value, str): good = True
            elif kind == "null" and value is None: good = True
            elif kind == "object" and isinstance(value, dict): good = True
            elif kind == "array" and isinstance(value, list): good = True
        if not good:
            reject("wire value has an invalid JSON type")
    if "const" in schema and value != schema["const"]:
        reject("wire value differs from required constant")
    if "enum" in schema and value not in schema["enum"]:
        reject("wire value is outside its allowed values")
    if isinstance(value, str):
        if len(value) < schema.get("minLength", 0): reject("wire string is too short")
        pattern = schema.get("pattern")
        if pattern and pattern not in ignored_patterns and re.fullmatch(pattern, value) is None:
            reject("wire string does not match its required pattern")
    if isinstance(value, list):
        if len(value) < schema.get("minItems", 0): reject("wire array is too short")
        item_schema = schema.get("items")
        if item_schema:
            for item in value:
                _validate_bundled_schema(item, item_schema, ignored_patterns=ignored_patterns)


_LEGACY_UTC_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{6})?(?:Z|\+00:00)$"
)


@dataclass(frozen=True)
class SealedLegacyWireView:
    """Read-only inspection result for a byte-sealed predecessor wire object.

    This deliberately does not inherit StrictWire and exposes no serialize method,
    so predecessor-tolerant parsing cannot create a current authoritative wire object.
    """
    wire_type: str
    raw: str

    def to_dict(self):
        return json.loads(self.raw)


def _require_sealed_legacy_utc_timestamp(value: str, field: str) -> None:
    if not isinstance(value, str) or not _LEGACY_UTC_RE.fullmatch(value):
        raise WireError(f"{field} is not an accepted sealed predecessor UTC timestamp")
    probe = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(probe)
    except ValueError as exc:
        raise WireError(f"{field} is not an accepted sealed predecessor UTC timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise WireError(f"{field} is not UTC")


def _require_canonical_timestamp(value: str, field: str) -> None:
    try:
        require_canonical_utc(value, field)
    except (TrustError, ValueError, TypeError) as exc:
        raise WireError(f"{field} must use canonical UTC form YYYY-MM-DDTHH:MM:SS.ffffffZ") from exc


class StrictWire:
    schema_file = None
    legacy_timestamp_fields = ()

    def to_dict(self):
        return asdict(self)

    def serialize(self):
        value = self.to_dict()
        self.semantic_validate()
        schema = json.loads((SCHEMA_DIR / self.schema_file).read_text(encoding="utf-8"))
        _validate_bundled_schema(value, schema)
        return canonical_json(value)

    def semantic_validate(self):
        return None

    @classmethod
    def deserialize(cls, raw):
        try:
            value = json.loads(raw)
        except (TypeError, json.JSONDecodeError) as exc:
            raise WireError("invalid JSON") from exc
        allowed = {field.name for field in fields(cls)}
        if not isinstance(value, dict) or set(value) != allowed:
            raise WireError("unknown or missing wire fields")
        obj = cls(**value)
        if obj.serialize() != raw:
            raise WireError("non-canonical wire encoding")
        return obj

    @classmethod
    def deserialize_sealed_legacy(cls, raw):
        """Inspect an immutable predecessor wire without weakening current ingress.

        The original bytes must already be canonical JSON and satisfy every current
        structural/schema constraint except the newer canonical-Z timestamp spelling.
        Only historically accepted UTC spellings are tolerated. The return type is a
        SealedLegacyWireView, not ``cls``, and therefore cannot be serialized into a
        current authoritative wire object.
        """
        if not cls.legacy_timestamp_fields:
            raise WireError(f"{cls.__name__} has no predecessor timestamp compatibility surface")
        try:
            value = json.loads(raw)
        except (TypeError, json.JSONDecodeError) as exc:
            raise WireError("invalid JSON") from exc
        allowed = {field.name for field in fields(cls)}
        if not isinstance(value, dict) or set(value) != allowed:
            raise WireError("unknown or missing wire fields")
        if canonical_json(value) != raw:
            raise WireError("non-canonical sealed predecessor wire encoding")

        schema = json.loads((SCHEMA_DIR / cls.schema_file).read_text(encoding="utf-8"))
        ignored_patterns = tuple(schema.get("properties", {}).get(name, {}).get("pattern")
                                 for name in cls.legacy_timestamp_fields)
        _validate_bundled_schema(value, schema, ignored_patterns=ignored_patterns)
        for field_name in cls.legacy_timestamp_fields:
            _require_sealed_legacy_utc_timestamp(value[field_name], field_name)
        return SealedLegacyWireView(cls.__name__, raw)


@dataclass(frozen=True)
class VerifiedHandoff(StrictWire):
    schema_file = "VerifiedHandoff.schema.json"
    legacy_timestamp_fields = ("created_at",)
    source_schema: str
    source_version: str
    transition_id: str
    candidate_id: str
    semantic_identity: str
    transition_kind: str
    payload: dict
    payload_digest: str
    source_ref: str
    source_hash: str
    trigger_class: str
    created_at: str
    correlation_id: str

    def semantic_validate(self):
        _require_canonical_timestamp(self.created_at, "created_at")


@dataclass(frozen=True)
class NormalizedEvidence(StrictWire):
    schema_file = "NormalizedEvidence.schema.json"
    legacy_timestamp_fields = ("normalized_at",)
    evidence_id: str
    transition_id: str
    candidate_id: str
    origin_ref: str
    origin_hash: str
    payload_digest: str
    contribution_id: str
    normalized_at: str

    def semantic_validate(self):
        _require_canonical_timestamp(self.normalized_at, "normalized_at")


@dataclass(frozen=True)
class RouteDecision(StrictWire):
    schema_file = "RouteDecision.schema.json"
    route_decision_id: str
    transition_id: str
    requested_hint: str
    classified_route: str
    destination_instance_ref: str
    policy_id: str
    disposition: str
    reason_codes: list


@dataclass(frozen=True)
class DestinationResult(StrictWire):
    schema_file = "DestinationResult.schema.json"
    destination_result_id: str
    transition_id: str
    effect_id: str
    authorization_id: str
    attempt_id: str
    destination_instance_ref: str
    precondition_digest: str
    transaction_ref: str
    finality: str
    evidence_ref: str


@dataclass(frozen=True)
class ReconciliationEnvelope(StrictWire):
    schema_file = "ReconciliationEnvelope.schema.json"
    legacy_timestamp_fields = ("reconciled_at",)
    reconciliation_id: str
    transition_id: str
    effect_id: str | None
    attempt_id: str | None
    destination_result_id: str | None
    governance_state: str
    reason_codes: list
    reconciled_at: str

    def semantic_validate(self):
        _require_canonical_timestamp(self.reconciled_at, "reconciled_at")


@dataclass(frozen=True)
class SidecarCompletion(StrictWire):
    schema_file = "SidecarCompletion.schema.json"
    legacy_timestamp_fields = ("observed_at",)
    completion_id: str
    transition_id: str
    payload_digest: str
    downstream_result: str
    reconciliation_id: str
    lifecycle_event_id: str
    observed_at: str

    def semantic_validate(self):
        _require_canonical_timestamp(self.observed_at, "observed_at")


WIRE_TYPES = (VerifiedHandoff, NormalizedEvidence, RouteDecision, DestinationResult,
              ReconciliationEnvelope, SidecarCompletion)
