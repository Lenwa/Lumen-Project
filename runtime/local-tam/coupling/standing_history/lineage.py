from __future__ import annotations

import hashlib
import hmac
import json
import secrets
from pathlib import Path
from typing import Any

from tam.models import as_jsonable

from coupling.identity import stable_id


DOMAIN = "LUMEN_HISTORY_INGRESS/v0.3.3"
PIPELINE_VERSION = "0.3.3"
T0_SCHEMA = "LUMEN-HISTORY-T0-1"
RECEIPT_SCHEMA = "LUMEN-HISTORY-LINEAGE-RECEIPT-1"
LINEAGE_SCHEMA = "LUMEN-HISTORY-LINEAGE-1"
BODY_SCHEMA = "LUMEN-HISTORY-JOURNAL-EVENT-3-BODY"
EFFECT_SCHEMA = "LUMEN-HISTORY-EFFECT-2"


class LineageError(ValueError):
    pass


def _validate_json_value(value: Any, *, path: str = "$") -> None:
    if value is None or isinstance(value, (str, bool, int)):
        if isinstance(value, str):
            try:
                value.encode("utf-8", "strict")
            except UnicodeEncodeError as exc:
                raise LineageError(f"invalid Unicode at {path}") from exc
        return
    if isinstance(value, float):
        raise LineageError(f"floating point is forbidden in authority objects at {path}")
    if isinstance(value, list):
        for index, item in enumerate(value):
            _validate_json_value(item, path=f"{path}[{index}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise LineageError(f"non-string object key at {path}")
            _validate_json_value(key, path=f"{path}.<key>")
            _validate_json_value(item, path=f"{path}.{key}")
        return
    raise LineageError(f"unsupported authority value type at {path}: {type(value).__name__}")


def canonical_bytes(value: Any) -> bytes:
    _validate_json_value(value)
    try:
        text = json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        return text.encode("utf-8", "strict")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise LineageError("authority object is not canonically serializable") from exc


def sha256_hex(value: Any) -> str:
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def sha256_ref(value: Any) -> str:
    return "sha256:" + sha256_hex(value)


def _required_exact(value: dict[str, Any], fields: set[str], label: str) -> None:
    if not isinstance(value, dict) or set(value) != fields:
        raise LineageError(f"{label} shape mismatch")


class AdmissionAuthority:
    """Single-process v1 HISTORY ingress/lineage authenticator.

    This is intentionally symmetric. The v1 threat model treats the Lumen authority
    process and its packaged admission material as trusted; independent third-party
    read-only verification is not a requirement.
    """

    def __init__(self, key: bytes, *, key_id: str):
        if not isinstance(key, bytes) or len(key) < 32:
            raise LineageError("HISTORY admission key must contain at least 256 bits")
        if not isinstance(key_id, str) or not key_id:
            raise LineageError("HISTORY admission key identity missing")
        self._key = bytes(key)
        self.key_id = key_id

    @classmethod
    def from_hex_file(cls, path: str | Path, *, key_id: str, expected_sha256: str | None = None):
        path = Path(path)
        try:
            raw = bytes.fromhex(path.read_text(encoding="ascii").strip())
        except Exception as exc:
            raise LineageError("HISTORY admission key material malformed") from exc
        actual = hashlib.sha256(raw).hexdigest()
        if expected_sha256 is not None and actual != expected_sha256:
            raise LineageError("HISTORY admission key digest mismatch")
        return cls(raw, key_id=key_id)

    def _tag(self, body: dict[str, Any]) -> str:
        return hmac.new(self._key, canonical_bytes(body), hashlib.sha256).hexdigest()

    def seal(self, body: dict[str, Any]) -> dict[str, Any]:
        _validate_json_value(body)
        return {
            "body": body,
            "auth": {
                "alg": "HMAC-SHA256",
                "key_id": self.key_id,
                "tag": self._tag(body),
            },
        }

    def verify(self, sealed: dict[str, Any], *, object_type: str) -> dict[str, Any]:
        _required_exact(sealed, {"body", "auth"}, object_type)
        body = sealed["body"]
        auth = sealed["auth"]
        _required_exact(auth, {"alg", "key_id", "tag"}, f"{object_type} auth")
        if auth["alg"] != "HMAC-SHA256" or auth["key_id"] != self.key_id:
            raise LineageError(f"{object_type} authentication authority mismatch")
        if not isinstance(body, dict) or body.get("domain") != DOMAIN or body.get("object_type") != object_type:
            raise LineageError(f"{object_type} domain/type mismatch")
        expected = self._tag(body)
        if not isinstance(auth.get("tag"), str) or not hmac.compare_digest(auth["tag"], expected):
            raise LineageError(f"{object_type} authentication failed")
        return body

    @staticmethod
    def object_digest(sealed: dict[str, Any]) -> str:
        return sha256_ref(sealed)

    @staticmethod
    def _review_binding(handoff) -> dict[str, Any]:
        payload = handoff.payload
        if payload.get("decision") != "ADMIT" or payload.get("admission_basis") != "LUMEN_REVIEW_ADMIT":
            raise LineageError("ingress requires positive Continuity Review admission")
        review = {
            "continuity_review_id": stable_id("continuity-review", handoff.transition_id),
            "transition_id": handoff.transition_id,
            "candidate_id": handoff.candidate_id,
            "semantic_identity": handoff.semantic_identity,
            "transition_kind": handoff.transition_kind,
            "decision": payload.get("decision"),
            "admission_basis": payload.get("admission_basis"),
            "payload_digest": handoff.payload_digest,
            "source_ref": handoff.source_ref,
            "source_hash": handoff.source_hash,
        }
        review["continuity_review_digest"] = sha256_ref(review)
        return review

    @staticmethod
    def _source_binding_projection(*, source_ref: str, source_hash: str, evidence_coverage: dict[str, Any]) -> dict[str, Any]:
        return {
            "primary_source_ref": source_ref,
            "primary_source_hash": source_hash,
            "source_bindings": evidence_coverage.get("source_bindings"),
        }

    @staticmethod
    def candidate_projection_from_parts(*, review: dict[str, Any], candidate_id: str,
                                        semantic_identity: str, payload_identity: str,
                                        source_ref: str, source_hash: str,
                                        history_record: dict[str, Any], evidence_coverage: dict[str, Any],
                                        expected_parent_hash: str, expected_parent_sequence: int,
                                        destination_instance_ref: str) -> dict[str, Any]:
        return {
            "continuity_review_id": review["continuity_review_id"],
            "continuity_review_digest": review["continuity_review_digest"],
            "candidate_id": candidate_id,
            "semantic_identity": semantic_identity,
            "payload_identity": payload_identity,
            "source_ref": source_ref,
            "source_hash": source_hash,
            "history_record": history_record,
            "evidence_coverage": evidence_coverage,
            "expected_parent_hash": expected_parent_hash,
            "expected_parent_sequence": expected_parent_sequence,
            "destination_instance_ref": destination_instance_ref,
        }

    def mint_t0(self, *, handoff, preconditions: dict[str, Any], destination_instance_ref: str) -> dict[str, Any]:
        review = self._review_binding(handoff)
        coverage = dict(handoff.payload["evidence_coverage"])
        candidate_projection = self.candidate_projection_from_parts(
            review=review,
            candidate_id=handoff.candidate_id,
            semantic_identity=handoff.semantic_identity,
            payload_identity=handoff.payload_digest,
            source_ref=handoff.source_ref,
            source_hash=handoff.source_hash,
            history_record=dict(handoff.payload["history_record"]),
            evidence_coverage=coverage,
            expected_parent_hash=preconditions["journal_head_hash"],
            expected_parent_sequence=int(preconditions["journal_head_sequence"]),
            destination_instance_ref=destination_instance_ref,
        )
        candidate_commitment = sha256_ref(candidate_projection)
        source_binding_digest = sha256_ref(self._source_binding_projection(
            source_ref=handoff.source_ref,
            source_hash=handoff.source_hash,
            evidence_coverage=coverage,
        ))
        nonce = secrets.token_hex(16)
        t0_id = stable_id("t0", handoff.transition_id, candidate_commitment, nonce)
        body = {
            "schema": T0_SCHEMA,
            "domain": DOMAIN,
            "object_type": "T0",
            "pipeline_version": PIPELINE_VERSION,
            "key_id": self.key_id,
            "t0_id": t0_id,
            "nonce": nonce,
            "continuity_review": review,
            "candidate_commitment": candidate_commitment,
            "source_binding_digest": source_binding_digest,
            "expected_parent_hash": preconditions["journal_head_hash"],
            "expected_parent_sequence": int(preconditions["journal_head_sequence"]),
            "destination_instance_ref": destination_instance_ref,
        }
        return self.seal(body)

    def sidecar_receipt(self, *, t0: dict[str, Any], handoff) -> dict[str, Any]:
        t0_body = self.verify(t0, object_type="T0")
        review = self._review_binding(handoff)
        if review != t0_body["continuity_review"]:
            raise LineageError("Continuity Review binding changed before Sidecar receipt")
        body = {
            "schema": RECEIPT_SCHEMA,
            "domain": DOMAIN,
            "object_type": "SIDECAR_RECEIPT",
            "stage": "SIDECAR_ADMITTED",
            "t0_id": t0_body["t0_id"],
            "t0_digest": self.object_digest(t0),
            "predecessor_digest": self.object_digest(t0),
            "candidate_commitment": t0_body["candidate_commitment"],
            "destination_instance_ref": t0_body["destination_instance_ref"],
            "decision": "VERIFIED_PERSISTED_CONTINUITY_ADMIT",
        }
        return self.seal(body)

    def coupling_receipt(self, *, t0: dict[str, Any], sidecar_receipt: dict[str, Any],
                         effect_commitment: str) -> dict[str, Any]:
        t0_body = self.verify(t0, object_type="T0")
        side = self.verify(sidecar_receipt, object_type="SIDECAR_RECEIPT")
        if side["t0_id"] != t0_body["t0_id"] or side["predecessor_digest"] != self.object_digest(t0):
            raise LineageError("Sidecar receipt does not descend from T0")
        if side["candidate_commitment"] != t0_body["candidate_commitment"]:
            raise LineageError("Sidecar candidate commitment drift")
        body = {
            "schema": RECEIPT_SCHEMA,
            "domain": DOMAIN,
            "object_type": "COUPLING_RECEIPT",
            "stage": "COUPLING_BOUND",
            "t0_id": t0_body["t0_id"],
            "t0_digest": self.object_digest(t0),
            "predecessor_digest": self.object_digest(sidecar_receipt),
            "candidate_commitment": t0_body["candidate_commitment"],
            "effect_commitment": effect_commitment,
            "destination_instance_ref": t0_body["destination_instance_ref"],
            "decision": "EXACT_HISTORY_BODY_BOUND",
        }
        return self.seal(body)

    def tam_receipt(self, *, t0: dict[str, Any], sidecar_receipt: dict[str, Any],
                    coupling_receipt: dict[str, Any], authorization, authorization_record_digest: str,
                    execution_lease_ref: str, effect_commitment: str) -> dict[str, Any]:
        t0_body = self.verify(t0, object_type="T0")
        side = self.verify(sidecar_receipt, object_type="SIDECAR_RECEIPT")
        coupling = self.verify(coupling_receipt, object_type="COUPLING_RECEIPT")
        if side["t0_id"] != t0_body["t0_id"]:
            raise LineageError("Sidecar/T0 identity mismatch")
        if coupling["t0_id"] != t0_body["t0_id"] or coupling["predecessor_digest"] != self.object_digest(sidecar_receipt):
            raise LineageError("Coupling receipt predecessor mismatch")
        if coupling["effect_commitment"] != effect_commitment:
            raise LineageError("Coupling effect commitment mismatch")
        auth = as_jsonable(authorization)
        body = {
            "schema": RECEIPT_SCHEMA,
            "domain": DOMAIN,
            "object_type": "TAM_RECEIPT",
            "stage": "TAM_AUTHORIZED",
            "t0_id": t0_body["t0_id"],
            "t0_digest": self.object_digest(t0),
            "predecessor_digest": self.object_digest(coupling_receipt),
            "candidate_commitment": t0_body["candidate_commitment"],
            "effect_commitment": effect_commitment,
            "destination_instance_ref": t0_body["destination_instance_ref"],
            "authorization_id": auth["authorization_id"],
            "authorization_record_digest": authorization_record_digest,
            "execution_lease_ref": execution_lease_ref,
            "decision": "EXECUTION_LEASE_CLAIMED_FOR_EXACT_EFFECT",
        }
        return self.seal(body)

    def verify_precommit_lineage(self, *, body: dict[str, Any], precommit: dict[str, Any]) -> dict[str, Any]:
        _required_exact(precommit, {"schema", "t0", "sidecar_receipt", "coupling_receipt", "effect_commitment"}, "precommit lineage")
        if precommit["schema"] != LINEAGE_SCHEMA:
            raise LineageError("precommit lineage schema mismatch")
        t0 = precommit["t0"]
        side = precommit["sidecar_receipt"]
        coupling = precommit["coupling_receipt"]
        t0_body = self.verify(t0, object_type="T0")
        side_body = self.verify(side, object_type="SIDECAR_RECEIPT")
        coupling_body = self.verify(coupling, object_type="COUPLING_RECEIPT")
        effect_commitment = sha256_ref(body)
        if precommit["effect_commitment"] != effect_commitment or coupling_body["effect_commitment"] != effect_commitment:
            raise LineageError("precommit effect commitment mismatch")
        if side_body["predecessor_digest"] != self.object_digest(t0):
            raise LineageError("Sidecar predecessor digest mismatch")
        if coupling_body["predecessor_digest"] != self.object_digest(side):
            raise LineageError("Coupling predecessor digest mismatch")
        if not (side_body["t0_id"] == coupling_body["t0_id"] == t0_body["t0_id"]):
            raise LineageError("precommit lineage T0 identity mismatch")
        if not (side_body["candidate_commitment"] == coupling_body["candidate_commitment"] == t0_body["candidate_commitment"]):
            raise LineageError("precommit candidate commitment mismatch")
        return t0_body

    def verify_event_lineage(self, *, body: dict[str, Any], lineage: dict[str, Any]) -> dict[str, Any]:
        _required_exact(lineage, {"schema", "t0", "sidecar_receipt", "coupling_receipt", "tam_receipt", "effect_commitment"}, "event lineage")
        precommit = {
            "schema": lineage["schema"],
            "t0": lineage["t0"],
            "sidecar_receipt": lineage["sidecar_receipt"],
            "coupling_receipt": lineage["coupling_receipt"],
            "effect_commitment": lineage["effect_commitment"],
        }
        t0_body = self.verify_precommit_lineage(body=body, precommit=precommit)
        tam = self.verify(lineage["tam_receipt"], object_type="TAM_RECEIPT")
        if tam["predecessor_digest"] != self.object_digest(lineage["coupling_receipt"]):
            raise LineageError("TAM predecessor digest mismatch")
        if tam["t0_id"] != t0_body["t0_id"]:
            raise LineageError("TAM T0 identity mismatch")
        if tam["candidate_commitment"] != t0_body["candidate_commitment"]:
            raise LineageError("TAM candidate commitment mismatch")
        if tam["effect_commitment"] != lineage["effect_commitment"]:
            raise LineageError("TAM effect commitment mismatch")
        if tam["destination_instance_ref"] != t0_body["destination_instance_ref"]:
            raise LineageError("TAM destination binding mismatch")
        return {"t0": t0_body, "tam": tam}

    def validate_body_against_t0(self, *, body: dict[str, Any], t0_body: dict[str, Any]) -> None:
        if body.get("schema") != BODY_SCHEMA:
            raise LineageError("HISTORY v0.3.3 body schema mismatch")
        parent = body.get("parent")
        if parent != {"kind": "EVENT", "sha256": t0_body["expected_parent_hash"]}:
            raise LineageError("body parent does not equal T0 expected parent")
        if body.get("sequence") != t0_body["expected_parent_sequence"] + 1:
            raise LineageError("body sequence does not follow T0 expected parent")
        if body.get("destination_instance_ref") != t0_body["destination_instance_ref"]:
            raise LineageError("body destination does not equal T0 destination")
        review = t0_body["continuity_review"]
        projection = self.candidate_projection_from_parts(
            review=review,
            candidate_id=body.get("candidate_id"),
            semantic_identity=body.get("semantic_identity"),
            payload_identity=body.get("payload_identity"),
            source_ref=body.get("source_ref"),
            source_hash=body.get("source_hash"),
            history_record=body.get("history_record"),
            evidence_coverage=body.get("evidence_coverage"),
            expected_parent_hash=t0_body["expected_parent_hash"],
            expected_parent_sequence=t0_body["expected_parent_sequence"],
            destination_instance_ref=t0_body["destination_instance_ref"],
        )
        if sha256_ref(projection) != t0_body["candidate_commitment"]:
            raise LineageError("body no longer matches T0 candidate commitment")
        source_projection = self._source_binding_projection(
            source_ref=body.get("source_ref"),
            source_hash=body.get("source_hash"),
            evidence_coverage=body.get("evidence_coverage"),
        )
        if sha256_ref(source_projection) != t0_body["source_binding_digest"]:
            raise LineageError("body source binding no longer matches T0")
