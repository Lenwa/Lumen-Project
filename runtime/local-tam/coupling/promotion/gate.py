from __future__ import annotations

from datetime import timedelta
import hashlib
import json
from pathlib import Path
from typing import Any

from tam.trust import TrustError, iso_utc, parse_utc, require_canonical_utc

from coupling.live_production.authority import (
    REQUEST_SCHEMA,
    SIGNED_RESPONSE_SCHEMA,
    _index_exact_signed_permits,
)

from .authenticity import CurrentCandidateAuthenticityRejected
from coupling.atomic_files import atomic_write_once_exact
from coupling.durable_store import DurableObjectRef, DurableStoreRefError, PROVIDER_GOOGLE_DRIVE
from coupling.durable_surface_config import (
    DurableSurfaceConfigRejected, load_durable_surface_config,
)


PROMOTION_PROPOSAL_SCHEMA = "LUMEN-HISTORY-CURRENT-PROMOTION-PROPOSAL-1"
PROMOTION_RECEIPT_SCHEMA = "LUMEN-HISTORY-CURRENT-PROMOTION-AUTHORITY-1"
PROMOTION_PURPOSE = "CURRENT_PROMOTION_AUTHORIZATION"
PROMOTION_OBJECT_KIND = "CURRENT_CANONICAL_PROMOTION"
PROMOTION_ISSUER_REF = "LUMEN_CANONICAL_ENGINE_HANDOFF"
CURRENT_LIBRARY_FILE_ID = "libfile_55ea56e3190481918f004d45ae47fd47"
CURRENT_LIBRARY_PATH = "/Projects/AI Behavioral Experiments/Lumen Steady State/01 Lumen CURRENT STATE v1.docx"
HISTORY_LIBRARY_FILE_ID = "libfile_9b7ad4772d0c819199f9db43855ba17e"
HISTORY_LIBRARY_PATH = "/Projects/AI Behavioral Experiments/Lumen Steady State/02 Lumen HISTORY STORE v1.xlsx"


class PromotionAuthorityInputRequired(RuntimeError):
    def __init__(self, stage: str, request_path: Path):
        self.stage = stage
        self.request_path = Path(request_path)
        super().__init__(f"{stage} required: {request_path}")


class PromotionAuthorityRejected(RuntimeError):
    """Semantic/cryptographic rejection of supplied promotion authority material."""


class PromotionAuthorityTransportError(RuntimeError):
    """Infrastructure/I-O failure while acquiring or persisting authority material."""


def _canon(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _pretty(value: Any) -> str:
    return json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def _sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha_canon(value: Any) -> str:
    return "sha256:" + _sha_bytes(_canon(value).encode("utf-8"))


def _read_bytes(path: Path, *, purpose: str) -> bytes:
    try:
        return path.read_bytes()
    except OSError as exc:
        raise PromotionAuthorityTransportError(f"{purpose} unavailable at transport/filesystem boundary: {path.name}") from exc


def _sha_file(path: Path) -> str:
    return _sha_bytes(_read_bytes(path, purpose="promotion artifact"))


def _write_once_exact(path: Path, value: Any) -> str:
    text = _pretty(value)
    try:
        atomic_write_once_exact(path, text.encode("utf-8"), conflict_error=PromotionAuthorityRejected)
    except PromotionAuthorityRejected:
        raise
    except OSError as exc:
        raise PromotionAuthorityTransportError(f"promotion artifact persistence failed: {path.name}") from exc
    return _sha_file(path)


def _load_json(path: Path) -> dict[str, Any]:
    try:
        text = path.read_text(encoding="utf-8-sig")
    except OSError as exc:
        raise PromotionAuthorityTransportError(f"promotion artifact unavailable at transport/filesystem boundary: {path.name}") from exc
    try:
        value = json.loads(text)
    except (json.JSONDecodeError, UnicodeError) as exc:
        raise PromotionAuthorityRejected(f"promotion artifact malformed: {path.name}") from exc
    if not isinstance(value, dict):
        raise PromotionAuthorityRejected(f"promotion artifact must be an object: {path.name}")
    return value


def _hex64(value: Any, field: str) -> str:
    text = str(value).split(":", 1)[-1].lower()
    if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
        raise PromotionAuthorityRejected(f"{field} must be SHA-256")
    return text


def _dt_plus(value: str, *, hours: int) -> str:
    return iso_utc(parse_utc(value) + timedelta(hours=hours))


class HistoryCurrentPromotionGate:
    """Fresh R1/R2 gate for HISTORY -> CURRENT/canonical promotion proposals.

    This gate never writes CURRENT and never performs a canonical commit.  It binds a
    human-authorized cryptographic handshake to one exact proposal and emits a
    canonical-engine handoff receipt.  The existing canonical engine/witness remains
    the only component allowed to derive/commit the actual Delta and CURRENT state.
    """

    def __init__(self, *, ledgers, authority_dir: str | Path, candidate_authenticity_gate,
                 authoritative_state_resolver, durable_surface_config=None):
        if getattr(ledgers, "test_mode", True):
            raise PromotionAuthorityRejected("CURRENT promotion gate requires non-test sealed authority verifier")
        if getattr(ledgers, "SCHEMA_VERSION", None) != "0.4.12" or not ledgers.sealed_runtime_bound:
            raise PromotionAuthorityRejected("CURRENT promotion gate is bound to sealed TAM v0.4.12 authority verifier")
        if candidate_authenticity_gate is None or not callable(getattr(candidate_authenticity_gate, "verify", None)):
            raise PromotionAuthorityRejected("CURRENT promotion gate requires trusted HISTORY authenticity gate")
        self.ledgers = ledgers
        self.candidate_authenticity_gate = candidate_authenticity_gate
        if not callable(authoritative_state_resolver) and not callable(getattr(authoritative_state_resolver, "resolve", None)):
            raise PromotionAuthorityRejected("authoritative proposal state resolver required")
        self.authoritative_state_resolver = authoritative_state_resolver
        self._authoritative_state_token = None
        try:
            self.durable_surface = (
                dict(durable_surface_config) if durable_surface_config is not None
                else load_durable_surface_config()
            )
        except DurableSurfaceConfigRejected as exc:
            raise PromotionAuthorityRejected(str(exc)) from exc
        self.authority_dir = Path(authority_dir)
        self.authority_dir.mkdir(parents=True, exist_ok=True)
        self.r1_request_path = self.authority_dir / "promotion_request_r1.json"
        self.r1_response_path = self.authority_dir / "signed_promotion_r1.json"
        self.r2_request_path = self.authority_dir / "promotion_request_r2.json"
        self.r2_response_path = self.authority_dir / "signed_promotion_r2.json"
        self.receipt_path = self.authority_dir / "promotion_authority_receipt.json"

    def _authoritative_snapshot(self) -> dict[str, Any]:
        try:
            if callable(getattr(self.authoritative_state_resolver, "resolve", None)):
                token = self.authoritative_state_resolver.resolve()
                snapshot = token.snapshot
                self._authoritative_state_token = token
            else:
                snapshot = self.authoritative_state_resolver()
        except (PromotionAuthorityTransportError, PromotionAuthorityRejected):
            raise
        if not isinstance(snapshot, dict) or set(snapshot) != {"source_history", "current_preimage"}:
            raise PromotionAuthorityRejected("authoritative proposal state unavailable or ambiguous")
        if not isinstance(snapshot["source_history"], dict) or not isinstance(snapshot["current_preimage"], dict):
            raise PromotionAuthorityRejected("authoritative proposal state unavailable or ambiguous")
        return json.loads(_canon(snapshot))

    def _revalidate_authoritative_snapshot(self) -> None:
        if callable(getattr(self.authoritative_state_resolver, "revalidate", None)):
            if self._authoritative_state_token is None:
                raise PromotionAuthorityRejected("authoritative proposal state token missing")
            self.authoritative_state_resolver.revalidate(self._authoritative_state_token)

    def _validate_durable_ref(self, value: Any, *, expected_path: str, field: str) -> DurableObjectRef:
        try:
            ref = DurableObjectRef.from_dict(value)
        except DurableStoreRefError as exc:
            raise PromotionAuthorityRejected(f"{field} malformed: {exc}") from exc
        if ref.provider != PROVIDER_GOOGLE_DRIVE or ref.path != expected_path:
            raise PromotionAuthorityRejected(f"{field} is not bound to authoritative durable surface")
        return ref

    def _validate_source_history_authenticity(self, hist: dict[str, Any]) -> list[dict[str, Any]]:
        if not isinstance(hist, dict):
            raise PromotionAuthorityRejected("source HISTORY binding malformed")
        keys = set(hist)
        if keys == {"library_file_id", "library_path", "library_version", "sha256", "evidence_refs"}:
            if hist["library_file_id"] != HISTORY_LIBRARY_FILE_ID or hist["library_path"] != HISTORY_LIBRARY_PATH:
                raise PromotionAuthorityRejected("promotion source is not authoritative HISTORY")
            if not isinstance(hist["library_version"], int) or hist["library_version"] < 1:
                raise PromotionAuthorityRejected("HISTORY version missing")
        elif keys == {"durable_ref", "sha256", "evidence_refs"}:
            self._validate_durable_ref(
                hist["durable_ref"],
                expected_path=self.durable_surface["history_workbook_path"],
                field="source HISTORY durable_ref",
            )
        else:
            raise PromotionAuthorityRejected("source HISTORY binding malformed")
        _hex64(hist["sha256"], "source_history.sha256")
        refs = hist["evidence_refs"]
        if not isinstance(refs, list) or not refs:
            raise PromotionAuthorityRejected("promotion requires exact HISTORY evidence refs")
        seen = set()
        receipts = []
        for ref in refs:
            if not isinstance(ref, dict) or set(ref) != {"record_ref", "record_digest", "history_artifact"}:
                raise PromotionAuthorityRejected("HISTORY evidence ref malformed")
            if not ref["record_ref"] or ref["record_ref"] in seen:
                raise PromotionAuthorityRejected("HISTORY evidence refs must be unique")
            seen.add(ref["record_ref"])
            _hex64(ref["record_digest"], "record_digest")
            try:
                receipts.append(self.candidate_authenticity_gate.verify(ref["history_artifact"]))
            except CurrentCandidateAuthenticityRejected as exc:
                raise PromotionAuthorityRejected(str(exc)) from exc
        return receipts

    def _validate_current_preimage(self, cur: dict[str, Any]) -> None:
        if not isinstance(cur, dict):
            raise PromotionAuthorityRejected("CURRENT preimage binding malformed")
        keys = set(cur)
        legacy = {
            "library_file_id", "library_path", "library_version", "sha256",
            "canonical_label", "ordinal", "delta_id", "source_state_hash",
            "state_object_hash", "witness_count",
        }
        durable = {
            "durable_ref", "sha256", "canonical_label", "ordinal", "delta_id",
            "source_state_hash", "state_object_hash", "witness_count",
        }
        if keys == legacy:
            if cur["library_file_id"] != CURRENT_LIBRARY_FILE_ID or cur["library_path"] != CURRENT_LIBRARY_PATH:
                raise PromotionAuthorityRejected("promotion target is not authoritative CURRENT")
            if not isinstance(cur["library_version"], int) or cur["library_version"] < 1:
                raise PromotionAuthorityRejected("CURRENT Library version missing")
        elif keys == durable:
            self._validate_durable_ref(
                cur["durable_ref"],
                expected_path=self.durable_surface["current_path"],
                field="CURRENT durable_ref",
            )
        else:
            raise PromotionAuthorityRejected("CURRENT preimage binding malformed")
        if not isinstance(cur["ordinal"], int) or not isinstance(cur["witness_count"], int):
            raise PromotionAuthorityRejected("CURRENT canonical ordinal/witness malformed")
        for key in ("sha256", "source_state_hash", "state_object_hash"):
            _hex64(cur[key], f"current_preimage.{key}")

    def validate_proposal(self, proposal: dict[str, Any]) -> dict[str, Any]:
        # Only structural parsing needed to locate the exact artifact is allowed before
        # authenticity. Semantic CURRENT-candidacy evaluation begins only after this gate.
        required = {
            "schema", "proposal_id", "created_at", "promotion_type", "source_history",
            "current_preimage", "proposed_delta", "proposed_postimage", "rationale",
            "supersedes", "scope",
        }
        if set(proposal) != required:
            raise PromotionAuthorityRejected("promotion proposal shape mismatch")
        if proposal["schema"] != PROMOTION_PROPOSAL_SCHEMA:
            raise PromotionAuthorityRejected("promotion proposal schema mismatch")
        try:
            require_canonical_utc(proposal["created_at"], "promotion proposal created_at")
        except TrustError as exc:
            raise PromotionAuthorityRejected(str(exc)) from exc

        hist = proposal["source_history"]
        self._validate_source_history_authenticity(hist)
        authoritative = self._authoritative_snapshot()
        if _canon(hist) != _canon(authoritative["source_history"]):
            raise PromotionAuthorityRejected("proposal is not bound to authoritative HISTORY snapshot")

        # Meaning/worthiness checks begin only after exact HISTORY authority passes.
        if proposal["promotion_type"] not in {
            "OPERATING_POLICY", "ARCHITECTURE", "STANDING_PREFERENCE", "SELF_MODEL",
            "CAPABILITY_BOUNDARY", "IDENTITY_ANCHOR", "CANONICAL_CORRECTION",
        }:
            raise PromotionAuthorityRejected("promotion type is not authorized")
        if not proposal["proposal_id"] or not proposal["rationale"]:
            raise PromotionAuthorityRejected("promotion identity and rationale required")

        cur = proposal["current_preimage"]
        self._validate_current_preimage(cur)
        if _canon(cur) != _canon(authoritative["current_preimage"]):
            raise PromotionAuthorityRejected("proposal is not bound to authoritative CURRENT snapshot")

        delta = proposal["proposed_delta"]
        if not isinstance(delta, dict) or set(delta) != {"delta_id", "delta_sha256", "payload_digest"}:
            raise PromotionAuthorityRejected("proposed Delta binding malformed")
        if not delta["delta_id"]:
            raise PromotionAuthorityRejected("proposed Delta id required")
        _hex64(delta["delta_sha256"], "proposed_delta.delta_sha256")
        _hex64(delta["payload_digest"], "proposed_delta.payload_digest")

        post = proposal["proposed_postimage"]
        if not isinstance(post, dict) or set(post) != {
            "canonical_label", "ordinal", "source_state_hash", "state_object_hash", "current_doc_sha256"
        }:
            raise PromotionAuthorityRejected("proposed CURRENT postimage malformed")
        if post["ordinal"] != cur["ordinal"] + 1:
            raise PromotionAuthorityRejected("promotion must advance canonical ordinal exactly one")
        for key in ("source_state_hash", "state_object_hash", "current_doc_sha256"):
            _hex64(post[key], f"proposed_postimage.{key}")

        supersedes = proposal["supersedes"]
        if not isinstance(supersedes, list) or any(not isinstance(x, str) or not x for x in supersedes):
            raise PromotionAuthorityRejected("supersession list malformed")

        scope = proposal["scope"]
        expected_scope = {
            "current_canonical_mutation_requested": True,
            "history_mutation_authorized_by_handshake": False,
            "native_memory_mutation_authorized": False,
            "autonomous_background_authorized": False,
            "generic_destination_authority": False,
            "effect_budget": 1,
        }
        if scope != expected_scope:
            raise PromotionAuthorityRejected("promotion scope exceeds HISTORY->CURRENT gate")
        return json.loads(_canon(proposal))

    def _promotion_digest(self, proposal: dict[str, Any]) -> str:
        return _sha_canon(proposal)

    def ensure_r1(self, proposal: dict[str, Any]) -> dict[str, Any]:
        proposal = self.validate_proposal(proposal)
        candidate_authenticity = self._validate_source_history_authenticity(proposal["source_history"])
        proposal_digest = self._promotion_digest(proposal)
        root_origin_ref = "promotion-root:" + proposal["proposal_id"]
        root_snapshot_id = proposal_digest
        issuer = next(iter(sorted(self.ledgers.allowed_provenance_root_issuers)))
        request = {
            "schema": REQUEST_SCHEMA,
            "stage": "HISTORY_CURRENT_PROMOTION_R1",
            "target_tam_version": "0.4.12",
            "autonomous_background_authorized": False,
            "provenance_roots": [{
                "issuer_ref": issuer,
                "root_origin_ref": root_origin_ref,
                "root_snapshot_id": root_snapshot_id,
            }],
            "provisioning_claims": [],
            "root_material": proposal,
            "candidate_authenticity": candidate_authenticity,
            "scope_note": (
                "R1 attests one exact HISTORY->CURRENT promotion proposal. It grants no mutation authority, "
                "no HISTORY/native/background authority, and cannot be reused for a different proposal."
            ),
        }
        self._revalidate_authoritative_snapshot()
        request_sha = _write_once_exact(self.r1_request_path, request)
        if not self.r1_response_path.exists():
            raise PromotionAuthorityInputRequired("SIGNED_HISTORY_CURRENT_PROMOTION_R1", self.r1_request_path)
        response = _load_json(self.r1_response_path)
        if response.get("schema") != SIGNED_RESPONSE_SCHEMA or response.get("request_bundle_sha256") != request_sha:
            raise PromotionAuthorityRejected("promotion R1 is not bound to exact frozen proposal")
        if response.get("provisioning_permits") not in ([], None):
            raise PromotionAuthorityRejected("promotion R1 may not contain permits")
        attestations = response.get("provenance_attestations")
        if not isinstance(attestations, list) or len(attestations) != 1:
            raise PromotionAuthorityRejected("promotion R1 requires exactly one attestation")
        att = attestations[0]
        if any(att.get(k) != v for k, v in {
            "issuer_ref": issuer,
            "root_origin_ref": root_origin_ref,
            "root_snapshot_id": root_snapshot_id,
        }.items()) or not att.get("attestation_ref"):
            raise PromotionAuthorityRejected("promotion R1 scope mismatch")
        if not self.ledgers.verify_provenance_root_attestation(root_origin_ref, root_snapshot_id, att["attestation_ref"]):
            raise PromotionAuthorityRejected("promotion R1 signature invalid")
        return {
            "proposal": proposal,
            "proposal_digest": proposal_digest,
            "request_sha256": request_sha,
            "response_sha256": _sha_file(self.r1_response_path),
            "attestation": att,
            "candidate_authenticity": candidate_authenticity,
        }

    def ensure_r2(self, proposal: dict[str, Any], r1: dict[str, Any]) -> dict[str, Any]:
        proposal = self.validate_proposal(proposal)
        candidate_authenticity = self._validate_source_history_authenticity(proposal["source_history"])
        if self._promotion_digest(proposal) != r1["proposal_digest"]:
            raise PromotionAuthorityRejected("proposal changed between R1 and R2")
        if _canon(candidate_authenticity) != _canon(r1.get("candidate_authenticity")):
            raise PromotionAuthorityRejected("HISTORY authenticity changed between R1 and R2")
        public_profile_path = Path(__file__).resolve().parents[2] / "vendor" / "lumen_tam_impl_v0_4_12" / "PRODUCTION_AUTHORITY_PUBLIC_BINDING.json"
        public_profile = _load_json(public_profile_path)
        provisioning_issuer = public_profile["provisioning_authority"]["issuer_ref"]
        payload = {
            "proposal_digest": r1["proposal_digest"],
            "r1_attestation_ref": r1["attestation"]["attestation_ref"],
            "r1_request_sha256": r1["request_sha256"],
            "r1_signed_response_sha256": r1["response_sha256"],
            "candidate_authenticity_digest": _sha_canon(candidate_authenticity),
            "canonical_engine_handoff_only": True,
        }
        claim = {
            "purpose": PROMOTION_PURPOSE,
            "object_ref": "promotion:" + proposal["proposal_id"],
            "object_kind": PROMOTION_OBJECT_KIND,
            "issuer_ref": PROMOTION_ISSUER_REF,
            "payload_digest": _sha_canon(payload),
            "provisioning_issuer_ref": provisioning_issuer,
            "valid_until": _dt_plus(proposal["created_at"], hours=24),
        }
        request = {
            "schema": REQUEST_SCHEMA,
            "stage": "HISTORY_CURRENT_PROMOTION_R2",
            "target_tam_version": "0.4.12",
            "autonomous_background_authorized": False,
            "provenance_roots": [],
            "provisioning_claims": [claim],
            "r1_attestation_ref": r1["attestation"]["attestation_ref"],
            "r1_request_bundle_sha256": r1["request_sha256"],
            "r1_signed_response_sha256": r1["response_sha256"],
            "proposal_digest": r1["proposal_digest"],
            "scope_note": (
                "R2 authorizes only canonical-engine consideration of this exact proposal. It is not a writer, "
                "does not alter HISTORY, and does not authorize native/background/generic destinations."
            ),
        }
        self._revalidate_authoritative_snapshot()
        request_sha = _write_once_exact(self.r2_request_path, request)
        if not self.r2_response_path.exists():
            raise PromotionAuthorityInputRequired("SIGNED_HISTORY_CURRENT_PROMOTION_R2", self.r2_request_path)
        response = _load_json(self.r2_response_path)
        if response.get("schema") != SIGNED_RESPONSE_SCHEMA or response.get("request_bundle_sha256") != request_sha:
            raise PromotionAuthorityRejected("promotion R2 is not bound to exact frozen request")
        if response.get("provenance_attestations") not in ([], None):
            raise PromotionAuthorityRejected("promotion R2 may not add roots")
        permit_by_key = _index_exact_signed_permits(response.get("provisioning_permits"), [claim])
        permit = permit_by_key[(PROMOTION_PURPOSE, claim["object_ref"])]
        self.ledgers._verify_provisioning_permit(
            permit,
            purpose=PROMOTION_PURPOSE,
            object_ref=claim["object_ref"],
            object_kind=PROMOTION_OBJECT_KIND,
            issuer_ref=PROMOTION_ISSUER_REF,
            payload_digest=claim["payload_digest"],
        )
        receipt = {
            "schema": PROMOTION_RECEIPT_SCHEMA,
            "proposal_id": proposal["proposal_id"],
            "proposal_digest": r1["proposal_digest"],
            "r1_attestation_ref": r1["attestation"]["attestation_ref"],
            "r1_request_sha256": r1["request_sha256"],
            "r1_signed_response_sha256": r1["response_sha256"],
            "r2_request_sha256": request_sha,
            "r2_signed_response_sha256": _sha_file(self.r2_response_path),
            "r2_permit_claim": claim,
            "candidate_authenticity": candidate_authenticity,
            "canonical_engine_handoff": "AUTHORIZED_FOR_EXACT_PROPOSAL_ONLY",
            "canonical_commit_occurred": False,
            "current_mutation_occurred": False,
            "history_mutation_occurred": False,
            "native_memory_mutation_occurred": False,
        }
        _write_once_exact(self.receipt_path, receipt)
        return receipt

    def authorize(self, proposal: dict[str, Any]) -> dict[str, Any]:
        r1 = self.ensure_r1(proposal)
        return self.ensure_r2(proposal, r1)
