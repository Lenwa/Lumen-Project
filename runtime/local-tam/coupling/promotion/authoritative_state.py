from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from typing import Any

from tam.trust import TrustError, require_canonical_utc

from coupling.durable_store import DurableObjectRef, DurableStoreRefError, PROVIDER_GOOGLE_DRIVE
from coupling.durable_surface_config import DurableSurfaceConfigRejected, load_durable_surface_config

from .gate import (
    CURRENT_LIBRARY_FILE_ID, CURRENT_LIBRARY_PATH,
    HISTORY_LIBRARY_FILE_ID, HISTORY_LIBRARY_PATH,
    PromotionAuthorityRejected, PromotionAuthorityTransportError,
)

EVIDENCE_SCHEMA = "LUMEN-PROMOTION-AUTHORITATIVE-SNAPSHOT-EVIDENCE-1"


def _canon(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _hex64(value: Any, field: str) -> str:
    text = str(value).split(":", 1)[-1].lower()
    if len(text) != 64 or any(c not in "0123456789abcdef" for c in text):
        raise PromotionAuthorityRejected(f"{field} must be SHA-256")
    return text


@dataclass(frozen=True)
class AuthoritativeSnapshotToken:
    snapshot_json: str
    source_identity: str
    acquired_at: str
    snapshot_digest: str

    @property
    def snapshot(self) -> dict[str, Any]:
        return json.loads(self.snapshot_json)


class TamAuthenticatedAuthoritySource:
    """Read-only source authenticated by the already sealed TAM provenance verifier.

    The filesystem paths here are materialized transport inputs.  Their durable
    provider identity is carried inside the authenticated evidence body rather
    than inferred from the local materialization path.
    """

    def __init__(self, *, ledgers, evidence_path, history_artifact_path, current_artifact_path):
        if getattr(ledgers, "test_mode", True) or not getattr(ledgers, "sealed_runtime_bound", False):
            raise PromotionAuthorityRejected("authoritative source requires sealed non-test TAM verifier")
        self.ledgers = ledgers
        self.evidence_path = Path(evidence_path)
        self.history_artifact_path = Path(history_artifact_path)
        self.current_artifact_path = Path(current_artifact_path)

    def acquire(self) -> dict[str, Any]:
        try:
            text = self.evidence_path.read_text(encoding="utf-8-sig")
        except OSError as exc:
            raise PromotionAuthorityTransportError("authoritative evidence unavailable at transport/filesystem boundary") from exc
        try:
            return json.loads(text)
        except (json.JSONDecodeError, UnicodeError) as exc:
            raise PromotionAuthorityRejected("authoritative evidence malformed") from exc

    def authenticate(self, evidence: dict[str, Any]) -> None:
        if not isinstance(evidence, dict) or set(evidence) != {
            "schema", "acquired_at", "source_identity", "body", "provenance"
        }:
            raise PromotionAuthorityRejected("authoritative evidence envelope malformed")
        if evidence["schema"] != EVIDENCE_SCHEMA:
            raise PromotionAuthorityRejected("authoritative evidence schema mismatch")
        try:
            require_canonical_utc(evidence["acquired_at"], "authoritative evidence acquired_at")
        except TrustError as exc:
            raise PromotionAuthorityRejected(str(exc)) from exc
        provenance = evidence["provenance"]
        if not isinstance(provenance, dict) or set(provenance) != {
            "issuer_ref", "root_origin_ref", "root_snapshot_id", "attestation_ref"
        }:
            raise PromotionAuthorityRejected("authoritative evidence provenance malformed")
        body_digest = "sha256:" + _sha_bytes(_canon(evidence["body"]).encode())
        if provenance["root_snapshot_id"] != body_digest:
            raise PromotionAuthorityRejected("authoritative evidence body/provenance mismatch")
        if provenance["issuer_ref"] not in self.ledgers.allowed_provenance_root_issuers:
            raise PromotionAuthorityRejected("authoritative evidence issuer is not trusted")
        if not self.ledgers.verify_provenance_root_attestation(
            provenance["root_origin_ref"], provenance["root_snapshot_id"], provenance["attestation_ref"]
        ):
            raise PromotionAuthorityRejected("authoritative evidence signature invalid")

    def artifact_bytes(self) -> tuple[bytes, bytes]:
        try:
            return self.history_artifact_path.read_bytes(), self.current_artifact_path.read_bytes()
        except OSError as exc:
            raise PromotionAuthorityTransportError("authoritative artifact bytes unavailable at transport/filesystem boundary") from exc


class AuthoritativeStateResolver:
    def __init__(self, *, source, durable_surface_config=None):
        if isinstance(source, dict) or not callable(getattr(source, "acquire", None)) or not callable(getattr(source, "authenticate", None)) or not callable(getattr(source, "artifact_bytes", None)):
            raise PromotionAuthorityRejected("authenticated authoritative source required")
        self.source = source
        try:
            self.durable_surface = dict(durable_surface_config) if durable_surface_config is not None else load_durable_surface_config()
        except DurableSurfaceConfigRejected as exc:
            raise PromotionAuthorityRejected(str(exc)) from exc

    def _validate_durable_ref(self, value: Any, *, expected_path: str, field: str) -> None:
        try:
            ref = DurableObjectRef.from_dict(value)
        except DurableStoreRefError as exc:
            raise PromotionAuthorityRejected(f"{field} malformed") from exc
        if ref.provider != PROVIDER_GOOGLE_DRIVE or ref.path != expected_path:
            raise PromotionAuthorityRejected(f"{field} identity mismatch")

    def _validate_history(self, history: Any) -> None:
        if not isinstance(history, dict):
            raise PromotionAuthorityRejected("authoritative HISTORY snapshot malformed")
        keys = set(history)
        legacy = {"library_file_id", "library_path", "library_version", "sha256", "evidence_refs"}
        durable = {"durable_ref", "sha256", "evidence_refs"}
        if keys == legacy:
            if (history["library_file_id"], history["library_path"]) != (HISTORY_LIBRARY_FILE_ID, HISTORY_LIBRARY_PATH):
                raise PromotionAuthorityRejected("authoritative HISTORY identity mismatch")
            if not isinstance(history["library_version"], int) or history["library_version"] < 1:
                raise PromotionAuthorityRejected("authoritative Library version invalid")
        elif keys == durable:
            self._validate_durable_ref(
                history["durable_ref"],
                expected_path=self.durable_surface["history_workbook_path"],
                field="authoritative HISTORY durable_ref",
            )
        else:
            raise PromotionAuthorityRejected("authoritative HISTORY snapshot malformed")
        if not isinstance(history["evidence_refs"], list) or not history["evidence_refs"]:
            raise PromotionAuthorityRejected("authoritative HISTORY evidence refs missing")
        _hex64(history["sha256"], "source_history.sha256")

    def _validate_current(self, current: Any) -> None:
        if not isinstance(current, dict):
            raise PromotionAuthorityRejected("authoritative CURRENT snapshot malformed")
        legacy = {
            "library_file_id", "library_path", "library_version", "sha256", "canonical_label",
            "ordinal", "delta_id", "source_state_hash", "state_object_hash", "witness_count",
        }
        durable = {
            "durable_ref", "sha256", "canonical_label", "ordinal", "delta_id",
            "source_state_hash", "state_object_hash", "witness_count",
        }
        keys = set(current)
        if keys == legacy:
            if (current["library_file_id"], current["library_path"]) != (CURRENT_LIBRARY_FILE_ID, CURRENT_LIBRARY_PATH):
                raise PromotionAuthorityRejected("authoritative CURRENT identity mismatch")
            if not isinstance(current["library_version"], int) or current["library_version"] < 1:
                raise PromotionAuthorityRejected("authoritative Library version invalid")
        elif keys == durable:
            self._validate_durable_ref(
                current["durable_ref"],
                expected_path=self.durable_surface["current_path"],
                field="authoritative CURRENT durable_ref",
            )
        else:
            raise PromotionAuthorityRejected("authoritative CURRENT snapshot malformed")
        if not isinstance(current["ordinal"], int) or current["ordinal"] < 0 or not isinstance(current["witness_count"], int) or current["witness_count"] < 0:
            raise PromotionAuthorityRejected("authoritative CURRENT semantic state invalid")
        for key in ("sha256", "source_state_hash", "state_object_hash"):
            _hex64(current[key], f"current_preimage.{key}")

    def _resolve(self) -> AuthoritativeSnapshotToken:
        evidence = self.source.acquire()
        self.source.authenticate(evidence)
        body = evidence.get("body")
        if not isinstance(body, dict) or set(body) != {"source_history", "current_preimage"}:
            raise PromotionAuthorityRejected("authoritative snapshot body malformed")
        history = body["source_history"]
        current = body["current_preimage"]
        self._validate_history(history)
        self._validate_current(current)
        hbytes, cbytes = self.source.artifact_bytes()
        if _sha_bytes(hbytes) != _hex64(history["sha256"], "source_history.sha256"):
            raise PromotionAuthorityRejected("authoritative HISTORY artifact hash mismatch")
        if _sha_bytes(cbytes) != _hex64(current["sha256"], "current_preimage.sha256"):
            raise PromotionAuthorityRejected("authoritative CURRENT artifact hash mismatch")
        snapshot_json = _canon(body)
        digest = "sha256:" + _sha_bytes(snapshot_json.encode())
        source_identity = str(evidence.get("source_identity", ""))
        if not source_identity:
            raise PromotionAuthorityRejected("authoritative source identity missing")
        return AuthoritativeSnapshotToken(snapshot_json, source_identity, evidence["acquired_at"], digest)

    def resolve(self) -> AuthoritativeSnapshotToken:
        return self._resolve()

    def revalidate(self, token: AuthoritativeSnapshotToken) -> dict[str, Any]:
        fresh = self._resolve()
        if fresh.source_identity != token.source_identity or fresh.snapshot_digest != token.snapshot_digest:
            raise PromotionAuthorityRejected("authoritative proposal state changed during promotion review")
        return fresh.snapshot
