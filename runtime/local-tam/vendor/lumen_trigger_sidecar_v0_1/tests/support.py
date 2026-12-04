from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lumen_trigger_sidecar_v0_1.contracts import CandidatePacket
from lumen_trigger_sidecar_v0_1.enums import TriggerClass
from lumen_trigger_sidecar_v0_1.hashing import canonical_json
from lumen_trigger_sidecar_v0_1.ingress_binding import (
    GROUNDING_BASIS,
    MANIFEST_SCHEMA,
    SOURCE_CAPTURE_EXACT,
    SOURCE_CAPTURE_VISIBLE,
    NominationDraft,
    bind_nomination,
    candidate_bytes,
    candidate_sha256,
    sha256_ref,
)
from lumen_trigger_sidecar_v0_1.sidecar_store import SidecarStore


T0 = datetime(2026, 9, 11, 12, 0, tzinfo=timezone.utc)


class MutableClock:
    def __init__(self, now: datetime = T0):
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kwargs) -> datetime:
        self.now += timedelta(**kwargs)
        return self.now


class MutableResolver:
    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def resolve(self, source_ref: str) -> bytes:
        if source_ref not in self.objects:
            raise KeyError(source_ref)
        return self.objects[source_ref]

    def put(self, source_ref: str, data: bytes) -> str:
        self.objects[source_ref] = bytes(data)
        return sha256_ref(self.objects[source_ref])


class SidecarTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "lumen_sidecar.sqlite"
        self.clock = MutableClock()
        self.resolver = MutableResolver()
        self.store = SidecarStore(self.db, clock=self.clock, evidence_resolver=self.resolver)
        self.store.initialize()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def packet(
        self,
        candidate_id: str = "c-1",
        semantic_identity: str = "sem-1",
        *,
        trigger_class: TriggerClass = TriggerClass.INVOCATION_BOUND,
        source_ref: str = "turn:1",
        source_hash: str = "sha256:source-1",
        evidence: str = "runtime supplied evidence",
    ) -> CandidatePacket:
        """Raw packet helper retained only for explicit bypass-negative tests."""
        return CandidatePacket(
            candidate_id=candidate_id,
            semantic_identity=semantic_identity,
            source_ref=source_ref,
            source_hash=source_hash,
            trigger_class=trigger_class,
            evidence_summary=evidence,
            metadata={"lane": "test"},
        )

    def bound(
        self,
        candidate_id: str = "c-1",
        semantic_identity: str = "sem-1",
        *,
        trigger_class: TriggerClass = TriggerClass.INVOCATION_BOUND,
        evidence: str = "runtime supplied evidence",
        validity_seconds: int = 7200,
        source_ref: str | None = None,
        source_bytes: bytes | None = None,
        exact_source_capture: bool = True,
    ):
        draft = NominationDraft(
            candidate_id=candidate_id,
            semantic_identity=semantic_identity,
            trigger_class=trigger_class,
            evidence_summary=evidence,
            metadata={"lane": "test"},
        )
        source_bindings = []
        limitations = []
        capture_status = SOURCE_CAPTURE_VISIBLE
        if exact_source_capture:
            capture_status = SOURCE_CAPTURE_EXACT
            source_ref = source_ref or f"evidence:{candidate_id}"
            source_bytes = source_bytes or f"authoritative evidence for {candidate_id}".encode()
            source_hash = self.resolver.put(source_ref, source_bytes)
            source_bindings = [{
                "source_id": "SRC-998",
                "source_ref": source_ref,
                "source_hash": source_hash,
                "role": "PRIMARY_SEMANTIC_SUPPORT",
                "ranges": [{"start": 0, "end": len(source_bytes), "sha256": sha256_ref(source_bytes)}],
            }]
        else:
            limitations = ["Exact source bytes unavailable; Continuity Review directly inspected the source."]
        manifest_ref = f"manifest:{candidate_id}"
        manifest = {
            "schema": MANIFEST_SCHEMA,
            "manifest_source_id": "SRC-999",
            "candidate_id": candidate_id,
            "semantic_identity": semantic_identity,
            "trigger_class": trigger_class.value,
            "candidate_interpretation_hash": candidate_sha256(draft),
            "candidate_interpretation_bytes": len(candidate_bytes(draft)),
            "created_at": self.clock.now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "expires_at": (self.clock.now + timedelta(seconds=validity_seconds)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "grounding_attestation": {
                "source_inspected": True,
                "semantic_basis": GROUNDING_BASIS,
                "material_fabrication": False,
                "unacknowledged_material_contradiction": False,
                "source_capture_status": capture_status,
            },
            "provenance_limitations": limitations,
            "source_bindings": source_bindings,
        }
        raw_manifest = canonical_json(manifest).encode("utf-8")
        manifest_hash = self.resolver.put(manifest_ref, raw_manifest)
        return bind_nomination(
            draft=draft,
            manifest_ref=manifest_ref,
            manifest_hash=manifest_hash,
            resolver=self.resolver,
            now=self.clock.now,
        )

    def nominate(self, candidate_id: str = "c-1", semantic_identity: str = "sem-1", *, ttl: int = 3600,
                 trigger_class: TriggerClass = TriggerClass.INVOCATION_BOUND):
        return self.store.nominate_bound(
            self.bound(candidate_id, semantic_identity, trigger_class=trigger_class, validity_seconds=max(ttl + 60, 120)),
            ttl_seconds=ttl,
        )

    def admit(self, candidate_id: str = "c-1"):
        return self.store.admit(
            candidate_id,
            {"decision": "ADMIT", "admission_basis": "LUMEN_REVIEW_ADMIT", "evidence": ["e-1"], "schema": "handoff-v0.1"},
            destination_hint="ORCHESTRATOR_V0_1",
        )
