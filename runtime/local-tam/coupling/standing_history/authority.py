from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from tam.adapters import mutation_payload_digest
from tam.capabilities import DEFAULT_CAPABILITY_ISSUER, make_capability_snapshot
from tam.effect_identity import canonical_semantic_effect_key, canonical_semantic_identity_ref
from tam.enums import Destination, EffectKind, EnforcementLevel
from tam.models import AuthorizationRecord, EvidenceSetManifest, as_jsonable
from tam.provenance import fingerprint_set_digest, manifest_digest
from tam.trust import iso_utc, parse_utc

from coupling.identity import digest, stable_id
from coupling.durable_store import DurableStoreRefError, DurableStoreTarget
from coupling.live_production.authority import _authorization_claim
from .evidence import EvidenceCoverageError, EVIDENCE_COVERAGE_SCHEMA, validate_evidence_coverage


GRANT_SCHEMA = "LUMEN-STANDING-HISTORY-DELEGATION-5"
# Provenance metadata only; never an execution precondition.
EXPECTED_GRANT_SHA256 = "92844f64c1dc076b344ed6f20ea7b96c24a5067281059525bcb3c382305470cb"
EXPECTED_GRANT_PATH = "config/standing_history_delegation.json"


class StandingHistoryAuthorityRejected(RuntimeError):
    pass


def _canon(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha_file(path: Path) -> str:
    return _sha_bytes(path.read_bytes())


def _sha_canon(value: Any) -> str:
    return "sha256:" + _sha_bytes(_canon(value).encode("utf-8"))


def _dt_plus(value: str, *, hours: int) -> str:
    from datetime import timedelta
    return iso_utc(parse_utc(value) + timedelta(hours=hours))


class DelegatedHistoryAuthorityCoordinator:
    """Package-sealed delegated authority for ordinary admitted HISTORY transitions.

    This deliberately does *not* create a generic signer or a generic TAM bypass.  It
    reuses TAM's existing transition-scoped authorization, reservation, lease,
    finality, reconciliation, and replay machinery.  The only changed boundary is
    how the prerequisite trusted records are provisioned: the exact successor
    package carries one immutable HISTORY-only delegation grant, so no fresh R1/R2
    signature ceremony is required per admitted HISTORY record.

    The implementation reaches TAM's narrow internal insertion primitives because
    v0.4.12 has no public delegated-authority API.  Every such call is wrapped here
    and rechecked against the package-pinned grant.  A future TAM version should
    promote these checks into a first-class public delegated HISTORY capability.
    """

    def __init__(self, *, ledgers, grant_path: str | Path | None = None):
        if getattr(ledgers, "test_mode", True):
            raise StandingHistoryAuthorityRejected("standing HISTORY requires non-test TAM")
        if getattr(ledgers, "SCHEMA_VERSION", None) != "0.4.12":
            raise StandingHistoryAuthorityRejected("standing HISTORY successor is bound to TAM v0.4.12")
        if not ledgers.sealed_runtime_bound:
            raise StandingHistoryAuthorityRejected("TAM runtime is not sealed-bootstrap bound")
        self.ledgers = ledgers
        root = Path(__file__).resolve().parents[2]
        path = Path(grant_path) if grant_path else root / EXPECTED_GRANT_PATH
        if not path.is_file():
            raise StandingHistoryAuthorityRejected("standing HISTORY delegation grant missing")
        try:
            grant = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise StandingHistoryAuthorityRejected("standing HISTORY delegation grant malformed") from exc
        self.grant = self._validate_grant(grant)
        self.grant_sha256 = _sha_file(path)  # provenance only; never an execution precondition
        self.grant_ref = f"delegation:{self.grant['grant_id']}"

    @staticmethod
    def _validate_grant(grant: dict[str, Any]) -> dict[str, Any]:
        required = {
            "schema", "grant_id", "enabled", "authority_class", "destination",
            "allowed_transition_kind", "allowed_requested_action", "allowed_admission_basis",
            "history_record_schema", "history_evidence_coverage_schema", "legacy_event_v1_cutoff_sequence",
            "history_admission_key_id", "history_admission_key_sha256",
            "pipeline_exclusivity_activation_event_hash", "pipeline_exclusivity_activation_sequence",
            "allowed_trigger_classes", "effect_budget_per_transition",
            "manual_or_host_invocation_required", "autonomous_background_authorized",
            "current_canonical_mutation_authorized", "native_memory_mutation_authorized",
            "parallel_concurrent_writer_claimed_safe", "generic_destination_authority",
            "workbook_is_materialized_view", "grant_semantics",
        }
        local = grant.get('schema') == 'LUMEN-STANDING-HISTORY-DELEGATION-6'
        if local:
            required.add('history_import_boundary')
        if set(grant) != required:
            raise StandingHistoryAuthorityRejected("standing HISTORY delegation grant shape mismatch")
        if grant["schema"] not in {GRANT_SCHEMA, 'LUMEN-STANDING-HISTORY-DELEGATION-6'} or grant["enabled"] is not True:
            raise StandingHistoryAuthorityRejected("standing HISTORY delegation is not enabled")
        if grant["authority_class"] != "BOUNDED_DELEGATED_HISTORY_JOURNAL":
            raise StandingHistoryAuthorityRejected("delegation authority class mismatch")
        dest = grant.get("destination")
        expected_dest_keys = {"route_class", "journal_store", "legacy_journal_folder_paths",
                              "baseline_library_file_id", "baseline_library_path",
                              "baseline_library_version", "baseline_sha256"}
        if not isinstance(dest, dict) or set(dest) != expected_dest_keys:
            raise StandingHistoryAuthorityRejected("delegation destination binding malformed")
        try:
            journal_store = DurableStoreTarget.from_dict(dest["journal_store"])
        except DurableStoreRefError as exc:
            raise StandingHistoryAuthorityRejected(f"delegation durable store target malformed: {exc}") from exc
        if dest["route_class"] != "HISTORY_JOURNAL" or not journal_store.root_path:
            raise StandingHistoryAuthorityRejected("delegation is not exact HISTORY journal-bound")
        if local:
            boundary = grant['history_import_boundary']
            if journal_store.provider != 'LOCAL_SQLITE' or not isinstance(boundary, dict) or set(boundary) != {'journal_store','sequence','event_hash'}:
                raise StandingHistoryAuthorityRejected('local HISTORY import boundary malformed')
            try:
                prior = DurableStoreTarget.from_dict(boundary['journal_store'])
            except DurableStoreRefError as exc:
                raise StandingHistoryAuthorityRejected('historical store malformed') from exc
            if prior.provider not in {'GOOGLE_DRIVE','CHATGPT_LIBRARY'} or type(boundary['sequence']) is not int or boundary['sequence'] < 10 or not isinstance(boundary['event_hash'],str) or len(boundary['event_hash']) != 64:
                raise StandingHistoryAuthorityRejected('local HISTORY cutover must bind an existing authenticated head')
        legacy_paths = dest.get("legacy_journal_folder_paths")
        if not isinstance(legacy_paths, list) or any(
            not isinstance(item, str) or not item.startswith("/") for item in legacy_paths
        ):
            raise StandingHistoryAuthorityRejected("delegation legacy HISTORY path allowlist malformed")
        if not dest["baseline_library_file_id"] or not dest["baseline_library_path"]:
            raise StandingHistoryAuthorityRejected("delegation baseline HISTORY identity missing")
        if not isinstance(dest["baseline_library_version"], int) or dest["baseline_library_version"] < 1:
            raise StandingHistoryAuthorityRejected("delegation baseline version invalid")
        if grant.get("history_evidence_coverage_schema") != EVIDENCE_COVERAGE_SCHEMA:
            raise StandingHistoryAuthorityRejected("standing HISTORY evidence coverage schema mismatch")
        if not isinstance(grant.get("legacy_event_v1_cutoff_sequence"), int) or grant["legacy_event_v1_cutoff_sequence"] < 0:
            raise StandingHistoryAuthorityRejected("standing HISTORY legacy event cutoff invalid")
        if not isinstance(grant.get("history_admission_key_id"), str) or not grant["history_admission_key_id"]:
            raise StandingHistoryAuthorityRejected("standing HISTORY admission key identity missing")
        if grant.get("pipeline_exclusivity_activation_sequence") != 10:
            raise StandingHistoryAuthorityRejected("standing HISTORY pipeline-exclusivity activation sequence must remain 10")
        if grant.get("workbook_is_materialized_view") is not True:
            raise StandingHistoryAuthorityRejected("v0.3.1 requires workbook materialized-view semantics")
        if grant["allowed_transition_kind"] != "CONTINUITY_ADMIT":
            raise StandingHistoryAuthorityRejected("delegation transition class mismatch")
        if grant["allowed_requested_action"] != "APPEND_HISTORY_JOURNAL_EVENT":
            raise StandingHistoryAuthorityRejected("delegation action class mismatch")
        if grant["allowed_admission_basis"] != "LUMEN_REVIEW_ADMIT":
            raise StandingHistoryAuthorityRejected("delegation admission basis mismatch")
        if grant["effect_budget_per_transition"] != 1:
            raise StandingHistoryAuthorityRejected("delegation must be one-effect-per-transition")
        if grant["manual_or_host_invocation_required"] is not True:
            raise StandingHistoryAuthorityRejected("delegation requires an invocation boundary")
        for key in (
            "autonomous_background_authorized", "current_canonical_mutation_authorized",
            "native_memory_mutation_authorized", "parallel_concurrent_writer_claimed_safe",
            "generic_destination_authority",
        ):
            if grant[key] is not False:
                raise StandingHistoryAuthorityRejected(f"forbidden delegated authority: {key}")
        triggers = grant.get("allowed_trigger_classes")
        if not isinstance(triggers, list) or not triggers or any(not isinstance(x, str) or not x for x in triggers):
            raise StandingHistoryAuthorityRejected("delegation trigger allowlist malformed")
        return dict(grant)

    @property
    def destination_binding(self) -> dict[str, Any]:
        raw = dict(self.grant["destination"])
        target = DurableStoreTarget.from_dict(raw["journal_store"])
        return {
            **raw,
            # Compatibility projection for internal authority code.  This is a
            # provider-neutral durable path, not a ChatGPT Library path.
            "journal_folder_path": target.root_path,
            "journal_store_provider": target.provider,
        }

    def assert_handoff_scope(self, handoff) -> None:
        if handoff.transition_kind != self.grant["allowed_transition_kind"]:
            raise StandingHistoryAuthorityRejected("handoff transition kind exceeds HISTORY delegation")
        if handoff.trigger_class not in set(self.grant["allowed_trigger_classes"]):
            raise StandingHistoryAuthorityRejected("handoff trigger class exceeds HISTORY delegation")
        payload = handoff.payload
        if payload.get("requested_action") != self.grant["allowed_requested_action"]:
            raise StandingHistoryAuthorityRejected("handoff action exceeds HISTORY delegation")
        if payload.get("admission_basis") != self.grant["allowed_admission_basis"]:
            raise StandingHistoryAuthorityRejected("handoff admission basis exceeds HISTORY delegation")
        if payload.get("authority_mode") != "STANDING_HISTORY_JOURNAL_DELEGATION":
            raise StandingHistoryAuthorityRejected("handoff does not request standing HISTORY journal authority")
        record = payload.get("history_record")
        if not isinstance(record, dict) or record.get("schema") != self.grant["history_record_schema"]:
            raise StandingHistoryAuthorityRejected("handoff HISTORY record schema mismatch")
        try:
            validate_evidence_coverage(
                record, payload.get("evidence_coverage"),
                handoff_source_ref=handoff.source_ref, handoff_source_hash=handoff.source_hash,
            )
        except EvidenceCoverageError as exc:
            raise StandingHistoryAuthorityRejected(f"handoff HISTORY evidence coverage invalid: {exc}") from exc

    def assert_destination_binding(self, destination, preconditions: dict[str, Any]) -> None:
        att = destination.binding_attestation()
        expected = self.destination_binding
        checks = (
            att.get("journal_folder_path") == expected["journal_folder_path"],
            att.get("journal_store") == expected["journal_store"],
            att.get("baseline_library_file_id") == expected["baseline_library_file_id"],
            att.get("baseline_library_path") == expected["baseline_library_path"],
            att.get("baseline_library_version") == expected["baseline_library_version"],
            att.get("baseline_sha256") == expected["baseline_sha256"],
            preconditions.get("journal_folder_path") == expected["journal_folder_path"],
            preconditions.get("journal_store") == expected["journal_store"],
            preconditions.get("baseline_library_file_id") == expected["baseline_library_file_id"],
            preconditions.get("baseline_library_path") == expected["baseline_library_path"],
            preconditions.get("baseline_library_version") == expected["baseline_library_version"],
            preconditions.get("baseline_sha256") == expected["baseline_sha256"],
            isinstance(preconditions.get("journal_head_sequence"), int),
            isinstance(preconditions.get("journal_head_hash"), str),
            len(str(preconditions.get("journal_head_hash", ""))) == 64,
            isinstance(preconditions.get("chain_digest"), str),
            len(str(preconditions.get("chain_digest", ""))) == 64,
            preconditions.get("effect_absent") is True,
        )
        if not all(checks):
            raise StandingHistoryAuthorityRejected("delegated HISTORY journal destination/preconditions mismatch")

    def ensure_r1(self, *, transition_id, effect_id, payload_identity, preconditions) -> dict[str, Any]:
        """Compatibility hook: resolve package-sealed delegation instead of requesting R1."""
        if not transition_id or not effect_id or not payload_identity:
            raise StandingHistoryAuthorityRejected("transition identity required")
        # Destination preconditions are checked by the orchestrator before this call.
        return {
            "delegation": self.grant,
            "grant_ref": self.grant_ref,
            "grant_sha256": self.grant_sha256,
            "attestation": {"attestation_ref": self.grant_ref},
        }

    def build_capability_snapshot(self, transition_id: str, created_at: str):
        tag = hashlib.sha256((transition_id + "|" + self.grant_ref).encode()).hexdigest()[:24]
        return make_capability_snapshot(
            capability_epoch=f"cap:standing-history:{tag}:1",
            enforcement_level=EnforcementLevel.MEDIATED,
            trusted_core_occluded=False,
            destination_occluded=False,
            ledger_failure_domain_ok=False,
            semantic_equivalence_defined=True,
            destination_effect_survival_until=_dt_plus(created_at, hours=18),
            durability_profile_version="standing-history-append-only-journal-v1",
            measured_at=created_at,
            valid_until=_dt_plus(created_at, hours=24),
            issuer_ref=DEFAULT_CAPABILITY_ISSUER,
            safety_margin_seconds=1,
        )

    def build_manifest(self, *, adjudication, evidence, payload_digest):
        evidence_fingerprint = digest(evidence.to_dict())
        return EvidenceSetManifest(
            manifest_id=stable_id("manifest", adjudication.adjudication_id),
            expected_contribution_ids=(evidence.evidence_id,),
            expected_set_digest=fingerprint_set_digest((evidence_fingerprint,)),
            expected_count=1,
            completeness_required=True,
            snapshot_ref=payload_digest,
            expected_contribution_fingerprints=(evidence_fingerprint,),
            adjudication_snapshot_ref=digest(as_jsonable(adjudication)),
            adjudication_id=adjudication.adjudication_id,
        )

    def build_authorization(self, *, handoff, evidence, route, adjudication, intent, capability_snapshot):
        transition_id = handoff.transition_id
        effect_id = intent["effect_id"]
        value = intent["value"]
        semantic_key = canonical_semantic_effect_key(
            Destination.HISTORY, effect_id, "SET", {"value": value}, version="1")
        semantic_ref = canonical_semantic_identity_ref(
            Destination.HISTORY, effect_id, "SET", {"value": value})
        grant_basis = "grant-sha256:" + self.grant_sha256
        authorization = AuthorizationRecord(
            authorization_id=stable_id("auth", transition_id),
            transition_id=transition_id,
            attempt_id=stable_id("attempt", transition_id),
            adjudication_id=adjudication.adjudication_id,
            destination=Destination.HISTORY,
            destination_instance_ref="HISTORY:journal:" + hashlib.sha256(self.destination_binding["journal_folder_path"].encode()).hexdigest()[:24],
            governed_subject=effect_id,
            payload_identity=handoff.payload_digest,
            operation_payload_digest=mutation_payload_digest(value),
            policy_id=adjudication.policy_id,
            policy_version=adjudication.policy_version,
            authority_basis_refs=(
                adjudication.adjudication_id,
                evidence.evidence_id,
                route.route_decision_id,
                self.grant_ref,
                grant_basis,
            ),
            precondition_snapshot=intent["preconditions"],
            authorized_completion_criterion=adjudication.authorized_completion_criterion,
            effect_budget=1,
            issued_at=handoff.created_at,
            expires_at=_dt_plus(handoff.created_at, hours=12),
            compensation_budget=0,
            semantic_effect_key=semantic_key,
            canonical_effect_version="1",
            authority_instance_ref=stable_id("authority-instance", transition_id),
            issuer_ref="TAM_LOCAL",
            issuer_proof_ref=stable_id("decision-proof", transition_id),
            route_enforcement_snapshot=EnforcementLevel.MEDIATED,
            effect_kind=EffectKind.PRIMARY,
            dedupe_evidence_valid_until=_dt_plus(handoff.created_at, hours=20),
            semantic_identity_ref=semantic_ref,
            authority_decision_ref=stable_id("authority-decision", transition_id),
            capability_snapshot_ref=capability_snapshot.snapshot_ref,
            capability_epoch=capability_snapshot.capability_epoch,
            durability_profile_version=capability_snapshot.durability_profile_version,
            max_compensation_depth=1,
            schema_version="0.4.7",
        )
        if _authorization_claim(authorization) != self.ledgers._authorization_claim(authorization):
            raise StandingHistoryAuthorityRejected("authorization claim drifted from pinned TAM")
        return authorization

    def _delegated_insert_trusted_object(self, object_ref, *, object_kind, issuer_ref, payload):
        allowed = {
            "CAPABILITY_MEASUREMENT_SOURCE",
            "CAPABILITY_MEASUREMENT_PROOF",
            "DECISION_EVIDENCE",
        }
        if object_kind not in allowed:
            raise StandingHistoryAuthorityRejected("delegation attempted unapproved trusted-object kind")
        # Deliberate v0.4.12 compatibility seam; see class docstring.
        return self.ledgers._insert_trusted_object(
            object_ref, object_kind=object_kind, issuer_ref=issuer_ref, payload=payload)

    def ensure_r2(self, *, handoff, evidence, route, adjudication, intent, r1):
        """Compatibility hook: create exact transition-scoped TAM authority under the standing grant."""
        self.assert_handoff_scope(handoff)
        self.assert_destination_binding_obj(route, intent["preconditions"])
        cap = self.build_capability_snapshot(handoff.transition_id, handoff.created_at)
        manifest = self.build_manifest(
            adjudication=adjudication, evidence=evidence, payload_digest=handoff.payload_digest)
        auth = self.build_authorization(
            handoff=handoff, evidence=evidence, route=route, adjudication=adjudication,
            intent=intent, capability_snapshot=cap,
        )
        claim = _authorization_claim(auth)
        decision_event_digest = _sha_canon({
            "transition_id": handoff.transition_id,
            "adjudication_id": adjudication.adjudication_id,
            "adjudication_digest": digest(as_jsonable(adjudication)),
            "route_decision_id": route.route_decision_id,
            "evidence_id": evidence.evidence_id,
            "payload_digest": handoff.payload_digest,
            "grant_ref": self.grant_ref,
            "grant_sha256": self.grant_sha256,
        })
        tag = hashlib.sha256((handoff.transition_id + "|" + self.grant_ref).encode()).hexdigest()[:24]
        decision_evidence_ref = f"decision-evidence:standing-history:{tag}"
        decision_evidence = {
            "decision_event_digest": decision_event_digest,
            "authorization_claim": claim,
            "authorization_claim_digest": _sha_canon(claim),
            "delegation_ref": self.grant_ref,
            "delegation_sha256": self.grant_sha256,
        }
        cap_source_ref = f"cap-source:standing-history:{tag}"
        cap_proof_ref = f"cap-proof:standing-history:{tag}"
        cap_source = {
            "source_ref": cap_source_ref,
            "measurement_kind": "standing-history-append-only-journal-host-audit",
            "asserted_properties": [
                "MEDIATED",
                "HISTORY_ONLY",
                "APPEND_ONLY_CREATE",
                "IMMUTABLE_V35_BASELINE",
                "ONE_EFFECT_PER_TRANSITION",
                "NO_CURRENT_CANONICAL",
                "NO_NATIVE_MEMORY",
                "NO_BACKGROUND_AUTONOMY",
                "PARALLEL_RACE_UNVERIFIED",
            ],
            "delegation_ref": self.grant_ref,
            "delegation_sha256": self.grant_sha256,
        }
        cap_proof = {"snapshot_ref": cap.snapshot_ref, "source_ref": cap_source_ref}
        route_source_ref = self.grant_ref

        self._delegated_insert_trusted_object(
            cap_source_ref, object_kind="CAPABILITY_MEASUREMENT_SOURCE",
            issuer_ref=DEFAULT_CAPABILITY_ISSUER, payload=cap_source,
        )
        self._delegated_insert_trusted_object(
            cap_proof_ref, object_kind="CAPABILITY_MEASUREMENT_PROOF",
            issuer_ref=DEFAULT_CAPABILITY_ISSUER, payload=cap_proof,
        )
        self.ledgers.register_capability_measurement(
            cap, measurement_proof_ref=cap_proof_ref, measurement_source_ref=cap_source_ref)
        self._delegated_insert_trusted_object(
            decision_evidence_ref, object_kind="DECISION_EVIDENCE",
            issuer_ref="TAM_LOCAL", payload=decision_evidence,
        )
        # Deliberate v0.4.12 compatibility seams, all hard-scoped by the grant above.
        self.ledgers._insert_adjudication_manifest(manifest)
        self.ledgers._insert_route_admission(
            "HISTORY", auth.destination_instance_ref, source_ref=route_source_ref, admitted=True)
        self.ledgers.register_decision_proof(
            auth.issuer_proof_ref, issuer_ref="TAM_LOCAL",
            decision_event_digest=decision_event_digest,
            evidence_ref=decision_evidence_ref,
            created_at=handoff.created_at,
        )
        if self.ledgers.current_capability_snapshot().snapshot_ref != cap.snapshot_ref:
            raise StandingHistoryAuthorityRejected("delegated capability did not become current")
        if not self.ledgers.live_route_admitted("HISTORY", auth.destination_instance_ref):
            raise StandingHistoryAuthorityRejected("delegated HISTORY route admission missing")
        if manifest_digest(self.ledgers.adjudication_manifest(manifest.adjudication_id)) != manifest_digest(manifest):
            raise StandingHistoryAuthorityRejected("delegated adjudication manifest mismatch")
        return {
            "authorization": auth,
            "capability_snapshot": cap,
            "manifest": manifest,
            "delegation_ref": self.grant_ref,
            "delegation_sha256": self.grant_sha256,
        }

    def assert_destination_binding_obj(self, route, preconditions):
        expected = self.destination_binding
        if route.classified_route != "HISTORY_STANDING":
            raise StandingHistoryAuthorityRejected("delegated authority received non-HISTORY route")
        expected_ref = "HISTORY:journal:" + hashlib.sha256(expected["journal_folder_path"].encode()).hexdigest()[:24]
        if route.destination_instance_ref != expected_ref:
            raise StandingHistoryAuthorityRejected("delegated journal route destination mismatch")
        if preconditions.get("journal_folder_path") != expected["journal_folder_path"]:
            raise StandingHistoryAuthorityRejected("delegated HISTORY journal path drift")
        if preconditions.get("journal_store") != expected["journal_store"]:
            raise StandingHistoryAuthorityRejected("delegated HISTORY durable-store binding drift")
        if preconditions.get("baseline_library_file_id") != expected["baseline_library_file_id"]:
            raise StandingHistoryAuthorityRejected("delegated HISTORY baseline identity drift")
        if preconditions.get("baseline_library_path") != expected["baseline_library_path"]:
            raise StandingHistoryAuthorityRejected("delegated HISTORY baseline path drift")
        if preconditions.get("baseline_library_version") != expected["baseline_library_version"]:
            raise StandingHistoryAuthorityRejected("delegated HISTORY baseline version drift")
        if preconditions.get("baseline_sha256") != expected["baseline_sha256"]:
            raise StandingHistoryAuthorityRejected("delegated HISTORY baseline hash drift")
