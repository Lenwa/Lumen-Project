from tam.adapters import LocalAdapter
from tam.capabilities import LedgerCapabilityProvider
from tam.enums import Destination
from tam.fence import CapabilityFence

from coupling.gate import SidecarHandoffGate
from coupling.identity import stable_id
from coupling.live_production.orchestrator import ProductionSupervisedLiveCouplingOrchestrator

from .authority import DelegatedHistoryAuthorityCoordinator, StandingHistoryAuthorityRejected
from .workbook_plan import build_history_write_plan
from .journal import build_event_body, _baseline_from_grant
from .lineage import EFFECT_SCHEMA, LINEAGE_SCHEMA, sha256_ref as lineage_sha256_ref


class StandingHistoryCouplingOrchestrator(ProductionSupervisedLiveCouplingOrchestrator):
    """Invocation-bound live HISTORY orchestrator with bounded standing authority."""

    ACTOR = "COUPLING_ORCHESTRATOR_STANDING_HISTORY_JOURNAL_v0.3.3"
    CHAIN_VERSION = "0.3.3-standing-history-pipeline-exclusive"
    ADAPTER_REF = "HISTORY_STANDING_APPEND_ONLY_ADAPTER_v0.3.3"

    def __init__(self, sidecar_store, tam_ledgers, destination, route_classifier, tam_policy, *, grant_path=None, lineage_authority=None):
        if getattr(tam_ledgers, "test_mode", True):
            raise StandingHistoryAuthorityRejected("standing HISTORY route requires TAM test_mode=False")
        if getattr(tam_ledgers, "SCHEMA_VERSION", None) != "0.4.12":
            raise StandingHistoryAuthorityRejected("standing HISTORY route requires exact TAM v0.4.12")
        if not tam_ledgers.sealed_runtime_bound:
            raise StandingHistoryAuthorityRejected("standing HISTORY route requires sealed v0.4.12 runtime")
        self.sidecar_store = sidecar_store
        self.tam_ledgers = tam_ledgers
        self.destination = destination
        self.route_classifier = route_classifier
        self.tam_policy = tam_policy
        self.gate = SidecarHandoffGate(sidecar_store)
        self.route_classifier.assert_destination(self.destination)
        self.authority = DelegatedHistoryAuthorityCoordinator(ledgers=tam_ledgers, grant_path=grant_path)
        if lineage_authority is None:
            raise StandingHistoryAuthorityRejected("v0.3.3 requires HISTORY ingress lineage authority")
        self.lineage_authority = lineage_authority
        self.adapter = LocalAdapter(
            self.ADAPTER_REF,
            destination,
            tam_ledgers,
            capability_provider=LedgerCapabilityProvider(tam_ledgers),
            capability_fence=CapabilityFence(live_allowed_destinations=(Destination.HISTORY,)),
            test_mode=False,
            execution_lease_ttl_seconds=300,
        )

    def _expected_authority_basis_refs(self, handoff, adjudication):
        return {
            adjudication.adjudication_id,
            stable_id("evidence", handoff.transition_id, handoff.payload_digest),
            stable_id("route", handoff.transition_id),
            self.authority.grant_ref,
            "grant-sha256:" + self.authority.grant_sha256,
        }

    def _build_effect_value(self, *, handoff, evidence, authorization_id, attempt_id,
                            precondition_digest, transition_id, preconditions=None, effect_id=None):
        if not isinstance(preconditions, dict) or not effect_id:
            raise StandingHistoryAuthorityRejected("v0.3.3 requires exact journal preconditions/effect identity before ingress seal")
        record = dict(handoff.payload["history_record"])
        coverage = dict(handoff.payload["evidence_coverage"])
        write_plan = build_history_write_plan(record)
        value_fields = {
            "authorization_id": authorization_id,
            "attempt_id": attempt_id,
            "precondition_digest": precondition_digest,
            "provenance_ref": evidence.evidence_id,
            "source_ref": handoff.source_ref,
            "source_hash": handoff.source_hash,
            "candidate_id": handoff.candidate_id,
            "semantic_identity": handoff.semantic_identity,
            "recorded_at": handoff.created_at,
            "transition_id": transition_id,
            "delegation_ref": self.authority.grant_ref,
            "delegation_sha256": self.authority.grant_sha256,
            "history_record": record,
            "evidence_coverage": coverage,
            "write_plan": write_plan,
        }
        t0 = self.lineage_authority.mint_t0(
            handoff=handoff, preconditions=preconditions,
            destination_instance_ref=self.destination.destination_instance_ref,
        )
        sidecar_receipt = self.lineage_authority.sidecar_receipt(t0=t0, handoff=handoff)
        body = build_event_body(
            subject=effect_id, payload_identity=handoff.payload_digest, value_fields=value_fields,
            preconditions=preconditions, destination_instance_ref=self.destination.destination_instance_ref,
            baseline=_baseline_from_grant(self.authority.grant),
        )
        effect_commitment = lineage_sha256_ref(body)
        coupling_receipt = self.lineage_authority.coupling_receipt(
            t0=t0, sidecar_receipt=sidecar_receipt, effect_commitment=effect_commitment)
        return {
            "schema": EFFECT_SCHEMA,
            "precondition_digest": precondition_digest,
            "body": body,
            "precommit_lineage": {
                "schema": LINEAGE_SCHEMA,
                "t0": t0,
                "sidecar_receipt": sidecar_receipt,
                "coupling_receipt": coupling_receipt,
                "effect_commitment": effect_commitment,
            },
        }
