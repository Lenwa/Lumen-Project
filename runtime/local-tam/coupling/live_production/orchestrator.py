from __future__ import annotations

from dataclasses import dataclass

from tam.adapters import LocalAdapter
from tam.capabilities import LedgerCapabilityProvider
from tam.enums import AuthState, Destination, Disposition, GovernanceState
from tam.fence import CapabilityFence
from tam.models import AttemptRecord, ReconciliationRecord, as_jsonable
from tam.trust import iso_utc

from coupling.gate import SidecarHandoffGate
from coupling.identity import digest, stable_id
from coupling.orchestrator import CouplingOrchestrator, CompletionRejected, InjectedCrash
from coupling.routing import RouteRejected
from coupling.wire import DestinationResult, ReconciliationEnvelope

from .authority import AuthorityBundleRejected, AuthorityInputRequired, ProductionAuthorityCoordinator
from .destination import ExternalWriteRequired


@dataclass(frozen=True)
class PreparedTransition:
    """Verified and TAM-adjudicated transition before HISTORY head binding."""

    handoff: object
    evidence: object
    route: object
    adjudication: object


class ProductionSupervisedLiveCouplingOrchestrator(CouplingOrchestrator):
    """Versioned successor joining the proven Sidecar/Coupling pipe to TAM v0.4.12.

    Production authority and the external Library CAS remain explicit first-class
    protocol handoffs.  This class never signs, never edits Library HISTORY, and
    never falls back to test-mode or static capability authority.
    """

    ACTOR = "COUPLING_ORCHESTRATOR_PRODUCTION_SUPERVISED_LIVE_v0.3.1"
    CHAIN_VERSION = "0.3.1-production-supervised-live"
    ADAPTER_REF = "HISTORY_LIVE_SUPERVISED_PRODUCTION_ADAPTER_v0.3.1"

    def __init__(self, sidecar_store, tam_ledgers, destination, route_classifier, tam_policy,
                 *, authority_dir, invocation_binding):
        if getattr(tam_ledgers, "test_mode", True):
            raise AuthorityBundleRejected("production supervised route requires TAM test_mode=False")
        if getattr(tam_ledgers, "SCHEMA_VERSION", None) != "0.4.12":
            raise AuthorityBundleRejected("production supervised route requires exact TAM v0.4.12")
        if not tam_ledgers.sealed_runtime_bound:
            raise AuthorityBundleRejected("production supervised route requires sealed v0.4.12 runtime")

        self.sidecar_store = sidecar_store
        self.tam_ledgers = tam_ledgers
        self.destination = destination
        self.route_classifier = route_classifier
        self.tam_policy = tam_policy
        self.gate = SidecarHandoffGate(sidecar_store)
        self.route_classifier.assert_destination(self.destination)
        self.authority = ProductionAuthorityCoordinator(
            ledgers=tam_ledgers,
            authority_dir=authority_dir,
            invocation_binding=invocation_binding,
        )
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
        binding = self.authority.invocation_binding
        return {
            adjudication.adjudication_id,
            stable_id("evidence", handoff.transition_id, handoff.payload_digest),
            stable_id("route", handoff.transition_id),
            binding["invocation_ref"],
            "contract:" + str(binding["contract_sha256"]).split(":", 1)[-1],
        }

    def _audit_adjudication_only(self, handoff, evidence, route, adjudication):
        """Persist Coupling evidence without bypassing sealed non-test manifest provisioning."""
        record = as_jsonable(adjudication)
        self._audit_record_once(
            "ADJUDICATION", handoff, record,
            subject_refs=(handoff.transition_id, route.route_decision_id,
                          evidence.evidence_id, adjudication.adjudication_id),
        )
        return record

    def _pause(self, exc: AuthorityInputRequired, *, transition_id: str):
        return {
            "status": "AUTHORITY_INPUT_REQUIRED",
            "stage": exc.stage,
            "transition_id": transition_id,
            "request_path": str(exc.request_path),
        }

    def _build_effect_value(self, *, handoff, evidence, authorization_id, attempt_id,
                            precondition_digest, transition_id, preconditions=None, effect_id=None):
        """Build the exact destination value for this profile.

        v0.2.2 keeps the inert acceptance-record semantics. Versioned successor
        profiles may override this hook without changing the proven execution,
        reconciliation, or Sidecar completion chain.
        """
        return {
            "authorization_id": authorization_id,
            "attempt_id": attempt_id,
            "precondition_digest": precondition_digest,
            "provenance_ref": evidence.evidence_id,
            "recorded_at": handoff.created_at,
            "semantic_identity": handoff.semantic_identity,
            "transition_id": transition_id,
        }

    def process(self, outbox_row, *, fault=None):
        prepared = self.prepare_through_adjudication(outbox_row, fault=fault)
        return self.admit_prepared(prepared, fault=fault)

    def prepare_through_adjudication(self, outbox_row, *, fault=None):
        """Perform immutable ingress, evidence, route, and TAM checks only.

        This method deliberately does not read destination preconditions, mint T0,
        construct an event, or seal a destination effect.
        """
        self.route_classifier.assert_destination(self.destination)
        handoff = self.gate.verify(outbox_row)
        handoff.serialize()
        self._audit_record_once(
            "HANDOFF_VERIFIED", handoff, handoff.to_dict(),
            subject_refs=(handoff.candidate_id, handoff.transition_id),
        )
        if fault == "after_handoff_verification":
            raise InjectedCrash("after Sidecar/Coupling verification")

        evidence = self._evidence(handoff)
        self._audit_record_once(
            "EVIDENCE_NORMALIZED", handoff, evidence.to_dict(),
            subject_refs=(handoff.transition_id, evidence.evidence_id),
        )
        if fault == "after_provenance_normalization":
            raise InjectedCrash("after provenance normalization")

        try:
            route = self.route_classifier.classify(handoff)
        except RouteRejected as exc:
            route = exc.decision
            route_record = {
                "decision": route.to_dict(),
                "sealed_destination_binding": self.destination.binding_attestation(),
            }
            self._audit_record_once(
                "ROUTE_DECISION", handoff, route_record,
                subject_refs=(handoff.transition_id, route.route_decision_id,
                              route.destination_instance_ref),
            )
            adjudication = self._route_denial_adjudication(handoff, evidence, route)
            self._audit_adjudication_only(handoff, evidence, route, adjudication)
            # Non-test manifest authority is sealed. Do not manufacture a
            # signed denial manifest merely to terminalize an invalid route.
            raise CompletionRejected("production live route rejected before production authority")

        route_record = {
            "decision": route.to_dict(),
            "sealed_destination_binding": self.destination.binding_attestation(),
        }
        self._audit_record_once(
            "ROUTE_DECISION", handoff, route_record,
            subject_refs=(handoff.transition_id, route.route_decision_id,
                          route.destination_instance_ref),
        )
        if fault == "after_route_classification":
            raise InjectedCrash("after route classification")
        if fault == "before_tam_adjudication":
            raise InjectedCrash("before TAM adjudication")

        adjudication = self.tam_policy.adjudicate(handoff, evidence, route)
        self._audit_adjudication_only(handoff, evidence, route, adjudication)
        if fault == "after_tam_adjudication":
            raise InjectedCrash("after TAM adjudication before authority handoff")
        if adjudication.adjudication_disposition != Disposition.ROUTE_HISTORY:
            raise CompletionRejected("production live TAM policy denied transition before authority")
        return PreparedTransition(handoff, evidence, route, adjudication)

    def admit_prepared(self, prepared, *, fault=None):
        if not isinstance(prepared, PreparedTransition):
            raise TypeError("admission requires a prepared transition")
        handoff = prepared.handoff
        evidence = prepared.evidence
        route = prepared.route
        adjudication = prepared.adjudication
        with self.destination.transition_guard():
            self.route_classifier.assert_destination(self.destination)

            transition_id = handoff.transition_id
            attempt_id = stable_id("attempt", transition_id)
            authorization_id = stable_id("auth", transition_id)
            effect_id = "COUPLING_EFFECT:" + stable_id("effect", transition_id).split(":", 1)[1]
            reconciliation_id = stable_id("recon", transition_id)

            head = self.tam_ledgers.lifecycle_head(transition_id)
            if head is None or head[2] == GovernanceState.ACTIVE_PENDING.value:
                self._ensure_lifecycle(
                    handoff, GovernanceState.ACTIVE_PENDING, attempt_id,
                    "TAM_ADJUDICATED_AWAITING_PRODUCTION_AUTHORITY", adjudication.adjudication_id,
                )

            intent = self._intent_from_audit(transition_id)
            if intent is None:
                preconditions = self.destination.read_preconditions(effect_id)
                self.authority.assert_destination_binding(self.destination, preconditions)
                precondition_digest = digest(preconditions)
                value = self._build_effect_value(
                    handoff=handoff, evidence=evidence, authorization_id=authorization_id,
                    attempt_id=attempt_id, precondition_digest=precondition_digest,
                    transition_id=transition_id, preconditions=preconditions, effect_id=effect_id,
                )
                attempt = AttemptRecord(
                    attempt_id, transition_id, adjudication.adjudication_id,
                    authorization_id, 1, self.ADAPTER_REF,
                    Destination.HISTORY, handoff.created_at,
                )
                intent = {
                    "effect_id": effect_id,
                    "preconditions": preconditions,
                    "value": value,
                    "payload_identity": handoff.payload_digest,
                    "attempt_record": as_jsonable(attempt),
                }
                self._audit_record_once(
                    "ATTEMPT_INTENT", handoff, intent,
                    subject_refs=(transition_id, adjudication.adjudication_id,
                                  authorization_id, attempt_id, effect_id),
                )
            else:
                self.authority.assert_destination_binding(self.destination, intent["preconditions"])

            if fault == "before_authorization":
                raise InjectedCrash("before production authority handoff")

            try:
                r1 = self.authority.ensure_r1(
                    transition_id=transition_id,
                    effect_id=effect_id,
                    payload_identity=handoff.payload_digest,
                    preconditions=intent["preconditions"],
                )
            except AuthorityInputRequired as exc:
                return self._pause(exc, transition_id=transition_id)

            try:
                r2 = self.authority.ensure_r2(
                    handoff=handoff,
                    evidence=evidence,
                    route=route,
                    adjudication=adjudication,
                    intent=intent,
                    r1=r1,
                )
            except AuthorityInputRequired as exc:
                return self._pause(exc, transition_id=transition_id)

            expected_auth = r2["authorization"]
            state = self.tam_ledgers.auth_state(authorization_id)
            if state is None:
                self.tam_ledgers.issue_authorization(expected_auth)
                state = AuthState.ISSUED.value
            else:
                existing_auth = self.tam_ledgers.authorization_record(authorization_id)
                if as_jsonable(existing_auth) != as_jsonable(expected_auth):
                    raise AuthorityBundleRejected("durable authorization differs from exact signed R2 claim")

            # The manifest must now be present under signed R2 provisioning.
            manifest = self.tam_ledgers.adjudication_manifest(adjudication.adjudication_id)
            if manifest.adjudication_id != adjudication.adjudication_id:
                raise AuthorityBundleRejected("signed adjudication manifest identity mismatch")

            if fault == "after_authorization":
                raise InjectedCrash("after production authorization before destination")

            value = intent["value"]
            if state in {AuthState.RESERVED_UNCERTAIN.value, AuthState.RESERVED.value}:
                governance = self.adapter.reconcile_uncertain(authorization_id, expected_value=value)
                if governance == GovernanceState.ACTIVE_PENDING:
                    state = AuthState.RELEASED.value
                elif governance != GovernanceState.COMPLETE:
                    return {
                        "status": "PENDING_RECONCILIATION",
                        "transition_id": transition_id,
                        "authorization_id": authorization_id,
                        "effect_id": effect_id,
                    }
                else:
                    state = AuthState.CONSUMED.value

            # A post-TAM create intent is an immutable sealed effect.  If an
            # authoritative NON_COMMITTED result released the reservation, a standing
            # HISTORY destination may resume that exact effect instead of rebuilding
            # it with a new execution lease / TAM receipt.
            if state == AuthState.RELEASED.value:
                sealed_probe = getattr(self.destination, "sealed_pending_effect_status", None)
                if callable(sealed_probe):
                    sealed = sealed_probe(effect_id, handoff.payload_digest, value)
                    if sealed is not None:
                        sealed_status = sealed.get("status")
                        if sealed_status == "STALE_HEAD":
                            return {
                                "status": "STALE_HEAD",
                                "effect_lifecycle": "SEALED_PENDING_EFFECT",
                                "resolution": "EXPLICIT_CONFLICT_HANDLING_REQUIRED",
                                "transition_id": transition_id,
                                "authorization_id": authorization_id,
                                "attempt_id": attempt_id,
                                "effect_id": effect_id,
                                "sealed_event_hash": sealed.get("event_hash"),
                                "file_sha256": sealed.get("file_sha256"),
                                "expected_parent_hash": sealed.get("expected_parent_hash"),
                                "expected_parent_sequence": sealed.get("expected_parent_sequence"),
                                "observed_head_hash": sealed.get("observed_head_hash"),
                                "observed_head_sequence": sealed.get("observed_head_sequence"),
                            }
                        if sealed_status == "READBACK_CONFLICT":
                            return {
                                "status": "PENDING_RECONCILIATION",
                                "effect_lifecycle": "SEALED_PENDING_EFFECT",
                                "transition_id": transition_id,
                                "authorization_id": authorization_id,
                                "attempt_id": attempt_id,
                                "effect_id": effect_id,
                                "sealed_event_hash": sealed.get("event_hash"),
                                "reason": "AUTHORITATIVE_READBACK_CONFLICT",
                            }
                        if sealed_status in {"READY", "COMMITTED"}:
                            # Re-open the effect budget only for finality accounting.
                            # Do not mint/claim a new execution lease or rebuild bytes.
                            self.tam_ledgers.reserve_effect(authorization_id, attempt_id)
                            self.tam_ledgers.mark_uncertain(authorization_id)
                            if sealed_status == "COMMITTED":
                                governance = self.adapter.reconcile_uncertain(authorization_id, expected_value=value)
                                if governance != GovernanceState.COMPLETE:
                                    return {
                                        "status": "PENDING_RECONCILIATION",
                                        "effect_lifecycle": "SEALED_PENDING_EFFECT",
                                        "transition_id": transition_id,
                                        "authorization_id": authorization_id,
                                        "attempt_id": attempt_id,
                                        "effect_id": effect_id,
                                        "sealed_event_hash": sealed.get("event_hash"),
                                    }
                                state = AuthState.CONSUMED.value
                            else:
                                return {
                                    "status": "EXTERNAL_WRITE_REQUIRED",
                                    "effect_lifecycle": "SEALED_PENDING_EFFECT",
                                    "resume_mode": "REDISPATCH_EXACT_SEALED_EVENT",
                                    "transition_id": transition_id,
                                    "authorization_id": authorization_id,
                                    "attempt_id": attempt_id,
                                    "effect_id": effect_id,
                                    "sealed_event_hash": sealed.get("event_hash"),
                                    "file_sha256": sealed.get("file_sha256"),
                                    "destination_path": sealed.get("destination_path"),
                                    "write_intent_path": str(self.destination._intent_path),
                                }

            if state in {AuthState.ISSUED.value, AuthState.RELEASED.value}:
                try:
                    result = self.adapter.execute(
                        authorization_id,
                        payload_identity=handoff.payload_digest,
                        value=value,
                        simulate_timeout_after_commit=(fault == "lost_ack"),
                        simulate_crash_after_reserve=(fault == "after_reserve"),
                    )
                except ExternalWriteRequired:
                    response = {
                        "status": "EXTERNAL_WRITE_REQUIRED",
                        "transition_id": transition_id,
                        "authorization_id": authorization_id,
                        "attempt_id": attempt_id,
                        "effect_id": effect_id,
                        "write_intent_path": str(self.destination._intent_path),
                    }
                    sealed_probe = getattr(self.destination, "sealed_pending_effect_status", None)
                    if callable(sealed_probe):
                        sealed = sealed_probe(effect_id, handoff.payload_digest, value)
                        if sealed and sealed.get("status") == "READY":
                            response.update({
                                "effect_lifecycle": "SEALED_PENDING_EFFECT",
                                "resume_mode": "INITIAL_DISPATCH_EXACT_SEALED_EVENT",
                                "sealed_event_hash": sealed.get("event_hash"),
                                "file_sha256": sealed.get("file_sha256"),
                                "destination_path": sealed.get("destination_path"),
                            })
                    return response
                if result == "RESERVED_UNCERTAIN":
                    return {
                        "status": "PENDING_RECONCILIATION",
                        "transition_id": transition_id,
                        "authorization_id": authorization_id,
                        "attempt_id": attempt_id,
                        "effect_id": effect_id,
                        "reconciliation_id": reconciliation_id,
                    }

            if fault == "after_adapter_response":
                raise InjectedCrash("after adapter response before readback")

            observed = self.destination.read(effect_id)
            if not observed or observed[1] != value:
                return {
                    "status": "PENDING_RECONCILIATION",
                    "transition_id": transition_id,
                    "authorization_id": authorization_id,
                    "effect_id": effect_id,
                }
            if fault == "after_readback":
                raise InjectedCrash("after destination readback before reconciliation")

            destination_result = DestinationResult(
                destination_result_id=stable_id("destination-result", transition_id),
                transition_id=transition_id,
                effect_id=effect_id,
                authorization_id=authorization_id,
                attempt_id=attempt_id,
                destination_instance_ref=self.destination.destination_instance_ref,
                precondition_digest=value["precondition_digest"],
                transaction_ref=observed[2],
                finality="COMMITTED",
                evidence_ref=stable_id("finality", observed[2]),
            )
            destination_result.serialize()
            self._audit_record_once(
                "DESTINATION_RESULT", handoff, destination_result.to_dict(),
                subject_refs=(transition_id, authorization_id, attempt_id, effect_id,
                              destination_result.destination_result_id),
            )

            existing_recon = self._maybe_record("RECONCILIATION", handoff)
            if existing_recon:
                reconciliation = ReconciliationEnvelope(**existing_recon["envelope"])
            else:
                reconciliation = ReconciliationEnvelope(
                    reconciliation_id=reconciliation_id,
                    transition_id=transition_id,
                    effect_id=effect_id,
                    attempt_id=attempt_id,
                    destination_result_id=destination_result.destination_result_id,
                    governance_state="COMPLETE",
                    reason_codes=["AUTHORITATIVE_READBACK_MATCH"],
                    reconciled_at=iso_utc(self.tam_ledgers.clock.now()),
                )
                reconciliation.serialize()
                tam_reconciliation = ReconciliationRecord(
                    reconciliation_id,
                    transition_id,
                    attempt_id,
                    adjudication.authorized_completion_criterion,
                    (destination_result.evidence_ref,),
                    GovernanceState.COMPLETE,
                    ("AUTHORITATIVE_READBACK_MATCH",),
                    None,
                    reconciliation.reconciled_at,
                )
                self._audit_record_once(
                    "RECONCILIATION", handoff,
                    {
                        "envelope": reconciliation.to_dict(),
                        "tam_reconciliation": as_jsonable(tam_reconciliation),
                    },
                    recorded_at=reconciliation.reconciled_at,
                    subject_refs=(transition_id, authorization_id, attempt_id, effect_id,
                                  destination_result.destination_result_id, reconciliation_id),
                )

            if fault == "after_reconciliation_before_lifecycle":
                raise InjectedCrash("after reconciliation before TAM lifecycle")
            lifecycle = self._ensure_lifecycle(
                handoff,
                GovernanceState.COMPLETE,
                attempt_id,
                "DESTINATION_FINALITY_RECONCILED",
                reconciliation_id,
            )
            if fault == "after_reconciliation":
                raise InjectedCrash("after reconciliation before Sidecar completion")
            completion = self._apply_completion(handoff)
            if fault == "after_sidecar_terminal":
                raise InjectedCrash("after producer terminal state")

            return {
                "status": "COMPLETED",
                "transition_id": transition_id,
                "correlation_id": handoff.correlation_id,
                "evidence_id": evidence.evidence_id,
                "route_decision_id": route.route_decision_id,
                "adjudication_id": adjudication.adjudication_id,
                "authorization_id": authorization_id,
                "attempt_id": attempt_id,
                "effect_id": effect_id,
                "destination_result_id": destination_result.destination_result_id,
                "reconciliation_id": reconciliation_id,
                "lifecycle_event_id": lifecycle["lifecycle_event_id"],
                "completion_id": completion.completion_id,
            }
