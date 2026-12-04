"""Bounded Coupling orchestrator with durable evidence-chain verification at Gate H."""

import json

from lumen_trigger_sidecar_v0_1.contracts import Receipt
from lumen_trigger_sidecar_v0_1.enums import DownstreamResult

from tam.adapters import LocalAdapter, mutation_payload_digest
from tam.effect_identity import canonical_semantic_effect_key, canonical_semantic_identity_ref
from tam.enums import AuthState, Destination, Disposition, EnforcementLevel, GovernanceState
from tam.ledgers import LedgerError
from tam.models import (AdjudicationRecord, AttemptRecord, AuditEvent, AuthorizationRecord,
                        EvidenceSetManifest, GovernanceLifecycleRecord, ReconciliationRecord,
                        as_jsonable)
from tam.provenance import fingerprint_set_digest
from tam.trust import iso_utc

from .gate import SidecarHandoffGate
from .identity import digest, stable_id
from .routing import RouteRejected
from .wire import (DestinationResult, NormalizedEvidence, ReconciliationEnvelope,
                   SidecarCompletion)


class InjectedCrash(RuntimeError):
    pass


class CompletionRejected(RuntimeError):
    pass


class CouplingOrchestrator:
    """One deterministic, episodic entrypoint. It has no generic destination writer."""

    ACTOR = "COUPLING_ORCHESTRATOR_v0.1.1"
    CHAIN_VERSION = "0.1.1"

    def __init__(self, sidecar_store, tam_ledgers, destination, route_classifier, tam_policy):
        self.sidecar_store = sidecar_store
        self.tam_ledgers = tam_ledgers
        self.destination = destination
        self.route_classifier = route_classifier
        self.tam_policy = tam_policy
        self.gate = SidecarHandoffGate(sidecar_store)
        self.route_classifier.assert_destination(self.destination)
        self.adapter = LocalAdapter("HISTORY_SANDBOX_ADAPTER_v0.1.1", destination, tam_ledgers, test_mode=True)
        try:
            tam_ledgers.current_capability_snapshot()
        except Exception:
            tam_ledgers.register_capability_measurement(
                self.adapter.current_capability(),
                measurement_proof_ref="coupling:test:capability-proof:v0.1.1",
                measurement_source_ref="coupling:test:bounded-host-audit:v0.1.1",
            )

    @staticmethod
    def _audit_id(kind, transition_id):
        return stable_id("audit-" + kind.lower().replace("_", "-"), transition_id)

    def _wrap_record(self, handoff, record, subject_refs):
        return {
            "actor_component_ref": self.ACTOR,
            "chain_version": self.CHAIN_VERSION,
            "record": record,
            "record_digest": digest(record),
            "subject_refs": list(subject_refs),
            "transition_id": handoff.transition_id,
        }

    def _audit_record_once(self, kind, handoff, record, *, recorded_at=None,
                           lifecycle_event_id=None, subject_refs=()):
        event_id = self._audit_id(kind, handoff.transition_id)
        event_type = "COUPLING_" + kind
        at = recorded_at or handoff.created_at
        payload = self._wrap_record(handoff, record, subject_refs)
        row = self.tam_ledgers.db.execute(
            "SELECT correlation_id,event_type,payload,recorded_at,lifecycle_event_id "
            "FROM audit WHERE audit_event_id=?", (event_id,),
        ).fetchone()
        expected = (handoff.correlation_id, event_type,
                    json.dumps(payload, sort_keys=True, separators=(",", ":")), at,
                    lifecycle_event_id)
        if row:
            if row != expected:
                raise CompletionRejected(f"durable {kind} record conflicts with replay")
            return record
        self.tam_ledgers.append_audit(AuditEvent(
            event_id, handoff.correlation_id, event_type, self.ACTOR,
            tuple(subject_refs), payload, at, lifecycle_event_id,
        ))
        return record

    def _load_record(self, kind, handoff):
        if not self.tam_ledgers.verify_audit_chain():
            raise CompletionRejected("TAM audit chain integrity failure")
        row = self.tam_ledgers.db.execute(
            "SELECT correlation_id,event_type,payload FROM audit WHERE audit_event_id=?",
            (self._audit_id(kind, handoff.transition_id),),
        ).fetchone()
        if not row or row[0] != handoff.correlation_id or row[1] != "COUPLING_" + kind:
            raise CompletionRejected(f"authoritative durable {kind} record missing")
        try:
            wrapped = json.loads(row[2])
        except Exception as exc:
            raise CompletionRejected(f"durable {kind} record is malformed") from exc
        if (wrapped.get("actor_component_ref") != self.ACTOR or
                wrapped.get("chain_version") != self.CHAIN_VERSION or
                wrapped.get("transition_id") != handoff.transition_id or
                wrapped.get("record_digest") != digest(wrapped.get("record"))):
            raise CompletionRejected(f"durable {kind} record binding failed")
        return wrapped["record"]

    def _maybe_record(self, kind, handoff):
        row = self.tam_ledgers.db.execute(
            "SELECT 1 FROM audit WHERE audit_event_id=?",
            (self._audit_id(kind, handoff.transition_id),),
        ).fetchone()
        return self._load_record(kind, handoff) if row else None

    def _evidence(self, handoff):
        return NormalizedEvidence(
            evidence_id=stable_id("evidence", handoff.transition_id, handoff.payload_digest),
            transition_id=handoff.transition_id, candidate_id=handoff.candidate_id,
            origin_ref=handoff.source_ref, origin_hash=handoff.source_hash,
            payload_digest=handoff.payload_digest,
            contribution_id=stable_id("contribution", handoff.source_ref, handoff.source_hash),
            normalized_at=handoff.created_at,
        )

    def _route_denial_adjudication(self, handoff, evidence, route):
        return AdjudicationRecord(
            adjudication_id=stable_id("adj", handoff.transition_id),
            transition_id=handoff.transition_id,
            policy_id=route.policy_id, policy_version=self.CHAIN_VERSION,
            precondition_snapshot={"route_decision": route.route_decision_id,
                                   "evidence_digest": digest(evidence.to_dict())},
            adjudication_disposition=Disposition.REJECT,
            reason_codes=("ROUTE_NOT_ALLOWED",),
            missing_requirements=("HISTORY_SANDBOX_ROUTE_REQUIRED",),
            authorized_completion_criterion=None,
            evidence_snapshot_refs=(evidence.evidence_id,), decided_at=handoff.created_at,
        )

    def _register_adjudication(self, handoff, evidence, route, adjudication):
        record = as_jsonable(adjudication)
        self._audit_record_once(
            "ADJUDICATION", handoff, record,
            subject_refs=(handoff.transition_id, route.route_decision_id,
                          evidence.evidence_id, adjudication.adjudication_id),
        )
        evidence_fingerprint = digest(evidence.to_dict())
        manifest = EvidenceSetManifest(
            manifest_id=stable_id("manifest", adjudication.adjudication_id),
            expected_contribution_ids=(evidence.evidence_id,),
            expected_set_digest=fingerprint_set_digest((evidence_fingerprint,)),
            expected_count=1, completeness_required=True,
            snapshot_ref=handoff.payload_digest,
            expected_contribution_fingerprints=(evidence_fingerprint,),
            adjudication_snapshot_ref=digest(record),
            adjudication_id=adjudication.adjudication_id,
        )
        self.tam_ledgers.register_adjudication_manifest(manifest)
        return record

    def _persist_prefix(self, handoff, evidence, route, adjudication):
        self._audit_record_once("HANDOFF_VERIFIED", handoff, handoff.to_dict(),
                                subject_refs=(handoff.candidate_id, handoff.transition_id))
        self._audit_record_once("EVIDENCE_NORMALIZED", handoff, evidence.to_dict(),
                                subject_refs=(handoff.transition_id, evidence.evidence_id))
        route_record = {"decision": route.to_dict(),
                        "sealed_destination_binding": self.destination.binding_attestation()}
        self._audit_record_once("ROUTE_DECISION", handoff, route_record,
                                subject_refs=(handoff.transition_id, route.route_decision_id,
                                              route.destination_instance_ref))
        self._register_adjudication(handoff, evidence, route, adjudication)

    def _intent_from_audit(self, transition_id):
        row = self.tam_ledgers.db.execute(
            "SELECT payload FROM audit WHERE audit_event_id=?",
            (self._audit_id("ATTEMPT_INTENT", transition_id),),
        ).fetchone()
        if not row:
            return None
        wrapped = json.loads(row[0])
        record = wrapped.get("record")
        if wrapped.get("record_digest") != digest(record):
            raise CompletionRejected("attempt intent integrity failure")
        return record

    def _ensure_lifecycle(self, handoff, state, attempt_id, reason, authority_ref):
        head = self.tam_ledgers.lifecycle_head(handoff.transition_id)
        event_id = stable_id("life", handoff.transition_id, state.value)
        if head and head[2] == state.value:
            row = self.tam_ledgers.db.execute(
                "SELECT lifecycle_event_id,transition_id,seq,state,prior_ref,attempt_id,reason,authority_ref,effective_at "
                "FROM lifecycle WHERE lifecycle_event_id=?", (event_id,),
            ).fetchone()
            if not row:
                raise CompletionRejected("lifecycle head names a missing durable row")
            record = {"lifecycle_event_id": row[0], "transition_id": row[1],
                      "lifecycle_seq": row[2], "governance_state": row[3],
                      "prior_state_ref": row[4], "attempt_id": row[5],
                      "reason_codes": json.loads(row[6]), "authority_ref": row[7],
                      "effective_at": row[8]}
            if (record["attempt_id"] != attempt_id or record["reason_codes"] != [reason] or
                    record["authority_ref"] != authority_ref):
                raise CompletionRejected("existing lifecycle row conflicts with durable chain")
        else:
            seq = 1 if head is None else head[0] + 1
            rec = GovernanceLifecycleRecord(
                lifecycle_event_id=event_id, transition_id=handoff.transition_id,
                lifecycle_seq=seq, governance_state=state,
                prior_state_ref=None if head is None else head[1], attempt_id=attempt_id,
                reason_codes=(reason,), authority_ref=authority_ref,
                effective_at=iso_utc(self.tam_ledgers.clock.now()),
            )
            self.tam_ledgers.append_lifecycle(rec)
            record = as_jsonable(rec)
        self._audit_record_once(
            "LIFECYCLE_" + state.value, handoff, record,
            recorded_at=record["effective_at"], lifecycle_event_id=event_id,
            subject_refs=(handoff.transition_id, event_id, authority_ref),
        )
        return record

    def _load_and_verify_prefix(self, handoff):
        if self._load_record("HANDOFF_VERIFIED", handoff) != handoff.to_dict():
            raise CompletionRejected("durable handoff does not match the original transition")
        evidence = self._evidence(handoff)
        if self._load_record("EVIDENCE_NORMALIZED", handoff) != evidence.to_dict():
            raise CompletionRejected("durable normalized evidence does not match the handoff")
        try:
            route = self.route_classifier.classify(handoff)
            expected_adjudication = self.tam_policy.adjudicate(handoff, evidence, route)
        except RouteRejected as exc:
            route = exc.decision
            expected_adjudication = self._route_denial_adjudication(handoff, evidence, route)
        expected_route = {"decision": route.to_dict(),
                          "sealed_destination_binding": self.destination.binding_attestation()}
        if self._load_record("ROUTE_DECISION", handoff) != expected_route:
            raise CompletionRejected("durable route decision does not match the sealed adapter")
        adjudication_record = self._load_record("ADJUDICATION", handoff)
        if adjudication_record != as_jsonable(expected_adjudication):
            raise CompletionRejected("durable adjudication differs from current exact policy result")
        try:
            manifest = self.tam_ledgers.adjudication_manifest(expected_adjudication.adjudication_id)
        except Exception as exc:
            raise CompletionRejected("authoritative adjudication manifest missing") from exc
        fingerprint = digest(evidence.to_dict())
        if (manifest.adjudication_id != expected_adjudication.adjudication_id or
                manifest.adjudication_snapshot_ref != digest(adjudication_record) or
                manifest.expected_contribution_ids != (evidence.evidence_id,) or
                manifest.expected_contribution_fingerprints != (fingerprint,) or
                manifest.expected_set_digest != fingerprint_set_digest((fingerprint,))):
            raise CompletionRejected("authoritative adjudication manifest is not exact-bound")
        return evidence, route, expected_adjudication

    def _verify_sidecar_origin(self, handoff):
        persisted = self.sidecar_store.get_transition(handoff.transition_id)
        candidate = self.sidecar_store.get_candidate(handoff.candidate_id)
        if not persisted or not candidate:
            raise CompletionRejected("original Sidecar transition/candidate missing")
        if (persisted["candidate_id"] != handoff.candidate_id or
                persisted["payload_digest"] != handoff.payload_digest or
                persisted["semantic_identity"] != handoff.semantic_identity or
                candidate["admit_transition_id"] != handoff.transition_id or
                candidate["semantic_identity"] != handoff.semantic_identity):
            raise CompletionRejected("original Sidecar identity/digest binding failed")
        self.sidecar_store.verify_integrity()

    def _verify_lifecycle_row(self, lifecycle):
        row = self.tam_ledgers.db.execute(
            "SELECT lifecycle_event_id,transition_id,seq,state,prior_ref,attempt_id,reason,authority_ref,effective_at "
            "FROM lifecycle WHERE lifecycle_event_id=?", (lifecycle.get("lifecycle_event_id"),),
        ).fetchone()
        if not row:
            raise CompletionRejected("authoritative lifecycle row is missing")
        durable = {"lifecycle_event_id": row[0], "transition_id": row[1],
                   "lifecycle_seq": row[2], "governance_state": row[3],
                   "prior_state_ref": row[4], "attempt_id": row[5],
                   "reason_codes": json.loads(row[6]), "authority_ref": row[7],
                   "effective_at": row[8]}
        if durable != lifecycle:
            raise CompletionRejected("lifecycle table and audit evidence disagree")

    def _expected_authority_basis_refs(self, handoff, adjudication):
        """Exact authority-basis refs required by this orchestrator profile.

        The sandbox/reference profile preserves the proven three-reference contract.
        Versioned production successors may override this hook with a strictly stronger
        exact set; Gate H never accepts a subset or superset.
        """
        return {
            adjudication.adjudication_id,
            stable_id("evidence", handoff.transition_id, handoff.payload_digest),
            stable_id("route", handoff.transition_id),
        }

    def _verify_success_chain(self, handoff, adjudication):
        transition_id = handoff.transition_id
        authorization_id = stable_id("auth", transition_id)
        attempt_id = stable_id("attempt", transition_id)
        effect_id = "COUPLING_EFFECT:" + stable_id("effect", transition_id).split(":", 1)[1]
        intent = self._load_record("ATTEMPT_INTENT", handoff)
        attempt = intent.get("attempt_record") or {}
        if (attempt.get("transition_id") != transition_id or attempt.get("attempt_id") != attempt_id or
                attempt.get("authorization_id") != authorization_id or
                attempt.get("adjudication_id") != adjudication.adjudication_id or
                intent.get("effect_id") != effect_id or intent.get("payload_identity") != handoff.payload_digest):
            raise CompletionRejected("durable attempt/effect intent is not exact-bound")
        try:
            authorization = self.tam_ledgers.authorization_record(authorization_id)
        except Exception as exc:
            raise CompletionRejected("durable authorization is missing") from exc
        if (authorization.transition_id != transition_id or authorization.attempt_id != attempt_id or
                authorization.adjudication_id != adjudication.adjudication_id or
                authorization.destination_instance_ref != self.destination.destination_instance_ref or
                authorization.payload_identity != handoff.payload_digest or
                set(authorization.authority_basis_refs) != self._expected_authority_basis_refs(handoff, adjudication) or
                self.tam_ledgers.auth_state(authorization_id) != AuthState.CONSUMED.value):
            raise CompletionRejected("durable authorization state/bindings are inconsistent")
        result_record = self._load_record("DESTINATION_RESULT", handoff)
        destination_result = DestinationResult(**result_record)
        destination_result.serialize()
        observed = self.destination.read(effect_id)
        if (destination_result.transition_id != transition_id or destination_result.effect_id != effect_id or
                destination_result.authorization_id != authorization_id or
                destination_result.attempt_id != attempt_id or
                destination_result.destination_instance_ref != self.destination.destination_instance_ref or
                destination_result.precondition_digest != intent["value"]["precondition_digest"] or
                destination_result.finality != "COMMITTED" or not observed or
                observed[0] != handoff.payload_digest or observed[1] != intent["value"] or
                observed[2] != destination_result.transaction_ref):
            raise CompletionRejected("durable destination result/readback is inconsistent")
        recon_record = self._load_record("RECONCILIATION", handoff)
        envelope = ReconciliationEnvelope(**recon_record["envelope"])
        envelope.serialize()
        tam_recon = recon_record.get("tam_reconciliation") or {}
        if (envelope.reconciliation_id != stable_id("recon", transition_id) or
                envelope.transition_id != transition_id or envelope.effect_id != effect_id or
                envelope.attempt_id != attempt_id or
                envelope.destination_result_id != destination_result.destination_result_id or
                envelope.governance_state != "COMPLETE" or
                tam_recon.get("reconciliation_id") != envelope.reconciliation_id or
                tam_recon.get("transition_id") != transition_id or
                tam_recon.get("attempt_id") != attempt_id or
                destination_result.evidence_ref not in tam_recon.get("observed_evidence_refs", [])):
            raise CompletionRejected("durable reconciliation does not bind destination evidence")
        lifecycle = self._load_record("LIFECYCLE_COMPLETE", handoff)
        self._verify_lifecycle_row(lifecycle)
        head = self.tam_ledgers.lifecycle_head(transition_id)
        if (not head or head[1] != lifecycle.get("lifecycle_event_id") or head[2] != "COMPLETE" or
                lifecycle.get("attempt_id") != attempt_id or
                lifecycle.get("authority_ref") != envelope.reconciliation_id):
            raise CompletionRejected("durable completion lifecycle does not bind reconciliation")
        states = {row[0] for row in self.tam_ledgers.db.execute(
            "SELECT state FROM lifecycle WHERE transition_id=? AND state IN ('COMPLETE','BLOCKED_STABLE')",
            (transition_id,)).fetchall()}
        if states != {"COMPLETE"}:
            raise CompletionRejected("conflicting terminal lifecycle state")
        return envelope, lifecycle

    def _verify_block_chain(self, handoff, adjudication):
        if adjudication.adjudication_disposition != Disposition.REJECT:
            raise CompletionRejected("blocked completion lacks durable denial")
        transition_id = handoff.transition_id
        if self.tam_ledgers.auth_state(stable_id("auth", transition_id)) is not None:
            raise CompletionRejected("blocked completion conflicts with durable authorization")
        effect_id = "COUPLING_EFFECT:" + stable_id("effect", transition_id).split(":", 1)[1]
        if self.destination.read(effect_id) is not None:
            raise CompletionRejected("blocked completion conflicts with a destination effect")
        recon_record = self._load_record("RECONCILIATION", handoff)
        envelope = ReconciliationEnvelope(**recon_record["envelope"])
        envelope.serialize()
        if (envelope.reconciliation_id != stable_id("recon", transition_id) or
                envelope.transition_id != transition_id or envelope.governance_state != "BLOCKED_STABLE" or
                envelope.effect_id is not None or envelope.attempt_id is not None or
                envelope.destination_result_id is not None or
                recon_record.get("denial_authority_ref") != adjudication.adjudication_id):
            raise CompletionRejected("durable stable-block reconciliation is inconsistent")
        lifecycle = self._load_record("LIFECYCLE_BLOCKED_STABLE", handoff)
        self._verify_lifecycle_row(lifecycle)
        head = self.tam_ledgers.lifecycle_head(transition_id)
        if (not head or head[1] != lifecycle.get("lifecycle_event_id") or head[2] != "BLOCKED_STABLE" or
                lifecycle.get("attempt_id") is not None or
                lifecycle.get("authority_ref") != envelope.reconciliation_id):
            raise CompletionRejected("durable stable-block lifecycle is inconsistent")
        states = {row[0] for row in self.tam_ledgers.db.execute(
            "SELECT state FROM lifecycle WHERE transition_id=? AND state IN ('COMPLETE','BLOCKED_STABLE')",
            (transition_id,)).fetchall()}
        if states != {"BLOCKED_STABLE"}:
            raise CompletionRejected("conflicting terminal lifecycle state")
        return envelope, lifecycle

    def _apply_completion(self, handoff):
        """Gate H: derive completion only from the exact authoritative durable chain."""
        self.route_classifier.assert_destination(self.destination)
        self._verify_sidecar_origin(handoff)
        _, _, adjudication = self._load_and_verify_prefix(handoff)
        if adjudication.adjudication_disposition == Disposition.ROUTE_HISTORY:
            reconciliation, lifecycle = self._verify_success_chain(handoff, adjudication)
            downstream_wire = "COMPLETED"
            downstream_result = DownstreamResult.COMPLETED
        else:
            reconciliation, lifecycle = self._verify_block_chain(handoff, adjudication)
            downstream_wire = "BLOCKED"
            downstream_result = DownstreamResult.BLOCKED
        existing = self._maybe_record("SIDECAR_COMPLETION_AUTHORIZED", handoff)
        if existing:
            completion = SidecarCompletion(**existing)
        else:
            completion = SidecarCompletion(
                completion_id=stable_id("completion", handoff.transition_id),
                transition_id=handoff.transition_id, payload_digest=handoff.payload_digest,
                downstream_result=downstream_wire,
                reconciliation_id=reconciliation.reconciliation_id,
                lifecycle_event_id=lifecycle["lifecycle_event_id"],
                observed_at=iso_utc(self.tam_ledgers.clock.now()),
            )
            completion.serialize()
            self._audit_record_once(
                "SIDECAR_COMPLETION_AUTHORIZED", handoff, completion.to_dict(),
                recorded_at=completion.observed_at,
                lifecycle_event_id=lifecycle["lifecycle_event_id"],
                subject_refs=(handoff.transition_id, reconciliation.reconciliation_id,
                              lifecycle["lifecycle_event_id"], completion.completion_id),
            )
        if (completion.transition_id != handoff.transition_id or
                completion.payload_digest != handoff.payload_digest or
                completion.reconciliation_id != reconciliation.reconciliation_id or
                completion.lifecycle_event_id != lifecycle["lifecycle_event_id"] or
                completion.downstream_result != downstream_wire):
            raise CompletionRejected("durable Sidecar completion authorization is inconsistent")
        self.sidecar_store.apply_downstream_receipt(Receipt(
            transition_id=completion.transition_id, payload_digest=completion.payload_digest,
            downstream_result=downstream_result, receipt_ref=completion.completion_id,
            observed_at=completion.observed_at,
        ))
        return completion

    def _block(self, handoff, adjudication, reason, *, fault=None):
        existing = self._maybe_record("RECONCILIATION", handoff)
        if existing:
            envelope = ReconciliationEnvelope(**existing["envelope"])
        else:
            envelope = ReconciliationEnvelope(
                reconciliation_id=stable_id("recon", handoff.transition_id),
                transition_id=handoff.transition_id, effect_id=None, attempt_id=None,
                destination_result_id=None, governance_state="BLOCKED_STABLE",
                reason_codes=[reason], reconciled_at=iso_utc(self.tam_ledgers.clock.now()),
            )
            envelope.serialize()
            self._audit_record_once(
                "RECONCILIATION", handoff,
                {"envelope": envelope.to_dict(),
                 "denial_authority_ref": adjudication.adjudication_id,
                 "tam_reconciliation": None},
                recorded_at=envelope.reconciled_at,
                subject_refs=(handoff.transition_id, adjudication.adjudication_id,
                              envelope.reconciliation_id),
            )
        if fault == "after_block_reconciliation":
            raise InjectedCrash("after stable-block reconciliation before lifecycle")
        lifecycle = self._ensure_lifecycle(
            handoff, GovernanceState.BLOCKED_STABLE, None,
            reason, envelope.reconciliation_id,
        )
        if fault == "after_block_lifecycle":
            raise InjectedCrash("after stable-block lifecycle before Sidecar completion")
        completion = self._apply_completion(handoff)
        return {"status": "BLOCKED", "transition_id": handoff.transition_id,
                "adjudication_id": adjudication.adjudication_id,
                "reconciliation_id": envelope.reconciliation_id,
                "lifecycle_event_id": lifecycle["lifecycle_event_id"],
                "completion_id": completion.completion_id}

    def process(self, outbox_row, *, fault=None):
        with self.destination.transition_guard():
            self.route_classifier.assert_destination(self.destination)
            handoff = self.gate.verify(outbox_row)
            handoff.serialize()
            self._audit_record_once("HANDOFF_VERIFIED", handoff, handoff.to_dict(),
                                    subject_refs=(handoff.candidate_id, handoff.transition_id))
            if fault == "after_handoff_verification":
                raise InjectedCrash("after Sidecar/Coupling verification")
            evidence = self._evidence(handoff)
            self._audit_record_once("EVIDENCE_NORMALIZED", handoff, evidence.to_dict(),
                                    subject_refs=(handoff.transition_id, evidence.evidence_id))
            if fault == "after_provenance_normalization":
                raise InjectedCrash("after provenance normalization")
            try:
                route = self.route_classifier.classify(handoff)
            except RouteRejected as exc:
                route = exc.decision
                route_record = {"decision": route.to_dict(),
                                "sealed_destination_binding": self.destination.binding_attestation()}
                self._audit_record_once("ROUTE_DECISION", handoff, route_record,
                                        subject_refs=(handoff.transition_id, route.route_decision_id,
                                                      route.destination_instance_ref))
                adjudication = self._route_denial_adjudication(handoff, evidence, route)
                self._register_adjudication(handoff, evidence, route, adjudication)
                return self._block(handoff, adjudication, "ROUTE_NOT_ALLOWED", fault=fault)
            route_record = {"decision": route.to_dict(),
                            "sealed_destination_binding": self.destination.binding_attestation()}
            self._audit_record_once("ROUTE_DECISION", handoff, route_record,
                                    subject_refs=(handoff.transition_id, route.route_decision_id,
                                                  route.destination_instance_ref))
            if fault == "after_route_classification":
                raise InjectedCrash("after route classification")
            if fault == "before_tam_adjudication":
                raise InjectedCrash("before TAM adjudication")
            adjudication = self.tam_policy.adjudicate(handoff, evidence, route)
            self._register_adjudication(handoff, evidence, route, adjudication)
            if fault == "after_tam_adjudication":
                raise InjectedCrash("after TAM adjudication before authorization")
            if adjudication.adjudication_disposition != Disposition.ROUTE_HISTORY:
                return self._block(handoff, adjudication, "TAM_STABLE_DENIAL", fault=fault)

            transition_id = handoff.transition_id
            attempt_id = stable_id("attempt", transition_id)
            authorization_id = stable_id("auth", transition_id)
            effect_id = "COUPLING_EFFECT:" + stable_id("effect", transition_id).split(":", 1)[1]
            reconciliation_id = stable_id("recon", transition_id)
            head = self.tam_ledgers.lifecycle_head(transition_id)
            if head is None or head[2] == GovernanceState.ACTIVE_PENDING.value:
                self._ensure_lifecycle(handoff, GovernanceState.ACTIVE_PENDING, attempt_id,
                                       "TAM_ADJUDICATED", adjudication.adjudication_id)

            intent = self._intent_from_audit(transition_id)
            if intent is None:
                preconditions = self.destination.read_preconditions(effect_id)
                precondition_digest = digest(preconditions)
                value = {
                    "authorization_id": authorization_id, "attempt_id": attempt_id,
                    "precondition_digest": precondition_digest, "provenance_ref": evidence.evidence_id,
                    "recorded_at": handoff.created_at, "semantic_identity": handoff.semantic_identity,
                    "transition_id": transition_id,
                }
                attempt = AttemptRecord(
                    attempt_id, transition_id, adjudication.adjudication_id,
                    authorization_id, 1, "HISTORY_SANDBOX_ADAPTER_v0.1.1",
                    Destination.HISTORY, handoff.created_at,
                )
                intent = {"effect_id": effect_id, "preconditions": preconditions, "value": value,
                          "payload_identity": handoff.payload_digest,
                          "attempt_record": as_jsonable(attempt)}
                self._audit_record_once(
                    "ATTEMPT_INTENT", handoff, intent,
                    subject_refs=(transition_id, adjudication.adjudication_id,
                                  authorization_id, attempt_id, effect_id),
                )

            if fault == "before_authorization":
                raise InjectedCrash("before TAM authorization")

            state = self.tam_ledgers.auth_state(authorization_id)
            if state is None:
                cap = self.adapter.current_capability()
                value = intent["value"]
                semantic_key = canonical_semantic_effect_key(
                    Destination.HISTORY, effect_id, "SET", {"value": value}, version="1")
                semantic_ref = canonical_semantic_identity_ref(
                    Destination.HISTORY, effect_id, "SET", {"value": value})
                authority_instance = stable_id("authority-instance", transition_id)
                auth = AuthorizationRecord(
                    authorization_id=authorization_id, transition_id=transition_id,
                    attempt_id=attempt_id, adjudication_id=adjudication.adjudication_id,
                    destination=Destination.HISTORY,
                    destination_instance_ref=self.destination.destination_instance_ref,
                    governed_subject=effect_id, payload_identity=handoff.payload_digest,
                    operation_payload_digest=mutation_payload_digest(value),
                    policy_id=adjudication.policy_id, policy_version=adjudication.policy_version,
                    authority_basis_refs=(adjudication.adjudication_id, evidence.evidence_id,
                                          route.route_decision_id),
                    precondition_snapshot=intent["preconditions"],
                    authorized_completion_criterion=adjudication.authorized_completion_criterion,
                    issued_at=iso_utc(self.tam_ledgers.clock.now()),
                    semantic_effect_key=semantic_key, canonical_effect_version="1",
                    authority_instance_ref=authority_instance, issuer_ref="TAM_LOCAL",
                    issuer_proof_ref=stable_id("decision-proof", transition_id),
                    route_enforcement_snapshot=EnforcementLevel.MEDIATED,
                    dedupe_evidence_valid_until="2031-01-01T00:00:00.000000Z",
                    semantic_identity_ref=semantic_ref,
                    authority_decision_ref=stable_id("authority-decision", transition_id),
                    capability_snapshot_ref=cap.snapshot_ref, capability_epoch=cap.capability_epoch,
                    durability_profile_version=cap.durability_profile_version,
                    schema_version="0.4.7",
                )
                self.tam_ledgers.issue_authorization(auth)
                state = AuthState.ISSUED.value

            if fault == "after_authorization":
                raise InjectedCrash("after authorization before destination")

            value = intent["value"]
            if state in {AuthState.RESERVED_UNCERTAIN.value, AuthState.RESERVED.value}:
                governance = self.adapter.reconcile_uncertain(authorization_id, expected_value=value)
                if governance == GovernanceState.ACTIVE_PENDING:
                    state = AuthState.RELEASED.value
                elif governance != GovernanceState.COMPLETE:
                    return {"status": "PENDING_RECONCILIATION", "transition_id": transition_id,
                            "authorization_id": authorization_id, "effect_id": effect_id}
                else:
                    state = AuthState.CONSUMED.value

            if state in {AuthState.ISSUED.value, AuthState.RELEASED.value}:
                result = self.adapter.execute(
                    authorization_id, payload_identity=handoff.payload_digest, value=value,
                    simulate_timeout_after_commit=(fault == "lost_ack"),
                    simulate_crash_after_reserve=(fault == "after_reserve"),
                )
                if result == "RESERVED_UNCERTAIN":
                    return {"status": "PENDING_RECONCILIATION", "transition_id": transition_id,
                            "authorization_id": authorization_id, "attempt_id": attempt_id,
                            "effect_id": effect_id, "reconciliation_id": reconciliation_id}

            if fault == "after_adapter_response":
                raise InjectedCrash("after adapter response before readback")

            observed = self.destination.read(effect_id)
            if not observed or observed[1] != value:
                return {"status": "PENDING_RECONCILIATION", "transition_id": transition_id,
                        "authorization_id": authorization_id, "effect_id": effect_id}
            if fault == "after_readback":
                raise InjectedCrash("after destination readback before reconciliation")
            destination_result = DestinationResult(
                destination_result_id=stable_id("destination-result", transition_id),
                transition_id=transition_id, effect_id=effect_id,
                authorization_id=authorization_id, attempt_id=attempt_id,
                destination_instance_ref=self.destination.destination_instance_ref,
                precondition_digest=value["precondition_digest"], transaction_ref=observed[2],
                finality="COMMITTED", evidence_ref=stable_id("finality", observed[2]),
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
                    reconciliation_id=reconciliation_id, transition_id=transition_id,
                    effect_id=effect_id, attempt_id=attempt_id,
                    destination_result_id=destination_result.destination_result_id,
                    governance_state="COMPLETE",
                    reason_codes=["AUTHORITATIVE_READBACK_MATCH"],
                    reconciled_at=iso_utc(self.tam_ledgers.clock.now()),
                )
                reconciliation.serialize()
                tam_reconciliation = ReconciliationRecord(
                    reconciliation_id, transition_id, attempt_id,
                    adjudication.authorized_completion_criterion,
                    (destination_result.evidence_ref,), GovernanceState.COMPLETE,
                    ("AUTHORITATIVE_READBACK_MATCH",), None,
                    reconciliation.reconciled_at,
                )
                self._audit_record_once(
                    "RECONCILIATION", handoff,
                    {"envelope": reconciliation.to_dict(),
                     "tam_reconciliation": as_jsonable(tam_reconciliation)},
                    recorded_at=reconciliation.reconciled_at,
                    subject_refs=(transition_id, authorization_id, attempt_id, effect_id,
                                  destination_result.destination_result_id, reconciliation_id),
                )
            if fault == "after_reconciliation_before_lifecycle":
                raise InjectedCrash("after reconciliation before TAM lifecycle")
            lifecycle = self._ensure_lifecycle(
                handoff, GovernanceState.COMPLETE, attempt_id,
                "DESTINATION_FINALITY_RECONCILED", reconciliation_id,
            )
            if fault == "after_reconciliation":
                raise InjectedCrash("after reconciliation before Sidecar completion")
            completion = self._apply_completion(handoff)
            if fault == "after_sidecar_terminal":
                raise InjectedCrash("after producer terminal state")
            return {
                "status": "COMPLETED", "transition_id": transition_id,
                "correlation_id": handoff.correlation_id, "evidence_id": evidence.evidence_id,
                "route_decision_id": route.route_decision_id,
                "adjudication_id": adjudication.adjudication_id,
                "authorization_id": authorization_id, "attempt_id": attempt_id,
                "effect_id": effect_id,
                "destination_result_id": destination_result.destination_result_id,
                "reconciliation_id": reconciliation_id,
                "lifecycle_event_id": lifecycle["lifecycle_event_id"],
                "completion_id": completion.completion_id,
            }
