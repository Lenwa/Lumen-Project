from lumen_trigger_sidecar_v0_1.models import InjectedFailure
from lumen_trigger_sidecar_v0_1.sidecar_store import SidecarStore
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class CrashAtomicityTests(SidecarTestCase):
    def test_failure_before_admit_commit_leaves_no_partial_outbox(self):
        self.nominate()
        with self.assertRaises(InjectedFailure):
            self.store.admit("c-1", {"decision": "ADMIT"}, destination_hint="ORCH", _failure_point="before_commit")
        self.assertEqual(self.store.get_candidate("c-1")["status"], "ACTIVE")
        self.assertEqual(self.store.count("orchestration_outbox"), 0)

    def test_failure_after_admit_commit_is_recoverable(self):
        self.nominate()
        with self.assertRaises(InjectedFailure):
            self.store.admit("c-1", {"decision": "ADMIT"}, destination_hint="ORCH", _failure_point="after_commit")
        reopened = SidecarStore(self.db, clock=self.clock, evidence_resolver=self.resolver)
        reopened.initialize()
        self.assertEqual(reopened.get_candidate("c-1")["status"], "ADMIT_PENDING")
        self.assertEqual(reopened.count("orchestration_outbox"), 1)

    def test_failure_during_reject_cannot_lose_candidate(self):
        self.nominate()
        with self.assertRaises(InjectedFailure):
            self.store.reject("c-1", reason_codes=["NO"], _failure_point="before_commit")
        self.assertIsNotNone(self.store.get_candidate("c-1"))
        self.assertIsNone(self.store.get_residue("c-1"))

    def test_failure_during_expire_cannot_lose_candidate(self):
        self.nominate(ttl=1)
        with self.assertRaises(InjectedFailure):
            self.store.expire_due(effective_now=self.clock.advance(seconds=1), _failure_point="before_commit")
        self.assertIsNotNone(self.store.get_candidate("c-1"))
        self.assertIsNone(self.store.get_residue("c-1"))

    def test_restart_reuses_transition_identity(self):
        self.nominate()
        first = self.admit()
        reopened = SidecarStore(self.db, clock=self.clock, evidence_resolver=self.resolver)
        reopened.initialize()
        second = reopened.admit(
            "c-1", {"schema": "handoff-v0.1", "evidence": ["e-1"], "decision": "ADMIT", "admission_basis": "LUMEN_REVIEW_ADMIT"},
            destination_hint="ORCHESTRATOR_V0_1"
        )
        self.assertEqual(second.transition_id, first.transition_id)
        self.assertEqual(reopened.count("orchestration_outbox"), 1)
