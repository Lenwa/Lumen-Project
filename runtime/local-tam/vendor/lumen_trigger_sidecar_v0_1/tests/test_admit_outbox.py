from contextlib import closing
import sqlite3

from lumen_trigger_sidecar_v0_1.hashing import canonical_payload_and_digest
from lumen_trigger_sidecar_v0_1.models import ImmutableTransitionConflictError
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class AdmitOutboxTests(SidecarTestCase):
    def setUp(self):
        super().setUp()
        self.nominate()

    def test_admit_sets_pending(self):
        self.admit()
        self.assertEqual(self.store.get_candidate("c-1")["status"], "ADMIT_PENDING")

    def test_invalid_semantic_admission_is_non_mutating_and_does_not_consume_transition(self):
        for payload in ({}, {"decision": "ADMIT"}, {"decision": "REJECT", "admission_basis": "LUMEN_REVIEW_ADMIT"}):
            with self.assertRaises(ValueError):
                self.store.admit("c-1", payload, destination_hint="STANDING_HISTORY_JOURNAL_V0_3_3")
            self.assertEqual(self.store.get_candidate("c-1")["status"], "ACTIVE")
            self.assertEqual(self.store.count("orchestration_outbox"), 0)
        issued = self.store.admit(
            "c-1", {"decision": "ADMIT", "admission_basis": "LUMEN_REVIEW_ADMIT"},
            destination_hint="STANDING_HISTORY_JOURNAL_V0_3_3",
        )
        self.assertFalse(issued.reused)
        self.assertEqual(self.store.get_candidate("c-1")["status"], "ADMIT_PENDING")

    def test_admit_creates_exactly_one_outbox_event(self):
        self.admit()
        self.assertEqual(self.store.count("orchestration_outbox"), 1)

    def test_repeated_admit_returns_same_transition(self):
        first = self.admit()
        second = self.admit()
        self.assertEqual(second.transition_id, first.transition_id)
        self.assertTrue(second.reused)

    def test_unique_candidate_transition_kind_is_database_enforced(self):
        first = self.admit()
        row = self.store.get_transition(first.transition_id)
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute(
                    """INSERT INTO orchestration_outbox
                       (transition_id,candidate_id,semantic_identity,transition_kind,payload,payload_digest,
                        destination_hint,created_at,delivery_state,attempt_count)
                       VALUES ('different','c-1','sem-1','CONTINUITY_ADMIT',?,?,?,?,'READY',0)""",
                    (row["payload"], row["payload_digest"], row["destination_hint"], row["created_at"]),
                )

    def test_payload_digest_is_deterministic(self):
        left = canonical_payload_and_digest({"b": 2, "a": [1, {"x": "é"}]})
        right = canonical_payload_and_digest({"a": [1, {"x": "é"}], "b": 2})
        self.assertEqual(left, right)

    def test_immutable_outbox_payload_cannot_change(self):
        issued = self.admit()
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("UPDATE orchestration_outbox SET payload='{}' WHERE transition_id=?", (issued.transition_id,))

    def test_immutable_outbox_transition_cannot_be_deleted(self):
        issued = self.admit()
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("DELETE FROM orchestration_outbox WHERE transition_id=?", (issued.transition_id,))

    def test_retry_with_changed_payload_fails_closed(self):
        self.admit()
        with self.assertRaises(ImmutableTransitionConflictError):
            self.store.admit("c-1", {"decision": "ADMIT", "admission_basis": "LUMEN_REVIEW_ADMIT", "changed": True}, destination_hint="ORCHESTRATOR_V0_1")

    def test_ready_query_returns_issued_transition(self):
        issued = self.admit()
        self.assertEqual([x["transition_id"] for x in self.store.list_ready_outbox()], [issued.transition_id])
