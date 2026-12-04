from __future__ import annotations

import hashlib
import sqlite3
import tempfile
import threading
import unittest
from datetime import timedelta
from pathlib import Path

from lumen_trigger_sidecar_v0_1.contracts import Receipt
from lumen_trigger_sidecar_v0_1.enums import DownstreamResult
from lumen_trigger_sidecar_v0_1.models import (
    CandidateExpiredError,
    InvalidTransitionError,
    SchemaMismatchError,
)
from lumen_trigger_sidecar_v0_1.sidecar_store import SidecarStore, isoformat
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase, T0


class ExpiryTransactionRepairTests(SidecarTestCase):
    def test_expired_admit_is_terminalized_without_outbox(self):
        self.nominate(ttl=1)
        with self.assertRaises(CandidateExpiredError):
            self.store.admit(
                "c-1", {"decision": "ADMIT"}, destination_hint="ORCHESTRATOR_V0_1",
                effective_now=T0 + timedelta(seconds=1),
            )
        self.assertEqual(self.store.get_residue("c-1")["final_disposition"], "EXPIRED")
        self.assertEqual(self.store.count("orchestration_outbox"), 0)

    def test_all_review_dispositions_check_expiry_inside_transaction(self):
        operations = (
            lambda cid: self.store.defer(
                cid, next_review_after=T0 + timedelta(hours=2),
                effective_now=T0 + timedelta(seconds=1),
            ),
            lambda cid: self.store.reject(
                cid, reason_codes=["NO"], effective_now=T0 + timedelta(seconds=1)
            ),
            lambda cid: self.store.supersede_bound(
                cid, self.bound(f"replacement-{cid}", f"replacement-sem-{cid}", source_bytes=b"replacement"),
                reason="NEWER", effective_now=T0 + timedelta(seconds=1),
            ),
        )
        for index, operation in enumerate(operations):
            cid = f"expired-{index}"
            self.store.nominate_bound(self.bound(cid, f"sem-expired-{index}", validity_seconds=120), ttl_seconds=1)
            with self.assertRaises(CandidateExpiredError):
                operation(cid)
            self.assertEqual(self.store.get_residue(cid)["final_disposition"], "EXPIRED")

    def test_repeated_expiry_vs_admit_race_never_admits_post_expiry(self):
        for iteration in range(100):
            cid = f"race-{iteration}"
            self.store.nominate_bound(self.bound(cid, f"race-sem-{iteration}", validity_seconds=120), ttl_seconds=1)
            barrier = threading.Barrier(2)
            errors = []

            def expire():
                try:
                    barrier.wait()
                    self.store.expire_due(effective_now=T0 + timedelta(seconds=1))
                except BaseException as exc:  # captured for main-thread assertion
                    errors.append(exc)

            def admit():
                try:
                    barrier.wait()
                    self.store.admit(
                        cid, {"decision": "ADMIT", "trial": iteration},
                        destination_hint="ORCHESTRATOR_V0_1",
                        effective_now=T0 + timedelta(seconds=1),
                    )
                    errors.append(AssertionError("post-expiry ADMIT succeeded"))
                except CandidateExpiredError:
                    pass
                except BaseException as exc:  # captured for main-thread assertion
                    errors.append(exc)

            threads = [threading.Thread(target=expire), threading.Thread(target=admit)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(errors, [], f"trial {iteration}: {errors}")
            self.assertEqual(self.store.get_residue(cid)["final_disposition"], "EXPIRED")
        self.assertEqual(self.store.count("orchestration_outbox"), 0)


class BindingRepairTests(SidecarTestCase):
    def setUp(self):
        super().setUp()
        self.nominate()

    def test_outbox_requires_exact_candidate_lifecycle_binding(self):
        transition_id = "forged-transition"
        conn = self.store._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE review_candidates SET status='ADMIT_PENDING', admit_transition_id=? WHERE candidate_id='c-1'",
                (transition_id,),
            )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """INSERT INTO orchestration_outbox
                       (transition_id,candidate_id,semantic_identity,transition_kind,payload,payload_digest,
                        destination_hint,created_at,delivery_state,attempt_count)
                       VALUES (?,?,?,'CONTINUITY_ADMIT','{}','sha256:x','ORCHESTRATOR_V0_1',?,'READY',0)""",
                    (transition_id, "c-1", "wrong-semantic-identity", isoformat(T0)),
                )
        finally:
            conn.rollback()
            conn.close()
        self.assertEqual(self.store.get_candidate("c-1")["status"], "ACTIVE")

    def test_integrity_verifier_reports_zero_mismatches(self):
        self.admit()
        self.assertEqual(
            self.store.verify_integrity(),
            {"candidate_outbox_mismatches": 0, "ingress_block_mismatches": 0, "terminal_receipt_mismatches": 0},
        )

    def test_terminal_states_cannot_be_asserted_without_receipt(self):
        issued = self.admit()
        with self.assertRaises(sqlite3.IntegrityError):
            with self.store._transaction() as conn:
                conn.execute(
                    "UPDATE review_candidates SET status='CLOSED_ADMITTED' WHERE candidate_id='c-1'"
                )
        with self.assertRaises(sqlite3.IntegrityError):
            with self.store._transaction() as conn:
                conn.execute(
                    "UPDATE orchestration_outbox SET delivery_state='ACKNOWLEDGED' WHERE transition_id=?",
                    (issued.transition_id,),
                )

    def test_direct_matching_receipt_atomically_drives_both_terminal_states(self):
        issued = self.admit()
        with self.store._transaction() as conn:
            conn.execute(
                """INSERT INTO downstream_receipts
                   (transition_id,payload_digest,downstream_result,receipt_ref,observed_at)
                   VALUES (?,?, 'COMPLETED','receipt:direct',?)""",
                (issued.transition_id, issued.payload_digest, isoformat(T0)),
            )
        self.assertEqual(self.store.get_candidate("c-1")["status"], "CLOSED_ADMITTED")
        self.assertEqual(self.store.get_transition(issued.transition_id)["delivery_state"], "ACKNOWLEDGED")
        self.assertEqual(self.store.verify_integrity()["terminal_receipt_mismatches"], 0)

    def test_wrong_digest_receipt_is_database_rejected(self):
        issued = self.admit()
        with self.assertRaises(sqlite3.IntegrityError):
            with self.store._transaction() as conn:
                conn.execute(
                    """INSERT INTO downstream_receipts
                       (transition_id,payload_digest,downstream_result,receipt_ref,observed_at)
                       VALUES (?,'sha256:wrong','COMPLETED','receipt:wrong',?)""",
                    (issued.transition_id, isoformat(T0)),
                )
        self.assertEqual(self.store.get_candidate("c-1")["status"], "ADMIT_PENDING")


class SchemaIdentityRepairTests(unittest.TestCase):
    def test_same_version_tampered_schema_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "tampered.sqlite"
            store = SidecarStore(db)
            store.initialize()
            conn = sqlite3.connect(db)
            try:
                conn.execute("DROP TRIGGER trg_outbox_insert_binding_guard")
                conn.commit()
            finally:
                conn.close()
            with self.assertRaises(SchemaMismatchError):
                SidecarStore(db).initialize()

    def test_incompatible_store_is_rejected_without_byte_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "incompatible.sqlite"
            conn = sqlite3.connect(db)
            try:
                conn.execute(
                    "CREATE TABLE schema_meta(schema_name TEXT PRIMARY KEY, schema_version TEXT, created_at TEXT)"
                )
                conn.execute(
                    "INSERT INTO schema_meta VALUES ('lumen_trigger_sidecar','v9','2026-09-11T00:00:00Z')"
                )
                conn.commit()
            finally:
                conn.close()
            before = hashlib.sha256(db.read_bytes()).hexdigest()
            with self.assertRaises(SchemaMismatchError):
                SidecarStore(db).initialize()
            after = hashlib.sha256(db.read_bytes()).hexdigest()
            self.assertEqual(after, before)


class ReconsiderationIdentityRepairTests(SidecarTestCase):
    def setUp(self):
        super().setUp()
        self.nominate()
        self.store.reject("c-1", reason_codes=["INSUFFICIENT"])

    def test_reworded_evidence_with_same_source_hash_is_not_fresh(self):
        with self.assertRaises(InvalidTransitionError):
            self.store.reconsider_bound(
                "c-1",
                self.bound("c-2", "sem-1", evidence="different non-empty words",
                           source_ref="evidence:c-1", source_bytes=b"authoritative evidence for c-1"),
                reconsideration_reason="REWORDING",
            )

    def test_distinct_source_and_evidence_identity_is_accepted(self):
        self.store.reconsider_bound(
            "c-1",
            self.bound("c-2", "sem-1", evidence="new measured evidence",
                       source_ref="evidence:c-2", source_bytes=b"genuinely new evidence"),
            reconsideration_reason="NEW_EVIDENCE",
        )
        candidate = self.store.get_candidate("c-2")
        residue = self.store.get_residue("c-1")
        self.assertNotEqual(candidate["evidence_identity"], residue["evidence_identity"])


class ConnectionClosureRepairTests(SidecarTestCase):
    def test_all_nontransactional_read_helpers_close_connections(self):
        original_connect = self.store._connect
        connections = []

        def tracked_connect():
            connection = original_connect()
            connections.append(connection)
            return connection

        self.store._connect = tracked_connect
        self.store.schema_identity()
        self.store.list_reviewable()
        self.store.list_ready_outbox()
        self.store.get_transition("missing")
        self.store.get_candidate("missing")
        self.store.get_residue("missing")
        self.store.count("review_candidates")
        self.store.verify_integrity()
        self.assertEqual(len(connections), 8)
        for connection in connections:
            with self.assertRaises(sqlite3.ProgrammingError):
                connection.execute("SELECT 1")


if __name__ == "__main__":
    unittest.main()
