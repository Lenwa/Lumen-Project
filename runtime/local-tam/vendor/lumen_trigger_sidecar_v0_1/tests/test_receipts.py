from contextlib import closing
import sqlite3

from lumen_trigger_sidecar_v0_1.contracts import Receipt
from lumen_trigger_sidecar_v0_1.enums import DownstreamResult
from lumen_trigger_sidecar_v0_1.models import InvalidTransitionError, ReceiptMismatchError
from lumen_trigger_sidecar_v0_1.sidecar_store import isoformat
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class ReceiptTests(SidecarTestCase):
    def setUp(self):
        super().setUp()
        self.nominate()
        self.issued = self.admit()

    def receipt(self, result=DownstreamResult.COMPLETED, digest=None, ref="receipt:1"):
        return Receipt(
            transition_id=self.issued.transition_id,
            payload_digest=digest or self.issued.payload_digest,
            downstream_result=result,
            receipt_ref=ref,
            observed_at=isoformat(self.clock.now),
        )

    def test_completed_receipt_closes_candidate(self):
        result = self.store.apply_downstream_receipt(self.receipt())
        self.assertEqual(result.candidate_status, "CLOSED_ADMITTED")

    def test_blocked_receipt_blocks_candidate(self):
        result = self.store.apply_downstream_receipt(self.receipt(DownstreamResult.BLOCKED))
        self.assertEqual(result.candidate_status, "ADMIT_BLOCKED")

    def test_admit_blocked_cannot_regress_to_active(self):
        self.store.apply_downstream_receipt(self.receipt(DownstreamResult.BLOCKED))
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("UPDATE review_candidates SET status='ACTIVE' WHERE candidate_id='c-1'")

    def test_duplicate_identical_receipt_is_idempotent(self):
        receipt = self.receipt()
        first = self.store.apply_downstream_receipt(receipt)
        second = self.store.apply_downstream_receipt(receipt)
        self.assertFalse(first.idempotent_replay)
        self.assertTrue(second.idempotent_replay)
        self.assertEqual(self.store.count("downstream_receipts"), 1)

    def test_digest_mismatch_changes_nothing(self):
        with self.assertRaises(ReceiptMismatchError):
            self.store.apply_downstream_receipt(self.receipt(digest="sha256:wrong"))
        self.assertEqual(self.store.get_candidate("c-1")["status"], "ADMIT_PENDING")
        self.assertEqual(self.store.count("downstream_receipts"), 0)

    def test_conflicting_second_receipt_fails_closed(self):
        self.store.apply_downstream_receipt(self.receipt())
        with self.assertRaises(ReceiptMismatchError):
            self.store.apply_downstream_receipt(self.receipt(DownstreamResult.BLOCKED, ref="receipt:2"))

    def test_failed_stable_receipt_does_not_claim_completion(self):
        result = self.store.apply_downstream_receipt(self.receipt(DownstreamResult.FAILED_STABLE))
        self.assertEqual(result.candidate_status, "ADMIT_BLOCKED")
        self.assertEqual(self.store.get_transition(self.issued.transition_id)["delivery_state"], "FAILED_STABLE")

    def test_terminal_delivery_state_cannot_reopen(self):
        self.store.apply_downstream_receipt(self.receipt())
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute(
                    "UPDATE orchestration_outbox SET delivery_state='READY' WHERE transition_id=?",
                    (self.issued.transition_id,),
                )
