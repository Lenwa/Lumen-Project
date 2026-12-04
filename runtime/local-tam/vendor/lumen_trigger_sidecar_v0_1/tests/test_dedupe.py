from contextlib import closing
from datetime import timedelta

from lumen_trigger_sidecar_v0_1.enums import TriggerClass
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class DedupeTests(SidecarTestCase):
    def test_duplicate_active_identity_creates_no_second_candidate(self):
        self.nominate("c-1", "same")
        outcome = self.store.nominate_bound(self.bound("c-2", "same"))
        self.assertEqual(outcome.result, "DUPLICATE")
        self.assertEqual(outcome.candidate_id, "c-1")
        self.assertEqual(self.store.count("review_candidates"), 1)

    def test_duplicate_deferred_identity_creates_no_second_candidate(self):
        self.nominate("c-1", "same")
        self.store.defer("c-1", next_review_after=self.clock.now + timedelta(minutes=10))
        outcome = self.store.nominate_bound(self.bound("c-2", "same"))
        self.assertEqual(outcome.result, "DUPLICATE")
        self.assertEqual(self.store.count("review_candidates"), 1)

    def test_duplicate_terminal_identity_does_not_resurrect(self):
        self.nominate("c-1", "same")
        self.store.reject("c-1", reason_codes=["NOT_MATERIAL"])
        outcome = self.store.nominate_bound(self.bound("c-2", "same"))
        self.assertEqual(outcome.result, "DUPLICATE")
        self.assertEqual(outcome.prior_disposition, "REJECTED")
        self.assertEqual(self.store.count("review_candidates"), 0)

    def test_duplicate_trigger_event_points_to_existing_identity(self):
        self.nominate("c-1", "same")
        self.store.nominate_bound(self.bound("c-2", "same", trigger_class=TriggerClass.REPLAY))
        with closing(self.store._connect()) as conn, conn:
            row = conn.execute("SELECT * FROM trigger_events WHERE result='DUPLICATE'").fetchone()
        self.assertEqual(row["candidate_id"], "c-1")
        self.assertEqual(row["trigger_class"], "REPLAY")
