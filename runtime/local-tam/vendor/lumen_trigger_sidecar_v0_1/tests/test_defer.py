from contextlib import closing
import sqlite3
from datetime import timedelta

from lumen_trigger_sidecar_v0_1.models import InvalidTransitionError
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class DeferTests(SidecarTestCase):
    def test_first_defer_succeeds(self):
        self.nominate()
        row = self.store.defer("c-1", next_review_after=self.clock.now + timedelta(minutes=30))
        self.assertEqual(row["status"], "DEFERRED")

    def test_defer_count_becomes_one(self):
        self.nominate()
        row = self.store.defer("c-1", next_review_after=self.clock.now + timedelta(minutes=30))
        self.assertEqual(row["defer_count"], 1)

    def test_defer_does_not_change_expiration(self):
        self.nominate()
        before = self.store.get_candidate("c-1")["expires_at"]
        self.store.defer("c-1", next_review_after=self.clock.now + timedelta(minutes=30))
        self.assertEqual(self.store.get_candidate("c-1")["expires_at"], before)

    def test_second_defer_fails_closed(self):
        self.nominate()
        self.store.defer("c-1", next_review_after=self.clock.now + timedelta(minutes=30))
        with self.assertRaises(InvalidTransitionError):
            self.store.defer("c-1", next_review_after=self.clock.now + timedelta(minutes=60))

    def test_deferred_candidate_waits_until_next_review(self):
        self.nominate()
        due = self.clock.now + timedelta(minutes=30)
        self.store.defer("c-1", next_review_after=due)
        self.assertEqual(self.store.list_reviewable(effective_now=due - timedelta(seconds=1)), [])
        self.assertEqual([x["candidate_id"] for x in self.store.list_reviewable(effective_now=due)], ["c-1"])

    def test_database_rejects_expiration_mutation(self):
        self.nominate()
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("UPDATE review_candidates SET expires_at='2099-01-01' WHERE candidate_id='c-1'")
