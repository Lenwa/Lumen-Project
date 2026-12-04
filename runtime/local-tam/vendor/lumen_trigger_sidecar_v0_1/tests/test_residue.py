from contextlib import closing
import sqlite3

from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class ResidueTests(SidecarTestCase):
    def test_reject_atomically_moves_candidate_to_residue(self):
        self.nominate()
        self.store.reject("c-1", reason_codes=["NO_CHANGE"])
        self.assertIsNone(self.store.get_candidate("c-1"))
        self.assertEqual(self.store.get_residue("c-1")["final_disposition"], "REJECTED")

    def test_expiry_atomically_moves_candidate_to_residue(self):
        self.nominate(ttl=10)
        expired = self.store.expire_due(effective_now=self.clock.advance(seconds=10))
        self.assertEqual(expired, ["c-1"])
        self.assertIsNone(self.store.get_candidate("c-1"))
        self.assertEqual(self.store.get_residue("c-1")["final_disposition"], "EXPIRED")

    def test_expiry_boundary_is_inclusive(self):
        self.nominate(ttl=10)
        self.assertEqual(self.store.expire_due(effective_now=self.clock.now), [])
        self.assertEqual(self.store.expire_due(effective_now=self.clock.advance(seconds=10)), ["c-1"])

    def test_supersede_preserves_replacement_lineage(self):
        self.nominate("old", "sem")
        self.store.supersede_bound("old", self.bound("new", "sem", source_bytes=b"newer evidence"), reason="NEWER_EVIDENCE")
        residue = self.store.get_residue("old")
        self.assertEqual(residue["final_disposition"], "SUPERSEDED")
        self.assertEqual(residue["replacement_candidate_id"], "new")
        self.assertEqual(self.store.get_candidate("new")["semantic_identity"], "sem")

    def test_residue_is_excluded_from_review_queries(self):
        self.nominate()
        self.store.reject("c-1", reason_codes=["NO_CHANGE"])
        self.assertEqual(self.store.list_reviewable(), [])

    def test_residue_update_is_database_blocked(self):
        self.nominate()
        self.store.reject("c-1", reason_codes=["NO_CHANGE"])
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("UPDATE review_residue SET final_disposition='EXPIRED' WHERE candidate_id='c-1'")

    def test_residue_delete_is_database_blocked(self):
        self.nominate()
        self.store.reject("c-1", reason_codes=["NO_CHANGE"])
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("DELETE FROM review_residue WHERE candidate_id='c-1'")

    def test_active_candidate_cannot_be_deleted_without_residue(self):
        self.nominate()
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("DELETE FROM review_candidates WHERE candidate_id='c-1'")
