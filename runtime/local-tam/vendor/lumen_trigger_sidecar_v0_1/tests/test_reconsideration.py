from lumen_trigger_sidecar_v0_1.models import DuplicateSemanticIdentityError, InvalidTransitionError
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class ReconsiderationTests(SidecarTestCase):
    def setUp(self):
        super().setUp()
        self.nominate("old", "sem")
        self.store.reject("old", reason_codes=["WEAK_EVIDENCE"])

    def reconsider(self):
        return self.store.reconsider_bound(
            "old",
            self.bound("new", "sem", evidence="independent evidence supplied by runtime",
                       source_ref="evidence:new", source_bytes=b"independent new evidence"),
            reconsideration_reason="MATERIAL_NEW_SOURCE",
        )

    def test_explicit_reconsideration_with_fresh_evidence_succeeds(self):
        outcome = self.reconsider()
        self.assertEqual(outcome.result, "RECONSIDERED")
        self.assertEqual(self.store.get_candidate("new")["status"], "ACTIVE")

    def test_reconsideration_preserves_parent_link(self):
        self.reconsider()
        self.assertEqual(self.store.get_candidate("new")["parent_candidate_id"], "old")

    def test_original_residue_remains_unchanged(self):
        before = dict(self.store.get_residue("old"))
        self.reconsider()
        self.assertEqual(self.store.get_residue("old"), before)

    def test_reconsideration_requires_reason(self):
        with self.assertRaises(ValueError):
            self.store.reconsider_bound(
                "old", self.bound("new", "sem", source_bytes=b"fresh"),
                reconsideration_reason=""
            )

    def test_reconsideration_cannot_create_parallel_active_identity(self):
        self.reconsider()
        with self.assertRaises(DuplicateSemanticIdentityError):
            self.store.reconsider_bound(
                "old", self.bound("newer", "sem", source_bytes=b"more evidence"),
                reconsideration_reason="MORE"
            )
