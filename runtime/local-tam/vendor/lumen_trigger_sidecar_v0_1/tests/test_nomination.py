from contextlib import closing
import sqlite3

from lumen_trigger_sidecar_v0_1.contracts import PreflightResult
from lumen_trigger_sidecar_v0_1.enums import PreflightKind, TriggerClass
from lumen_trigger_sidecar_v0_1.sidecar_service import SidecarService
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class NominationTests(SidecarTestCase):
    def test_preflight_rejects_raw_and_unknown_kind_before_mutation(self):
        service = SidecarService(self.store)
        for kind in ("NO_CANDIDATE", "NOMINATE", "MAGIC"):
            with self.assertRaises((TypeError, ValueError)):
                result = PreflightResult(kind, packet=self.packet() if kind != "NO_CANDIDATE" else None)
                service.process_preflight(TriggerClass.INVOCATION_BOUND, result)
        self.assertEqual(self.store.count("trigger_events"), 0)
        self.assertEqual(self.store.count("review_candidates"), 0)

    def test_no_candidate_records_trigger_only(self):
        service = SidecarService(self.store)
        outcome = service.process_preflight(
            TriggerClass.INVOCATION_BOUND,
            PreflightResult.no_candidate({"bounded": True}),
            source_ref="turn:0",
        )
        self.assertEqual(outcome.result, "NO_CANDIDATE")
        self.assertEqual(self.store.count("trigger_events"), 1)
        self.assertEqual(self.store.count("review_candidates"), 0)

    def test_no_candidate_uses_real_sql_null(self):
        self.store.record_no_candidate(TriggerClass.TURN_GATED)
        with closing(self.store._connect()) as conn, conn:
            row = conn.execute("SELECT candidate_id, result FROM trigger_events").fetchone()
        self.assertIsNone(row["candidate_id"])
        self.assertEqual(row["result"], "NO_CANDIDATE")

    def test_valid_nomination_creates_exactly_one_candidate(self):
        outcome = self.nominate()
        self.assertEqual(outcome.result, "NOMINATED")
        self.assertEqual(self.store.count("review_candidates"), 1)
        self.assertEqual(self.store.count("trigger_events"), 1)

    def test_trigger_provenance_is_preserved(self):
        packet = self.packet(trigger_class=TriggerClass.THREAD_CLOSE)
        self.store.nominate_bound(self.bound(trigger_class=TriggerClass.THREAD_CLOSE))
        with closing(self.store._connect()) as conn, conn:
            event = conn.execute("SELECT trigger_class, source_ref FROM trigger_events").fetchone()
        self.assertEqual(event["trigger_class"], "THREAD_CLOSE")
        self.assertEqual(event["source_ref"], "manifest:c-1")

    def test_preflight_contract_rejects_missing_packet(self):
        with self.assertRaises(ValueError):
            PreflightResult(PreflightKind.NOMINATE)

    def test_schema_check_rejects_illegal_state(self):
        self.nominate()
        with self.assertRaises(sqlite3.IntegrityError):
            with closing(self.store._connect()) as conn, conn:
                conn.execute("UPDATE review_candidates SET status='MAGIC' WHERE candidate_id='c-1'")
