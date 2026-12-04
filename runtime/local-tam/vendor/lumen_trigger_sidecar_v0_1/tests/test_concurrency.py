from concurrent.futures import ThreadPoolExecutor

from lumen_trigger_sidecar_v0_1.sidecar_store import SidecarStore
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class ConcurrencyTests(SidecarTestCase):
    def test_two_nominations_create_one_logical_candidate(self):
        def nominate(i):
            return self.store.nominate_bound(self.bound(f"c-{i}", "shared")).result
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(nominate, [1, 2]))
        self.assertEqual(sorted(results), ["DUPLICATE", "NOMINATED"])
        self.assertEqual(self.store.count("review_candidates"), 1)

    def test_two_admit_calls_create_one_transition(self):
        self.nominate()
        def admit(_):
            return self.admit().transition_id
        with ThreadPoolExecutor(max_workers=2) as pool:
            ids = list(pool.map(admit, [1, 2]))
        self.assertEqual(ids[0], ids[1])
        self.assertEqual(self.store.count("orchestration_outbox"), 1)

    def test_sqlite_restart_preserves_committed_state(self):
        self.nominate()
        self.admit()
        reopened = SidecarStore(self.db, clock=self.clock)
        reopened.initialize()
        self.assertEqual(reopened.count("review_candidates"), 1)
        self.assertEqual(reopened.count("orchestration_outbox"), 1)
