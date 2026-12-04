import ast
import sqlite3
from datetime import timedelta
from pathlib import Path

from lumen_trigger_sidecar_v0_1.state_machine_inspection import inspect_state_machine
from lumen_trigger_sidecar_v0_1.tests.support import SidecarTestCase


class AuthorityBoundaryTests(SidecarTestCase):
    def test_trigger_alone_cannot_create_outbox(self):
        self.store.record_no_candidate(__import__("lumen_trigger_sidecar_v0_1").TriggerClass.SCHEDULED)
        self.assertEqual(self.store.count("orchestration_outbox"), 0)

    def test_candidate_age_cannot_create_outbox(self):
        self.nominate(ttl=1)
        self.store.expire_due(effective_now=self.clock.advance(seconds=1))
        self.assertEqual(self.store.count("orchestration_outbox"), 0)

    def test_defer_cannot_create_outbox(self):
        self.nominate()
        self.store.defer("c-1", next_review_after=self.clock.now + timedelta(minutes=5))
        self.assertEqual(self.store.count("orchestration_outbox"), 0)

    def test_duplicate_count_cannot_create_outbox(self):
        self.nominate()
        for i in range(2, 6):
            self.store.nominate_bound(self.bound(f"c-{i}", "sem-1"))
        self.assertEqual(self.store.count("orchestration_outbox"), 0)

    def test_residue_cannot_create_outbox(self):
        self.nominate()
        self.store.reject("c-1", reason_codes=["NO"])
        self.assertEqual(self.store.count("orchestration_outbox"), 0)

    def test_no_live_destination_imports(self):
        root = Path(__file__).resolve().parents[1]
        forbidden = {"history", "current", "native_memory", "tam", "canonical_store", "openpyxl"}
        imported = set()
        for path in root.glob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imported.update(alias.name.lower() for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported.add(node.module.lower())
        self.assertFalse(any(any(token in name for token in forbidden) for name in imported), imported)

    def test_runtime_writes_only_sidecar_database_files(self):
        self.nominate()
        self.admit()
        names = {p.name for p in self.db.parent.iterdir()}
        self.assertTrue(names <= {self.db.name, self.db.name + "-wal", self.db.name + "-shm"}, names)


class StateMachineTests(SidecarTestCase):
    def test_bounded_model_is_safe(self):
        result = inspect_state_machine(max_depth=8)
        self.assertTrue(result["safe"], result)

    def test_no_multiple_admit_transition_path(self):
        self.assertEqual(inspect_state_machine()["multiple_admit_transition_paths"], [])

    def test_no_direct_forbidden_edges(self):
        self.assertEqual(inspect_state_machine()["direct_forbidden_edges"], [])
