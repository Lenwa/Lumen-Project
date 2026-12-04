import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from contextlib import closing

from lumen_core.intake import IntakeStore, ReceiptConflict
from lumen_core.processing_lock import ProcessingLock, ProcessingBusy


class IntakeTests(unittest.TestCase):
    def test_empty_queue_read_does_not_scale_with_completed_history(self):
        db=self.store._connect()
        db.executemany("INSERT INTO batch(batch_id,scope_id,raw,actor,received_at,updated_at,status) VALUES(?,?,?,'owner','then','then','complete')",
                       [(str(i),'scope-'+str(i),b'{}') for i in range(500)])
        steps=[]
        db.set_progress_handler(lambda:steps.append(1) or 0,100)
        with patch.object(self.store,'_connect',return_value=db):
            self.assertEqual(self.store.pending(),[])
        self.assertLess(len(steps),10,'An empty queue should not scan completed receipts')

    def test_reopen_adds_queue_index_without_changing_receipts(self):
        self.store.submit('keep',b'{ "original": true }','owner')
        before=self.store.get('keep')
        with closing(self.store._connect()) as db:
            db.execute('DROP INDEX IF EXISTS batch_pending_queue')
        reopened=IntakeStore(self.root)
        self.assertEqual(reopened.get('keep'),before)
        self.assertEqual(reopened.raw('keep'),b'{ "original": true }')
        with closing(reopened._connect()) as db:
            plans=[row[3] for row in db.execute("EXPLAIN QUERY PLAN SELECT batch_id FROM batch WHERE status NOT IN ('complete','rejected') ORDER BY queue_no")]
        self.assertTrue(any('batch_pending_queue' in plan for plan in plans),plans)

    def test_move_to_next_preserves_active_receipts_and_fifo_tail(self):
        for identifier in ('active','second','third','fourth'):
            self.store.submit(identifier,b'{}','owner')
        self.store.update('active','processing')
        before={identifier:self.store.get(identifier) for identifier in self.store.pending()}
        self.store.move_to_next('fourth')
        self.assertEqual(self.store.pending(),['active','fourth','second','third'])
        for identifier,receipt in before.items():
            self.assertEqual(self.store.get(identifier),receipt)
            self.assertEqual(self.store.raw(identifier),b'{}')
        self.store.move_to_next('fourth')
        self.store.update('active','complete')
        self.assertEqual(self.store.pending()[0],'fourth')
        with self.assertRaises(ValueError): self.store.move_to_next('active')

    def test_move_to_next_protects_preflight_and_blocked_recovery(self):
        for identifier in ('preflight','blocked','waiting','chosen'):
            self.store.submit(identifier,b'{}','owner')
        self.store.update('blocked','blocked')
        self.store.move_to_next('chosen')
        self.assertEqual(self.store.pending(),['preflight','blocked','chosen','waiting'])
        with self.assertRaises(ValueError): self.store.move_to_next('preflight')

    def test_windows_case_variants_have_isolated_physical_storage(self):
        with tempfile.TemporaryDirectory() as directory:
            intake=IntakeStore(Path(directory))
            intake.submit('Batch',b'{}','one')
            intake.submit('batch',b'{ }','two')
            self.assertNotEqual(intake.batch_dir('Batch'),intake.batch_dir('batch'))
            self.assertEqual((intake.batch_dir('Batch')/'submission.json').read_bytes(),b'{}')
            self.assertEqual((intake.batch_dir('batch')/'submission.json').read_bytes(),b'{ }')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = IntakeStore(self.root)

    def test_exact_original_bytes_survive_reopen_and_completion(self):
        raw = b'{ "schema": "test", "note": "spacing matters" }\n'
        receipt = self.store.submit("batch-one", raw, "owner@example.test")
        self.assertEqual(receipt["status"], "received")
        self.store.update("batch-one", "complete", result={"children": 2})
        reopened = IntakeStore(self.root)
        self.assertEqual(reopened.raw("batch-one"), raw)
        self.assertEqual((self.store.batch_dir('batch-one') / 'submission.json').read_bytes(), raw)
        self.assertEqual(reopened.get("batch-one")["status"], "complete")
        self.assertEqual(reopened.submit("batch-one", raw, "owner@example.test")["status"], "complete")

    def test_byte_changes_conflict_even_when_json_is_equal(self):
        self.store.submit("same", b'{"x":1}', "owner")
        with self.assertRaises(ReceiptConflict):
            self.store.submit("same", b'{ "x": 1 }', "owner")
        with self.assertRaises(ReceiptConflict):
            self.store.submit("same", b'{"x":1}', "other-owner")
        self.assertEqual(self.store.raw("same"), b'{"x":1}')

    def test_invalid_json_is_preserved_for_diagnosis(self):
        self.store.submit("bad", b'{broken', "owner")
        self.store.update("bad", "rejected", code="INVALID_JSON", message="Malformed input")
        self.assertEqual(IntakeStore(self.root).raw("bad"), b'{broken')
        self.assertEqual(self.store.get("bad")["code"], "INVALID_JSON")

    def test_fifo_keeps_blocked_batch_ahead_of_later_submissions(self):
        self.store.submit("z-first", b'{}', "owner")
        self.store.update("z-first", "blocked", code="WAITING_FOR_HISTORY")
        self.store.submit("a-second", b'{}', "owner")
        self.assertEqual(self.store.pending(), ["z-first", "a-second"])
        self.store.update("z-first", "rejected")
        self.assertEqual(self.store.pending(), ["a-second"])

    def test_unsafe_windows_ids_never_create_paths(self):
        for batch_id in ("../escape", "x/y", "CON", "nul", "abc.", "", "a" * 81):
            with self.subTest(batch_id=batch_id), self.assertRaises(ValueError):
                self.store.submit(batch_id, b'{}', "owner")
        self.assertEqual(self.store.pending(), [])

    def test_global_lock_excludes_another_process(self):
        path = self.root / "processing.lock"
        program = (
            "from lumen_core.processing_lock import ProcessingLock, ProcessingBusy; "
            "from pathlib import Path; import sys\n"
            "try:\n with ProcessingLock(Path(sys.argv[1])): pass\n"
            "except ProcessingBusy: sys.exit(23)\n"
        )
        with ProcessingLock(path):
            result = subprocess.run([sys.executable, "-c", program, str(path)], capture_output=True)
            self.assertEqual(result.returncode, 23, result.stderr.decode())
        result = subprocess.run([sys.executable, "-c", program, str(path)], capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr.decode())


if __name__ == "__main__":
    unittest.main()
