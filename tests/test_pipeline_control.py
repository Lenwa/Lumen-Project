import json
import tempfile
import unittest
from pathlib import Path


class PipelineControlTests(unittest.TestCase):
    def test_pause_does_not_interrupt_current_and_resume_preserves_it(self):
        from lumen_core.pipeline_control import PipelineControl
        with tempfile.TemporaryDirectory() as value:
            path=Path(value)/'data'; control=PipelineControl(path)
            self.assertTrue(control.begin('current'))
            self.assertEqual(control.set_paused(True)['state'],'pausing')
            self.assertEqual(PipelineControl(path).status()['state'],'pausing')
            self.assertFalse(control.begin('next'))
            control.finish('current')
            self.assertEqual(control.status()['state'],'paused')
            control.set_paused(False)
            self.assertTrue(control.begin('next'))
            control.set_paused(True);control.set_paused(False)
            self.assertEqual(control.status()['active_batch'],'next')

    def test_bad_state_stops_admissions(self):
        from lumen_core.pipeline_control import PipelineControl
        with tempfile.TemporaryDirectory() as value:
            control=PipelineControl(Path(value))
            control.path.write_text('{broken')
            with self.assertRaises(ValueError):control.begin('next')
            with self.assertRaises(ValueError):control.set_paused(False)
            control.path.write_text('{"schema":"LUMEN-PIPELINE-CONTROL-1","paused":true,"paused":false,"active_batch":null}')
            with self.assertRaises(ValueError):control.begin('next')

    def test_restart_retains_pause_and_clears_crashed_active_marker_when_idle(self):
        from lumen_core.pipeline_control import PipelineControl
        from lumen_core.processing_lock import ProcessingLock
        with tempfile.TemporaryDirectory() as value:
            data=Path(value);control=PipelineControl(data)
            control.begin('crashed');control.set_paused(True)
            restarted=PipelineControl(data)
            with ProcessingLock(data/'processing.lock'):
                restarted.recover_idle()
                self.assertEqual(restarted.status()['state'],'pausing')
            restarted.recover_idle()
            self.assertEqual(restarted.status()['state'],'paused')
            self.assertFalse(restarted.begin('next'))

    def test_invalid_handoff_is_rejected_without_authority_or_archive_write(self):
        from contextlib import closing
        from lumen_core.database import connect_database, initialize_database
        from lumen_core.intake import IntakeStore
        from lumen_core.pipeline import LocalPipeline
        from lumen_core.pipeline_control import PipelineControl

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "core.db"
            initialize_database(database)
            intake = IntakeStore(root / "intake")
            raw = b'{"record":"untrusted fixture"}'
            intake.submit("example-batch", raw, "owner@example.invalid")

            pipeline = LocalPipeline(database, intake)
            control = PipelineControl(root)
            control.set_paused(True)
            self.assertIsNone(pipeline.process_next())
            self.assertEqual(intake.get("example-batch")["status"], "received")

            control.set_paused(False)
            receipt = pipeline.process_next()
            self.assertEqual(receipt["status"], "rejected")
            self.assertEqual(intake.raw("example-batch"), raw)
            with closing(connect_database(database)) as connection:
                self.assertEqual(connection.execute("SELECT count(*) FROM archive_event").fetchone()[0], 0)
