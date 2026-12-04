import unittest,tempfile,json,importlib.util
from pathlib import Path
from unittest.mock import patch,Mock
spec=importlib.util.spec_from_file_location('m8_pilot_test',Path(__file__).resolve().parents[1]/'tools/conversational-cues/pilot.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
class SourceBlockTests(unittest.TestCase):
 def test_controller_limit_is_distinct_from_view_mismatch(self):
  block={'state':'BLOCKED','view_vector_id':'fixed','packet_text':None,'stop_reason':'CONTEXT_LIMIT','resume_next_step':'ADJUST_RUN_BUDGET'}
  with self.assertRaises(m.ControllerSourceBlocked) as raised:m.require_resume_packet(block,'fixed')
  self.assertEqual(raised.exception.receipt,block)
  with self.assertRaises(ValueError):m.require_resume_packet(dict(block,view_vector_id='other'),'fixed')
 def test_source_block_retains_job_and_does_not_hot_retry(self):
  with tempfile.TemporaryDirectory() as folder:
   p=object.__new__(m.Pilot);p.runtime=Path(folder);job=p.runtime/'job-044';job.mkdir();p.state={'status':'ready','inflight':str(job),'calls':{'day':27}};p.save=Mock();p.enabled=lambda:True
   block={'state':'BLOCKED','view_vector_id':'fixed','stop_reason':'CONTEXT_LIMIT','resume_next_step':'ADJUST_RUN_BUDGET'}
   with patch.object(m.Pilot,'tick',side_effect=m.ControllerSourceBlocked(block)):p.guarded_tick()
   self.assertEqual(p.state['status'],'source_blocked');self.assertEqual(p.state['calls'],{'day':27});self.assertEqual(p.state['inflight'],str(job));self.assertEqual(json.loads((job/'controller-block.json').read_text())['stop_reason'],'CONTEXT_LIMIT')
   p.state['last_cleanup_at']=10**12
   with patch.object(m.Pilot,'review',side_effect=AssertionError('no replay')):m.Pilot.tick(p)
