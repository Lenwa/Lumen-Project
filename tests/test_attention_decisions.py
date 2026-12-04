import copy,json,sys,unittest
from tests.continuity_fixtures import ROOT
from tests.test_attention_foreground import ForegroundTests
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]
class DecisionTests(unittest.TestCase):
 def test_composition_summary_is_bounded_deduplicated_and_not_use_credit(self):
  from foreground import select_snapshot
  from attention import record_decision,decision_folder
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups)
  snapshot=select_snapshot(cfg,'music','music')
  record_decision(f.reg,'music',snapshot);record_decision(f.reg,'music',snapshot)
  folder,_=decision_folder(f.reg,'music');value=json.loads((folder/'selection-summary.json').read_text())
  self.assertEqual(value['sampled_decisions'],1)
  self.assertEqual(value['use_status'],'NOT_ASSESSED')
  self.assertNotIn('query_preview',json.dumps(value))
 def test_large_compact_decision_round_trips_and_archives_within_the_local_bound(self):
  from foreground import select_snapshot
  from attention import record_decision,read_decision,decision_folder,decision_status
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups)
  snapshot=select_snapshot(cfg,'music','music')
  value=copy.deepcopy(snapshot);value['decision_receipt']['discovery_gaps']=[{'code':'SOURCE_UNAVAILABLE','detail':'é'*8500}]
  saved=record_decision(f.reg,'music',value)
  folder,_=decision_folder(f.reg,'music');path=folder/('decision-'+saved['decision_id']+'.json')
  self.assertGreater(path.stat().st_size,16384);self.assertLessEqual(path.stat().st_size,32768)
  self.assertEqual(read_decision(f.reg,'music',saved['decision_id'])['discovery_gaps'],value['decision_receipt']['discovery_gaps'])
  self.assertEqual(decision_status(f.reg,'music')['latest_decision']['discovery_gaps'],value['decision_receipt']['discovery_gaps'])
  for i in range(65):
   small=copy.deepcopy(snapshot);small['created_at']=f'2026-11-02T04:{i//60:02}:{i%60:02}+00:00';record_decision(f.reg,'music',small)
  self.assertFalse(path.exists());self.assertEqual(decision_status(f.reg,'music')['retained_decisions'],64)

 def test_genuinely_oversized_decision_is_rejected_before_publication(self):
  from foreground import select_snapshot
  from attention import record_decision,decision_folder
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups)
  snapshot=select_snapshot(cfg,'music','music');folder,_=decision_folder(f.reg,'music')
  snapshot['decision_receipt']['discovery_gaps']=[{'code':'SOURCE_UNAVAILABLE','detail':'é'*18000}]
  before=list(folder.glob('decision-*.json'))
  with self.assertRaisesRegex(ValueError,'ATTENTION_DECISION_BUDGET'):record_decision(f.reg,'music',snapshot)
  self.assertEqual(list(folder.glob('decision-*.json')),before)

 def test_large_saved_metadata_does_not_displace_the_bounded_hook_cues(self):
  import importlib.util
  from foreground import select_snapshot
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups)
  snapshot=select_snapshot(cfg,'music','music')
  control=f.root/'control.json';control.write_text('{"enabled":true}')
  cfg.update(enabled=True,control_path=str(control),max_bytes=6144)
  spec=importlib.util.spec_from_file_location('decision_capacity_hook',ROOT/'scripts/hooks/lumen_cues.py');hook=importlib.util.module_from_spec(spec);spec.loader.exec_module(hook)
  details={'omitted':[{'reason':'SOURCE_NOT_SELECTED','detail':'é'*8500}]}
  output=hook.read_cues(cfg,'music',prompt='music',event='UserPromptSubmit',prepared={'snapshot':snapshot,'decision_details':details})
  self.assertIn('LUMEN_CUES_V1 status=AVAILABLE',output)
  self.assertIn('details_ref',output);self.assertNotIn('PENDING_STORAGE',output)
  self.assertLessEqual(len(output.encode()),6144)

 def test_retention_is_bounded_scoped_metadata_and_has_supported_status(self):
  from foreground import select_snapshot
  from attention import record_decision,decision_status,decision_folder
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups);snapshot=select_snapshot(cfg,'music','PRIVATE RAW PROMPT music');before=f.ws.path.read_bytes()
  folder,_=decision_folder(f.reg,'music');folder.mkdir(parents=True);unowned=folder/'decision-keep.json';unowned.write_text('{"user":"keep"}');__import__('os').utime(unowned,(1,1))
  for i in range(67):
   value=copy.deepcopy(snapshot);value['created_at']=f'2026-11-02T03:{i//60:02}:{i%60:02}+00:00';record_decision(f.reg,'music',value)
  status=decision_status(f.reg,'music');self.assertEqual(status['retained_decisions'],64);self.assertTrue(status['latest_decision']);self.assertEqual(status['latest_decision']['schema'],'LUMEN-ATTENTION-DECISION-1')
  self.assertTrue(unowned.exists(),'Cleanup must touch only owned64hex decision filenames')
  self.assertNotIn('PRIVATE RAW PROMPT',json.dumps(status));self.assertNotIn('contextual_reason',json.dumps(status));self.assertEqual(f.ws.path.read_bytes(),before)
  with self.assertRaises(ValueError):record_decision(f.reg,'foreign',snapshot)
 def test_uncertain_receipt_retry_reuses_the_same_decision(self):
  from foreground import select_snapshot
  from attention import record_decision,decision_status
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups);snapshot=select_snapshot(cfg,'music','music')
  a=record_decision(f.reg,'music',snapshot);b=record_decision(f.reg,'music',snapshot);self.assertEqual(a,b);self.assertEqual(decision_status(f.reg,'music')['retained_decisions'],1)
