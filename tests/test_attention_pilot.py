import copy,importlib.util,json,sys,tempfile,time,unittest
from pathlib import Path
from unittest.mock import Mock,patch
from tests.continuity_fixtures import ROOT,registry
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]

class AttentionPilotTests(unittest.TestCase):
 def fixture(self):
  spec=importlib.util.spec_from_file_location('attention_pilot_subject',ROOT/'tools/conversational-cues/pilot.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
  tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);root=Path(tmp.name);reg=registry(root);rp=root/'registry.json';rp.write_text(json.dumps(reg))
  p=object.__new__(m.Pilot);p.runtime=root/'pilot';p.runtime.mkdir();p.state_path=p.runtime/'state.json'
  p.state={'reviews':47,'generation':45,'status':'ready','cursor':'old','calls':{},'review_attempts':{},'last_cleanup_at':time.time(),'last_review_at':0}
  budgets={'total':18,'web':6,'growth':8,'handoff':4,'max_turns_per_review':3,'max_calls_per_day':54}
  p.c={'chat_id':'talking','max_reviews':None,'min_interval':0,'max_interval':300,'reviews_per_day':18,'turn_batch':3,'handoff_review':{'enabled':True,'registry_path':str(rp),'allocation':budgets}}
  p.enabled=lambda:True;p.reconcile_membership=Mock();p.save=Mock();p.queue_chat=lambda:{'anchor':'old','waiting':[]}
  p.attention_work=Mock(return_value={'chat_id':'music','turn_ids':['music-new']});p.handoff_packet=lambda:None;p.connect=Mock();p.ws=Mock();p.ws.get.return_value={'body':'{}'};p.state['note_id']='fixture-note'
  p.attention_packet=Mock(return_value={'receiver':'music-packet'});p.attention_review=Mock(return_value={'status':'PUBLISHED'});p.review=Mock()
  return m,p,reg
 def test_member_completion_runs_existing_growth_lane_without_primary_completion(self):
  m,p,reg=self.fixture();result=p.tick();self.assertEqual(result['status'],'PUBLISHED')
  p.attention_packet.assert_called_once_with('music',['music-new']);p.attention_review.assert_called_once_with({'receiver':'music-packet'});p.review.assert_not_called();self.assertEqual(p.state['last_growth_kind'],'attention')
 def test_member_source_gap_is_saved_without_starting_model_or_crashing_owner(self):
  m,p,reg=self.fixture();p.attention_packet.side_effect=ValueError('bounded native source unavailable');p.tick()
  p.attention_review.assert_not_called();p.review.assert_not_called();self.assertEqual(p.state['status'],'ready');self.assertEqual(p.state['last_attention_source_gap']['chat_id'],'music')
 def test_publication_is_per_receiver_and_idempotent_under_existing_lock(self):
  from tests.test_attention_review import AttentionContractTests
  import attention
  m,p,reg=self.fixture();a,packet,output,_,_=AttentionContractTests().fixture();packet['basis']['receiver'].update(chat_id='music',host_id='fixture',root=reg['live_root'])
  from lumen_core.continuity_membership import member_key
  packet['basis']['receiver_key']=member_key('fixture','music',reg['live_root']);plan=a.validate_attention_plan(output,packet['records'],packet['basis']);regroot=Path(reg['runtime_path']);regroot.mkdir()
  p.attention_registry=lambda:reg;p.attention_reader=lambda:(object(),object());operation='attention-'+'a'*64
  (regroot/'cache.json').write_text(json.dumps({'catalog_head':plan['basis']['handoff_catalog_head'],'generation':'fixture-generation'}))
  with patch.object(attention,'current_dependencies',return_value=(plan['basis']['relevant_subject_fingerprints'],plan['basis']['association_dependencies'])):
   one=p.attention_publish(plan,operation);two=p.attention_publish(copy.deepcopy(plan),operation)
   self.assertEqual(one,two);self.assertTrue(one['readback_verified']);self.assertEqual(json.loads(Path(one['path']).read_text()),plan)
   self.assertEqual(json.loads(Path(one['path']).with_name('basis.json').read_text())['plan_sha256'],a.digest(plan))
   self.assertLessEqual(Path(one['path']).stat().st_size,32768)
   older=copy.deepcopy(plan);older['created_at']='2020-01-01T00:00:00+00:00'
   with self.assertRaises(attention.AttentionStale):p.attention_publish(older,'attention-'+'b'*64)
  self.assertFalse((regroot/'attention'/member_key('fixture','talking',reg['live_root'])/'current.json').exists())
