import importlib.util,json,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone,timedelta

ROOT=Path(__file__).resolve().parents[1]
def module(name,path):
 assert path.is_file(), 'Missing cue rollout implementation: '+str(path)
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

class CueReaderTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory(dir=ROOT/'scripts');self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
  self.reader=module('cue_reader_test',ROOT/'scripts/hooks/lumen_cues.py')
  self.cfg={'enabled':True,'chat_id':'target','control_path':str(self.root/'control.json'),'snapshot_path':str(self.root/'current.json'),'max_bytes':6144}
  self.now=datetime(2026,10,29,tzinfo=timezone.utc)
  (self.root/'control.json').write_text(json.dumps({'enabled':True}))
  self.snapshot={'schema':'LUMEN-CUES-1','chat_id':'target','generation':1,'created_at':self.now.isoformat(),'expires_at':(self.now+timedelta(hours=24)).isoformat(),'note_id':'N-fixture','revision':1,'basis_turn':'done','cues':[{'id':'A1','cue':'The music beyond the doorway','source_refs':[{'kind':'NOTE','object_id':'N-source','revision':1}]}]}
  self.write()
 def write(self):(self.root/'current.json').write_text(json.dumps(self.snapshot),encoding='utf-8')
 def read(self,chat='target'):return self.reader.read_cues(self.cfg,chat,now=self.now)
 def test_matching_chat_receives_qualified_cue(self):
  value=self.read();self.assertIn('doorway',value);self.assertIn('TENTATIVE',value);self.assertIn('N-source',value)
 def test_unknown_and_other_chats_cannot_receive_cues(self):
  self.assertNotIn('doorway',self.read(None));self.assertNotIn('doorway',self.read('other'))
 def test_expiry_and_disable_remove_availability(self):
  self.snapshot['expires_at']=(self.now-timedelta(seconds=1)).isoformat();self.write();self.assertNotIn('doorway',self.read())
  self.snapshot['expires_at']=(self.now+timedelta(days=1)).isoformat();self.write()
  (self.root/'control.json').write_text(json.dumps({'enabled':False}));self.assertNotIn('doorway',self.read())
 def test_corrupt_wrong_owner_and_oversized_snapshots_fail_optional(self):
  self.snapshot['chat_id']='other';self.write();self.assertNotIn('doorway',self.read())
  (self.root/'current.json').write_text('{');self.assertIn('UNAVAILABLE',self.read())
  (self.root/'current.json').write_text('x'*70000);self.assertIn('UNAVAILABLE',self.read())
 def test_wrong_json_shapes_do_not_break_optional_delivery(self):
  for value in [[],None,7,'text']:
   (self.root/'control.json').write_text(json.dumps(value));self.assertIn('UNAVAILABLE',self.read())
  (self.root/'control.json').write_text(json.dumps({'enabled':True}))
  for value in [[],None,7,'text']:
   (self.root/'current.json').write_text(json.dumps(value));self.assertIn('UNAVAILABLE',self.read())

class PilotStateTests(unittest.TestCase):
 def setUp(self):
  self.p=module('cue_pilot_test',ROOT/'tools/conversational-cues/pilot.py')
  self.tmp=tempfile.TemporaryDirectory(dir=ROOT/'scripts');self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
 def test_schedule_skips_unchanged_and_honors_spacing(self):
  state={'cursor':'t1','last_review_at':1000,'reviews':0,'calls':{},'status':'ready'}
  config={'min_interval':1200,'turn_batch':4,'max_interval':3600,'max_reviews':8}
  self.assertFalse(self.p.due(state,[],5000,config))
  self.assertFalse(self.p.due(state,[{'id':'t2'}]*4,2000,config))
  self.assertTrue(self.p.due(state,[{'id':'t2'}]*4,2500,config))
  self.assertTrue(self.p.due(state,[{'id':'t2'}],5000,config))
 def test_once_does_not_regenerate_unchanged_after_initial_review(self):
  p=self.p.Pilot.__new__(self.p.Pilot);p.runtime=self.root;p.state_path=self.root/'state.json';p.state={'reviews':1,'cursor':'t1','last_review_at':0,'status':'ready','calls':{}}
  p.c={'min_interval':1200,'turn_batch':4,'max_interval':3600,'max_reviews':8}
  p.enabled=lambda:True;p.queue_chat=lambda:{'anchor':'t1','waiting':[{'id':'t1'}]}
  p.review=lambda basis:self.fail('Unchanged chat must not invoke a reviewer')
  p.tick(force=True)
 def test_call_reservations_are_persisted_before_generation_and_capped(self):
  state={'calls':{}};path=self.root/'state.json'
  for _ in range(6):self.p.reserve_call(state,path,'2026-10-29',6)
  self.assertEqual(json.loads(path.read_text())['calls']['2026-10-29'],6)
  with self.assertRaisesRegex(ValueError,'DAILY_CALL_LIMIT'):self.p.reserve_call(state,path,'2026-10-29',6)
 def test_completed_debug_retention_runs_even_after_review_limit(self):
  jobs=self.root/'jobs';jobs.mkdir();job=jobs/'job-001';job.mkdir()
  (job/'receipt.json').write_text(json.dumps({'managed':'LUMEN-CUE-JOB-1','status':'completed','readback_verified':True,'finished_at':0}));(job/'prompt-1.txt').write_text('old')
  p=self.p.Pilot.__new__(self.p.Pilot);p.runtime=self.root;p.state_path=self.root/'state.json';p.state={'reviews':8,'status':'pilot_limit','cursor':'t1'}
  p.enabled=lambda:True;p.queue_chat=lambda:{'anchor':'t1','waiting':[]};p.c={'max_reviews':8}
  p.tick();self.assertFalse((job/'prompt-1.txt').exists())
 def test_owned_worker_exit_invalidates_heartbeat(self):
  p=self.p.Pilot.__new__(self.p.Pilot);p.runtime=self.root;p.state_path=self.root/'state.json';p.state={};self.p.atomic_json(p.state_path,{})
  p.enabled=lambda:False
  self.p.serve(p)
  value=json.loads((self.root/'service.json').read_text());self.assertTrue(value.get('stopped'))
 def test_interrupted_initial_acquisition_retries_same_request(self):
  p=self.p.Pilot.__new__(self.p.Pilot);p.runtime=self.root;p.state_path=self.root/'state.json';p.control=self.root/'control.json';p.state=None
  p.c={'chat_id':'chat','run_id':'fixed-request','task':'same exact task'};p.queue_chat=lambda:{'anchor':'t0'};p.write_note=lambda args:{'note_id':'N-fixture'}
  class Research:
   calls=[]
   def call(self,name,args):
    self.calls.append(args.copy())
    if len(self.calls)==1:raise OSError('interrupted')
    return {'packet_text':'retained','view_vector_id':'same-view'}
  p.research=Research()
  with self.assertRaises(OSError):p.install()
  self.assertEqual(p.state['status'],'initializing');p.install()
  self.assertEqual(p.research.calls[0],p.research.calls[1]);self.assertEqual(p.state['status'],'ready')
 def test_model_controls_disable_inherited_external_tools(self):
  helper=getattr(self.p,'model_controls',None);self.assertTrue(callable(helper),'Need explicit inherited-tool isolation')
  cfg=self.root/'config.toml';cfg.write_text('[mcp_servers.example]\ncommand="irrelevant"\n[apps.demo]\nenabled=true\n')
  controls=helper([cfg]);self.assertFalse(controls['mcp_servers.example.enabled']);self.assertFalse(controls['apps.demo.enabled']);self.assertEqual(controls['web_search'],'disabled')
  cfg.write_text('[mcp_servers."unsafe.key"]\ncommand="irrelevant"\n')
  with self.assertRaisesRegex(ValueError,'UNSUPPORTED_INHERITED_TOOL_KEY'):helper([cfg])
 def test_only_explicit_disabled_tool_states_pass_preflight(self):
  check=getattr(self.p,'assert_no_external_tools',None);self.assertTrue(callable(check))
  check({'data':[{'name':'example','runtimeStatus':'disabled','tools':{}}],'nextCursor':None})
  for state in ['ready','starting',None]:
   with self.assertRaises(ValueError):check({'data':[{'name':'example','runtimeStatus':state,'tools':{}}]})
  with self.assertRaises(ValueError):check({'data':[{'name':'example','runtimeStatus':'disabled','tools':{'bad':{}}}]})
 def test_stop_and_status_state_can_load_without_source_databases(self):
  from unittest.mock import patch
  runtime=self.root/'runtime'/'reviewer'
  config=self.root/'minimal.json';config.write_text(json.dumps({'runtime':str(runtime),'chat_id':'test'}))
  with patch.object(self.p,'ROOT',self.root):
   p=self.p.Pilot(config)
   self.assertIsNone(p.state)
 def test_new_completed_conversation_can_support_a_tentative_connection(self):
  helper=getattr(self.p,'validate_evidence',None);self.assertTrue(callable(helper))
  ref={'store_kind':'CONVERSATION','kind':'PUBLIC_EXCHANGE','object_id':'turn/user/hash'}
  records=[{'ref':ref,'text':'Operator proposed an unexpected musical connection.'}]
  self.assertEqual(helper([{'ref':ref,'quote':'unexpected musical connection'}],records),[])
  with self.assertRaises(ValueError):helper([{'ref':ref,'quote':'a claim nobody made'}],records)
 def test_cleanup_only_owned_completed_verified_debug_jobs(self):
  jobs=self.root/'jobs';jobs.mkdir()
  for name,status,verified in [('job-001','completed',True),('job-002','failed',True),('job-003','completed',False)]:
   p=jobs/name;p.mkdir();(p/'receipt.json').write_text(json.dumps({'managed':'LUMEN-CUE-JOB-1','status':status,'readback_verified':verified,'finished_at':0}));(p/'prompt-1.txt').write_text('private derived debug')
  foreign=jobs/'unrelated';foreign.mkdir();(foreign/'prompt-1.txt').write_text('keep')
  self.p.prune_debug(jobs,now=20*86400,retention_days=14)
  self.assertFalse((jobs/'job-001/prompt-1.txt').exists());self.assertTrue((jobs/'job-001/receipt.json').exists())
  for name in ['job-002','job-003','unrelated']:self.assertTrue((jobs/name/'prompt-1.txt').exists())

class HookIntegrationTests(unittest.TestCase):
 def test_only_configured_session_receives_optional_cues(self):
  hook=module('public_cue_hook',ROOT/'scripts/hooks/lumen_cues.py')
  with tempfile.TemporaryDirectory() as tmp:
   d=Path(tmp); control=d/'control.json'; control.write_text('{"enabled":true}')
   snapshot=d/'current.json'
   snapshot.write_text(json.dumps({'schema':'LUMEN-CUES-1','chat_id':'target','generation':1,'created_at':'2026-01-01T00:00:00+00:00','expires_at':'2099-01-01T00:00:00+00:00','note_id':'N-fixture','revision':1,'basis_turn':'done','cues':[{'cue':'TARGET_ONLY_CUE'}]}))
   config={'enabled':True,'chat_id':'target','control_path':str(control),'snapshot_path':str(snapshot)}
   for who,expected in [('target',True),('other',False),(None,False)]:
    self.assertEqual('TARGET_ONLY_CUE' in hook.read_cues(config,who),expected)

if __name__=='__main__':unittest.main()
