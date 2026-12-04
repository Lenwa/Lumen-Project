import copy,json,tempfile,unittest,sys
from pathlib import Path
from unittest.mock import Mock
from tests.test_attention_review import AttentionContractTests
ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]

def feedback_fixture():
 ref={'kind':'PUBLIC_MESSAGE','chat_id':'chat','message_id':'message','role':'user','message_sha256':'a'*64,'turn_start_byte':12,'turn_end_byte':120,'transcript_path':'source/'+('long-route/'*12)}
 row={'kind':'context_mismatch','address':{'store_id':'store','owning_chat_id':'owner','association_id':'A1'},'subject_keys':['music'],'reason':'Necessary repair — not an instruction to abandon the music. 音楽','review_id':'r1','created_at':'2026-11-15','delivery_ref':None,'public_refs':[ref],'source_refs':[ref],'qualification':'Prior interpretation, not fresh evidence.','judgment_author':'semantic_reviewer','user_rejection_observed':False}
 return {'suppressions':[],'recent_outcomes':[copy.deepcopy(row) for _ in range(4)],'qualification':'Reconsider explicitly using a newer completed encounter.'}

class AttentionPackingTests(unittest.TestCase):
 def test_feedback_roundtrip_preserves_all_reports_and_exact_distinct_references(self):
  from review_runtime import attention_actor_input,expand_feedback_context,FEEDBACK_REFERENCE_GUIDE
  feedback=feedback_fixture()
  for field,value in [('revision',2),('role','assistant'),('message_sha256','b'*64),('turn_start_byte',13)]:
   ref=copy.deepcopy(feedback['recent_outcomes'][0]['public_refs'][0]);ref[field]=value
   feedback['recent_outcomes'][0]['source_refs'].extend([ref,copy.deepcopy(ref)])
  packet={'context_feedback':feedback,'basis':{'private':'host'},'recruitment_queries':['derived hints'],'records':[{'ref':{'kind':'NOTE'},'text':'Exact source'}],'candidate_cards':[{'rationale':'keep this','applies_when':'quoted condition'}],'gaps':['missing outcome'],'handoff_coverage':{'pending':3}}
  before=copy.deepcopy(packet);actor=attention_actor_input(packet);packed=actor['context_feedback']
  self.assertEqual(expand_feedback_context(packed),feedback);self.assertEqual(packet,before)
  self.assertLess(len(json.dumps(packed,ensure_ascii=False).encode())+len(FEEDBACK_REFERENCE_GUIDE.encode()),len(json.dumps(feedback,ensure_ascii=False).encode()))
  self.assertNotIn('basis',actor);self.assertNotIn('recruitment_queries',actor)
  self.assertEqual({k:v for k,v in actor.items() if k!='context_feedback'},{k:v for k,v in packet.items() if k not in ('basis','recruitment_queries','context_feedback')})
  actor['records'][0]['text']='changed copy';self.assertEqual(packet,before)
 def test_small_foreign_or_reserved_feedback_stays_unchanged(self):
  from review_runtime import attention_actor_input,expand_feedback_context
  cases=[{'suppressions':[],'recent_outcomes':[],'qualification':'q'},None]
  f=feedback_fixture();f['future_metadata']={'scope':'new'};cases.append(f)
  f=feedback_fixture();f['recent_outcomes'][0]['future_field']='new';cases.append(f)
  for reserved in ('feedback_ref','reference_format','reference_table'):
   f=feedback_fixture();f['recent_outcomes'][0]['public_refs'][0][reserved]=0;cases.append(f)
  f=feedback_fixture();f['recent_outcomes'][0]['public_refs']='unexpected';cases.append(f)
  f=feedback_fixture()
  for row in f['recent_outcomes']:row['public_refs']=[{'ref':{'kind':'NOTE','object_id':'future'},'text':'Unrecognized embedded source body'}]
  cases.append(f)
  f={'suppressions':[],'recent_outcomes':[{'address':{'x':1},'delivery_ref':{'x':1}}],'qualification':'tiny'};cases.append(f)
  for f in cases:
   with self.subTest(feedback=f):
    self.assertEqual(attention_actor_input({'context_feedback':f})['context_feedback'],f)
    self.assertEqual(expand_feedback_context(f),f)
 def test_expansion_refuses_invalid_or_ambiguous_handles(self):
  from review_runtime import attention_actor_input,expand_feedback_context
  packed=attention_actor_input({'context_feedback':feedback_fixture()})['context_feedback']
  self.assertIn('reference_table',packed)
  for value in (-1,999,True,'0'):
   bad=copy.deepcopy(packed);bad['recent_outcomes'][0]['public_refs'][0]={'feedback_ref':value}
   with self.subTest(value=value),self.assertRaises(ValueError):expand_feedback_context(bad)
  bad=copy.deepcopy(packed);bad['reference_table'][0]={'feedback_ref':0}
  with self.assertRaises(ValueError):expand_feedback_context(bad)

class AttentionLifecycleTests(unittest.TestCase):
 def setup_case(self,publisher=None):
  from review_runtime import AttentionRunner
  self.m,self.packet,self.output,_,_=AttentionContractTests('test_context_questions_are_recruitment_input_without_target_ids').fixture()
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
  self.state={'reviews':46,'generation':45,'calls':{},'review_attempts':{},'status':'ready','view_vector_id':'fixed'};self.prompts=[];owner=self
  class Model:
   turn_receipts=[]
   def answer(self,prompt):
    owner.prompts.append(prompt);receipt={'tokens':{'status':'REPORTED','delta':{'inputTokens':10,'cachedInputTokens':0,'outputTokens':5,'totalTokens':15}}};self.turn_receipts.append(receipt)
    return copy.deepcopy(owner.output),{'usage':receipt}
   def close(self):pass
  self.factory=Mock(side_effect=Model);self.saved=[]
  def load():return copy.deepcopy(self.state)
  def save(s):self.state=copy.deepcopy(s)
  def publish(plan,op):self.saved.append((copy.deepcopy(plan),op));return {'phase':'PUBLISHED','readback_verified':True,'plan_sha256':self.m.digest(plan)}
  budgets={'total':18,'web':6,'growth':8,'handoff':4,'max_turns_per_review':3,'max_calls_per_day':54}
  self.runner=AttentionRunner(self.root,load,save,budgets,self.factory,lambda *args:None,publisher or publish,clock=lambda:100000)
 def test_existing_shared_budget_accounts_actual_attention_turn(self):
  self.setup_case();result=self.runner.run(self.packet,'2026-11-02')
  self.assertEqual(result['status'],'PUBLISHED');self.assertEqual(self.state['calls']['2026-11-02'],1);self.assertEqual(self.state['review_attempts']['2026-11-02'],1)
  self.assertEqual(self.state['reviews'],47);self.assertEqual(self.state['generation'],45);self.assertEqual(self.state['view_vector_id'],'fixed');self.assertNotIn('association_update',result)
  self.assertEqual(len(self.prompts),1);self.assertIsNone(self.state.get('attention_inflight'))
 def test_runner_sends_compact_input_but_retains_original_and_exact_evidence(self):
  from review_runtime import expand_feedback_context,_records
  self.setup_case();self.packet['context_feedback']=feedback_fixture();before=copy.deepcopy(self.packet)
  result=self.runner.run(self.packet,'2026-11-02');self.assertEqual(result['status'],'PUBLISHED')
  actor=json.loads(self.prompts[0].split('\nINPUT:\n',1)[1]);self.assertNotIn('recruitment_queries',actor);self.assertNotIn('basis',actor)
  self.assertEqual(expand_feedback_context(actor['context_feedback']),before['context_feedback'])
  self.assertEqual(_records(actor),_records({k:v for k,v in before.items() if k!='basis'}))
  folder=next((self.root/'jobs').iterdir());original=json.loads((folder/'source-context.json').read_text(encoding='utf-8'))
  self.assertEqual(original['recruitment_queries'],before['recruitment_queries']);self.assertEqual(original['context_feedback'],before['context_feedback']);self.assertEqual(self.packet,before)
  self.assertEqual(result['plan']['basis']['input_digest'],self.m.digest(actor))
 def test_feedback_provenance_does_not_authorize_new_source_evidence(self):
  self.setup_case();self.packet['context_feedback']=feedback_fixture()
  self.output['candidates'][0]['evidence']=[{'ref':self.packet['context_feedback']['recent_outcomes'][0]['public_refs'][0],'quote':'Necessary repair'}]
  result=self.runner.run(self.packet,'2026-11-02',call_limit=1)
  self.assertEqual(self.saved,[]);self.assertEqual(result['result']['status'],'REJECTED_OR_SOURCE_HELD')
 def test_prepared_save_recovery_never_calls_model_again(self):
  self.setup_case();real=self.runner.publish;count=[0]
  def publisher(plan,op):
   count[0]+=1
   if count[0]==1:raise OSError('publication busy')
   return real(plan,op)
  self.runner.publish=publisher
  with self.assertRaises(OSError):self.runner.run(self.packet,'2026-11-02')
  self.assertTrue(self.state['attention_inflight']);self.runner.model_factory=Mock(side_effect=AssertionError('No inference on save recovery'))
  got=self.runner.recover();self.assertEqual(got['status'],'PUBLISHED');self.assertEqual(len(self.prompts),1);self.assertEqual(self.state['calls']['2026-11-02'],1)
 def test_daily_limit_and_other_inflight_do_not_start_an_actor(self):
  self.setup_case();self.state['inflight']='held-source-job';self.assertEqual(self.runner.run(self.packet,'2026-11-02')['status'],'WORKER_BUSY_OR_HELD');self.factory.assert_not_called()
  self.state.pop('inflight');self.state['review_attempts']={'2026-11-02':18};self.state['calls']={'2026-11-02':54};self.assertEqual(self.runner.run(self.packet,'2026-11-02')['status'],'DAILY_LIMIT');self.factory.assert_not_called()
 def test_unknown_usage_pauses_and_preserves_public_output(self):
  self.setup_case();self.factory.return_value=None
  outer=self
  class Unknown:
   turn_receipts=[]
   def answer(self,p):return copy.deepcopy(outer.output),{'usage':{}}
   def close(self):pass
  self.runner.model_factory=Unknown
  got=self.runner.run(self.packet,'2026-11-02');self.assertEqual(got['status'],'PAUSED_USAGE_UNKNOWN');self.assertTrue(self.state['automatic_review_pause']);self.assertEqual(self.saved,[])
 def test_failed_later_turn_is_not_hidden_by_earlier_reported_usage(self):
  self.setup_case();owner=self
  class Partial:
   def __init__(self):self.turn_receipts=[]
   def answer(self,p):
    if not self.turn_receipts:
     receipt={'tokens':{'status':'REPORTED','delta':{'inputTokens':10,'cachedInputTokens':0,'outputTokens':5,'totalTokens':15}}};self.turn_receipts.append(receipt)
     return {'action':{'kind':'LOOKUP_WEB','query':'another opening'}},{'usage':receipt}
    self.turn_receipts.append({'tokens':{'status':'UNKNOWN','delta':None}});raise TimeoutError('second native turn interrupted')
   def close(self):pass
  self.runner.model_factory=Partial;self.runner.act=lambda *args:{}
  got=self.runner.run(self.packet,'2026-11-02');self.assertEqual(got['status'],'PAUSED_USAGE_UNKNOWN');self.assertTrue(self.state['automatic_review_pause']);self.assertEqual(len(got['result']['usage']),2)
 def test_obsolete_prepared_plan_retires_slot_and_settles_without_replay(self):
  self.setup_case();self.runner.publish=lambda *a:(_ for _ in ()).throw(ValueError('source changed'))
  with self.assertRaises(ValueError):self.runner.run(self.packet,'2026-11-02')
  folder=Path(self.state['attention_inflight']);before=(folder/'publication.json').read_bytes()
  self.runner.model_factory=Mock(side_effect=AssertionError('No replay'))
  result=self.runner.retire_prepared('SOURCE_STALE_HELD','changed dependency')
  self.assertEqual(result['status'],'SOURCE_STALE_HELD');self.assertIsNone(self.state['attention_inflight']);self.assertEqual((folder/'publication.json').read_bytes(),before);self.assertEqual(self.state['calls']['2026-11-02'],1)
  self.assertTrue(all(r['status']!='RESERVED' for r in self.state['review_reservations'].values()))
