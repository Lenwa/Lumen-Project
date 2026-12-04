import copy,json,sys,unittest
from datetime import datetime,timezone,timedelta
from tests.continuity_fixtures import ROOT
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]

class ContextFeedbackTests(unittest.TestCase):
 def fixture(self,kind='mismatch',turn='turn-one',review='review-one',at='2026-11-02T12:00:00+00:00'):
  from tests.test_attention_composition import CompositionTests
  receiver,state,plan,recruited,now=CompositionTests().fixture()
  address=copy.deepcopy(plan['candidates'][0]['address']);chat=receiver['chat_id']
  delivery={'kind':'HOOK_DELIVERY','store_id':chat,'object_id':turn+'/hook/abc','content_sha256':'a'*64}
  public={'kind':'PUBLIC_MESSAGE','chat_id':chat,'turn_id':turn,'message_id':'user-'+turn,'role':'user','message_sha256':'b'*64}
  records=[{'ref':delivery,'text':json.dumps({'schema':'LUMEN-CUES-1','chat_id':chat,'cues':[{'address':address}]}),'complete':True},
           {'ref':public,'text':'That connection is not relevant to this music question.','complete':True}]
  outcome={'receiver_key':plan['receiver_key'],'chat_id':chat,'address':address,'subject_keys':['music-current'],'kind':kind,'reason':'The reviewed connection mismatches this particular music question.','delivery_ref':delivery,'evidence':[{'ref':public,'quote':records[1]['text']}],'review_id':review,'created_at':at}
  empty={'schema':'LUMEN-CONTEXT-FEEDBACK-1','receiver_key':plan['receiver_key'],'chat_id':chat,'events':[],'suppressions':[]}
  return empty,outcome,records,(receiver,state,plan,recruited,now)
 def apply(self,*args):
  import attention
  self.assertTrue(callable(getattr(attention,'apply_context_feedback',None)),'context outcomes must reach selection')
  return attention.apply_context_feedback(*args)
 def test_explicit_mismatch_changes_next_same_subject_selection_not_other_subject_or_source(self):
  empty,outcome,records,(r,s,p,c,n)=self.fixture();before=copy.deepcopy(p)
  result=self.apply(empty,outcome,records)
  from foreground import compose_cues
  selected=compose_cues(r,'music',s,p,c,result['suppressions'],{'max_bytes':5400,'max_cues':4},n)
  self.assertFalse(any(x['selection_origin']=='REVIEWED' for x in selected['cues']))
  self.assertIn('CONTEXT_SUPPRESSED',json.dumps(selected['decision_receipt']))
  s['subject_keys']=['painting'];p['subject_keys']=['painting']
  from attention import digest
  s['basis']['plan_sha256']=digest(p)
  other=compose_cues(r,'painting',s,p,c,result['suppressions'],{'max_bytes':5400,'max_cues':4},n)
  self.assertTrue(any(x['selection_origin']=='REVIEWED' for x in other['cues']))
  p['subject_keys']=['music-current'];self.assertEqual(p,before)
 def test_repeated_delivery_mention_use_unknown_and_source_correction_do_not_reward_or_suppress(self):
  for kind in ('unknown','use','source_correction'):
   with self.subTest(kind=kind):
    empty,outcome,records,_=self.fixture(kind);first=self.apply(empty,outcome,records);again=self.apply(first,outcome,records)
    self.assertEqual(first,again);self.assertEqual(first['suppressions'],[])
    self.assertNotIn('strength',json.dumps(first));self.assertEqual(len(first['events']),1)
 def test_two_distinct_concrete_misapplications_needed_for_non_user_mismatch(self):
  empty,one,records,_=self.fixture('misapplication');records[1]['ref']['role']='assistant';first=self.apply(empty,one,records)
  self.assertFalse(first['suppressions']);self.assertEqual(self.apply(first,one,records),first)
  _,two,second_records,_=self.fixture('misapplication',turn='turn-two',review='review-two',at='2026-11-02T13:00:00+00:00');second_records[1]['ref']['role']='assistant'
  self.assertTrue(self.apply(first,two,second_records)['suppressions'])
 def test_newer_completed_contextual_review_clears_only_its_scoped_suppression_with_reason(self):
  empty,one,records,_=self.fixture();first=self.apply(empty,one,records)
  _,two,new_records,_=self.fixture('reconsidered',turn='turn-two',review='review-two',at='2026-11-02T13:00:00+00:00')
  two['reason']='The newer encounter explicitly asks to return to the earlier phrase exchange.'
  result=self.apply(first,two,new_records);self.assertFalse(result['suppressions']);self.assertEqual(result['events'][-1]['kind'],'reconsidered')
  two['review_id']='review-one'
  with self.assertRaises(ValueError):self.apply(first,two,new_records)
 def test_quoted_or_foreign_or_uncompleted_packet_cannot_supply_delivery_feedback(self):
  for variant in ('quote','foreign','unfinished','unsupported'):
   empty,outcome,records,_=self.fixture()
   if variant=='quote':records[0]['ref']['kind']='PUBLIC_MESSAGE'
   if variant=='foreign':records[0]['ref']['store_id']='foreign'
   if variant=='unfinished':records[0]['complete']=False
   if variant=='unsupported':outcome['evidence'][0]['quote']='invented correction'
   with self.subTest(variant=variant),self.assertRaises(ValueError):self.apply(empty,outcome,records)
 def test_vague_continuation_cannot_bypass_scoped_suppression(self):
  empty,outcome,records,(r,s,p,c,n)=self.fixture();result=self.apply(empty,outcome,records)
  from foreground import compose_cues
  s['subject_keys']=[];s['continuation']=True
  selected=compose_cues(r,'continue',s,p,c,result['suppressions'],{'max_bytes':5400,'max_cues':4},n)
  self.assertFalse(any(x['selection_origin']=='REVIEWED' for x in selected['cues']))
 def test_history_is_bounded_metadata_and_does_not_keep_raw_correction_text(self):
  state,_,_,_=self.fixture('unknown')
  for i in range(80):
   _,outcome,records,_=self.fixture('unknown',turn='turn-'+str(i),review='review-'+str(i))
   state=self.apply(state,outcome,records)
  self.assertLessEqual(len(state['events']),64);self.assertLessEqual(len(json.dumps(state).encode()),32768)
  self.assertNotIn('That connection is not relevant',json.dumps(state))
 def test_source_correction_is_recorded_independently_without_inventing_a_cue_delivery(self):
  state,outcome,_,_=self.fixture('source_correction');outcome['address']=None;outcome['delivery_ref']=None
  ref={'kind':'NOTE','store_id':'fixture-store','object_id':'N-correction','revision':2,'content_sha256':'c'*64}
  record={'ref':ref,'text':'The original source was already registered; navigation was repaired.','source_complete':True}
  outcome['evidence']=[{'ref':ref,'quote':record['text']}]
  try:result=self.apply(state,outcome,[record])
  except (TypeError,ValueError) as error:self.fail('Independent source correction must not invent native delivery: '+str(error))
  self.assertFalse(result['suppressions']);self.assertEqual(result['events'][0]['source_refs'],[ref]);self.assertIsNone(result['events'][0]['delivery_ref'])
  outcome['kind']='mismatch'
  with self.assertRaises(ValueError):self.apply(state,outcome,[record])

class FeedbackIntegrationTests(unittest.TestCase):
 def test_prepared_feedback_publication_recovers_exactly_without_rejudging(self):
  from tests.test_attention_pilot import AttentionPilotTests
  from tests.test_attention_review import AttentionContractTests
  from unittest.mock import patch
  from pathlib import Path
  import attention
  h=AttentionPilotTests();m,p,reg=h.fixture();self.addCleanup(h.doCleanups)
  a,packet,draft,_,_=AttentionContractTests().fixture()
  packet['basis']['receiver'].update(chat_id='music',host_id='fixture',root=reg['live_root'])
  from lumen_core.continuity_membership import member_key
  packet['basis']['receiver_key']=member_key('fixture','music',reg['live_root']);plan=a.validate_attention_plan(draft,packet['records'],packet['basis'])
  _,outcome,records,_=ContextFeedbackTests().fixture();operation='attention-'+'a'*64
  outcome.update(receiver_key=plan['receiver_key'],chat_id='music',address=plan['candidates'][0]['address'],review_id=operation,created_at=plan['created_at'])
  records[0]['text']=json.dumps({'schema':'LUMEN-CUES-1','chat_id':'music','cues':[{'address':outcome['address']}]})
  plan['context_outcomes']=[outcome];packet['records'].extend(records)
  regroot=Path(reg['runtime_path']);regroot.mkdir();(regroot/'cache.json').write_text(json.dumps({'catalog_head':plan['basis']['handoff_catalog_head'],'generation':'fixture'}))
  job=p.runtime/'jobs'/'job-048';job.mkdir(parents=True);(job/'source-context.json').write_text(json.dumps(packet));p.state['attention_inflight']=str(job)
  p.attention_registry=lambda:reg;p.attention_reader=lambda:(object(),object())
  original=m.atomic_json;fail=[True]
  def crash(path,value,**kwargs):
   if Path(path).name=='current.json' and fail[0]:fail[0]=False;raise OSError('interrupted after feedback, before plan')
   return original(path,value,**kwargs)
  with patch.object(attention,'current_dependencies',return_value=(plan['basis']['relevant_subject_fingerprints'],plan['basis']['association_dependencies'])),patch.object(m,'atomic_json',side_effect=crash):
   with self.assertRaises(OSError):p.attention_publish(plan,operation)
   result=p.attention_publish(plan,operation);again=p.attention_publish(plan,operation)
  self.assertEqual(result,again);saved=attention.read_context_feedback(reg,'music')
  self.assertEqual(len(saved['events']),1);self.assertEqual(len(saved['suppressions']),1)
  self.assertTrue(result.get('feedback_readback_verified'))
 def test_live_foreground_adapter_consumes_saved_scoped_feedback_and_checks_receiver(self):
  from tests.test_attention_foreground import ForegroundTests
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups)
  import attention
  from foreground import select_snapshot
  folder=__import__('pathlib').Path(f.reg['runtime_path'])/'attention'/p['receiver_key']
  state={'schema':'LUMEN-CONTEXT-FEEDBACK-1','receiver_key':p['receiver_key'],'chat_id':'music','events':[],'suppressions':[{'address':p['candidates'][0]['address'],'subject_keys':['music-current'],'decision':'suppress','reason':'A sourced contextual miss.'}]}
  (folder/'feedback.json').write_text(json.dumps(state))
  result=select_snapshot(cfg,'music','music');self.assertFalse(any(x['selection_origin']=='REVIEWED' for x in result['cues']))
  self.assertIn('CONTEXT_SUPPRESSED',json.dumps(result['decision_receipt']))
  state['chat_id']='foreign';(folder/'feedback.json').write_text(json.dumps(state))
  with self.assertRaises(ValueError):select_snapshot(cfg,'music','music')
 def test_existing_reviewer_can_return_checked_context_outcome_and_reject_fabricated_support(self):
  from tests.test_attention_review import AttentionContractTests
  import attention
  m,packet,draft,public,card=AttentionContractTests().fixture()
  empty,outcome,records,_=ContextFeedbackTests().fixture();outcome.update(receiver_key=packet['basis']['receiver_key'],chat_id=packet['receiver']['chat_id'],address=card['address'])
  records[0]['text']=json.dumps({'schema':'LUMEN-CUES-1','chat_id':packet['receiver']['chat_id'],'cues':[{'address':card['address']}]})
  packet['basis']['feedback_state']=dict(empty,receiver_key=packet['basis']['receiver_key']);packet['basis']['feedback_review_id']='attention-checked-operation'
  records.append(public);draft['context_outcomes']=[{k:outcome[k] for k in ('address','subject_keys','kind','reason','delivery_ref','evidence')}]
  try:result=m.validate_attention_plan(draft,packet['records']+records,packet['basis'])
  except ValueError as error:self.fail('The reviewer cannot yet publish a source-checked context outcome: '+str(error))
  self.assertEqual(result['context_outcomes'][0]['review_id'],'attention-checked-operation')
  self.assertNotIn('feedback_state',result['basis'])
  draft['context_outcomes'][0]['evidence'][0]['quote']='fabricated'
  with self.assertRaises(ValueError):m.validate_attention_plan(draft,packet['records']+records,packet['basis'])
