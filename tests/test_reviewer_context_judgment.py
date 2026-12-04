import copy,json,sys,unittest,time
from tests.continuity_fixtures import ROOT
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]

class ReviewerContextJudgmentTests(unittest.TestCase):
 def fixture(self):
  from tests.test_attention_feedback import ContextFeedbackTests
  state,outcome,records,rest=ContextFeedbackTests().fixture()
  outcome['kind']='context_mismatch';outcome['reason']='Reviewer judgment: this geological-clock condition is incompatible with the completed quartet-arrangement request; no user rejection was observed.'
  scope='Following geological clocks and inferring a common initial isotope ratio.'
  records[0]['text']=json.dumps({'schema':'LUMEN-CUES-1','chat_id':state['chat_id'],'cues':[{'address':outcome['address'],'applies_when':scope,'quiet_when':'Ordinary music making.'}]})
  records[1]['text']='Arrange this piano theme for quartet.'
  outcome['evidence']=[{'ref':copy.deepcopy(records[1]['ref']),'quote':records[1]['text']},{'ref':copy.deepcopy(records[0]['ref']),'quote':scope}]
  return state,outcome,records,rest
 def test_reviewer_can_judge_scope_without_inventing_a_user_rejection(self):
  import attention
  state,outcome,records,(r,s,p,c,n)=self.fixture();before=copy.deepcopy((records,p))
  try:result=attention.apply_context_feedback(state,outcome,records)
  except ValueError as error:self.fail('Paired task/cue scope evidence must permit reviewer-owned judgment: '+str(error))
  self.assertTrue(result['suppressions']);self.assertEqual(result['events'][0]['judgment_author'],'semantic_reviewer');self.assertIs(result['events'][0]['user_rejection_observed'],False)
  from foreground import compose_cues
  selected=compose_cues(r,'music',s,p,c,result['suppressions'],{'max_bytes':5400,'max_cues':4},n)
  self.assertFalse(any(x['selection_origin']=='REVIEWED' for x in selected['cues']))
  self.assertEqual((records,p),before);self.assertEqual(result,attention.apply_context_feedback(result,outcome,records))
 def test_missing_foreign_assistant_or_non_scope_support_is_refused(self):
  import attention
  for variant in ('missing_cue','missing_task','assistant_task','foreign_task','title_only','uncompleted'):
   state,outcome,records,_=self.fixture()
   if variant=='missing_cue':outcome['evidence']=outcome['evidence'][:1]
   if variant=='missing_task':outcome['evidence']=outcome['evidence'][1:]
   if variant=='assistant_task':records[1]['ref']['role']='assistant';outcome['evidence'][0]['ref']['role']='assistant'
   if variant=='foreign_task':records[1]['ref']['chat_id']='foreign';outcome['evidence'][0]['ref']['chat_id']='foreign'
   if variant=='title_only':records[0]['text']=records[0]['text'].replace('"cues": [','"title": "A geological title", "cues": [');outcome['evidence'][1]['quote']='A geological title'
   if variant=='uncompleted':records[1]['complete']=False
   with self.subTest(variant=variant),self.assertRaises(ValueError):attention.apply_context_feedback(state,outcome,records)
 def test_unknown_nonuse_and_other_subject_remain_neutral_or_available(self):
  import attention
  state,outcome,records,(r,s,p,c,n)=self.fixture();unknown=copy.deepcopy(outcome);unknown['kind']='unknown'
  self.assertFalse(attention.apply_context_feedback(state,unknown,records)['suppressions'])
  try:result=attention.apply_context_feedback(state,outcome,records)
  except ValueError as error:self.fail(str(error))
  s['subject_keys']=['geology'];p['subject_keys']=['geology'];s['basis']['plan_sha256']=attention.digest(p)
  from foreground import compose_cues
  other=compose_cues(r,'geology',s,p,c,result['suppressions'],{'max_bytes':5400,'max_cues':4},n)
  self.assertTrue(any(x['selection_origin']=='REVIEWED' for x in other['cues']))
 def test_newer_completed_review_can_clear_reviewer_owned_judgment(self):
  import attention
  state,outcome,records,_=self.fixture()
  try:state=attention.apply_context_feedback(state,outcome,records)
  except ValueError as error:self.fail(str(error))
  from tests.test_attention_feedback import ContextFeedbackTests
  _,new,new_records,_=ContextFeedbackTests().fixture('reconsidered',turn='new-context',review='new-review',at='2026-11-03T12:00:00+00:00')
  new['delivery_ref']=outcome['delivery_ref'];new['reason']='A newer completed request explicitly returns to the geological-clock inquiry.'
  self.assertFalse(attention.apply_context_feedback(state,new,[new_records[1]])['suppressions'])

class OneCallReviewTests(unittest.TestCase):
 def run_fixture(self,action=False):
  from tests.test_attention_pilot import AttentionPilotTests
  from tests.test_attention_review import AttentionContractTests
  from review_runtime import AttentionRunner
  h=AttentionPilotTests();m,p,reg=h.fixture();self.addCleanup(h.doCleanups)
  _,packet,draft,_,_=AttentionContractTests().fixture();answers=[]
  class Model:
   def answer(self,prompt):
    answers.append(prompt);out={'action':{'kind':'LOOKUP_WEB','query':'needs more evidence'}} if action else draft
    return copy.deepcopy(out),{'usage':{'tokens':{'status':'REPORTED','delta':{'inputTokens':10,'cachedInputTokens':0,'outputTokens':5,'totalTokens':15}}}}
   def close(self):pass
  runner=AttentionRunner(p.runtime,lambda:copy.deepcopy(p.state),lambda state:setattr(p,'state',copy.deepcopy(state)),p.c['handoff_review']['allocation'],Model,lambda *a:self.fail('Last permitted call cannot open another source'),lambda plan,op:{'phase':'PUBLISHED','plan_sha256':__import__('attention').digest(plan),'readback_verified':True},clock=time.time)
  try:result=runner.run(packet,'2026-11-02',call_limit=1)
  except TypeError as error:self.fail('One remaining trial call must be enforced before submission: '+str(error))
  return result,answers,p
 def test_one_call_finishes_without_spending_a_second_call(self):
  result,answers,p=self.run_fixture();self.assertEqual(len(answers),1);self.assertEqual(result['status'],'PUBLISHED');self.assertEqual(p.state['calls']['2026-11-02'],1)
 def test_action_at_last_call_is_retained_as_failure_without_second_inference(self):
  result,answers,p=self.run_fixture(action=True);self.assertEqual(len(answers),1);self.assertEqual(result['status'],'REJECTED_OR_SOURCE_HELD');self.assertEqual(p.state['calls']['2026-11-02'],1)
