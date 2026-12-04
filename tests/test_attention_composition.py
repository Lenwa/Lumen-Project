import copy,json,sys,unittest
from datetime import datetime,timezone,timedelta
from tests.continuity_fixtures import ROOT
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]
from tests.test_attention_review import AttentionContractTests
class CompositionTests(unittest.TestCase):
 def fixture(self):
  from attention import validate_attention_plan,digest,address_key
  m,p,d,_,_=AttentionContractTests().fixture();plan=validate_attention_plan(d,p['records'],p['basis']);now=datetime.now(timezone.utc)
  receiver=plan['basis']['receiver'];state={'subject_keys':['music-current'],'continuation':False,'catalog_head':plan['basis']['handoff_catalog_head'],'cache_generation':'cache-one','basis':{'plan_sha256':digest(plan),'catalog_head':plan['basis']['handoff_catalog_head'],'candidate_validity':{address_key(c['address']):'VALID' for c in plan['candidates']}}}
  candidates=[]
  for i in range(6):
   c=copy.deepcopy(plan['candidates'][0]);c['address']['association_id']='L'+str(i);c['id']='L'+str(i);c['origin']='CURRENT_PROMPT';c['cue']='A current musical possibility '+str(i);candidates.append(c)
  return receiver,state,plan,{'candidates':candidates,'catalogs':[]},now
 def compose(self,*args):
  from foreground import compose_cues
  return compose_cues(*args)
 def test_reviewed_branch_survives_different_lexical_first_four_before_budget(self):
  r,s,p,c,n=self.fixture();out=self.compose(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4},n)
  self.assertEqual(out['cues'][0]['id'],p['candidates'][0]['address']['association_id']);self.assertEqual(out['cues'][0]['selection_origin'],'REVIEWED');self.assertEqual(out['selection_origin'],'attention-composition');self.assertLessEqual(len(out['cues']),4)
 def test_subject_switch_suppresses_review_without_erasing_association(self):
  r,s,p,c,n=self.fixture();before=copy.deepcopy(p);s['subject_keys']=['continuity-integration'];out=self.compose(r,'database',s,p,c,[],{'max_bytes':5400,'max_cues':4},n)
  self.assertNotIn(p['candidates'][0]['address']['association_id'],[x['id'] for x in out['cues']]);self.assertIn('SUBJECT_SWITCH',json.dumps(out['decision_receipt']));self.assertEqual(p,before)
 def test_expiry_and_unchecked_or_changed_basis_do_not_revive_review(self):
  for reason in ('expired','unchecked','changed'):
   with self.subTest(reason=reason):
    r,s,p,c,n=self.fixture()
    if reason=='expired':p['expires_at']=(n-timedelta(seconds=1)).isoformat()
    elif reason=='unchecked':s.pop('basis')
    else:s['basis']['catalog_head']={'entry_id':'new'}
    out=self.compose(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4},n);self.assertFalse(any(x['selection_origin']=='REVIEWED' for x in out['cues']))
 def test_unknown_activity_is_explicit_and_vague_continuation_can_retain_review(self):
  r,s,p,c,n=self.fixture();s['subject_keys']=[];out=self.compose(r,'different unclassified activity',s,p,c,[],{'max_bytes':5400,'max_cues':4},n);self.assertIn('UNKNOWN_RELEVANCE',json.dumps(out['decision_receipt']))
  s['continuation']=True;out=self.compose(r,'ok go ahead',s,p,c,[],{'max_bytes':5400,'max_cues':4},n);self.assertEqual(out['cues'][0]['selection_origin'],'REVIEWED')
 def test_quiet_no_useful_cue_and_feedback_are_not_forced_open(self):
  r,s,p,c,n=self.fixture();c['candidates']=[];p['candidates'][0]['decision']='quiet';out=self.compose(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4},n);self.assertEqual(out['cues'],[])
  p['candidates'][0]['decision']='open';out=self.compose(r,'music',s,p,c,[{'address':p['candidates'][0]['address'],'subject_keys':['music-current'],'decision':'suppress','reason':'explicit mismatch'}],{'max_bytes':5400,'max_cues':4},n);self.assertEqual(out['cues'],[])
 def test_large_qualification_is_omitted_whole_and_routes_remain_bounded(self):
  r,s,p,c,n=self.fixture();p['candidates'][0]['qualification']='q'*12000
  from attention import digest
  s['basis']['plan_sha256']=digest(p);out=self.compose(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4},n);self.assertNotIn(p['candidates'][0]['address']['association_id'],[x['id'] for x in out['cues']]);self.assertLessEqual(len(json.dumps(out,ensure_ascii=False,separators=(',',':')).encode()),5400);self.assertIn('BYTE_LIMIT',json.dumps(out['decision_receipt']))
 def test_related_branches_deduplicate_and_at_most_one_quieter_branch(self):
  r,s,p,c,n=self.fixture()
  for x in c['candidates']:x['origin']='RELATED_BRANCH'
  out=self.compose(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4},n);self.assertLessEqual(sum(x['selection_origin']=='RELATED_BRANCH' for x in out['cues']),1)
 def test_reviewed_current_and_one_related_branch_share_the_packet(self):
  r,s,p,c,n=self.fixture();c['candidates'][-1]['origin']='RELATED_BRANCH';out=self.compose(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4},n)
  self.assertIn('RELATED_BRANCH',[x['selection_origin'] for x in out['cues']]);self.assertIn('CURRENT_PROMPT',[x['selection_origin'] for x in out['cues']])
