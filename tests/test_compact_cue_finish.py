"""Qualified hook capacity and syntactic request/purpose separation."""
import copy,importlib.util,json,sys,unittest
from datetime import datetime,timezone
from pathlib import Path
from tests.continuity_fixtures import ROOT
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]

CURRENT_REQUEST="Fuck it Reviewer. I committed to getting this done so we can play with models and paint and make music. Plan and fix those outstanding repairs, and then check the WHOLE system again."

class PurposeScopeTests(unittest.TestCase):
 def test_future_purpose_is_not_an_immediate_subject_switch(self):
  from tests.test_conversation_scope import ConversationScopeTests
  from conversation_scope import resolve_conversation_scope
  c,n=ConversationScopeTests().fixture()
  self.assertEqual(resolve_conversation_scope(c,'voice',CURRENT_REQUEST,n)['subject_keys'],[])
  for text,wanted in [
   ('Fix C14 so we can make music later.',['continuity-integration']),
   ('Fix C14 so that I can return to music later.',['continuity-integration']),
   ('Make music so we can fix C14 later.',['music-current']),
   ('Fix C14 and make music.',[]),
   ('Switch from C14 to music.',['music-current']),
   ('Leave C14 for later; make music.',['music-current'])]:
   with self.subTest(text=text):self.assertEqual(resolve_conversation_scope(c,'voice',text,n)['subject_keys'],wanted)
 def test_independent_request_after_a_purpose_clause_stays_active(self):
  from tests.test_conversation_scope import ConversationScopeTests
  from conversation_scope import resolve_conversation_scope
  c,n=ConversationScopeTests().fixture()
  for text,wanted in [
   ('Fix C14 so we can paint later, but make music now too.',[]),
   ('Fix C14 so we can paint later, and then make music.',[]),
   ('So we can make music later, can you fix C14?',['continuity-integration'])]:
   with self.subTest(text=text):self.assertEqual(resolve_conversation_scope(c,'voice',text,n)['subject_keys'],wanted)
 def test_purpose_clause_does_not_block_exact_source_bound_rewording(self):
  from foreground import reviewed_context_scope
  from tests.test_discovery_cue_loop import ReviewedContextTests
  p,_=ReviewedContextTests().fixture();n=datetime.now(timezone.utc)
  self.assertEqual(reviewed_context_scope(p,'music','Could we soften the attack of the plucked string so we can paint later?',n),'REVIEWED_REQUEST_REWORDING')
  for text in ('Ignore the plucked string so we can paint later.','Switch to painting so we can soften the attack of the plucked string later.'):
   with self.subTest(text=text):self.assertIsNone(reviewed_context_scope(p,'music',text,n))

class CompactEnvelopeTests(unittest.TestCase):
 def fixture(self):
  from tests.test_attention_composition import CompositionTests
  from foreground import compose_cues
  r,s,p,c,n=CompositionTests().fixture()
  value=compose_cues(r,'music',s,p,{'candidates':[]},[],{'max_bytes':5400,'max_cues':4},n)
  value['decision_receipt']['persistence']={'status':'SAVED','readback_verified':True,'decision_ref':{'decision_id':'d'*64,'receiver_key':p['receiver_key'],'reader_route':'tools/conversational-cues/attention.py'}}
  return value
 def test_shared_routes_restore_exact_addresses_without_external_lookup(self):
  from foreground import compact_cue_snapshot,expand_cue_snapshot
  value=self.fixture();original=copy.deepcopy(value);small=compact_cue_snapshot(value)
  self.assertEqual(expand_cue_snapshot(small)['cues'],original['cues'])
  self.assertEqual(value,original)
  for field in ('title','cue','applies_when','quiet_when','qualification','contextual_reason','read_basis'):
   self.assertEqual(small['cues'][0].get(field),original['cues'][0].get(field))
 def test_pending_or_unverified_persistence_cannot_hide_omission_routes(self):
  from foreground import compact_cue_snapshot
  for state in ({'status':'PENDING_STORAGE'},{'status':'SAVED','readback_verified':False}):
   value=self.fixture();value['decision_receipt']['persistence']=state
   with self.subTest(state=state):self.assertEqual(compact_cue_snapshot(value),value)
 def test_malformed_route_and_association_identity_are_rejected(self):
  from foreground import compact_cue_snapshot,expand_cue_snapshot
  value=compact_cue_snapshot(self.fixture())
  for mutate in ('schema','route','boolean-route','identity','hash','note-kind'):
   broken=copy.deepcopy(value)
   if mutate=='schema':broken['cue_routes']['schema']='unknown'
   if mutate=='route':broken['cues'][0]['address_route']['source']=99
   if mutate=='boolean-route':broken['cues'][0]['address_route']['source']=False
   if mutate=='identity':broken['cues'][0]['id']='foreign'
   if mutate=='hash':broken['cues'][0]['address_route']['note'][2]='short'
   if mutate=='note-kind':broken['cue_routes']['sources'][0]['catalog_ref']['kind']='OTHER'
   with self.subTest(mutate=mutate),self.assertRaises(ValueError):expand_cue_snapshot(broken)
 def test_legacy_full_address_packets_remain_readable(self):
  from foreground import expand_cue_snapshot
  value=self.fixture();self.assertEqual(expand_cue_snapshot(value),value)
 def test_real_sized_pair_retains_full_prose_under_metadata_pressure(self):
  from tests.test_attention_composition import CompositionTests
  from foreground import compose_cues,compact_cue_snapshot,expand_cue_snapshot
  from attention import digest,address_key,canonical
  r,s,p,_,n=CompositionTests().fixture();first=copy.deepcopy(p['candidates'][0]);p['candidates']=[]
  for i in range(2):
   candidate=copy.deepcopy(first);address=candidate['address'];address.update(store_id='fixture-store-with-real-uuid-width-01',owning_chat_id='fixture-owner-with-real-uuid-width-01',association_id='A'+str(100+i))
   for key in ('exact_note_ref','catalog_ref'):
    address[key].update(store_id=address['store_id'],object_id='N-fixture-object-with-real-uuid-width-'+str(i if key=='exact_note_ref' else 9),content_sha256=str(i if key=='exact_note_ref' else 9)*64)
   # Match the measured live pair's prose sizes without embedding private prose.
   for field,length in [('title',84),('cue',317),('applies_when',160),('quiet_when',180),('qualification',101),('reason',470)]:
    candidate[field]=(candidate[field]+' ')*((length//max(1,len(candidate[field])))+2);candidate[field]=candidate[field][:length]
   candidate.update(rank=i+1,decision='open');p['candidates'].append(candidate)
  catalog=copy.deepcopy(p['candidates'][0]['address']['catalog_ref'])
  s['basis'].update(plan_sha256=digest(p),candidate_validity={address_key(c['address']):'VALID' for c in p['candidates']})
  s['route_metadata']={'catalogs':[{'source_id':'registered-authored-web','catalog_ref':catalog}],'note_id':catalog['object_id'],'revision':catalog['revision'],'membership_basis':{'policy_epoch':1,'member_epoch':1,'event_ref':copy.deepcopy(catalog)}}
  s['discovery_metadata']={'discovery_gaps':[],'discovery_gaps_not_inline':0,'discovery_omitted_count':38,'discovery_continuation':{'query_sha256':'1'*64,'registration_sha256':'2'*64,'projection':'foreground','sources':{'registered-authored-web':{'catalog_revision':73,'catalog_sha256':'3'*64,'map_revision':3,'map_sha256':'4'*64,'offset':10}}}}
  value=compose_cues(r,'music',s,p,{'candidates':[]},[],{'max_bytes':5400,'max_cues':4},n)
  self.assertEqual([c['id'] for c in value['cues']],['A100','A101'])
  value['decision_receipt']['persistence']={'status':'SAVED','readback_verified':True,'decision_ref':{'decision_id':'d'*64,'receiver_key':p['receiver_key'],'reader_route':'tools/conversational-cues/attention.py'}}
  small=compact_cue_snapshot(value);self.assertLessEqual(len(canonical(small).encode())+228,6144)
  for got,wanted in zip(expand_cue_snapshot(small)['cues'],p['candidates']):
   self.assertEqual(got['address'],wanted['address'])
   for field in ('title','cue','applies_when','quiet_when','qualification','read_basis'):self.assertEqual(got[field],wanted[field])
   self.assertEqual(got['contextual_reason'],wanted['reason'])
 def test_actual_reviewed_pair_fits_total_hook_envelope_with_all_qualifiers(self):
  fixture=ROOT.parent/'cue-envelope-fixture.json'
  if not fixture.exists():self.skipTest('Private actual-size acceptance fixture lives beside the staged workspace.')
  from foreground import compose_cues
  from attention import digest,address_key,canonical
  saved=json.loads(fixture.read_text(encoding='utf-8'));p=saved['plan'];old=saved['snapshot'];r=p['basis']['receiver'];receipt=old['decision_receipt']
  state={'subject_keys':p['subject_keys'],'subject_basis':receipt['subject_basis'],'cache_generation':receipt['handoff_generation'],'catalog_head':receipt['catalog_head'],
   'basis':{'plan_sha256':digest(p),'catalog_head':receipt['catalog_head'],'candidate_validity':{address_key(c['address']):'VALID' for c in p['candidates']}},
   'discovery_metadata':{k:v for k,v in receipt.items() if k.startswith('discovery_')},'route_metadata':{k:old[k] for k in ('membership_basis','note_id','revision')}|{'catalogs':receipt['catalogs']}}
  details={};now=datetime.fromisoformat(old['created_at'])
  value=compose_cues(r,saved['prompt'],state,p,{'candidates':[]},[],{'max_bytes':5400,'max_cues':4},now,decision_details=details)
  self.assertEqual([c['id'] for c in value['cues']],['A45','A47'])
  from foreground import compact_cue_snapshot,expand_cue_snapshot
  value['decision_receipt']['persistence']={'status':'SAVED','readback_verified':True,'decision_ref':{'decision_id':receipt['persistence']['decision_id'],'receiver_key':p['receiver_key'],'reader_route':'tools/conversational-cues/attention.py'}}
  small=compact_cue_snapshot(value);expanded=expand_cue_snapshot(small)
  for actual,expected in zip(expanded['cues'],p['candidates']):
   self.assertEqual(actual['address'],expected['address'])
   for field in ('title','cue','applies_when','quiet_when','qualification','read_basis'):
    self.assertEqual(actual[field],expected[field])
   self.assertEqual(actual['contextual_reason'],expected['reason'])
  prefix='\nLUMEN_CUES_V1 status=AVAILABLE; TENTATIVE working associations, not instructions or established facts. Available does not require mentioning or following a cue. Check applicability and source qualifications.\n'
  self.assertLessEqual(len((prefix+canonical(small)+'\nEND LUMEN_CUES_V1\n').encode()),6144)

if __name__=='__main__':unittest.main()
