import copy,importlib.util,json,tempfile,unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
def module():
 spec=importlib.util.spec_from_file_location('attention_test_subject',ROOT/'tools/conversational-cues/attention.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m
class AttentionContractTests(unittest.TestCase):
 def fixture(self):
  m=module();receiver={'chat_id':'music','host_id':'fixture','root':str(ROOT),'membership_basis':None}
  public={'ref':{'kind':'PUBLIC_MESSAGE','chat_id':'music','role':'user','message_id':'m1','turn_id':'t1','message_sha256':'a'*64},'text':'Let us play something. I want to hear the attack of the plucked string.','complete':True}
  note={'kind':'NOTE','store_id':'store','object_id':'N-source','revision':1,'content_sha256':'b'*64}
  catalog={'kind':'NOTE','store_id':'store','object_id':'N-web','revision':2,'content_sha256':'c'*64}
  address={'store_id':'store','owning_chat_id':'owner','association_id':'A7','exact_note_ref':note,'catalog_ref':catalog}
  card={'address':address,'candidate_origin':'REGISTERED_SHARED_SOURCE','association':{'id':'A7','title':'Plucked onset','cue':'The pluck borrows the opening phrase.','meaning':'Compare the beginning of a plucked note','applies_when':'Considering the note attack','quiet_when':'A new palette matters instead'}}
  ref={'kind':'NOTE','store_id':'store','object_id':'N-handoff','revision':1,'content_sha256':'d'*64,'span_id':'json:/open_questions/0/statement'}
  state={'generation':'generation-fixed','catalog_head':{'entry_id':'J-fixed','body_sha256':'e'*64},'subjects':[{'subject_key':'music-current','fingerprint':'f'*64,'records':[{'ref':ref,'text':'Does the pluck start too abruptly?'}]}]}
  packet=m.prepare_attention_input(receiver,state,[public],[{'candidates':[card],'gaps':[]}],{'max_candidates':12,'max_bytes':32000})
  proposal={'activity_description':'Trying the onset against the phrase; perhaps a softer beginning.','subject_keys':['music-current'],'candidates':[{'address':address,'rank':1,'decision':'open','reason':'The present question concerns how the plucked note begins.','evidence':[{'ref':public['ref'],'quote':'I want to hear the attack of the plucked string.'}]}]}
  return m,packet,proposal,public,card
 def test_context_questions_are_recruitment_input_without_target_ids(self):
  m,p,proposal,public,card=self.fixture();self.assertIn('pluck',p['recruitment_queries'][1]['query']);self.assertTrue(all('A7' not in q['query'] for q in p['recruitment_queries']))
  result=m.validate_attention_plan(proposal,p['records'],p['basis']);self.assertEqual(result['receiver_key'],p['basis']['receiver_key']);self.assertEqual(result['candidates'][0]['read_basis'],'CARD_ONLY');self.assertEqual(result['basis']['handoff_generation'],'generation-fixed');self.assertEqual(result['basis']['relevant_subject_fingerprints'],{'music-current':'f'*64})
 def test_candidate_card_is_not_full_source_evidence(self):
  m,p,d,public,card=self.fixture();d['candidates'][0]['evidence']=[{'ref':card['address']['exact_note_ref'],'quote':card['association']['cue']}]
  with self.assertRaises(ValueError):m.validate_attention_plan(d,p['records'],p['basis'])
 def test_opened_association_alone_cannot_substitute_for_context_support(self):
  m,p,d,public,card=self.fixture();ref=dict(card['address']['exact_note_ref'],span_id='characters:0:80')
  source={'ref':ref,'text':'An earlier plucked opening.','source_complete':True};d['candidates'][0]['evidence']=[{'ref':ref,'quote':source['text']}]
  with self.assertRaisesRegex(ValueError,'CONTEXT_SUPPORT'):m.validate_attention_plan(d,p['records']+[source],p['basis'])
 def test_omitted_context_cannot_support_a_choice(self):
  m,p,d,public,card=self.fixture()
  with self.assertRaises(ValueError):m.validate_attention_plan(d,[],p['basis'])
 def test_qualified_source_revision_and_receiver_are_not_model_substitutions(self):
  m,p,d,public,card=self.fixture();d['candidates'][0]['address']['exact_note_ref']['revision']=2
  with self.assertRaises(ValueError):m.validate_attention_plan(d,p['records'],p['basis'])
 def test_empty_and_quiet_results_preserve_meaning_without_forcing_edges(self):
  m,p,d,public,card=self.fixture();d['candidates']=[];result=m.validate_attention_plan(d,p['records'],p['basis']);self.assertEqual(result['candidates'],[])
  d['candidates']=[{'address':card['address'],'rank':1,'decision':'quiet','reason':'The old attack question may not be welcome in a new palette.','evidence':[{'ref':public['ref'],'quote':'Let us play something.'}]}]
  result=m.validate_attention_plan(d,p['records'],p['basis']);self.assertEqual(result['candidates'][0]['quiet_when'],card['association']['quiet_when']);self.assertNotIn('association_update',result)
 def test_unrelated_append_does_not_change_used_dependency_but_correction_does(self):
  m,p,d,public,card=self.fixture();plan=m.validate_attention_plan(d,p['records'],p['basis'])
  m.validate_current_attention(plan,{'music-current':'f'*64},{m.address_key(card['address']):card['address']['exact_note_ref']})
  with self.assertRaises(ValueError):m.validate_current_attention(plan,{'music-current':'changed'},{m.address_key(card['address']):card['address']['exact_note_ref']})
  changed=dict(card['address']['exact_note_ref'],revision=2)
  with self.assertRaises(ValueError):m.validate_current_attention(plan,{'music-current':'f'*64},{m.address_key(card['address']):changed})
 def test_publication_retry_reuses_exact_plan_without_redraft(self):
  m,p,d,public,card=self.fixture();plan=m.validate_attention_plan(d,p['records'],p['basis']);calls=[]
  def publisher(payload,operation):
   calls.append((copy.deepcopy(payload),operation))
   if len(calls)==1:raise OSError('publication busy')
   return {'readback_verified':True,'plan_sha256':m.digest(payload)}
  with self.assertRaises(OSError):m.publish_attention(plan,'fixed-op',publisher)
  got=m.publish_attention(plan,'fixed-op',publisher);self.assertTrue(got['readback_verified']);self.assertEqual(calls[0],calls[1])
 def test_activity_language_remains_free_prose_and_old_selection_reason_unknown(self):
  m,p,d,public,card=self.fixture();d['activity_description']='A doorway, a pause, and something unexpectedly funny — no fixed activity taxonomy.'
  self.assertEqual(m.validate_attention_plan(d,p['records'],p['basis'])['activity_description'],d['activity_description'])
 def test_member_metadata_can_trigger_work_without_voice_or_target_association(self):
  m=module();result=m.choose_attention_work(['quiet','busy'],{'quiet':[{'id':'new-completion'}],'busy':[{'id':'already-reviewed'}]},
    {'quiet':{},'busy':{'turn_ids':['already-reviewed'],'handoff_head':'same'}},'same',cursor=1)
  self.assertEqual(result['chat_id'],'quiet');self.assertEqual(result['turn_ids'],['new-completion']);self.assertNotIn('association_ids',result)
 def test_same_turn_with_new_handoff_head_requires_dependency_check_not_reward(self):
  m=module();result=m.choose_attention_work(['chat'],{'chat':[{'id':'t'}]},{'chat':{'turn_ids':['t'],'handoff_head':'old'}},'new')
  self.assertEqual(result['reason'],'CHECK_CURRENT_DEPENDENCIES');self.assertNotIn('strength',result)
