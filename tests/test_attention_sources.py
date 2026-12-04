import copy,json,sys,unittest
from pathlib import Path
from datetime import datetime,timezone
from tests.continuity_fixtures import ROOT,load,handoff,transcript,turn
from tests import test_hub_association_sources as hub_fixtures
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]
class AttentionSourceTests(unittest.TestCase):
 def fixture(self):
  h=hub_fixtures.HubSourceTests('test_cross_chat_read_and_source_follow_preserve_owner_and_exact_revision');h.setUp();self.addCleanup(h.doCleanups)
  h.reg['enabled']=True;path=transcript(h.reg,'music');turn(path,'real-completed-context')
  from lumen_core.continuity_store import HandoffCatalog
  h.cat=HandoffCatalog(h.ws,h.write,h.journal,Path(h.reg['runtime_path']),registry=h.reg,scope={'principal':'continuity-fixture','chat_id':'talking'})
  def compiler(cut):
   data=h.cat.materialize(cut);return load('select').build_cache(data,{'chats':{},'catalog_head':data['catalog_head']},h.reg,datetime.now(timezone.utc))
  h.compiler=compiler
  value=handoff();value['subject_key']='music-current';value['claims'][0]['statement']='What happens at the beginning of the returning tune?'
  checked=load('sources').verify_sources(value,h.reg,{})
  h.cat.prepare(value,checked,'musical-question');h.cat.recover('musical-question',compiler)
  return h
 def test_real_committed_question_recruits_without_target_id_and_keeps_sources(self):
  from attention import prepare_receiver_packet
  h=self.fixture();packet=prepare_receiver_packet(h.reg,'music',['real-completed-context'],h.ws,h.journal)
  self.assertTrue(packet['candidate_cards']);self.assertTrue(all(c['address']['owning_chat_id']=='talking' for c in packet['candidate_cards']))
  self.assertTrue(all('A1' not in q['query'] for q in packet['recruitment_queries']));self.assertTrue(any('returning tune' in r['text'] for r in packet['records']))
  self.assertEqual(packet['receiver']['chat_id'],'music');self.assertTrue(packet['basis']['handoff_generation'])
 def test_unrelated_same_subject_append_does_not_invalidate_captured_item(self):
  from attention import prepare_receiver_packet,validate_attention_plan,current_dependencies,validate_current_attention
  h=self.fixture();packet=prepare_receiver_packet(h.reg,'music',['real-completed-context'],h.ws,h.journal);card=packet['candidate_cards'][0]
  public=next(r for r in packet['records'] if r['ref']['kind']=='PUBLIC_MESSAGE')
  draft={'activity_description':'Explore the returning phrase.','subject_keys':['music-current'],'candidates':[{'address':card['address'],'rank':1,'decision':'open','reason':'A tentative route from the current source into listening.','evidence':[{'ref':public['ref'],'quote':public['text']}]}]}
  plan=validate_attention_plan(draft,packet['records'],packet['basis'])
  value=handoff();value.update(handoff_id='unrelated-append',subject_key='music-current');value['claims'][0]['item_id']='other-item';value['claims'][0]['statement']='A separate unrelated update.'
  h.cat.prepare(value,load('sources').verify_sources(value,h.reg,{}),'unrelated-append');h.cat.recover('unrelated-append',h.compiler)
  fps,deps=current_dependencies(plan,h.reg,h.ws,h.journal);validate_current_attention(plan,fps,deps)
