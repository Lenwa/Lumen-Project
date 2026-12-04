import copy,importlib.util,json,sys,unittest
from datetime import datetime,timezone
from pathlib import Path
from tests.continuity_fixtures import ROOT,load
from tests.test_attention_sources import AttentionSourceTests
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]
class ForegroundTests(unittest.TestCase):
 def fixture(self):
  h=AttentionSourceTests();f=h.fixture();self.addCleanup(h.doCleanups)
  from attention import prepare_receiver_packet,validate_attention_plan,refresh_attention_bases
  packet=prepare_receiver_packet(f.reg,'music',['real-completed-context'],f.ws,f.journal);card=packet['candidate_cards'][0];row=packet['records'][0]
  output={'activity_description':'An optional musical return.','subject_keys':['music-current'],'candidates':[{'address':card['address'],'rank':1,'decision':'open','reason':'A returning phrase is available beside the present music.','evidence':[{'ref':row['ref'],'quote':row['text']}]}]}
  plan=validate_attention_plan(output,packet['records'],packet['basis']);folder=Path(f.reg['runtime_path'])/'attention'/plan['receiver_key'];folder.mkdir(parents=True);(folder/'current.json').write_text(json.dumps(plan))
  from attention import committed_subject_state
  state=committed_subject_state(f.reg,packet['receiver'],packet['records'],f.ws,f.journal);cache=json.loads((Path(f.reg['runtime_path'])/'cache.json').read_text());refresh_attention_bases(state['_folded_subjects'],f.reg,cache)
  rp=f.root/'registry.json';rp.write_text(json.dumps(f.reg));cfg={'chat_id':'music','composition':{'enabled':True,'registry_path':str(rp)}}
  return f,plan,cfg,rp
 def test_shared_foreground_uses_receiver_plan_and_does_not_write_sources(self):
  from foreground import select_snapshot
  f,p,cfg,rp=self.fixture();before=f.ws.path.read_bytes();index=f.store.path.read_bytes();out=select_snapshot(cfg,'music','music')
  self.assertEqual(out['selection_origin'],'attention-composition');self.assertEqual(out['cues'][0]['id'],p['candidates'][0]['address']['association_id']);self.assertEqual(out['cues'][0]['address']['owning_chat_id'],'talking');self.assertEqual(f.ws.path.read_bytes(),before);self.assertEqual(f.store.path.read_bytes(),index)
 def test_unknown_or_disabled_membership_cannot_use_other_receivers_plan(self):
  from foreground import select_snapshot
  f,p,cfg,rp=self.fixture()
  with self.assertRaises(ValueError):select_snapshot(dict(cfg,chat_id='foreign'),'foreign','music')
  f.reg['association_sources']['enabled']=False;rp.write_text(json.dumps(f.reg));out=select_snapshot(cfg,'music','music');self.assertEqual(out['cues'],[])
 def test_actual_hook_reader_routes_shared_composition_for_an_admitted_receiver(self):
  f,p,cfg,rp=self.fixture();control=f.root/'control.json';control.write_text(json.dumps({'enabled':True}))
  spec=importlib.util.spec_from_file_location('shared_cue_hook',ROOT/'scripts/hooks/lumen_cues.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
  config={'enabled':True,'chat_id':'talking','control_path':str(control),'snapshot_path':str(f.root/'absent.json'),'composition':cfg['composition'],'reselection':{'enabled':True,'timeout_seconds':2.5}}
  out=m.read_cues(config,'music',prompt='music',event='UserPromptSubmit');self.assertIn('attention-composition',out);self.assertIn('REVIEWED',out)
