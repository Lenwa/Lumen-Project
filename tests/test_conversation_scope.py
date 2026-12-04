import copy,json,sys,tempfile,unittest
from datetime import datetime,timezone,timedelta
from pathlib import Path
from tests.continuity_fixtures import ROOT,load,handoff,published,transcript,turn
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]

class ConversationScopeTests(unittest.TestCase):
 def fixture(self):
  from conversation_scope import compile_conversation_scopes
  now=datetime.now(timezone.utc);h=handoff();h.update(source_chat_id='voice',subject_key='continuity-integration',created_at=now.isoformat(),related_subjects=['C14','foreground conversation scope'],summary='Finish the conversation scope repair before proceeding.')
  scopes=compile_conversation_scopes([published(h)])
  cache={'subjects':[{'subject_key':'continuity-integration'},{'subject_key':'music-current'}],'conversation_scopes':scopes}
  return cache,now
 def resolve(self,text,previous=None):
  from conversation_scope import resolve_conversation_scope
  c,n=self.fixture();return resolve_conversation_scope(c,'voice',text,n,previous=previous)
 def test_ordinary_rewordings_bind_saved_handoff_anchor_without_exact_replay(self):
  for p in ('Ok check C14 and move on to next if that passes\n','Could we finish the C14 work now?','Fix the foreground conversation scope please.'):
   with self.subTest(p=p):
    result=self.resolve(p);self.assertEqual(result['subject_keys'],['continuity-integration']);self.assertEqual(result['basis'],'COMMITTED_HANDOFF_ANCHOR');self.assertTrue(result['source_refs'])
 def test_explicit_registered_switch_wins_over_reference_to_previous_checkpoint(self):
  for p in ('Let us make some music.','Switch to music, leave C14 for later.'):
   with self.subTest(p=p):self.assertEqual(self.resolve(p)['subject_keys'],['music-current'])
 def test_switch_direction_and_deferred_mentions_do_not_invert_intent(self):
  for text,expected in [('Switch from music back to C14.',['continuity-integration']),('Leave C14 for later; help me fix the printer.',[]),('Leave music for later; check C14.',['continuity-integration']),('C14 and music.',[])]:
   with self.subTest(text=text):self.assertEqual(self.resolve(text)['subject_keys'],expected)
 def test_contractions_and_neutral_chains_keep_completed_user_scope(self):
  now=datetime.now(timezone.utc).isoformat();anchor={'text':'Check C14.','turn_id':'anchor','timestamp':now}
  previous={'text':'Is that ready for the next step?','turn_id':'followup','timestamp':now,'history':[anchor]}
  for text in ("Let's do it.","That's fine.",'It’s ready, go ahead.','Go ahead.'):
   with self.subTest(text=text):self.assertEqual(self.resolve(text,previous)['subject_keys'],['continuity-integration'])
  previous['history']=[dict(anchor,text='Leave C14 for later; help me fix the printer.')]
  self.assertEqual(self.resolve('Go ahead.',previous)['subject_keys'],[])
 def test_unregistered_new_subject_does_not_inherit_scope(self):
  for p in ('Explore geological clocks and common initial ratios.','Let us fix the printer.','What did the Romans do next?'):
   with self.subTest(p=p):self.assertEqual(self.resolve(p)['subject_keys'],[])
 def test_neutral_followup_uses_completed_user_scope_not_arbitrary_old_plan(self):
  previous={'text':'Please check C14.','turn_id':'completed','timestamp':datetime.now(timezone.utc).isoformat()}
  result=self.resolve('Is that ready for the next step?',previous)
  self.assertEqual(result['subject_keys'],['continuity-integration']);self.assertEqual(result['basis'],'COMPLETED_USER_CONTINUATION')
  for text in ('Explore geological clocks.','Let us make music.','Something completely different.'):
   with self.subTest(text=text):self.assertNotIn('continuity-integration',self.resolve('Is that ready for the next step?',dict(previous,text=text))['subject_keys'])
 def test_foreign_stale_future_ambiguous_or_omitted_scope_is_unknown(self):
  from conversation_scope import resolve_conversation_scope
  for mutate in ('foreign','stale','future','ambiguous','omitted'):
   c,n=self.fixture()
   if mutate=='foreign':c['conversation_scopes'][0]['chat_id']='other'
   if mutate=='stale':c['conversation_scopes'][0]['as_of']=(n-timedelta(days=2)).isoformat()
   if mutate=='future':c['conversation_scopes'][0]['as_of']=(n+timedelta(hours=2)).isoformat()
   if mutate=='ambiguous':c['subjects'].append({'subject_key':'other'});other=copy.deepcopy(c['conversation_scopes'][0]);other['subject_key']='other';c['conversation_scopes'].append(other)
   if mutate=='omitted':c['subjects']=[s for s in c['subjects'] if s['subject_key']!='continuity-integration']
   with self.subTest(mutate=mutate):self.assertEqual(resolve_conversation_scope(c,'voice','Check C14.',n)['subject_keys'],[])
 def test_compiler_retains_latest_per_receiver_exact_route_and_bounded_text(self):
  from conversation_scope import compile_conversation_scopes
  h=handoff();h['summary']='old';a=published(h);b=copy.deepcopy(a);b['handoff'].update(summary='new'*400,related_subjects=['late-anchor']);b['handoff_ref']['object_id']='N-latest'
  out=compile_conversation_scopes([a,b]);self.assertEqual(len(out),1);self.assertEqual(out[0]['source_ref'],b['handoff_ref']);self.assertIn('late-anchor',out[0]['names']);self.assertLessEqual(len(out[0]['summary'].encode()),512)
 def test_completed_public_reader_ignores_active_turn_private_text_and_compaction(self):
  from conversation_scope import last_completed_request
  with tempfile.TemporaryDirectory(dir=ROOT/'tests') as d:
   from tests.continuity_fixtures import registry,transcript
   reg=registry(Path(d));p=transcript(reg,'talking')
   rows=[{'type':'event_msg','payload':{'type':'task_started','turn_id':'done'}},{'type':'response_item','payload':{'type':'message','role':'user','content':[{'type':'input_text','text':'Check C14.'}]}},{'type':'response_item','payload':{'type':'reasoning','text':'PRIVATE'}},{'type':'event_msg','payload':{'type':'task_complete','turn_id':'done'}},{'type':'compacted','payload':{'text':'Music'}},{'type':'event_msg','payload':{'type':'task_started','turn_id':'active'}},{'type':'response_item','payload':{'type':'message','role':'user','content':[{'type':'input_text','text':'Music'}]}}]
   with p.open('a',encoding='utf-8') as stream:stream.write('\n'.join(json.dumps(r) for r in rows)+'\n')
   out=last_completed_request(reg,'talking')
   self.assertEqual(out['text'],'Check C14.');self.assertEqual(out['turn_id'],'done');self.assertNotIn('PRIVATE',json.dumps(out))
 def test_foreign_native_identity_cannot_be_relabeled_as_receiver_evidence(self):
  from conversation_scope import last_completed_request
  from tests.continuity_fixtures import registry,transcript,turn
  with tempfile.TemporaryDirectory(dir=ROOT/'tests') as d:
   reg=registry(Path(d));p=transcript(reg,'talking');turn(p)
   rows=p.read_text().splitlines();meta=json.loads(rows[0]);meta['payload']['id']='foreign';rows[0]=json.dumps(meta);p.write_text('\n'.join(rows)+'\n')
   with self.assertRaisesRegex(ValueError,'identity mismatch'):last_completed_request(reg,'talking')

class ScopeMembershipAndFeedbackTests(unittest.TestCase):
 def test_committed_ticket_only_member_uses_existing_verified_source_resolver(self):
  from tests.test_hub_membership import MembershipTests
  from conversation_scope import last_completed_request
  m=MembershipTests();m.setUp();self.addCleanup(m.doCleanups)
  m.publish(m.proposal());self.assertNotIn('new-chat',m.reg['source_chats'])
  from lumen_core.continuity_membership import registered_source
  path=Path(registered_source(m.reg,'new-chat')['transcript_path']);turn(path,'new-completed')
  self.assertEqual(last_completed_request(m.reg,'new-chat')['turn_id'],'new-completed')
 def test_reviewed_quiet_is_not_reported_as_foreign_subject_feedback(self):
  from tests.test_attention_composition import CompositionTests
  from attention import digest
  from foreground import compose_cues
  r,s,p,c,n=CompositionTests().fixture();p['candidates'][0]['decision']='quiet';s['basis']['plan_sha256']=digest(p)
  foreign=[{'address':p['candidates'][0]['address'],'subject_keys':['continuity-integration'],'decision':'suppress'}]
  out=compose_cues(r,'music',s,p,c,foreign,{'max_bytes':5400,'max_cues':4},n)
  self.assertNotIn('scoped_suppressions',out['decision_receipt']);self.assertIn('REVIEWED_QUIET',json.dumps(out))

class ScopeIntegrationTests(unittest.TestCase):
 def fixture(self):
  from tests.test_attention_foreground import ForegroundTests
  helper=ForegroundTests();f,plan,cfg,rp=helper.fixture();self.addCleanup(helper.doCleanups)
  h=handoff();h.update(handoff_id='current-receiver-work',source_chat_id='music',subject_key='music-current',created_at=datetime.now(timezone.utc).isoformat(),related_subjects=['phase-27'],summary='Finish the instrument blending checkpoint.')
  h['claims'][0]['item_id']='new-independent-scope-item'
  f.cat.prepare(h,load('sources').verify_sources(h,f.reg,{}),'receiver-scope');f.cat.recover('receiver-scope',f.compiler)
  return f,plan,cfg
 def test_reworded_checkpoint_delivers_existing_reviewed_branch(self):
  from foreground import select_snapshot
  f,p,cfg=self.fixture();out=select_snapshot(cfg,'music','Please finish phase-27 before we move on.')
  self.assertTrue(any(c['selection_origin']=='REVIEWED' for c in out['cues']));self.assertEqual(out['decision_receipt']['subject_basis'],'COMMITTED_HANDOFF_ANCHOR')
 def test_scope_does_not_bypass_granular_dependency_change(self):
  from foreground import select_snapshot
  f,p,cfg=self.fixture();folder=Path(f.reg['runtime_path'])/'attention'/p['receiver_key'];basis=json.loads((folder/'basis.json').read_text());basis['plan_sha256']='changed';(folder/'basis.json').write_text(json.dumps(basis))
  out=select_snapshot(cfg,'music','Please finish phase-27.');self.assertFalse(any(c['selection_origin']=='REVIEWED' for c in out['cues']))
