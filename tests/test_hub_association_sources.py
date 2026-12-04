import copy,json,tempfile,unittest,sys
from pathlib import Path
from tests.continuity_fixtures import ROOT,registry,workspace
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]
from association_store import AssociationStore
from tests.test_cue_map_history import MAP_BODY
class HubSourceTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory(dir=ROOT/'tests');self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
  self.ws,self.write,self.journal=workspace(self.root);self.reg=registry(self.root,self.ws.store_id)
  self.map=self.ws.create(MAP_BODY,'Reviewer',note_type='interpretation')
  from context_sources import source_record
  self.map_ref=source_record(self.ws.get(self.map['note_id']),self.ws.store_id)['ref']
  self.reg['association_sources']={'schema':'LUMEN-ASSOCIATION-SOURCES-1','enabled':True,'sources':[]}
  self.seed('talking','first')
 def module(self):
  import hub_sources
  return hub_sources
 def seed(self,owner,label):
  note=self.ws.create(json.dumps({'schema':'LUMEN-CUE-WEB-1','chat_id':owner,'associations':[],'selected_ids':[]}),'Reviewer',note_type='interpretation')
  store=AssociationStore(self.ws,self.write,self.journal,owner,self.root/(owner+'-index.json'))
  a={'id':'A1','title':label,'meaning':'Particular returning tune','cue':'Return through listening','applies_when':'Making music','quiet_when':'No music question','endpoints':['D','P'],'related_ids':['MAP:R9'],'map_source':self.map_ref,'evidence':[{'ref':self.map_ref,'quote':'Listening, trying and returning.'}]}
  base=store.migrate(self.ws.get(note['note_id']),label+'-migrate');store.commit(store.prepare(base,[a],{},label+'-seed'))
  self.reg['association_sources']['sources'].append({'source_id':label,'store_id':self.ws.store_id,'owning_chat_id':owner,'manifest_note_id':note['note_id'],'index_path':str(store.path),'map_note_id':self.map['note_id'],'writer_principal':'fixture-single-writer'})
  self.store=store;self.catalog=note
 def reader(self,chat='music'):
  return self.module().HubSources(self.reg,chat,self.ws,self.journal)
 def weak_word_map(self):
  from context_sources import source_record
  note=self.ws.update(self.map['note_id'],1,'Reviewer',body=MAP_BODY.replace('A fictional musician keeps trying.','Left these here for them.'))
  current=source_record(self.ws.get(self.map['note_id']),self.ws.store_id)['ref']
  base=self.ws.get(self.catalog['note_id']);entry=self.store.index(json.loads(base['body']))['A1'];original=self.store.get(entry)[0]
  cards=[]
  for ident,endpoints,links in (('A1',['D'],[]),('A2',['P'],[]),('A3',[],['MAP:R9'])):
   a=copy.deepcopy(original);a.update(id=ident,title='Bounded card '+ident,endpoints=endpoints,related_ids=links,map_source=current)
   cards.append(a)
  self.store.commit(self.store.prepare(base,cards,{},'weak-word-fixture'))
 def test_weak_map_words_do_not_reenter_as_exact_endpoint_queries(self):
  self.weak_word_map()
  for query in ('here them theirs',''):
   with self.subTest(query=query):
    result=self.reader().lookup([{'reason':'conversation','query':query}])
    self.assertEqual(result['status'],'AVAILABLE')
    self.assertEqual(result['candidates'],[])
    self.assertEqual(result['gaps'],[])
 def test_exact_map_addresses_survive_query_filtering(self):
  self.weak_word_map()
  for query in ('D','P','MAP:R9','A1'):
   with self.subTest(query=query):
    result=self.reader().lookup([{'reason':'conversation','query':query}])
    self.assertTrue(result['candidates'])
    self.assertEqual(result['gaps'],[])
 def test_cross_chat_read_and_source_follow_preserve_owner_and_exact_revision(self):
  r=self.reader().lookup([{'reason':'conversation','query':'A1'}]);self.assertEqual(r['status'],'AVAILABLE');a=r['candidates'][0]
  self.assertEqual(a['address']['owning_chat_id'],'talking');self.assertEqual(a['address']['association_id'],'A1');self.assertEqual(r['receiver_chat_id'],'music')
  followed=self.reader().follow(a['address'],self.map_ref,offset=0,max_chars=60)
  self.assertEqual(followed['records'][0]['ref']['object_id'],self.map['note_id']);self.assertFalse(followed['source_complete'])
  next_page=self.reader().follow(a['address'],self.map_ref,offset=followed['next_offset'],max_chars=60);self.assertEqual(next_page['records'][0]['ref']['revision'],self.map_ref['revision'])
 def test_equal_bare_ids_are_separate_and_direction_is_preserved(self):
  self.seed('music','second');r=self.reader().lookup([{'reason':'conversation','query':'P'}])
  self.assertEqual(len(r['candidates']),2);self.assertEqual({a['address']['owning_chat_id'] for a in r['candidates']},{'talking','music'})
  self.assertTrue(all(a['relationships'][0]['source']=='D' and a['relationships'][0]['target']=='P' for a in r['candidates']))
  first=self.reader().get('first','A1',max_chars=80);second=self.reader().get('second','A1',max_chars=80)
  self.assertEqual(first['address']['owning_chat_id'],'talking');self.assertEqual(second['address']['owning_chat_id'],'music')
 def test_missing_foreign_and_budget_gaps_are_explicit(self):
  self.reg['association_sources']['sources'][0]['manifest_note_id']='N-missing'
  self.assertTrue(self.reader().lookup([{'reason':'conversation','query':'A1'}])['gaps'])
  self.reg['association_sources']['sources'][0]['store_id']='foreign'
  with self.assertRaises(ValueError):self.reader()
 def test_stale_map_is_qualified_and_old_source_remains_followable(self):
  address=self.reader().lookup([{'reason':'conversation','query':'A1'}])['candidates'][0]['address']
  self.ws.update(self.map['note_id'],1,'Reviewer',body=MAP_BODY+'\nLater map qualification.')
  r=self.reader().lookup([{'reason':'conversation','query':'A1'}]);self.assertEqual(r['candidates'],[]);self.assertEqual(r['gaps'][0]['code'],'MAP_SOURCE_CHANGED')
  self.assertEqual(self.reader().follow(address,self.map_ref)['records'][0]['ref']['revision'],1)
 def test_unlinked_source_and_forged_owner_are_rejected(self):
  a=self.reader().lookup([{'reason':'conversation','query':'A1'}])['candidates'][0]['address']
  with self.assertRaises(ValueError):self.reader().follow(dict(a,owning_chat_id='music'),self.map_ref)
  with self.assertRaises(ValueError):self.reader().follow(a,dict(self.map_ref,object_id='N-unlinked'))
 def test_receiver_state_is_separate_and_direct_mutation_is_forbidden(self):
  one=self.reader('talking').routes();two=self.reader('music').routes()
  self.assertNotEqual(one['attention_path'],two['attention_path']);self.assertEqual(one['sources'],two['sources'])
  readonly=AssociationStore(self.ws,self.write,self.journal,'talking',self.store.path,read_only=True)
  with self.assertRaisesRegex(ValueError,'READ_ONLY'):readonly.prepare(self.ws.get(self.catalog['note_id']),[],{},'foreign-write')
  with self.assertRaisesRegex(ValueError,'READ_ONLY'):readonly.commit({})
 def test_unknown_receiver_and_disabled_source_do_not_get_shared_state(self):
  with self.assertRaises(ValueError):self.reader('foreign')
  self.reg['association_sources']['enabled']=False;self.assertEqual(self.reader().lookup([{'reason':'conversation','query':'A1'}])['status'],'DISABLED')
 def test_exact_address_survives_later_source_revision(self):
  address=self.reader().lookup([{'reason':'conversation','query':'A1'}])['candidates'][0]['address']
  base=self.ws.get(self.catalog['note_id']);entry=self.store.index(json.loads(base['body']))['A1'];a=self.store.get(entry)[0];a['cue']='A revised cue';self.store.commit(self.store.prepare(base,[a],{},'later-source-revision'))
  new=self.reader().lookup([{'reason':'conversation','query':'A1'}])['candidates'][0]
  self.assertNotEqual(new['address']['exact_note_ref'],address['exact_note_ref']);self.assertEqual(self.reader().follow(address,self.map_ref)['records'][0]['ref']['revision'],1)
 def test_member_completed_encounter_retains_speaker_and_original_native_route(self):
  from tests.continuity_fixtures import transcript,turn
  path=transcript(self.reg,'music');turn(path,'music-completed')
  m=self.module();packet=m.acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['music-completed']}],max_bytes=12000)
  self.assertEqual(len(packet['records']),2);self.assertEqual(len(packet['cuts']),1)
  self.assertEqual({r['ref']['role'] for r in packet['records']},{'user','assistant'})
  self.assertTrue(all(r['ref']['store_kind']=='CONVERSATION' and r['ref']['store_id']=='music' and r['ref']['source_ref']['chat_id']=='music' for r in packet['records']))
  from association_store import encounter_id
  self.assertEqual(len({encounter_id(r) for r in packet['records']}),2)
  gap=m.acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['unfinished']}],max_bytes=12000)
  self.assertFalse(gap['records']);self.assertFalse(gap['cuts']);self.assertTrue(gap['gaps'])
 def test_small_source_budget_is_explicit_and_does_not_claim_review(self):
  from tests.continuity_fixtures import transcript,turn
  path=transcript(self.reg,'music');turn(path,'music-completed')
  m=self.module();packet=m.acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['music-completed']}],max_bytes=100)
  self.assertEqual(packet['cuts'],[]);self.assertEqual(packet['records'],[]);self.assertTrue(packet['gaps'])
 def test_default_member_envelope_uses_existing_supported_allowance(self):
  from tests.continuity_fixtures import transcript,turn
  from association_store import canonical
  path=transcript(self.reg,'music')
  turn(path,'long-valid',extra=[{'type':'response_item','payload':{'type':'message','role':'user','content':[{'type':'input_text','text':'g'*10200}]}}])
  packet=self.module().acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['long-valid']}])
  self.assertEqual(len(packet['cuts']),1,'A complete source fitting the supported 16000-byte envelope should reach the reviewer')
  self.assertGreater(len(canonical(packet['records']).encode()),12000)
  self.assertLessEqual(len(canonical(packet['records']).encode()),16000)
  refused=self.module().acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['long-valid']}],max_bytes=12000)
  self.assertEqual(refused['cuts'],[])
 def test_pending_member_can_reach_later_work_behind_oversized_encounter(self):
  from tests.test_hub_membership import MembershipTests
  from tests.continuity_fixtures import turn
  from lumen_core.continuity_membership import consumer_path
  h=MembershipTests('test_native_new_identity_enrolls_without_config_ids');h.setUp();self.addCleanup(h.doCleanups)
  proposal=h.proposal();h.publish(proposal);path=Path(proposal['source_binding']['transcript_path'])
  turn(path,'too-large',extra=[{'type':'response_item','payload':{'type':'message','role':'user','content':[{'type':'input_text','text':'x'*14000}]}}])
  turn(path,'reachable');h.m.capture_completions(h.reg,'new-chat')
  before=consumer_path(h.reg,'new-chat').read_bytes()
  m=self.module();packet=m.pending_member_encounters(h.reg,'talking')
  self.assertEqual([c['turn_ids'] for c in packet['cuts']],[['reachable']],'An oversized oldest encounter must not hide later complete work')
  self.assertEqual(consumer_path(h.reg,'new-chat').read_bytes(),before,'Preparation is read-only for the consumer')
  self.assertTrue(any(g.get('turn_ids')==['too-large'] and g['code']=='MEMBER_SOURCE_OVER_BUDGET' for g in packet['gaps']))
  visible=m.exposed_member_encounters(packet,packet['records'])
  turn(path,'newest');h.m.capture_completions(h.reg,'new-chat')
  m.acknowledge_member_cuts(h.reg,visible['cuts'],self.root/'later-review.json')
  self.assertEqual([p['id'] for p in json.loads(consumer_path(h.reg,'new-chat').read_text())['pending']],['too-large','newest'])
 def test_member_candidates_preserve_source_gap_and_select_complete_later_turn(self):
  from tests.continuity_fixtures import transcript,turn
  from unittest.mock import patch
  from review_runtime import handoff_module
  path=transcript(self.reg,'music')
  turn(path,'source-gap',extra=[{'type':'response_item','payload':{'type':'message','role':'user','content':[{'type':'input_text','text':'x'*70000}]}}])
  turn(path,'complete')
  source=handoff_module('sources')
  with patch('review_runtime.handoff_module',return_value=source),patch.object(source,'acquire_public_windows',wraps=source.acquire_public_windows) as read:
   try:packet=self.module().acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['source-gap','complete']}])
   except ValueError as e:self.fail('Bounded alternative turns should be accepted: '+str(e))
  self.assertEqual(read.call_count,1,'Alternative turns share one bounded native acquisition')
  self.assertEqual(packet['cuts'][0]['turn_ids'],['complete'])
  self.assertTrue(any(g.get('turn_ids')==['source-gap'] and g['code']=='COMPLETED_SOURCE_GAP' and g.get('details') for g in packet['gaps']))
  partial=self.module().exposed_member_encounters(packet,packet['records'][:1])
  self.assertEqual(partial['cuts'],[],'A partial actor exposure cannot acknowledge the selected encounter')
 def test_member_envelope_limit_is_measured_in_utf8_bytes(self):
  from tests.continuity_fixtures import transcript,turn
  path=transcript(self.reg,'music')
  turn(path,'unicode-large',extra=[{'type':'response_item','payload':{'type':'message','role':'user','content':[{'type':'input_text','text':'é'*7500}]}}])
  packet=self.module().acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['unicode-large']}])
  self.assertEqual(packet['cuts'],[]);self.assertEqual(packet['records'],[])
  self.assertTrue(any(g['code']=='MEMBER_SOURCE_OVER_BUDGET' for g in packet['gaps']))
 def test_member_candidate_bound_is_not_an_unbounded_source_scan(self):
  with self.assertRaises(ValueError):self.module().acquire_member_encounters(self.reg,[{'chat_id':'music','turn_ids':['t'+str(i) for i in range(129)]}])
 def test_qualified_candidate_budget_keeps_an_explicit_omission(self):
  result=self.reader().lookup([{'reason':'conversation','query':'A1'}],max_bytes=1000)
  self.assertLessEqual(len(json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()),1000)
  self.assertTrue(result['gaps'] or result['omitted_count'])
 def test_member_revocation_blocks_publication_and_ack_preserves_newer_work(self):
  from tests.test_hub_membership import MembershipTests
  from tests.continuity_fixtures import turn
  from lumen_core.continuity_membership import consumer_path,MembershipRevoked
  h=MembershipTests('test_native_new_identity_enrolls_without_config_ids');h.setUp();self.addCleanup(h.doCleanups)
  proposal=h.proposal();h.publish(proposal);path=Path(proposal['source_binding']['transcript_path'])
  turn(path,'first-completed');turn(path,'second-completed');h.m.capture_completions(h.reg,'new-chat')
  m=self.module();packet=m.acquire_member_encounters(h.reg,[{'chat_id':'new-chat','turn_ids':['first-completed']}])
  self.assertEqual(len(packet['cuts']),1)
  m.acknowledge_member_cuts(h.reg,packet['cuts'],self.root/'saved-review-receipt.json')
  consumer=consumer_path(h.reg,'new-chat');self.assertEqual([p['id'] for p in json.loads(consumer.read_text())['pending']],['second-completed'])
  off=h.m.change_member(h.reg,'new-chat','opt_out',author='Operator',reason='test exclusion',now='2026-11-01T22:00:00+00:00');h.publish(off,'off-source');before=consumer.read_bytes()
  with self.assertRaises(MembershipRevoked):m.check_member_cuts(h.reg,packet['cuts'])
  with self.assertRaises(MembershipRevoked):m.acknowledge_member_cuts(h.reg,packet['cuts'],self.root/'other-receipt.json')
  self.assertEqual(consumer.read_bytes(),before)
  import importlib.util
  from unittest.mock import Mock
  spec=importlib.util.spec_from_file_location('member_publication_guard',ROOT/'tools/conversational-cues/pilot.py');pilot=importlib.util.module_from_spec(spec);spec.loader.exec_module(pilot)
  p=object.__new__(pilot.Pilot);reg_path=self.root/'member-registry.json';reg_path.write_text(json.dumps(h.reg));p.c={'handoff_review':{'registry_path':str(reg_path)}};p.primary_membership=Mock();p.enabled=lambda:True;p.associations=Mock(side_effect=AssertionError('No association publication after member revocation'))
  job=self.root/'revoked-review';job.mkdir();(job/'publication.json').write_text(json.dumps({'member_encounters':{'cuts':packet['cuts']}}))
  with self.assertRaises(MembershipRevoked):p._publish_scoped(job)
  p.associations.assert_not_called()
 def test_routes_reach_bounded_handoff_projection_without_cue_composition(self):
  from tests.continuity_fixtures import load,catalog,published,handoff
  from datetime import datetime,timezone
  selection=load('select');data=catalog([published()]);data['store_id']=self.ws.store_id;coverage={'chats':{},'catalog_head':data['catalog_head']}
  cache=selection.build_cache(data,coverage,self.reg,datetime.now(timezone.utc))
  packet=selection.select_handoffs(cache,'music','harbor',datetime.now(timezone.utc))
  self.assertEqual(packet['association_access']['receiver_chat_id'],'music');self.assertEqual(packet['association_access']['sources'][0]['owning_chat_id'],'talking')
  self.assertEqual(packet['association_access']['attention_status'],'PER_RECEIVER_READ_REQUIRED');self.assertEqual(packet['association_access']['attention_reader_route'],'tools/conversational-cues/attention.py');self.assertNotIn('cues',packet)
