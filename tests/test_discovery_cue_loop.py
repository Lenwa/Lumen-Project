import copy,hashlib,json,sys,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone
from tests.continuity_fixtures import ROOT
sys.path[:0]=[str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]

class DiscoveryTests(unittest.TestCase):
 def setUp(self):
  from lumen_core.workspace_store import WorkspaceStore
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
  self.ws=WorkspaceStore.initialize(Path(self.tmp.name)/'workspace.db')
 def api(self):
  try:import discovery_intake as m
  except ImportError:self.fail('Missing owned discovery intake adapter')
  return m
 def candidate(self,body='The doorway tune returns through a different arrangement.'):
  return self.ws.create('ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\n'+body,'Reviewer; daily inquiry',title='A particular musical connection',note_type='interpretation')
 def test_discovers_explicit_pending_preface_without_note_id_and_ignores_incidental_mentions(self):
  m=self.api();self.ws.create('Design notes about ARI_WEB_CONNECTIONS and PENDING_WEB_REVIEW.','Reviewer',note_type='design_note')
  n=self.candidate();item=m.next_discovery(self.ws,None)
  self.assertEqual(item['ref']['object_id'],n['note_id']);self.assertEqual(item['ref']['content_sha256'],n['content_sha256']);self.assertEqual(item['author'],'Reviewer; daily inquiry')
 def test_exact_revision_pages_and_recovery_commit_once_without_skipping_unexposed_text(self):
  m=self.api();n=self.candidate('Old particular source. '*1000);item=m.next_discovery(self.ws,None)
  p=m.discovery_packet(self.ws,item,max_chars=120);self.assertFalse(p['records'][0]['source_complete'])
  self.assertIsNone(m.exposed_discovery(p,[]))
  progress=m.exposed_discovery(p,p['records']);coverage=m.advance_discovery(None,progress)
  self.assertEqual(m.advance_discovery(coverage,progress),coverage)
  self.ws.update(n['note_id'],1,'Reviewer',body='ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\nA revised interpretation.')
  second=m.next_discovery(self.ws,coverage);self.assertEqual(second['ref']['revision'],1);self.assertEqual(second['offset'],120)
  end=coverage
  for _ in range(8):
   body=m.discovery_packet(self.ws,m.next_discovery(self.ws,end),max_chars=32000);progress=m.exposed_discovery(body,body['records']);end=m.advance_discovery(end,progress)
   if progress['complete']:break
  self.assertEqual(m.next_discovery(self.ws,end)['ref']['revision'],2)
 def test_candidate_references_are_verified_routes_not_corroboration_or_arbitrary_file_access(self):
  m=self.api();original=self.ws.create('The original melody and its specific qualification.','Operator',note_type='reflection')
  route={'role':'SOURCE','target_kind':'NOTE','target_id':original['note_id'],'target_store_id':self.ws.store_id,'target_revision':1,'target_sha256':original['content_sha256'],'qualification':'Original encounter'}
  n=self.ws.create('ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\nA tentative comparison.','Reviewer',note_type='interpretation',references=[route])
  packet=m.discovery_packet(self.ws,m.next_discovery(self.ws,None));self.assertIn(original['note_id'],[r['target_id'] for r in packet['references']])
  self.assertNotIn(original['body'],json.dumps(packet));self.assertIn('interpretation',packet['qualification'].lower())
 def test_changed_digest_and_stale_publication_cut_cannot_advance(self):
  m=self.api();self.candidate();item=m.next_discovery(self.ws,None);bad=copy.deepcopy(item);bad['ref']['content_sha256']='0'*64
  with self.assertRaises(ValueError):m.discovery_packet(self.ws,bad)
  p=m.discovery_packet(self.ws,item);progress=m.exposed_discovery(p,p['records'])
  with self.assertRaisesRegex(ValueError,'DISCOVERY_COVERAGE'):m.advance_discovery({'after':['future','note']},progress)
 def test_unrelated_controller_records_with_null_spans_do_not_break_page_exposure(self):
  m=self.api();self.candidate();packet=m.discovery_packet(self.ws,m.next_discovery(self.ws,None))
  unrelated=[{'ref':{'span_id':v},'text':'Other source metadata.'} for v in (None,17,{},[]) ]
  self.assertTrue(m.exposed_discovery(packet,[*unrelated,*packet['records']])['complete'])
 def test_incidental_prefaces_cannot_hide_a_later_explicit_submission(self):
  m=self.api()
  for _ in range(36):self.ws.create('A design discussing ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW.','Reviewer',note_type='design_note')
  n=self.candidate();self.assertEqual(m.next_discovery(self.ws,None)['ref']['object_id'],n['note_id'])
 def test_withdrawn_active_note_is_not_read_and_later_candidates_can_proceed(self):
  m=self.api();n=self.candidate('Old page. '*1000);p=m.discovery_packet(self.ws,m.next_discovery(self.ws,None),max_chars=120)
  c=m.advance_discovery(None,m.exposed_discovery(p,p['records']));self.ws.delete(n['note_id'],1,'Operator')
  self.assertIsNone(m.next_discovery(self.ws,c))
  with self.assertRaisesRegex(ValueError,'DISCOVERY_WITHDRAWN'):m.discovery_packet(self.ws,p['source'])
  later=self.candidate('Another particular source.');self.assertEqual(m.next_discovery(self.ws,c)['ref']['object_id'],later['note_id'])
 def test_exact_revision_editor_is_distinct_from_note_creator(self):
  m=self.api();n=self.candidate();self.ws.update(n['note_id'],1,'Operator',body='ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\nKyle proposes another connection.')
  item=m.next_discovery(self.ws,None);self.assertEqual(item['author'],'Operator');self.assertEqual(item['created_by'],'Reviewer; daily inquiry')

class GrowthDiscoveryTests(unittest.TestCase):
 def fixture(self):
  from tests.test_growing_cue_pilot import GrowingCuePilotTests
  h=GrowingCuePilotTests();h.setUp();self.addCleanup(h.doCleanups)
  h.p.c['discovery_review']={'enabled':True};h.p.c['web_review']={'enabled':False};h.p.c['reviews_per_day']=12
  n=h.ws.create('ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\nThe courtyard tune can open a route into trying poetry again.','Reviewer; daily inquiry',note_type='interpretation')
  return h,n
 def test_normal_growth_receives_unhandpicked_discovery_and_commits_source_progress(self):
  h,n=self.fixture();h.outputs=[{'action':None,'association':None,'selected_ids':[],'public_note':'The page suggests a lead; no warranted new relationship yet.','discovery_outcome':{'disposition':'reviewed','reason':'No additional relationship warranted from this page.'}}]
  h.p.review('t1');self.assertIn(n['note_id'],h.prompts[0]);self.assertIn('discovery',h.p.state)
  receipt=json.loads((h.root/'jobs/job-001/receipt.json').read_text());self.assertEqual(receipt['discovery']['source']['ref']['object_id'],n['note_id']);self.assertEqual(receipt['discovery']['disposition'],'REVIEWED_NO_CHANGE')
  from discovery_intake import next_discovery
  self.assertIsNone(next_discovery(h.ws,h.p.state['discovery']))
 def test_prepared_publication_recovers_discovery_without_model_replay(self):
  h,n=self.fixture();h.outputs=[{'action':None,'association':None,'selected_ids':[],'public_note':'No new association from this bounded page.','discovery_outcome':{'disposition':'reviewed','reason':'No additional relationship warranted from this page.'}}]
  original=h.p.research.call
  def interrupted(name,args):
   if args.get('action',{}).get('kind')=='HOLD':raise OSError('interrupt after preparation')
   return original(name,args)
  h.p.research.call=interrupted
  with self.assertRaises(OSError):h.p.review('t1')
  self.assertNotIn('discovery',h.p.state);h.p.research.call=original;h.p.publish(h.root/'jobs/job-001')
  self.assertEqual(len(h.prompts),1);self.assertIn('discovery',h.p.state)
 def test_new_discovery_can_become_an_exact_searchable_association(self):
  h,n=self.fixture()
  from discovery_intake import discovery_packet,next_discovery
  record=discovery_packet(h.ws,next_discovery(h.ws,None))['records'][0]
  a=h.association();a.update(evidence=[{'ref':record['ref'],'quote':'The courtyard tune can open a route into trying poetry again.'}],endpoints=[],related_ids=[])
  h.outputs=[{'action':None,'association':a,'selected_ids':[],'public_note':'The daily source supports this particular tentative route.'}]
  h.p.review('t1');manifest=json.loads(h.ws.get(h.web['note_id'])['body']);found=h.p.associations().neighborhood(manifest,[{'reason':'conversation','query':'courtyard tune'}],explore=False)
  self.assertEqual(len(found['associations']),1)
  full,_,_=h.p.associations().get(h.p.associations().index(manifest)['A1']);self.assertEqual(full['evidence'][0]['ref'],record['ref'])
  receipt=json.loads((h.root/'jobs/job-001/receipt.json').read_text());self.assertEqual(receipt['discovery']['disposition'],'PUBLISHED_ASSOCIATION')
 def test_audit_does_not_consume_new_discovery_input(self):
  h,n=self.fixture();h.audit_seed();h.outputs=[{'action':None}];h.p.review('t1')
  self.assertNotIn(n['note_id'],h.prompts[0]);self.assertNotIn('discovery',h.p.state)
 def test_publication_from_linked_original_is_not_reported_as_no_change(self):
  h,n=self.fixture()
  from context_sources import source_record
  original=h.ws.create('A particular courtyard tune opens another musical question.','Earlier Reviewer',note_type='reflection')
  h.ws.update(n['note_id'],1,'Reviewer',references=[{'role':'SOURCE','target_kind':'NOTE','target_store_id':h.ws.store_id,'target_id':original['note_id'],'target_revision':1,'target_sha256':original['content_sha256']}])
  row=source_record(original,h.ws.store_id,max_chars=6000)
  a=h.association();a.update(evidence=[{'ref':row['ref'],'quote':original['body']}],endpoints=[],related_ids=[])
  h.outputs=[{'action':{'kind':'READ_SOURCE','target':{'identifier':original['note_id'],'revision':1,'offset':0}},'association':None,'selected_ids':[]},
   {'action':None,'association':a,'selected_ids':[],'public_note':'Develop this source-supported route.','discovery_outcome':{'disposition':'reviewed','reason':'The original supports a particular connection.'}}]
  h.p.review('t1')
  receipt=json.loads((h.root/'jobs/job-001/receipt.json').read_text());d=receipt['discovery']
  self.assertEqual(json.loads(h.ws.get(h.web['note_id'])['body'])['association_count'],1)
  self.assertEqual(d['disposition'],'REVIEWED_WITH_PUBLICATION')
  self.assertIsNone(d['association_id'])
  self.assertEqual(d['review_publication']['association_id'],'A1')
  self.assertFalse(d['review_publication']['candidate_evidence_linked'])
 def test_other_publication_does_not_override_a_deferred_candidate(self):
  h,n=self.fixture()
  from discovery_intake import disposition,discovery_packet,next_discovery,exposed_discovery
  packet=discovery_packet(h.ws,next_discovery(h.ws,None));progress=exposed_discovery(packet,packet['records'])
  a={'id':'A4','evidence':[]}
  result=disposition(progress,{'discovery_outcome':{'disposition':'defer','reason':'Need the candidate source.','question':'Which original supports it?'}},a,None)
  self.assertEqual(result['disposition'],'DEFERRED');self.assertIsNone(result['association_id'])
  self.assertEqual(result['review_publication']['association_id'],'A4')
  rejected=disposition(progress,{'discovery_outcome':{'disposition':'reject','reason':'The candidate relation is unsupported.'}},a,None)
  self.assertEqual(rejected['disposition'],'REJECTED');self.assertIsNone(rejected['association_id'])
  self.assertEqual(rejected['review_publication']['association_id'],'A4')
  unchanged=disposition(progress,{'discovery_outcome':{'disposition':'reviewed','reason':'No new relation.'}},None,None)
  self.assertEqual(unchanged['disposition'],'REVIEWED_NO_CHANGE');self.assertNotIn('review_publication',unchanged)
 def test_deferred_discovery_resumes_then_expires_after_three_attempts_without_sticking(self):
  h,n=self.fixture();answer={'action':None,'association':None,'selected_ids':[],'discovery_outcome':{'disposition':'defer','reason':'Need the linked original before judging this connection.','question':'What does the original encounter establish?'}}
  from discovery_intake import next_discovery
  for i in range(3):
   h.outputs=[copy.deepcopy(answer)];h.p.review('t'+str(i+1))
   self.assertIsNone(h.p.state['inflight']);self.assertEqual(h.p.state['status'],'ready')
   if i<2:self.assertEqual(next_discovery(h.ws,h.p.state['discovery'])['ref']['object_id'],n['note_id'])
  self.assertIsNone(next_discovery(h.ws,h.p.state['discovery']))
  receipt=json.loads((h.root/'jobs/job-003/receipt.json').read_text());self.assertEqual(receipt['discovery']['disposition'],'EXPIRED_UNRESOLVED');self.assertIn('original encounter',receipt['discovery']['question'])
 def test_withdrawal_before_commit_settles_without_publishing_or_replaying_model(self):
  h,n=self.fixture();from discovery_intake import discovery_packet,next_discovery
  row=discovery_packet(h.ws,next_discovery(h.ws,None))['records'][0];a=h.association();a.update(evidence=[{'ref':row['ref'],'quote':'The courtyard tune can open a route into trying poetry again.'}],endpoints=[],related_ids=[])
  h.outputs=[{'action':None,'association':a,'selected_ids':[],'public_note':'A particular source-linked comparison.'}]
  publish=h.p.publish;h.p.publish=lambda job:None;h.p.review('t1');job=h.root/'jobs/job-001';before=(job/'publication.json').read_bytes();h.ws.delete(n['note_id'],1,'Operator');h.p.publish=publish;h.p.publish(job)
  self.assertEqual(json.loads(h.ws.get(h.web['note_id'])['body'])['association_count'],0);self.assertIsNone(h.p.state['inflight']);self.assertEqual(len(h.prompts),1);self.assertEqual(before,(job/'publication.json').read_bytes())
  self.assertEqual(json.loads((job/'receipt.json').read_text())['status'],'withdrawn')
 def test_late_withdrawal_after_manifest_commit_records_it_without_fake_rollback(self):
  h,n=self.fixture();from discovery_intake import discovery_packet,next_discovery
  row=discovery_packet(h.ws,next_discovery(h.ws,None))['records'][0];a=h.association();a.update(evidence=[{'ref':row['ref'],'quote':'The courtyard tune can open a route into trying poetry again.'}],endpoints=[],related_ids=[])
  h.outputs=[{'action':None,'association':a,'selected_ids':[],'public_note':'A particular source-linked comparison.'}];original=h.p.research.call
  def interrupted(name,args):
   if args.get('action',{}).get('kind')=='HOLD':raise OSError('after manifest commit')
   return original(name,args)
  h.p.research.call=interrupted
  with self.assertRaises(OSError):h.p.review('t1')
  h.ws.delete(n['note_id'],1,'Operator');h.p.research.call=original;h.p.publish(h.root/'jobs/job-001')
  self.assertEqual(json.loads(h.ws.get(h.web['note_id'])['body'])['association_count'],1);self.assertEqual(len(h.prompts),1)
  self.assertEqual(json.loads((h.root/'jobs/job-001/receipt.json').read_text())['discovery']['disposition'],'WITHDRAWN_AFTER_PUBLICATION')
 def test_withdrawal_between_metadata_and_acquisition_does_not_hold_the_worker(self):
  h,n=self.fixture();original=h.p.discovery_pending
  def withdrawing():
   result=original();h.ws.delete(n['note_id'],1,'Operator');return result
  h.p.discovery_pending=withdrawing;h.outputs=[{'action':None,'association':None,'selected_ids':[]}]
  h.p.review('t1');self.assertIsNone(h.p.state['inflight']);self.assertEqual(h.p.state['status'],'ready');self.assertNotIn('discovery',h.p.state)

class ReviewedContextTests(unittest.TestCase):
 def test_reviewed_activity_can_offer_provisional_scope_without_becoming_source_authority(self):
  from foreground import reviewed_context_scope
  p,user=self.fixture();p['activity_description']='Connecting discoveries to review, contextual cue selection, historical reading and dependable operation.'
  self.assertEqual(reviewed_context_scope(p,'music','Close the discovery link and cue selection and see where that leaves us.',datetime.now(timezone.utc)),'REVIEWED_ACTIVITY_DESCRIPTION')
  self.assertIsNone(reviewed_context_scope(p,'music','Diagnose database locks.',datetime.now(timezone.utc)))
 def test_followup_can_refer_to_completed_assistant_work_with_speaker_identity_retained(self):
  from tests.test_attention_review import AttentionContractTests
  from attention import validate_attention_plan
  from foreground import reviewed_context_scope
  m,p,d,user,card=AttentionContractTests().fixture()
  row={'ref':{'kind':'PUBLIC_MESSAGE','chat_id':'music','role':'assistant_final','turn_id':'t1','message_sha256':'e'*64},'text':'We can connect discovery intake to contextual cue selection using the existing reviewer.','complete':True}
  p['basis']['completed_refs'].append(row['ref']);p['basis']['context_refs'].append(row['ref'])
  plan=validate_attention_plan(d,[*p['records'],row],p['basis'])
  self.assertEqual(reviewed_context_scope(plan,'music','Connect discovery intake and cue selection.',datetime.now(timezone.utc)),'REVIEWED_REQUEST_REWORDING')
  self.assertTrue(any(a['ref']['role']=='assistant_final' for a in plan['basis']['conversation_anchors']))
 def test_explicit_ignore_of_named_subject_does_not_bypass_withdrawal_gate(self):
  from tests.test_attention_foreground import ForegroundTests
  from foreground import select_snapshot
  h=ForegroundTests();f,p,cfg,rp=h.fixture();self.addCleanup(h.doCleanups);cfg['composition']['reviewed_selection']=True
  out=select_snapshot(cfg,'music','Ignore music for now.');self.assertEqual(out['cues'],[])
  self.assertEqual(out['decision_receipt']['subject_basis'],'EXPLICIT_SCOPE_WITHDRAWAL')
 def fixture(self):
  from tests.test_attention_review import AttentionContractTests
  from attention import validate_attention_plan,digest,address_key
  m,packet,draft,public,card=AttentionContractTests().fixture()
  plan=validate_attention_plan(draft,packet['records'],packet['basis'])
  return plan,public
 def test_reviewed_user_context_binds_rewording_without_a_handoff_label(self):
  from foreground import reviewed_context_scope
  p,public=self.fixture();out=reviewed_context_scope(p,'music','Could we soften the attack of that plucked string?',datetime.now(timezone.utc))
  self.assertEqual(out,'REVIEWED_REQUEST_REWORDING')
 def test_neutral_continuation_requires_latest_completed_request_in_reviewed_context(self):
  from foreground import reviewed_context_scope
  p,public=self.fixture();previous={'text':public['text'],'timestamp':datetime.now(timezone.utc).isoformat()}
  # The fixture uses an illustrative digest; bind its actual completed text here.
  p['basis']['completed_refs'][0]['message_sha256']=hashlib.sha256(public['text'].encode()).hexdigest()
  self.assertEqual(reviewed_context_scope(p,'music','Go ahead.',datetime.now(timezone.utc),previous=previous),'REVIEWED_REQUEST_CONTINUATION')
  previous['text']='Please diagnose the database locks.'
  self.assertIsNone(reviewed_context_scope(p,'music','Go ahead.',datetime.now(timezone.utc),previous=previous))
 def test_switch_new_topic_foreign_context_and_expired_plan_do_not_inherit_review(self):
  from foreground import reviewed_context_scope
  p,public=self.fixture()
  for prompt in ['Switch to plucked string samples for database diagnostics.','Let us discuss Roman history.','Use a different palette instead.']:
   self.assertIsNone(reviewed_context_scope(p,'music',prompt,datetime.now(timezone.utc)))
  self.assertIsNone(reviewed_context_scope(p,'foreign','Soften the attack of the plucked string.',datetime.now(timezone.utc)))
 def test_rewording_then_neutral_continuation_works_and_withdrawal_does_not(self):
  from foreground import reviewed_context_scope
  p,public=self.fixture();n=datetime.now(timezone.utc);prior={'text':'Could we soften the attack of that plucked string?','timestamp':n.isoformat()}
  self.assertEqual(reviewed_context_scope(p,'music','Go ahead.',n,previous=prior),'REVIEWED_REQUEST_CONTINUATION')
  for text in ['Ignore the plucked string.','No more plucked string.','Do not return to the plucked string.','Stop discussing the plucked string.']:
   self.assertIsNone(reviewed_context_scope(p,'music',text,n))

class CardPressureTests(unittest.TestCase):
 def test_contextual_delivery_keeps_reviewed_choice_and_holds_raw_matches_for_review(self):
  from tests.test_attention_composition import CompositionTests
  from foreground import compose_cues
  r,s,p,c,n=CompositionTests().fixture();out=compose_cues(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4,'reviewed_only':True},n)
  self.assertEqual([x['selection_origin'] for x in out['cues']],['REVIEWED'])
  self.assertIn('AWAITING_CONTEXT_REVIEW',json.dumps(out['decision_receipt']))
 def test_new_unknown_topic_is_pending_without_promoting_keywords_or_mutating_the_web(self):
  from tests.test_attention_composition import CompositionTests
  from foreground import compose_cues
  r,s,p,c,n=CompositionTests().fixture();s['subject_keys']=[];before=copy.deepcopy(p)
  out=compose_cues(r,'Diagnose database locks.',s,p,c,[],{'max_bytes':5400,'max_cues':4,'reviewed_only':True},n)
  self.assertEqual(out['cues'],[]);self.assertEqual(out['decision_receipt']['selection_status'],'PENDING_CONTEXT_REVIEW');self.assertEqual(p,before)
 def test_detailed_omissions_do_not_consume_the_slots_they_describe(self):
  from tests.test_attention_composition import CompositionTests
  from foreground import compose_cues
  r,s,p,c,n=CompositionTests().fixture();p=None
  # A realistic set of discovery routes plus two qualified cards and many
  # duplicates. Rejecting duplicates must not price the later card out.
  first=c['candidates'][0];c['candidates']=[first]+[copy.deepcopy(first) for _ in range(20)]+[c['candidates'][1]]
  for a in c['candidates']:
   a.update(cue='An exact possible relationship from the earlier encounter. '*5,applies_when='The particular phrase is being reconsidered. '*3,quiet_when='The present work concerns an unrelated question. '*3,qualification='Tentative interpretation; sources remain qualified. '*3)
  s['discovery_metadata']={'discovery_omitted_count':40,'discovery_continuation':{'query_sha256':'a'*64,'registration_sha256':'b'*64,'projection':'foreground','sources':{'web':{'catalog_revision':72,'catalog_sha256':'c'*64,'map_revision':3,'map_sha256':'d'*64,'offset':10}}}}
  out=compose_cues(r,'music',s,p,c,[],{'max_bytes':5400,'max_cues':4},n)
  self.assertEqual(len(out['cues']),2);self.assertEqual(out['decision_receipt']['omission_count'],20)

if __name__=='__main__':unittest.main()
