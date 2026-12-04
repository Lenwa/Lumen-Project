import copy,hashlib,json,tempfile,unittest
from pathlib import Path
from tests.continuity_fixtures import load,registry,transcript,turn,workspace
from lumen_core.continuity_contract import canonical,digest,validate_handoff

MODE='source_lifecycle_v1'
USAGE={'tokens':{'status':'REPORTED','delta':{'inputTokens':10,'cachedInputTokens':0,'outputTokens':2,'totalTokens':12}}}
BUDGET={'total':18,'web':6,'growth':8,'handoff':4,'max_turns_per_review':3,'max_calls_per_day':54,'request_id':'lifecycle'}

class LifecycleDraftTests(unittest.TestCase):
 def setUp(self):self.m=load('draft_backstop')
 def reservation(self):return self.m.reserve_review('handoff','day',BUDGET,{})['reservation']
 def packet(self,text='The doorway is built. Listening remains open.'):
  ref={'kind':'PUBLIC_MESSAGE','chat_id':'new-member','source_host_id':'fixture','role':'assistant_final','turn_id':'t2','message_id':'m2','message_sha256':hashlib.sha256(text.encode()).hexdigest()}
  return dict(project_id='project',source_host_id='fixture',source_chat_id='new-member',allowed_source_chat_ids=['new-member'],subject_key='harbor',created_at='2026-11-03T15:17:00+00:00',draft_mode=MODE,records=[{'text':text,'complete':True,'ref':ref}])
 def item(self,collection='claims',statement='The doorway is reported built.',**extra):
  return dict(collection=collection,operation='add',statement=statement,support=[{'passage_id':'p0','quote':'The doorway is built.'}],**extra)
 def draft(self,packet,items):return self.m.draft_missing_handoff(packet,self.reservation(),lambda prompt:({'items':items,'note':'source-grounded classification'},{'thread_id':'reviewer','turn_id':'native-review','usage':copy.deepcopy(USAGE)}))
 def test_lifecycle_progress_and_possibilities_remain_source_reports_with_exact_routes(self):
  p=self.packet();option=self.item('next_options','Returning Reviewer could revisit listening.');option['support'][0]['quote']='Listening remains open.'
  got=self.draft(p,[self.item(),option]);h=got['handoff']
  self.assertEqual(got['status'],'DRAFT');self.assertEqual(h['claims'][0]['kind'],'interpretation');self.assertEqual(h['claims'][0]['evidence_state'],'source_report')
  self.assertIn('The doorway is reported built.',h['claims'][0]['statement']);self.assertIn('Completed public assistant message',h['claims'][0]['statement']);self.assertIn('source-era',h['claims'][0]['statement']);self.assertIn('not independent',h['summary'])
  self.assertEqual(h['claims'][0]['source_refs'],[p['records'][0]['ref']]);self.assertIn('Listening remains open.',h['next_options'][0]['statement']);self.assertFalse(h['action_boundaries']);self.assertEqual(got['native_receipts'][0]['turn_id'],'native-review')
 def test_model_request_explicitly_scopes_typed_metadata_and_final_size(self):
  requests=[]
  def model(prompt):
   requests.append(json.loads(prompt));return {'items':[]},{'usage':copy.deepcopy(USAGE)}
  self.m.draft_missing_handoff(self.packet(),self.reservation(),model)
  self.assertEqual(len(requests),1)
  rules=requests[0]['conditional_continuation_protocol']['rules']
  self.assertIn("Only claims may carry continuation",rules)
  self.assertIn("omit continuation entirely",rules)
  self.assertIn("write the condition in the statement",rules)
  self.assertIn("16,384 UTF-8 bytes after source binding",requests[0]['task'])
  self.assertIn("prefer fewer consequential items",requests[0]['task'])
 def test_misplaced_typed_continuation_remains_strictly_rejected(self):
  option=self.item('next_options','Revisit the doorway if needed.',continuation={'reopen_when':[{'passage_id':'p0','quote':'The doorway is built.'}]})
  for value in (option['continuation'],None):
   with self.subTest(value=value),self.assertRaisesRegex(ValueError,'CONTINUATION_CLAIM_REQUIRED'):
    self.draft(self.packet(),[dict(option,continuation=value)])
 def test_empty_lifecycle_output_is_valid_without_forced_categories(self):
  got=self.draft(self.packet(),[]);self.assertEqual(got['status'],'NO_DRAFT');self.assertNotIn('handoff',got)
 def large_draft(self,*,path_padding=0):
  # Real model format and distinct exact references; raw JSON can fit while
  # host-bound copies, IDs, and non-ASCII quoted text make expansion too large.
  quotes=['Keep exact evidence when returning. '+('海'+'"')*155,
          'The source distinguishes observed words from conclusions. '+'é'*310,
          'A third attached passage retains its original context. '+'λ'*310]
  p=self.packet(quotes[0]);prototype=p['records'][0]['ref'];p['records']=[]
  for i,quote in enumerate(quotes):
   ref=dict(prototype,message_id='m'+str(i)+'x'*83,role='user' if i==0 else 'assistant_final',message_sha256=hashlib.sha256(quote.encode()).hexdigest())
   if path_padding:ref['transcript_path']='fixtures/'+'a'*path_padding+'.jsonl'
   p['records'].append(dict(text=quote,ref=ref,complete=True))
  items=[self.item(statement=f'Exact interpretation {i}: interpreted report, not authorization.') for i in range(6)]
  for i in items:i['support']=[dict(passage_id=f'p{j}',quote=q) for j,q in enumerate(quotes)]
  items[0]['continuation']={'reopen_when':[{'passage_id':'p0','quote':'Keep exact evidence when returning.'}]}
  self.assertLess(len(canonical({'items':items,'note':'source-grounded classification'}).encode('utf-8')),16384)
  return p,items,quotes
 def test_oversized_utf8_lifecycle_draft_keeps_meaning_all_refs_and_required_clause(self):
  p,items,quotes=self.large_draft();sources=[r['ref'] for r in p['records']]
  try:h=self.draft(p,items)['handoff']
  except ValueError as error:self.fail(f'Producer must fit the valid source-bound lifecycle draft: {error}')
  self.assertLessEqual(len(canonical(h).encode('utf-8')),16384)
  self.assertEqual(validate_handoff(h),h);self.assertEqual(h['coverage']['source_windows'],sources)
  self.assertTrue(any('LIFECYCLE_INLINE_EXCERPTS_OMITTED' in gap for gap in h['coverage']['gaps']))
  self.assertEqual(len(h['claims']),6);self.assertEqual(h['claims'][0]['continuation']['reopen_when'][0]['source_ref'],sources[0])
  self.assertIn('Keep exact evidence when returning.',h['claims'][0]['statement'])
  for i,delta in enumerate(h['claims']):
   self.assertIn(items[i]['statement'],delta['statement']);self.assertEqual(delta['source_refs'],sources)
  self.assertLess(sum(d['statement'].count(q) for d in h['claims'] for q in quotes),18)
 def test_oversized_mandatory_metadata_fails_closed(self):
  p,items,_=self.large_draft(path_padding=1550)
  with self.assertRaisesRegex(ValueError,r'Handoff exceeds UTF-8 bound: LIFECYCLE_REQUIRED_BYTES measured=\d+ limit=16384'):self.draft(p,items)
 def test_compacted_final_canonical_byte_boundary_is_inclusive(self):
  p,items,_=self.large_draft()
  p['lifecycle_context']=dict(schema='LUMEN-LIFECYCLE-CONTEXT-1',project_id='project',subject_key='harbor',status='EMPTY',items=[],gaps=['x'])
  first=self.draft(p,items)['handoff'];gap=p['lifecycle_context']['gaps'][0]
  p['lifecycle_context']['gaps'][0]=gap+'x'*(16384-len(canonical(first).encode('utf-8')))
  exact=self.draft(p,items)['handoff'];self.assertEqual(len(canonical(exact).encode('utf-8')),16384)
  self.assertEqual(validate_handoff(exact),exact)
  overflow=copy.deepcopy(exact);overflow['coverage']['gaps'][1]+='x'
  self.assertEqual(len(canonical(overflow).encode('utf-8')),16385)
  with self.assertRaisesRegex(ValueError,'Handoff exceeds UTF-8 bound'):validate_handoff(overflow)
  p['lifecycle_context']['gaps'][0]+='x'
  self.assertLessEqual(len(canonical(self.draft(p,items)['handoff']).encode('utf-8')),16384)
 def test_ordinary_draft_preserves_exact_inline_output(self):
  h=self.draft(self.packet(),[self.item()])['handoff'];statement=h['claims'][0]['statement']
  self.assertEqual(statement,'Background reviewer interpretation of source-era reports: The doorway is reported built.\n\nSelected exact excerpts (outer message attribution; nested contributors retain their own words):\nCompleted public assistant message (model identity not established by this reader) [new-member/t2/m2]: The doorway is built.')
  self.assertFalse(any('LIFECYCLE_INLINE_EXCERPTS_OMITTED' in gap for gap in h['coverage']['gaps']))
 def test_missing_or_fabricated_source_support_cannot_produce_lifecycle_item(self):
  for support in ([],[{'passage_id':'missing','quote':'The doorway is built.'}],[{'passage_id':'p0','quote':'Everything is authorized.'}]):
   i=self.item();i['support']=support
   with self.subTest(support=support),self.assertRaisesRegex(ValueError,'LIFECYCLE'):self.draft(self.packet(),[i])
 def test_unavailable_or_foreign_prior_context_cannot_close_an_item(self):
  for context in (None,{'schema':'LUMEN-LIFECYCLE-CONTEXT-1','project_id':'foreign','subject_key':'harbor','status':'AVAILABLE','items':[],'gaps':[]}):
   p=self.packet();p['lifecycle_context']=context;i=self.item();i.update(operation='close',previous_id='i0',reason='Source says completed.')
   with self.subTest(context=context),self.assertRaisesRegex(ValueError,'LIFECYCLE'):self.draft(p,[i])
 def test_legacy_mode_still_requires_quote_selection(self):
  p=self.packet();p.pop('draft_mode')
  with self.assertRaisesRegex(ValueError,'HANDOFF_OUTPUT'):self.draft(p,[self.item()])
 def test_source_digest_mismatch_is_rejected_before_inference(self):
  p=self.packet();p['records'][0]['text']='Changed source without matching route';calls=[]
  with self.assertRaisesRegex(ValueError,'LIFECYCLE_SOURCE_DIGEST'):self.m.draft_missing_handoff(p,self.reservation(),lambda prompt:calls.append(prompt))
  self.assertEqual(calls,[])
 def test_malformed_known_usage_settles_without_worker_hold(self):
  with tempfile.TemporaryDirectory() as tmp:
   state={'status':'ready'};calls=[]
   def save(value):state.clear();state.update(copy.deepcopy(value))
   def model(prompt):calls.append(prompt);return {'items':[{'bad':True}]},{'usage':copy.deepcopy(USAGE)}
   runner=self.m.DraftRunner(Path(tmp),lambda:copy.deepcopy(state),save,BUDGET,model,lambda h,op:(_ for _ in ()).throw(AssertionError('Malformed output must not publish')),clock=lambda:1)
   result=runner.run(self.packet(),'day');self.assertEqual(result['status'],'FAILED');self.assertNotIn('handoff_inflight',state);self.assertFalse(state['review_reservations'][result['reservation']['reservation_id']]['pause_automatic']);self.assertEqual(state['calls']['day'],1)
   next_packet=self.packet('A new completed encounter.');next_packet['records'][0]['ref']['turn_id']='t3';runner.run(next_packet,'day');self.assertEqual(len(calls),2)

class LifecyclePublicationTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name);self.ws,_,_=workspace(self.root);self.reg=registry(self.root,self.ws.store_id)
  self.reg['background_publisher']={'principal':'reviewer','session_id':'worker:voice','source_chat_ids':['talking','music'],'draft_mode':MODE};self.reg['background_drafts']=True
  self.path=transcript(self.reg);turn(self.path,'t1');self.m=load('draft_backstop');self.source=load('sources');self.cat=self.make_catalog()
 def make_catalog(self,reg=None):
  from lumen_core.continuity_store import HandoffCatalog
  from lumen_core.workspace_controller_store import ControllerStore
  from lumen_core.workspace_controller import WorkspaceController
  from lumen_core.workspace_mcp import WorkspaceDispatcher
  d=WorkspaceDispatcher(WorkspaceController(ControllerStore(self.ws.path,self.ws.store_id)),owner='reviewer');call=lambda tool,a:d.call(tool,a,metadata={'openai/session':'worker:voice'})
  return HandoffCatalog(self.ws,lambda a:call('workspace_note',a),lambda a:call('workspace_journal',a),self.root/'runtime',registry=reg or self.reg,scope={'principal':'reviewer','chat_id':'worker:voice'})
 def packet(self,ident,context=None):
  return dict(project_id='project',source_host_id='fixture',source_chat_id='talking',allowed_source_chat_ids=['talking'],subject_key='harbor',created_at='2026-11-03T15:17:00+00:00',draft_mode=MODE,records=self.source.acquire_public_windows(self.reg,'talking',[ident]),lifecycle_context=context)
 def draft(self,p,items,request):
  reserve=self.m.reserve_review('handoff','day',dict(BUDGET,request_id=request),{})['reservation']
  return self.m.draft_missing_handoff(p,reserve,lambda prompt:({'items':items},{'usage':copy.deepcopy(USAGE)}))['handoff']
 def publish(self,h,op):
  from lumen_core.continuity_store import reference_cache
  self.cat.prepare(h,self.source.verify_sources(h,self.reg,{}),op);return self.cat.recover(op,reference_cache)
 def test_compacted_draft_requires_every_exact_public_window_at_preparation(self):
  quotes=['First terminal choice. '+'海'*205,'Second terminal choice. '+'λ'*305,'Third terminal choice. '+'é'*305]
  extra=[dict(type='response_item',payload=dict(type='message',role='user',content=[dict(type='input_text',text=q)])) for q in quotes]
  turn(self.path,'size',extra=extra);p=self.packet('size')
  supports=[dict(passage_id='p'+str(next(i for i,r in enumerate(p['records']) if r['text']==q)),quote=q) for q in quotes]
  items=[dict(collection='claims',operation='add',statement=f'Interpretation {i}: a distinct attributed terminal choice.',support=supports) for i in range(6)]
  h=self.draft(p,items,'compacted')
  self.assertTrue(any('LIFECYCLE_INLINE_EXCERPTS_OMITTED' in gap for gap in h['coverage']['gaps']))
  checked=self.source.verify_sources(h,self.reg,{})
  self.assertEqual(len(checked['accepted_refs']),len(quotes));self.assertEqual(checked['accepted_refs'],h['coverage']['source_windows'])
  denied=copy.deepcopy(checked);denied['accepted_refs'].pop()
  with self.assertRaisesRegex(ValueError,'CHECKED_ITEM_HAS_UNVERIFIED_SUPPORT'):self.cat.prepare(h,denied,'compacted-denied')
  prepared=self.cat.prepare(h,checked,'compacted')
  self.assertEqual(prepared['handoff'],h)
 def test_open_to_closed_and_correction_keep_exact_prior_and_source_provenance(self):
  first=[dict(collection='open_questions',operation='add',statement='Is the doorway usable?',support=[{'passage_id':'p0','quote':'Build the harbor.'}]),dict(collection='claims',operation='add',statement='The assistant reports the doorway built.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])]
  h1=self.draft(self.packet('t1'),first,'first');r1=self.publish(h1,'first');context=self.m.lifecycle_context(self.cat,'harbor')
  bycollection={i['collection']:i for i in context['items']};self.assertEqual(context['status'],'AVAILABLE')
  turn(self.path,'t2',extra=[dict(type='response_item',payload=dict(type='message',role='assistant',phase='final_answer',content=[dict(type='output_text',text='Correction: only the frame was built. The usability question remains unresolved.')]))])
  p=self.packet('t2',context);items=[dict(collection='claims',operation='revise',previous_id=bycollection['claims']['id'],statement='The assistant corrects the earlier built report to frame only.',reason='Explicit source correction.',support=[{'passage_id':'p2','quote':'Correction: only the frame was built.'}])]
  h2=self.draft(p,items,'correction');r2=self.publish(h2,'correction');self.assertEqual(h2['claims'][0]['previous_ref'],{'note_ref':r1['handoff_ref'],'item_id':h1['claims'][0]['item_id']})
  self.assertIn('only the frame',h2['claims'][0]['statement']);self.assertEqual(h2['claims'][0]['source_refs'][0]['turn_id'],'t2')
  context=self.m.lifecycle_context(self.cat,'harbor');question=next(i for i in context['items'] if i['collection']=='open_questions')
  turn(self.path,'t3',extra=[dict(type='response_item',payload=dict(type='message',role='user',content=[dict(type='input_text',text='The doorway is now usable; close that usability question. This does not authorize further work.')]))])
  close=dict(collection='open_questions',operation='close',previous_id=question['id'],statement='The user reports the doorway usable and asks to close this question.',reason='Explicit user source closes this question.',support=[{'passage_id':'p2','quote':'close that usability question.'}])
  h3=self.draft(self.packet('t3',context),[close],'closure');r3=self.publish(h3,'closure')
  folded=load('select').fold_subject(self.cat.materialize(self.cat.catalog())['handoffs']);self.assertEqual(len(folded['closed_items']),1);self.assertFalse(folded['open_questions']);self.assertEqual(len(folded['history']),4)
  self.assertEqual(folded['closed_items'][0]['previous_ref']['note_ref'],r1['handoff_ref']);self.assertEqual(folded['claims'][0]['previous_ref']['note_ref'],r1['handoff_ref']);self.assertIn('Public user message',folded['closed_items'][0]['statement']);self.assertNotEqual(r1['handoff_ref'],r2['handoff_ref'])
  recent=self.m.lifecycle_context(self.cat,'harbor',max_handoffs=1);self.assertEqual(recent['status'],'AVAILABLE');self.assertEqual(recent['items'][0]['operation'],'close');self.assertEqual(recent['items'][0]['previous_ref']['note_ref'],r3['handoff_ref']);self.assertTrue(recent['gaps'])
 def test_lifecycle_mode_still_rejects_missing_checked_public_source(self):
  h=self.draft(self.packet('t1'),[dict(collection='next_options',operation='add',statement='Could inspect the doorway.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])],'source')
  check=self.source.verify_sources(h,self.reg,{});check['accepted_refs']=[]
  with self.assertRaisesRegex(ValueError,'UNVERIFIED_SUPPORT'):self.cat.prepare(h,check,'missing')
 def test_legacy_worker_still_rejects_lifecycle_collections(self):
  h=self.draft(self.packet('t1'),[dict(collection='next_options',operation='add',statement='Could inspect the doorway.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])],'legacy')
  reg=copy.deepcopy(self.reg);reg['background_publisher'].pop('draft_mode');cat=self.make_catalog(reg)
  with self.assertRaisesRegex(ValueError,'WORKER_REPORTS_ONLY'):cat.prepare(h,self.source.verify_sources(h,reg,{}),'legacy')
 def test_context_source_unavailable_is_explicit_and_cannot_invent_prior(self):
  class Unavailable:
   registry={'project_id':'project'}
   def catalog(self):raise OSError('source unavailable')
  context=self.m.lifecycle_context(Unavailable(),'harbor');self.assertEqual(context['status'],'SOURCE_UNAVAILABLE');self.assertEqual(context['items'],[]);self.assertTrue(context['gaps'])
 def test_missing_native_source_prevents_publication_and_retains_no_false_coverage(self):
  h=self.draft(self.packet('t1'),[dict(collection='claims',operation='add',statement='The assistant reports a doorway.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])],'missing-native')
  self.path.unlink();check=self.source.verify_sources(h,self.reg,{})
  self.assertFalse(check['accepted_refs']);self.assertFalse(check['confirmed_turn_ids']);self.assertTrue(any(g.get('code')=='SOURCE_NOT_VERIFIED' for g in check['gaps'] if isinstance(g,dict)))
  with self.assertRaisesRegex(ValueError,'UNCONFIRMED_COMPLETED_CUT'):self.cat.prepare(h,check,'missing-native')
  self.assertFalse(self.cat.catalog()['entries'])
 def test_forged_lifecycle_prior_does_not_enter_committed_catalog(self):
  first=dict(collection='open_questions',operation='add',statement='Is the doorway usable?',support=[{'passage_id':'p0','quote':'Build the harbor.'}])
  h1=self.draft(self.packet('t1'),[first],'original');self.publish(h1,'original');context=self.m.lifecycle_context(self.cat,'harbor')
  delta=dict(collection='open_questions',operation='close',previous_id=context['items'][0]['id'],statement='The source is interpreted as resolving this.',reason='Attributed source report.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])
  h2=self.draft(self.packet('t1',context),[delta],'forged');h2['open_questions'][0]['previous_ref']['item_id']='never-existed';h2['open_questions'][0]['item_id']='never-existed'
  from lumen_core.continuity_store import reference_cache
  self.cat.prepare(h2,self.source.verify_sources(h2,self.reg,{}),'forged')
  with self.assertRaisesRegex(ValueError,'PREVIOUS_ITEM_NOT_FOUND'):self.cat.recover('forged',reference_cache)
  self.assertEqual(self.cat.catalog()['handoff_count'],1)
 def test_worker_lifecycle_cannot_upgrade_evidence_or_change_permission_boundaries(self):
  h=self.draft(self.packet('t1'),[dict(collection='claims',operation='add',statement='The assistant reports a doorway.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])],'upgrade')
  for mutation in ('checked_claim','boundary'):
   bad=copy.deepcopy(h)
   if mutation=='checked_claim':bad['claims'][0]['kind']='check_result';bad['claims'][0]['evidence_state']='check_receipt'
   else:bad['action_boundaries']=bad.pop('claims');bad['claims']=[]
   with self.subTest(mutation=mutation),self.assertRaisesRegex(ValueError,'WORKER_SOURCE_REPORTS_ONLY'):self.cat.prepare(bad,self.source.verify_sources(bad,self.reg,{}),mutation)
 def test_bounded_prior_candidates_retain_omission_gaps(self):
  first=[dict(collection='open_questions',operation='add',statement='Is the doorway usable?',support=[{'passage_id':'p0','quote':'Build the harbor.'}]),dict(collection='claims',operation='add',statement='The assistant reports the doorway built.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])]
  self.publish(self.draft(self.packet('t1'),first,'bounds'),'bounds');context=self.m.lifecycle_context(self.cat,'harbor',max_items=1)
  self.assertEqual(len(context['items']),1);self.assertTrue(context['gaps']);self.assertLessEqual(len(json.dumps(context,ensure_ascii=False).encode()),8192)
 def test_long_subject_retains_exact_recent_leaf_candidates_with_visible_history_gap(self):
  refs=[]
  for index in range(3):
   item=dict(collection='open_questions',operation='add',statement='Question '+str(index),support=[{'passage_id':'p0','quote':'Build the harbor.'}])
   refs.append(self.publish(self.draft(self.packet('t1'),[item],'long-'+str(index)),'long-'+str(index))['handoff_ref'])
  context=self.m.lifecycle_context(self.cat,'harbor',max_handoffs=2)
  self.assertEqual(context['status'],'AVAILABLE');self.assertEqual(len(context['items']),2);self.assertTrue(context['gaps'])
  self.assertEqual({i['previous_ref']['note_ref']['object_id'] for i in context['items']},{refs[1]['object_id'],refs[2]['object_id']})
 def test_competing_lifecycle_leaves_remain_separate_candidates(self):
  item=dict(collection='open_questions',operation='add',statement='Is the doorway usable?',support=[{'passage_id':'p0','quote':'Build the harbor.'}]);h1=self.draft(self.packet('t1'),[item],'branch-root');self.publish(h1,'branch-root');prior=self.m.lifecycle_context(self.cat,'harbor')
  refs=[]
  for operation in ('revise','close'):
   item=dict(collection='open_questions',operation=operation,previous_id=prior['items'][0]['id'],statement='One source reading: '+operation,reason='Attributed report, retained as a branch.',support=[{'passage_id':'p1','quote':'The harbor doorway is built.'}])
   refs.append(self.publish(self.draft(self.packet('t1',prior),[item],'branch-'+operation),'branch-'+operation)['handoff_ref'])
  context=self.m.lifecycle_context(self.cat,'harbor',max_handoffs=2);self.assertEqual(len(context['items']),2)
  self.assertEqual({i['operation'] for i in context['items']},{'revise','close'});self.assertEqual({i['item_id'] for i in context['items']},{h1['open_questions'][0]['item_id']});self.assertEqual({i['previous_ref']['note_ref']['object_id'] for i in context['items']},{r['object_id'] for r in refs})
 def test_prepared_lifecycle_recovery_keeps_frozen_delta_and_never_reinfers(self):
  with tempfile.TemporaryDirectory() as tmp:
   state={'status':'ready'};calls=[];published=[]
   def save(value):state.clear();state.update(copy.deepcopy(value))
   def model(prompt):calls.append(prompt);return {'items':[dict(collection='open_questions',operation='add',statement='Does listening still need work?',support=[{'passage_id':'p0','quote':'Build the harbor.'}])]},{'usage':copy.deepcopy(USAGE)}
   def publish(h,op):
    published.append(copy.deepcopy(h));self.cat.prepare(h,self.source.verify_sources(h,self.reg,{}),op)
    if len(published)==1:raise OSError('interrupted after prepare')
    from lumen_core.continuity_store import reference_cache
    return self.cat.recover(op,reference_cache)
   runner=self.m.DraftRunner(Path(tmp),lambda:copy.deepcopy(state),save,BUDGET,model,publish,clock=lambda:1)
   with self.assertRaises(OSError):runner.run(self.packet('t1'),'day')
   runner.model=lambda prompt:(_ for _ in ()).throw(AssertionError('recovery cannot infer'));result=runner.recover();self.assertEqual(result['status'],'PUBLISHED');self.assertEqual(len(calls),1);self.assertEqual(published[0],published[1]);self.assertEqual(state['calls']['day'],1)

if __name__=='__main__':unittest.main()
