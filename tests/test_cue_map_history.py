import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
MAP_BODY='''# A small authored map
**D — Courtyard tune.** A fictional musician keeps trying.

**P — Poetry return.** Operator returned to poems. His own account matters.

## Connections
| ID | Route | Kind | Meaning | Limits |
| R9 | D → P | Tentative / Reviewer | Listening, trying and returning. | Do not equate fiction with human experience. |
'''

def load():
    path=ROOT/'tools/conversational-cues/context_sources.py'
    if not path.exists():return None
    spec=importlib.util.spec_from_file_location('cue_context_sources_test',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module

def note(body=MAP_BODY):
    from lumen_core.workspace_store import content_digest,REFERENCE_FIELDS
    snapshot={'note_id':'N-map','revision_no':3,'body':body,'title':'Authored map',
              'recorded_at':'2026-10-29T00:00:00+00:00','edited_by':'Reviewer','edited_by_model_instance':None,
              'note_type':'interpretation','status':'OPEN','assessment':None,'supersedes_note_id':None,
              'supersedes_revision':None,'deleted_at':None,'expires_at':None}
    route={'role':'SOURCE','target_kind':'NOTE','target_id':'N-original',
           'target_store_id':'store','target_revision':2,'ordinal':0}
    refs=[{k:route.get(k) for k in REFERENCE_FIELDS|{'ordinal'}}]
    return dict(snapshot,content_sha256=content_digest(snapshot,refs),references=refs,result='OK')

class MapHistoryTests(unittest.TestCase):
    def setUp(self):
        self.m=load()
        self.assertIsNotNone(self.m,'Need the original-map and historical-coverage adapter')
    def test_projection_retains_meaning_direction_qualifications_and_exact_source(self):
        p=self.m.project_map(note(),'store')
        self.assertEqual([n['id'] for n in p['nodes']],['D','P'])
        edge=p['edges'][0]
        self.assertEqual((edge['id'],edge['source'],edge['target']),('MAP:R9','D','P'))
        self.assertEqual(edge['reason'],'Listening, trying and returning.')
        self.assertIn('Do not equate',edge['limits'])
        self.assertEqual(p['source']['revision'],3)
        self.assertEqual(p['source']['content_sha256'],note()['content_sha256'])
        self.assertEqual(p['references'],note()['references'])
    def test_connection_is_discoverable_from_both_endpoints_without_reversing_it(self):
        p=self.m.project_map(note(),'store')
        for endpoint in ['D','P','Poetry return']:
            found=self.m.lookup_web(p,{'associations':[]},endpoint)
            self.assertEqual(found['edges'][0]['id'],'MAP:R9')
            self.assertEqual(found['edges'][0]['source'],'D')
    def test_updated_association_remains_discoverable_from_both_encounters(self):
        p=self.m.project_map(note(),'store')
        web={'associations':[{'id':'A1','title':'Specific connection','meaning':'An exception matters.',
                             'endpoints':['D','P'],'related_ids':['MAP:R9'],'map_source':p['source']}]}
        for endpoint in ['D','P','MAP:R9','A1']:
            found=self.m.lookup_web(p,web,endpoint)
            self.assertEqual(found['associations'][0]['meaning'],'An exception matters.')
    def test_changed_map_does_not_reattach_old_associations_to_reused_ids(self):
        old=self.m.project_map(note(),'store')
        new=self.m.project_map(note(MAP_BODY.replace('Operator returned to poems.','Another encounter entirely.')),'store')
        web={'associations':[{'id':'A1','meaning':'Old interpretation','endpoints':['D','P'],
                             'related_ids':['MAP:R9'],'map_source':old['source']}]}
        result=self.m.lookup_web(new,web,'P')
        self.assertEqual(result['associations'],[])
        self.assertEqual(result['unresolved_associations'][0]['id'],'A1')
    def test_multiple_source_revisions_require_an_explicit_version(self):
        p=self.m.project_map(note(),'store')
        web={'associations':[{'evidence':[{'ref':{'kind':'NOTE','object_id':'N-original',
               'store_id':'store','revision':3,'content_sha256':'a'*64}}]}]}
        with self.assertRaisesRegex(ValueError,'SOURCE_ROUTE_AMBIGUOUS'):
            self.m.follow_workspace(p,web,'N-original',lambda *a,**k:self.fail('Ambiguous source read'),'store')
    def test_explicit_source_revision_follows_the_selected_historical_version(self):
        from lumen_core.workspace_store import WorkspaceStore
        with tempfile.TemporaryDirectory(dir=ROOT/'scripts') as tmp:
            ws=WorkspaceStore.initialize(Path(tmp)/'workspace.db')
            first=ws.create('older contrary evidence','Reviewer',note_type='interpretation')
            second=ws.update(first['note_id'],1,'Reviewer',body='newer interpretation')
            p=self.m.project_map(note(),ws.store_id)
            p['references']=[{'target_kind':'NOTE','target_id':first['note_id'],'target_store_id':ws.store_id,
                              'target_revision':2,'target_sha256':second['content_sha256']}]
            web={'associations':[{'evidence':[{'ref':{'kind':'NOTE','object_id':first['note_id'],
                  'store_id':ws.store_id,'revision':1,'content_sha256':first['content_sha256']}}]}]}
            result=self.m.follow_workspace(p,web,first['note_id'],ws.get,ws.store_id,revision=1)
            self.assertEqual(result['records'][0]['text'],'older contrary evidence')
    def test_bad_digest_missing_endpoint_or_duplicate_identity_is_refused(self):
        bad=note();bad['content_sha256']='0'*64
        with self.assertRaises(ValueError):self.m.project_map(bad,'store')
        for body in [MAP_BODY.replace('D → P','D → Q'),MAP_BODY+MAP_BODY]:
            with self.assertRaises(ValueError):self.m.project_map(note(body),'store')
    def test_source_follow_uses_exact_revision_checks_hash_and_reports_bounded_span(self):
        p=self.m.project_map(note(),'store');calls=[]
        source=note('long original source text');source.update(note_id='N-original',revision_no=2)
        from lumen_core.workspace_store import content_digest
        source['content_sha256']=content_digest({k:v for k,v in source.items() if k not in ('content_sha256','references','result')},source['references'])
        def get(identifier,revision=None):calls.append((identifier,revision));return source
        result=self.m.follow_workspace(p,{},'N-original',get,'store',offset=5,max_chars=8)
        self.assertEqual(calls,[('N-original',2)])
        self.assertEqual(result['records'][0]['text'],'original')
        self.assertFalse(result['source_complete'])
        self.assertEqual(result['next_offset'],13)
        with self.assertRaises(ValueError):self.m.follow_workspace(p,{},'N-unrelated',get,'store')
    def test_source_follow_rejects_foreign_store_and_wrong_revision(self):
        p=self.m.project_map(note(),'store')
        with self.assertRaises(ValueError):self.m.follow_workspace(p,{},'N-original',lambda *a,**k:note(),'store')
        p['references'][0]['target_store_id']='foreign'
        with self.assertRaises(ValueError):self.m.follow_workspace(p,{},'N-original',lambda *a,**k:note(),'store')
    def test_history_large_record_pages_without_skipping_or_misclaiming_source_reads(self):
        rows=[{'sequence_no':1,'text':'abcdefghij','ref':{'kind':'archive_event','object_id':'H1'}},
              {'sequence_no':2,'text':'klm','ref':{'kind':'archive_event','object_id':'H2'}}]
        first=self.m.history_page(rows,'view-fixed',2,None,max_chars=6)
        self.assertEqual(first['records'][0]['text'],'abcdef')
        self.assertEqual(first['next_cursor'],{'sequence':1,'offset':6})
        second=self.m.history_page(rows,'view-fixed',2,first['next_cursor'],max_chars=6)
        self.assertEqual(''.join(r['text'] for r in second['records']),'ghijkl')
        self.assertEqual(second['next_cursor'],{'sequence':2,'offset':2})
        last=self.m.history_page(rows[1:],'view-fixed',2,second['next_cursor'],max_chars=6)
        self.assertEqual(last['records'][0]['text'],'m');self.assertTrue(last['complete'])
        self.assertIn('not linked original conversations',last['qualification'])
    def test_history_gap_changed_view_and_invalid_offset_do_not_advance(self):
        rows=[{'sequence_no':2,'text':'hello','ref':{'object_id':'H2'}}]
        with self.assertRaises(ValueError):self.m.history_page(rows,'fixed',2,{'sequence':1,'offset':0})
        with self.assertRaises(ValueError):self.m.history_page(rows,'fixed',2,{'sequence':2,'offset':99})
    def test_empty_history_is_finished_without_fabricating_coverage(self):
        result=self.m.history_page([],'fixed',0,None)
        self.assertTrue(result['complete']);self.assertEqual(result['records'],[])
    def test_retained_profile_routing_uses_the_authorized_existing_run(self):
        helper=getattr(self.m,'retained_adapter',None)
        self.assertTrue(callable(helper),'Need retained-profile routing, not a new acquisition')
        class Adapter:
            def __init__(self,authorized):self.authorized=authorized
            def _recovery_authority(self,run):
                if not self.authorized:raise ValueError('No recovery authority for this fixed profile')
        primary,owner=Adapter(False),Adapter(True)
        class Profiles:pass
        wrapped=Profiles();wrapped.primary=primary;wrapped.retained=[owner]
        self.assertIs(helper(wrapped,'run'),owner)
        owner.authorized=False
        with self.assertRaises(ValueError):helper(wrapped,'run')
    def test_working_source_evidence_is_not_controller_support(self):
        spec=importlib.util.spec_from_file_location('pilot_map_evidence',ROOT/'tools/conversational-cues/pilot.py')
        pilot=importlib.util.module_from_spec(spec);spec.loader.exec_module(pilot)
        ref={'store_kind':'WORKING_SOURCE','kind':'NOTE','object_id':'N-map'}
        self.assertEqual(pilot.validate_evidence([{'ref':ref,'quote':'trying'}],[{'ref':ref,'text':'keep trying'}]),[])
    def test_map_relation_can_be_a_qualified_cue_without_becoming_a_pilot_association(self):
        p=self.m.project_map(note(),'store')
        cue=self.m.map_cue(p,'MAP:R9')
        self.assertIn('Courtyard tune',cue['cue']);self.assertIn('Poetry return',cue['cue'])
        self.assertIn('Do not equate',cue['quiet_when'])
        self.assertEqual(cue['source_refs'][0]['object_id'],'N-map')

class PilotIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.m=load();self.assertIsNotNone(self.m)
        spec=importlib.util.spec_from_file_location('pilot_history_integration',ROOT/'tools/conversational-cues/pilot.py')
        self.mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(self.mod)
        self.assertTrue(hasattr(self.mod.Pilot,'source_context'),'Reviewer needs the authored map and resumable history context')
        from lumen_core.workspace_store import WorkspaceStore
        from lumen_core.workspace_controller_store import ControllerStore,migrate_workspace
        from lumen_core.workspace_controller import WorkspaceController
        from lumen_core.workspace_mcp import WorkspaceDispatcher
        self.tmp=tempfile.TemporaryDirectory(dir=ROOT/'scripts');self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.ws=WorkspaceStore.initialize(self.root/'workspace.db')
        migrate_workspace(self.ws.path,self.ws.store_id)
        self.map=self.ws.create(MAP_BODY,'Reviewer',title='Fixture map',note_type='interpretation')
        self.web=self.ws.create(json.dumps({'schema':'LUMEN-CUE-WEB-1','chat_id':'chat','associations':[],'selected_ids':[]}),'Reviewer',note_type='interpretation')
        p=self.mod.Pilot.__new__(self.mod.Pilot);self.p=p
        p.runtime=self.root;p.state_path=self.root/'state.json';p.control=self.root/'control.json'
        self.mod.atomic_json(p.control,{'enabled':True})
        p.c={'run_id':'fixture-run','chat_id':'chat','source_map_note_id':self.map['note_id'],
             'historical_review':{'enabled':True,'max_chars':100}}
        p.state={'reviews':0,'generation':0,'cursor':'t0','note_id':self.web['note_id'],
                 'view_vector_id':'fixed','calls':{},'status':'ready'}
        p.ws=self.ws;p.writer=WorkspaceDispatcher(WorkspaceController(ControllerStore(self.ws.path,self.ws.store_id)),owner='cue-fixture')
        class Research:
            calls=[]
            def call(self,name,args):
                self.calls.append((name,copy.deepcopy(args)))
                return {'state':'HELD','packet_text':'END TASK\n'+json.dumps({'evidence':[]}),
                        'run_id':'fixture-run','operation_id':'op','packet_id':'packet','packet_sha256':'sha','view_vector_id':'fixed'}
        p.research=Research();p.recent=lambda basis:[]
        self.page=self.m.history_page([{'sequence_no':1,'text':'Old encounter','ref':{'object_id':'H1','kind':'archive_event'}}],'fixed',1)
        self.history_patch=patch.object(self.mod,'retained_history_page',return_value=self.page)
        self.history_patch.start();self.addCleanup(self.history_patch.stop)
        self.prompts=[];self.outputs=[]
        owner=self
        class Model:
            def answer(self,prompt):owner.prompts.append(prompt);return owner.outputs.pop(0),{}
            def close(self):pass
        self.model_patch=patch.object(self.mod,'NativeModel',Model);self.model_patch.start();self.addCleanup(self.model_patch.stop)
    def association(self,meaning='A specific tentative bridge',identifier=None):
        context=self.p.source_context()
        return {'id':identifier,'title':'Returning through a tune','meaning':meaning,'cue':'A tune and a poetry return.',
                'applies_when':'These particular returns are relevant.','quiet_when':'Do not equate their experiences.',
                'endpoints':['D','P'],'related_ids':['MAP:R9'],
                'evidence':[{'ref':context['map']['source'],'quote':'Listening, trying and returning.'}]}
    def test_successive_real_workspace_revisions_reach_next_review_and_endpoint_lookup(self):
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW','MAP:R9']}]
        self.p.review('t1')
        first=self.ws.get(self.web['note_id']);self.assertEqual(first['revision_no'],2)
        self.assertEqual(self.p.state['history_coverage']['next_cursor'],{'sequence':2,'offset':0})
        self.outputs=[{'action':{'kind':'LOOKUP_WEB','target':'P'},'association':None},
                      {'action':None,'association':self.association('An exception narrows this bridge.','A1'),'selected_ids':['A1'],'public_note':'An exception narrows the bridge without erasing the original support.'}]
        self.p.review('t2')
        self.assertIn('An exception',json.loads(self.ws.get(self.web['note_id'])['body'])['associations'][0]['meaning'])
        self.assertIn('A specific tentative bridge',self.prompts[1])
        self.assertIn('LOOKUP_WEB',self.prompts[2]);self.assertIn('MAP:R9',self.prompts[2])
        saved=json.loads((self.root/'current.json').read_text())
        self.assertEqual(saved['generation'],2);self.assertEqual(saved['cues'][0]['id'],'A1')
        hold=[a for _,a in self.p.research.calls if a.get('action',{}).get('kind')=='HOLD']
        self.assertTrue(all(not a['action']['support'] for a in hold))
    def test_failed_publication_keeps_coverage_and_exact_recovery_advances_it(self):
        self.outputs=[{'action':None,'association':None,'selected_ids':[]}]
        original=self.p.write_note
        self.p.write_note=lambda args:(_ for _ in ()).throw(OSError('interrupted writer'))
        with self.assertRaisesRegex(OSError,'interrupted writer'):self.p.review('t1')
        self.assertNotIn('history_coverage',self.p.state)
        self.assertEqual(self.ws.get(self.web['note_id'])['revision_no'],1)
        self.p.write_note=original;self.p.publish(self.root/'jobs/job-001')
        self.assertEqual(self.p.state['history_coverage']['next_cursor'],{'sequence':2,'offset':0})
        self.assertEqual(self.p.state['reviews'],1)
    def test_source_follow_is_given_to_reviewer_as_exact_working_text(self):
        self.outputs=[{'action':{'kind':'READ_SOURCE','target':{'identifier':self.map['note_id'],'offset':0}},'association':None},
                      {'action':None,'association':None,'selected_ids':['MAP:R9']}]
        self.p.review('t1')
        self.assertIn('READ_SOURCE',self.prompts[1]);self.assertIn('A fictional musician keeps trying.',self.prompts[1])
        snap=json.loads((self.root/'current.json').read_text())
        self.assertEqual(snap['cues'][0]['id'],'MAP:R9')
    def test_existing_historical_cursor_must_remain_bound_to_same_retained_view(self):
        self.p.state['history_coverage']={'view_vector_id':'other','next_cursor':{'sequence':9,'offset':0}}
        with self.assertRaisesRegex(ValueError,'HISTORY_COVERAGE_VIEW_MISMATCH'):self.p.source_context()
    def test_oversized_follow_result_cannot_supply_unseen_evidence(self):
        child=self.ws.create('🎵'*6001,'Reviewer',note_type='interpretation')
        self.ws.update(self.map['note_id'],1,'Reviewer',references=[{'role':'SOURCE','target_kind':'NOTE',
            'target_id':child['note_id'],'target_store_id':self.ws.store_id,'target_revision':1}])
        proposal=self.association()
        unseen=self.m.source_record(child,self.ws.store_id,max_chars=6000)
        proposal['evidence']=[{'ref':unseen['ref'],'quote':'🎵🎵'}]
        self.outputs=[{'action':{'kind':'READ_SOURCE','target':{'identifier':child['note_id']}},'association':None},
                      {'action':None,'association':proposal,'selected_ids':['NEW']}]
        # Exercise the final size guard even when a reader bypasses the adaptive
        # page reducer. Normal reduction is covered by test_reviewer_prepared_pages.
        with patch.object(self.p,'review_source_page',side_effect=lambda reader,start,size:reader(start,size)):
            self.p.review('t1')
        rejected=json.loads((self.root/'jobs/job-001/rejected-output.json').read_text())
        self.assertEqual(rejected['proposal_rejection']['reason'],'UNVERIFIED_SOURCE_QUOTE')
        self.assertEqual(json.loads(self.ws.get(self.web['note_id'])['body'])['associations'],[])
        self.assertFalse((self.root/'current.json').exists())
        self.assertIn('WORKING_RESULT_LIMIT',self.prompts[1])
    def test_changed_map_keeps_old_link_binding_but_quiets_selection_until_reconciled(self):
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        self.p.review('t1')
        self.ws.update(self.map['note_id'],1,'Reviewer',body=MAP_BODY.replace('Operator returned to poems.','Another encounter entirely.'))
        self.outputs=[{'action':None,'association':None,'selected_ids':['A1']}]
        self.p.review('t2')
        snapshot=json.loads((self.root/'current.json').read_text())
        self.assertEqual(snapshot['cues'],[])
        saved=json.loads(self.ws.get(self.web['note_id'])['body'])
        self.assertEqual(saved['associations'][0]['map_source']['revision'],1)
        self.assertIn('MAP_SOURCE_CHANGED',snapshot['selection_omissions'])
    def test_idle_historical_review_uses_same_worker_cadence_and_quota(self):
        self.p.c.update(min_interval=1200,max_interval=3600,turn_batch=4,max_reviews=8)
        self.p.state.update(reviews=1,last_review_at=0)
        self.p.queue_chat=lambda:{'anchor':'t0','waiting':[]}
        bases=[];self.p.review=lambda basis:bases.append(basis)
        self.p.tick();self.assertEqual(bases,['t0'])
        bases.clear();self.p.state['history_coverage']={'complete':True}
        self.p.tick();self.assertEqual(bases,[])
        self.p.state.pop('history_coverage')
        today=self.mod.datetime.now(self.mod.timezone.utc).date().isoformat()
        self.p.state['calls'][today]=6
        self.p.tick();self.assertEqual(bases,[]);self.assertEqual(self.p.state['status'],'daily_limit')
    def test_one_review_grant_adds_only_three_turns_for_the_exact_review_and_day(self):
        helper=getattr(self.mod,'review_call_limit',None)
        self.assertTrue(callable(helper),'Need an explicit one-review grant without resetting usage')
        state={'reviews':2,'calls':{'2026-10-29':6}}
        config={'additional_review':{'day':'2026-10-29','review_number':3,'starting_calls':6,'extra_turns':3,
                                    'authorization':'Operator requested one real review now.'}}
        self.assertEqual(helper({},state,'2026-10-29'),6)
        self.assertEqual(helper(config,state,'2026-10-29'),9)
        self.assertEqual(helper(config,state,'2026-10-30'),6)
        state['reviews']=3
        self.assertEqual(helper(config,state,'2026-10-29'),6)
        state['reviews']=2;config['additional_review']['extra_turns']=4
        with self.assertRaises(ValueError):helper(config,state,'2026-10-29')

    def test_three_step_review_delivers_shared_packet_once_and_only_latest_lookup_afterward(self):
        self.outputs=[{'action':{'kind':'LOOKUP_WEB','target':'D'},'association':None},
                      {'action':{'kind':'LOOKUP_WEB','target':'P'},'association':None},
                      {'action':None,'association':None,'selected_ids':[]}]
        self.p.review('t1')
        self.assertEqual(len(self.prompts),3)
        self.assertIn('RECENT COMPLETED PUBLIC EXCHANGES',self.prompts[0])
        for prompt in self.prompts[1:]:
            self.assertNotIn('RECENT COMPLETED PUBLIC EXCHANGES',prompt)
            self.assertNotIn('SOURCE-BOUND CONTROLLER PACKET',prompt)
        self.assertIn('"target": "P"',self.prompts[2]);self.assertNotIn('"target": "D"',self.prompts[2])
        metrics=json.loads((self.root/'jobs/job-001/usage.json').read_text())
        self.assertEqual(metrics['status'],'UNAVAILABLE')
        self.assertEqual(metrics['submitted_utf8_bytes'],sum(len(p.encode('utf-8')) for p in self.prompts))
        saved=json.loads((self.root/'jobs/job-001/model-1.json').read_text())
        self.assertEqual(hashlib.sha256((self.root/'jobs/job-001/prompt-1.txt').read_bytes()).hexdigest(),saved['prompt_sha256'])

    def test_twelve_review_budget_is_enforced_even_with_unused_model_calls(self):
        self.p.c.update(min_interval=1,max_interval=10,turn_batch=1,max_reviews=None,reviews_per_day=12)
        today=self.mod.datetime.now(self.mod.timezone.utc).date().isoformat()
        self.p.state.update(reviews=200,last_review_at=0,review_attempts={today:12})
        self.p.queue_chat=lambda:{'anchor':'t0','waiting':[]}
        self.p.review=lambda basis:self.fail('Twelve early finishes must still exhaust daily review budget')
        self.p.tick();self.assertEqual(self.p.state['status'],'daily_limit')

    def test_supplied_history_underlying_address_stays_on_working_source_path(self):
        ref=self.page['records'][0]['underlying_ref']
        self.outputs=[{'action':{'kind':'INSPECT','target':ref,'why':'Read the supplied episode'},'association':None},
                      {'action':None,'association':None,'selected_ids':[]}]
        self.p.review('t1')
        self.assertIn('Already-supplied',self.prompts[1])
        self.assertIn('Old encounter',self.prompts[1])
        self.assertEqual(self.p.state['reviews'],1)
        self.assertFalse(any(a.get('action',{}).get('kind')=='INSPECT' for _,a in self.p.research.calls))

if __name__=='__main__':unittest.main()
