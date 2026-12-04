import json
import unittest
import test_cue_map_history as fixture


class GrowingCuePilotTests(unittest.TestCase):
    association=fixture.PilotIntegrationTests.association

    def setUp(self):
        fixture.PilotIntegrationTests.setUp(self)
        self.p.c['association_storage']='workspace'
        self.p.associations().migrate(self.ws.get(self.web['note_id']),'fixture-migrate')

    def audit_seed(self):
        a=self.association(identifier='A1');a['map_source']=self.p.source_context()['map']['source']
        base=self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'audit-seed'))
        entry=self.p.associations().index(json.loads(base['body']))['A1']
        self.p.c.update(reviews_per_day=18,web_review={'enabled':True,'reviews_per_day':6})
        self.p.delivery_records=lambda basis:[]
        self.mod.retained_history_page.reset_mock()
        return base,a,entry

    def test_routine_audit_requires_outcome_and_does_not_advance_historical_coverage(self):
        base,a,entry=self.audit_seed()
        check={'id':'A1','target_ref':entry['ref'],'disposition':'retain','reason':'The present condition and meaning agree within this source.','evidence':[{'ref':entry['ref'],'quote':a['cue']}]}
        self.outputs=[{'action':None,'association':None,'selected_ids':[],'web_check':check}]
        self.p.review('t1')
        manifest=json.loads(self.ws.get(self.web['note_id'])['body'])
        self.assertEqual(manifest['web_review']['last_check']['disposition'],'retain')
        self.assertNotIn('history_coverage',self.p.state);self.assertFalse(self.mod.retained_history_page.called)
        self.assertIn('NATIVE HOOK',self.prompts[0]);self.assertIn('WEB REVIEW',self.prompts[0])
        self.assertEqual(sum(self.p.state['web_audit_attempts'].values()),1)
        receipt=json.loads((self.root/'jobs/job-001/receipt.json').read_text())
        self.assertEqual(receipt['web_check']['id'],'A1')

    def test_missing_outcome_defers_without_sticking_or_replacing_existing_cues(self):
        base,a,entry=self.audit_seed();self.outputs=[{'action':None,'association':None,'selected_ids':[]}]
        snapshot={'generation':0,'cues':[{'id':'A-old'}]};self.mod.atomic_json(self.root/'current.json',snapshot)
        self.p.review('t1')
        manifest=json.loads(self.ws.get(base['note_id'])['body'])
        self.assertEqual(manifest['web_review']['last_check']['origin'],'RUNNER_DEFERRAL')
        self.assertEqual(self.p.associations().get(self.p.associations().index(manifest)['A1'])[0],a)
        self.assertEqual(json.loads((self.root/'current.json').read_text()),snapshot)
        self.assertIsNone(self.p.state['inflight']);self.assertEqual(self.p.state['status'],'ready')
        self.assertEqual(self.p.state['cursor'],'t0');self.assertEqual(self.p.state['generation'],0)

    def test_invalid_review_output_does_not_hot_retry_and_later_growth_can_run(self):
        base,a,entry=self.audit_seed();self.outputs=[[]]
        self.p.review('t1')
        self.assertIsNone(self.p.state['inflight']);self.assertEqual(self.p.state['status'],'ready')
        self.p.c.update(min_interval=1200,max_interval=3600,turn_batch=4,max_reviews=None)
        self.p.queue_chat=lambda:{'anchor':'t0','waiting':[{'id':'t0'},{'id':'t1'}]}
        self.p.tick();self.assertEqual(len(self.prompts),1)
        self.p.c['web_review']['enabled']=False
        self.outputs=[{'action':None,'association':None,'selected_ids':[]}]
        self.p.review('t1');self.assertEqual(self.p.state['reviews'],2)
        self.assertIsNone(self.p.state['inflight']);self.assertEqual(self.p.state['cursor'],'t1')

    def test_invalid_amendment_support_becomes_runner_deferral_without_touching_association(self):
        base,a,entry=self.audit_seed();proposal=self.association('Unsupported new wording.','A1')
        proposal['evidence']=[{'ref':entry['ref'],'quote':'A statement never delivered'}]
        check={'id':'A1','target_ref':entry['ref'],'disposition':'refine','reason':'A scoped amendment.','evidence':[{'ref':entry['ref'],'quote':a['cue']}]}
        self.outputs=[{'action':None,'association':proposal,'selected_ids':[],'web_check':check}]
        self.p.review('t1')
        manifest=json.loads(self.ws.get(base['note_id'])['body'])
        self.assertEqual(manifest['web_review']['last_check']['origin'],'RUNNER_DEFERRAL')
        self.assertEqual(self.p.associations().get(self.p.associations().index(manifest)['A1'])[0],a)
        self.assertIsNone(self.p.state['inflight']);self.assertEqual(self.p.state['status'],'ready')

    def test_audit_can_lookup_and_open_support_without_losing_its_target(self):
        base,a,entry=self.audit_seed()
        check={'id':'A1','target_ref':entry['ref'],'disposition':'retain','reason':'The supplied source supports this bounded condition.','evidence':[{'ref':entry['ref'],'quote':a['cue']}]}
        self.outputs=[{'action':{'kind':'LOOKUP_WEB','target':'A1'}},
                      {'action':{'kind':'READ_SOURCE','target':{'identifier':self.map['note_id']}}},
                      {'action':None,'association':None,'selected_ids':[],'web_check':check}]
        self.p.review('t1')
        self.assertEqual(len(self.prompts),3);self.assertIsNone(self.p.state['inflight'])
        self.assertEqual(json.loads(self.ws.get(base['note_id'])['body'])['web_review']['last_check']['disposition'],'retain')

    def test_completed_output_contract_error_defers_and_releases_job(self):
        from unittest.mock import patch
        base,a,entry=self.audit_seed()
        model=self.mod.NativeModel()
        with patch.object(model,'answer',side_effect=self.mod.ReviewOutputError('OUTPUT_LIMIT')):
            with patch.object(self.mod,'NativeModel',return_value=model):self.p.review('t1')
        self.assertIsNone(self.p.state['inflight']);self.assertEqual(self.p.state['status'],'ready')
        self.assertEqual(json.loads(self.ws.get(base['note_id'])['body'])['web_review']['last_check']['origin'],'RUNNER_DEFERRAL')

    def test_invalid_controller_action_is_a_gap_then_audit_can_defer(self):
        base,a,entry=self.audit_seed()
        check={'id':'A1','target_ref':entry['ref'],'disposition':'defer','reason':'Need a valid source read.','question':'What does the original source establish?','evidence':[]}
        self.outputs=[{'action':{'kind':'SEARCH'}},{'action':None,'association':None,'selected_ids':[],'web_check':check}]
        self.p.review('t1');self.assertIsNone(self.p.state['inflight'])
        self.assertIn('INVALID_CONTROLLER_ACTION',self.prompts[1])
        self.assertFalse(any(args.get('action',{}).get('kind')=='SEARCH' for _,args in self.p.research.calls))

    def test_large_target_with_no_fitting_neighborhood_card_can_still_defer(self):
        base,a,entry=self.audit_seed();a['source_qualification']='q'*14000
        self.p.associations().commit(self.p.associations().prepare(self.ws.get(base['note_id']),[a],{},'large-audit-target'))
        self.outputs=[{'action':None}]
        self.p.review('t1');self.assertEqual(len(self.prompts),1);self.assertIsNone(self.p.state['inflight'])

    def test_safe_controller_input_refusal_does_not_wedge_audit(self):
        base,a,entry=self.audit_seed();original=self.p.research.call
        def call(name,args):
            if args.get('action',{}).get('kind')=='SEARCH':raise self.mod.ResearchRequestError('SCOPE_MISMATCH')
            return original(name,args)
        self.p.research.call=call
        self.outputs=[{'action':{'kind':'SEARCH','mode':'TEXT','target':'source','scope':'wrong','why':'Read support'}},{'action':None}]
        self.p.review('t1');self.assertIsNone(self.p.state['inflight']);self.assertIn('SCOPE_MISMATCH',self.prompts[1])

    def test_controller_custody_refusal_still_stops_for_recovery(self):
        base,a,entry=self.audit_seed();original=self.p.research.call
        def call(name,args):
            if args.get('action',{}).get('kind')=='SEARCH':raise self.mod.ResearchRequestError('RETRY_CONFLICT')
            return original(name,args)
        self.p.research.call=call
        self.outputs=[{'action':{'kind':'SEARCH','mode':'TEXT','target':'source','scope':'fixed','why':'Read support'}}]
        with self.assertRaises(self.mod.ResearchRequestError):self.p.review('t1')
        self.assertIsNotNone(self.p.state['inflight']);self.assertFalse((self.root/'jobs/job-001/publication.json').exists())

    def test_audit_retains_inherited_relationship_outside_current_neighborhood(self):
        base,a,entry=self.audit_seed();a['related_ids']=['A2']
        other=self.association(identifier='A2')
        base=self.p.associations().commit(self.p.associations().prepare(self.ws.get(base['note_id']),[a,other],{},'distant-link'))
        entry=self.p.associations().index(json.loads(base['body']))['A1'];self.p.c['association_candidates']=1
        proposal=self.association('A refined bounded meaning.','A1');proposal.pop('related_ids')
        check={'id':'A1','target_ref':entry['ref'],'disposition':'refine','reason':'Clarify the interpretation.','evidence':[{'ref':entry['ref'],'quote':a['cue']}]}
        self.outputs=[{'action':None,'association':proposal,'selected_ids':[],'web_check':check}]
        self.p.review('t1');self.assertIsNone(self.p.state['inflight'])
        manifest=json.loads(self.ws.get(base['note_id'])['body']);saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
        self.assertEqual(saved['related_ids'],['A2']);self.assertEqual(saved['meaning'],proposal['meaning'])

    def test_deferred_audit_question_and_counter_recover_without_another_model_turn(self):
        base,a,entry=self.audit_seed()
        check={'id':'A1','target_ref':entry['ref'],'disposition':'defer','reason':'Need the underlying source.','question':'Does the old source justify this comparison?','evidence':[]}
        self.outputs=[{'action':None,'association':None,'selected_ids':[],'web_check':check}]
        original=self.p.research.call
        def call(name,args):
            if args.get('action',{}).get('kind')=='HOLD':raise OSError('Interrupted audit hold')
            return original(name,args)
        self.p.research.call=call
        with self.assertRaisesRegex(OSError,'Interrupted audit hold'):self.p.review('t1')
        self.p.research.call=original;self.p.publish(self.root/'jobs/job-001')
        manifest=json.loads(self.ws.get(self.web['note_id'])['body'])
        self.assertEqual(manifest['web_review']['reviews'],1)
        self.assertEqual(manifest['web_review']['pending'][0]['question'],check['question'])
        self.assertEqual(sum(self.p.state['web_audit_attempts'].values()),1)
        self.assertEqual(len(self.prompts),1);self.assertNotIn('history_coverage',self.p.state)

    def test_refinement_keeps_original_evidence_and_records_its_own_reason_and_support(self):
        from context_sources import source_record
        a=self.association(identifier='A1');a.update(author='Earlier Reviewer',authorship='Original inquiry',source_qualification='A proposed experiment, not a result.',map_source=self.p.source_context()['map']['source'])
        original=[]
        for i in range(4):
            n=self.ws.create('Retained historical support '+str(i),'Earlier Reviewer',note_type='interpretation')
            original.append({'ref':source_record(n,self.ws.store_id,max_chars=32000)['ref'],'quote':n['body']})
        a['evidence']=original
        self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'refinement-seed'))
        self.p.recent=lambda basis:[{'ref':{'store_kind':'CONVERSATION','object_id':'user'},'text':'music'}]
        self.outputs=[{'action':{'kind':'LOOKUP_WEB','target':'A1'},'association':None},
                      {'action':None,'association':self.association('The qualified bridge.','A1'),'selected_ids':['A1'],'public_note':'The earlier quiet rule suppressed a relevant corrective example.'}]
        self.p.review('t1')
        manifest=json.loads(self.ws.get(self.web['note_id'])['body']);entry=self.p.associations().index(manifest)['A1']
        saved=self.p.associations().get(entry)[0]
        self.assertEqual(saved['evidence'],original)
        self.assertEqual(saved['author'],'Earlier Reviewer')
        self.assertEqual(saved['last_refinement']['reason'],'The earlier quiet rule suppressed a relevant corrective example.')
        self.assertEqual(saved['last_refinement']['evidence'],self.association()['evidence'])
        snap=json.loads((self.root/'current.json').read_text())
        self.assertEqual(snap['cues'][0]['source_refs'][0],entry['ref'])

    def test_stale_map_reconciliation_uses_fresh_amendment_support(self):
        a=self.association(identifier='A1');a.update(title='music',map_source=self.p.source_context()['map']['source'])
        old_support=json.loads(json.dumps(a['evidence']))
        self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'old-map-seed'))
        self.ws.update(self.map['note_id'],1,'Reviewer',body=fixture.MAP_BODY+'\nA fresh bounded qualification.\n')
        self.p.recent=lambda basis:[{'ref':{'store_kind':'CONVERSATION','object_id':'user'},'text':'music'}]
        updated=self.association('The same encounters with a fresh qualification.','A1')
        self.outputs=[{'action':{'kind':'LOOKUP_WEB','target':'A1'},'association':None},
                      {'action':None,'association':updated,'selected_ids':['A1'],'public_note':'Reconcile the retained link against the newly delivered map revision.'}]
        self.p.review('t1')
        manifest=json.loads(self.ws.get(self.web['note_id'])['body'])
        saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
        self.assertEqual(saved['evidence'],old_support)
        self.assertEqual(saved['map_source'],self.p.source_context()['map']['source'])
        self.assertEqual(saved['last_refinement']['evidence'],updated['evidence'])

    def test_oversized_amendment_is_refused_before_any_publication(self):
        a=self.association(identifier='A1');a['detail']='x'*29000
        base=self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'near-limit-seed'))
        index=self.p.associations().index(json.loads(base['body']))
        self.assertLess(len(self.ws.get(index['A1']['ref']['object_id'])['body']),32000)
        proposal=self.association(identifier='A1')
        proposal.update(title='t'*160,meaning='m'*1200,cue='c'*400,applies_when='a'*300,quiet_when='q'*300)
        record=self.p.source_context()['map']['records'][0]
        updated,_=self.mod.refine_association(a,proposal,[record],'r'*1000)
        with self.assertRaisesRegex(ValueError,'ASSOCIATION_BODY_LIMIT'):
            self.p.associations().prepare(base,[updated],{},'oversized-amendment')
        self.assertEqual(self.ws.get(base['note_id'])['revision_no'],base['revision_no'])
        self.assertEqual(self.p.associations().get(index['A1'])[0],a)

    def test_oversized_prepared_recovery_is_refused_before_write(self):
        a=self.association(identifier='A1')
        base=self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'recovery-size-seed'))
        index=self.p.associations().index(json.loads(base['body']))
        prepared=self.p.associations().prepare(base,[a],{},'recovery-size-update')
        prepared['note_requests'][0]['body']+=' '*32001
        with self.assertRaisesRegex(ValueError,'ASSOCIATION_BODY_LIMIT'):
            self.p.associations().commit(prepared)
        self.assertEqual(self.ws.get(index['A1']['ref']['object_id'])['revision_no'],1)
        self.assertEqual(self.ws.get(base['note_id'])['revision_no'],base['revision_no'])

    def test_ninth_and_later_associations_publish_individually_without_full_web_in_hold(self):
        initial=[self.association(identifier='A'+str(i)) for i in range(1,10)]
        root=self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),initial,{},'fixture-seed-nine'))
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        self.p.review('t1')
        root=self.ws.get(self.web['note_id']);manifest=json.loads(root['body'])
        self.assertEqual(manifest['association_count'],10);self.assertNotIn('associations',manifest)
        self.assertEqual(manifest['selected_ids'],['A10'])
        saved=self.p.associations().get(self.p.associations().index(manifest)['A10'])[0]
        self.assertEqual(saved['meaning'],'A specific tentative bridge')
        hold=[a['action']['answer'] for _,a in self.p.research.calls if a.get('action',{}).get('kind')=='HOLD'][-1]
        self.assertNotIn('A specific tentative bridge',hold);self.assertIn('changed_associations',hold)
        snapshot=json.loads((self.root/'current.json').read_text())
        self.assertEqual(snapshot['cues'][0]['id'],'A10');self.assertEqual(snapshot['cues'][0]['source_refs'][0]['kind'],'NOTE')

    def test_source_anchored_new_endpoint_is_saved_without_forcing_a_map_link(self):
        from association_store import encounter_id
        candidate=self.association();candidate['endpoints']=[encounter_id(self.page['records'][0])];candidate['related_ids']=[]
        candidate['evidence']=[{'ref':self.page['records'][0]['ref'],'quote':'Old encounter'}]
        self.outputs=[{'action':None,'association':candidate,'selected_ids':['NEW']}]
        self.p.review('t1');manifest=json.loads(self.ws.get(self.web['note_id'])['body'])
        saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
        self.assertNotIn('map_source',saved);self.assertEqual(saved['endpoint_refs'][candidate['endpoints'][0]],self.page['records'][0]['ref'])

    def test_saved_associations_and_hold_recover_without_repeating_inference_or_advancing_coverage_early(self):
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        original=self.p.research.call
        def call(name,args):
            if args.get('action',{}).get('kind')=='HOLD':raise OSError('hold interrupted')
            return original(name,args)
        self.p.research.call=call
        with self.assertRaisesRegex(OSError,'hold interrupted'):self.p.review('t1')
        self.assertNotIn('history_coverage',self.p.state);self.assertFalse((self.root/'current.json').exists())
        self.assertEqual(json.loads(self.ws.get(self.web['note_id'])['body'])['association_count'],1)
        self.p.research.call=original;self.p.publish(self.root/'jobs/job-001')
        self.assertEqual(self.p.state['reviews'],1);self.assertEqual(self.p.state['history_coverage']['next_cursor'],{'sequence':2,'offset':0})
        self.assertEqual(len(self.prompts),1)

    def test_new_controller_evidence_is_exposed_as_an_encounter_endpoint(self):
        from association_store import encounter_id
        ref={'view_id':'fixed','store_kind':'CORE','store_id':'core','kind':'archive_event','object_id':'returned','revision':None,'content_sha256':'a'*64,'span_id':None}
        record={'ref':ref,'text':'New returned encounter'};eid=encounter_id(record)
        original=self.p.research.call
        def call(name,args):
            value=original(name,args)
            if args.get('action',{}).get('kind')=='SEARCH':value['packet_text']='END TASK\n'+json.dumps({'evidence':[record]})
            return value
        self.p.research.call=call
        candidate=self.association();candidate.update(endpoints=[eid],related_ids=[],evidence=[{'ref':ref,'quote':'New returned encounter'}])
        self.outputs=[{'action':{'kind':'SEARCH','mode':'TEXT','target':'encounter','scope':'CORE','why':'Follow a new encounter'},'association':None},
                      {'action':None,'association':candidate,'selected_ids':['NEW']}]
        self.p.review('t1')
        self.assertIn(eid,self.prompts[1])
        manifest=json.loads(self.ws.get(self.web['note_id'])['body']);saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
        self.assertEqual(saved['endpoint_refs'][eid],ref)

    def test_lookup_pages_keep_map_expansion_stable_as_associations_are_exposed(self):
        body=fixture.MAP_BODY.replace('A fictional musician keeps trying.','A fictional music maker keeps trying.').replace('Operator returned to poems.','Music returned through poems.')
        self.ws.update(self.map['note_id'],1,'Reviewer',body=body)
        records=[]
        for i in range(1,5):
            a=self.association(identifier='A'+str(i));a.update(title='music',meaning='music',cue='music',applies_when='music',quiet_when='elsewhere',evidence=[],endpoints=['D'],related_ids=[])
            records.append(a)
        self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),records,{},'page-seed'))
        self.outputs=[{'action':{'kind':'LOOKUP_WEB','target':{'query':'music','offset':0}},'association':None},
                      {'action':{'kind':'LOOKUP_WEB','target':{'query':'music','offset':2}},'association':None},
                      {'action':None,'association':None,'selected_ids':[]}]
        self.p.review('t1')
        def nodes(prompt):
            data=prompt.split('NEW WORKING ACTION RESULTS:\n',1)[1].split('\nNEW CONTROLLER ENCOUNTER NODES:',1)[0]
            return {n['id'] for n in json.loads(data)[0]['result']['nodes']}
        self.assertEqual(nodes(self.prompts[1]),{'D','P'})
        self.assertEqual(nodes(self.prompts[2]),{'D','P'})

    def test_large_saved_card_can_be_selected_without_forging_a_source_read(self):
        a=self.association(identifier='A1');a.update(meaning='Music at a doorway',detail='retained extra provenance '*700,map_source=self.p.source_context()['map']['source'])
        self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'large-existing'))
        self.p.recent=lambda basis:[{'ref':{'store_kind':'CONVERSATION','object_id':'user'},'text':'make music'}]
        self.outputs=[{'action':None,'association':None,'selected_ids':['A1']}]
        self.p.review('t1')
        snapshot=json.loads((self.root/'current.json').read_text())
        self.assertEqual(snapshot['cues'][0]['id'],'A1')
        self.assertIn('CANDIDATE_CARD',self.prompts[0])
        self.assertNotIn('retained extra provenance',self.prompts[0])

    def test_exact_open_allows_refinement_without_dropping_saved_qualifications(self):
        a=self.association(identifier='A1');a.update(meaning='Music at a doorway',detail='x'*16000,source_qualification='Retained original qualification.',map_source=self.p.source_context()['map']['source'])
        self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'qualified-existing'))
        self.p.recent=lambda basis:[{'ref':{'store_kind':'CONVERSATION','object_id':'user'},'text':'music'}]
        self.outputs=[{'action':{'kind':'LOOKUP_WEB','target':'A1'},'association':None},
                      {'action':None,'association':self.association('A refined musical interpretation.','A1'),'selected_ids':['A1'],'public_note':'Narrow the interpretation while retaining its original qualification.'}]
        self.p.review('t1')
        manifest=json.loads(self.ws.get(self.web['note_id'])['body'])
        saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
        self.assertEqual(saved['source_qualification'],'Retained original qualification.')
        self.assertNotIn('association_ref',saved)

    def test_complete_paged_association_read_allows_refinement(self):
        a=self.association(identifier='A1');a.update(meaning='Music at a doorway',detail='x'*25000,map_source=self.p.source_context()['map']['source'])
        root=self.p.associations().commit(self.p.associations().prepare(self.ws.get(self.web['note_id']),[a],{},'paged-existing'))
        entry=self.p.associations().index(json.loads(root['body']))['A1'];target={'identifier':entry['ref']['object_id'],'revision':entry['ref']['revision']}
        self.p.recent=lambda basis:[{'ref':{'store_kind':'CONVERSATION','object_id':'user'},'text':'music'}]
        self.outputs=[{'action':{'kind':'READ_SOURCE','target':dict(target,offset=0)},'association':None},
                      {'action':{'kind':'READ_SOURCE','target':dict(target,offset=16000)},'association':None},
                      {'action':None,'association':self.association('A refined paged interpretation.','A1'),'selected_ids':['A1'],'public_note':'Refine the interpretation after opening the complete saved record.'}]
        self.p.review('t1')
        manifest=json.loads(self.ws.get(self.web['note_id'])['body'])
        self.assertEqual(self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]['meaning'],'A refined paged interpretation.')

if __name__=='__main__':unittest.main()
