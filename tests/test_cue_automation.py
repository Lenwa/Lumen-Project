import copy
import json
import sys
import tempfile
import unittest
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT/'tests'), str(ROOT/'tools/conversational-cues'), str(ROOT/'tools/continuation-checker')]
import pilot


class SnapshotRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=ROOT/'scripts')
        self.addCleanup(self.tmp.cleanup)
        self.p = pilot.Pilot.__new__(pilot.Pilot)
        self.p.runtime = Path(self.tmp.name)
        self.p.state_path = self.p.runtime/'state.json'
        self.p.c = {}
        self.p.recheck_pending_source=Mock()
        self.p.state = dict(status='ready', calls={'day': 4}, reviews=2, review_attempts={'day': 2})
        self.p.enabled = lambda: True

    def busy(self):
        from lumen_core.journal_viewer import JournalSnapshotBusy
        return JournalSnapshotBusy('Journal snapshot busy; refresh later')

    def induce(self, error):
        self.p.tick = Mock(side_effect=error)
        return self.p.guarded_tick()

    def job(self):
        path = self.p.runtime/'jobs/job-003';path.mkdir(parents=True)
        pilot.atomic_json(path/'membership-basis.json', {'basis': 'fixed'})
        pilot.atomic_json(path/'recent.json', [])
        self.p.state.update(status='reviewing', inflight=str(path))
        return path

    def test_exact_snapshot_timeout_backs_off_then_resumes_without_spending(self):
        before = copy.deepcopy(self.p.state)
        with patch.object(pilot.time, 'time', return_value=100):self.induce(self.busy())
        self.assertEqual(self.p.state['status'], 'source_wait')
        at = self.p.state['source_retry']['next_check_at']
        self.p.tick = Mock()
        with patch.object(pilot.time, 'time', return_value=at-1):self.p.guarded_tick()
        self.p.tick.assert_not_called()
        with patch.object(pilot.time, 'time', return_value=at+1):self.p.guarded_tick()
        self.p.tick.assert_called_once()
        self.assertEqual(self.p.state['calls'],before['calls'])
        self.assertEqual(self.p.state['source_retry']['attempts'],1)
        self.p.source_acquired()
        self.assertNotIn('source_retry',self.p.state)
        self.assertEqual(self.p.state['last_source_recovery']['attempts'],1)

    def test_unsubmitted_job_is_retired_with_byte_proof_not_deleted(self):
        job = self.job();raw = {f.name:f.read_bytes() for f in job.iterdir()}
        self.induce(self.busy())
        self.assertIsNone(self.p.state.get('inflight'))
        self.assertEqual(raw, {f.name:f.read_bytes() for f in job.iterdir()})
        self.assertFalse(self.p.state['source_retry']['preflight']['model_submitted'])

    def test_reserved_or_model_artifact_never_replays(self):
        for kind in ('reservation', 'model', 'external'):
            with self.subTest(kind=kind):
                self.setUp();job = self.job()
                if kind=='reservation':self.p.state['review_reservations']={'r':{'status':'RESERVED','request_id':str(job)}}
                if kind=='model':(job/'model-1.json').write_text('{}')
                if kind=='external':self.p.state['attention_inflight']='attention-job'
                with self.assertRaises(TimeoutError):self.induce(self.busy())
                self.assertEqual(self.p.state['status'], 'error')
                self.assertEqual(self.p.state['inflight'],str(job))

    def test_unrelated_timeout_and_outside_path_are_held(self):
        with self.assertRaisesRegex(TimeoutError, 'foreign'):self.induce(TimeoutError('foreign'))
        self.assertEqual(self.p.state['status'], 'error')
        outside=self.p.runtime.parent/'job-003';before=list(outside.glob('*')) if outside.exists() else []
        self.p.state.update(status='reviewing',inflight=str(outside))
        with self.assertRaises(TimeoutError):self.induce(self.busy())
        self.assertEqual(self.p.state['status'], 'error')
        self.assertEqual(list(outside.glob('*')) if outside.exists() else [],before)

    def test_persisted_legacy_snapshot_failure_can_be_adopted_only_with_exact_proof(self):
        job=self.job();message='TimeoutError: Journal snapshot busy; refresh later'
        pilot.atomic_json(job/'failure.json',{'error':message,'at':'original'})
        self.p.state.update(status='error',last_error=message);self.p.save()
        self.p.state=pilot.read(self.p.state_path)
        self.p.recover_source_wait()
        self.assertEqual(self.p.state['status'],'source_wait')
        self.assertEqual(pilot.read(job/'failure.json'),{'error':message,'at':'original'})
        self.assertEqual(self.p.state['source_retry']['legacy_error'],message)

    def test_failure_diagnostics_do_not_overwrite_historical_bytes(self):
        job=self.job();original={'error':'earlier original'};pilot.atomic_json(job/'failure.json',original)
        with self.assertRaises(TimeoutError):self.induce(TimeoutError('foreign'))
        self.assertEqual(pilot.read(job/'failure.json'),original)

    def test_retries_are_finite_persisted_and_stop_respected(self):
        self.induce(self.busy())
        for _ in range(7):
            if self.p.state['status']=='error':break
            at=self.p.state['source_retry']['next_check_at']
            self.assertLessEqual(at-self.p.state['source_retry']['at_epoch'],900)
            with patch.object(pilot.time,'time',return_value=at+1):self.induce(self.busy())
        self.assertEqual(self.p.state['status'],'error')
        self.assertTrue(self.p.state['source_retry']['exhausted'])
        before=copy.deepcopy(self.p.state);self.p.enabled=lambda:False
        self.p.tick=Mock()
        self.p.guarded_tick()
        self.assertEqual(self.p.state,before)
        self.p.tick.assert_not_called()


class IndexEfficiencyTests(unittest.TestCase):
    def test_lost_cache_changes_the_actual_metadata_fingerprint(self):
        from tests.continuity_fixtures import registry,transcript,load
        from lumen_core.native_source_index import index_path
        with tempfile.TemporaryDirectory(dir=ROOT/'scripts') as folder:
            root=Path(folder);reg=registry(root);reg['enabled']=True;transcript(reg)
            source=load('sources');before=source.registered_index_activity(reg,'talking')
            cache=index_path(reg['runtime_path'],reg['source_chats']['talking']['transcript_path'],{'chat_id':'talking','source_host_id':'fixture','live_root':str(root)})
            cache.parent.mkdir(parents=True);cache.write_text('{}')
            current=source.registered_index_activity(reg,'talking')
            self.assertIsNotNone(current['index_cache']);self.assertNotEqual(before,current)
            cache.unlink();self.assertEqual(before,source.registered_index_activity(reg,'talking'))
    def test_failed_metadata_probe_is_not_reported_as_unchanged(self):
        p=pilot.Pilot.__new__(pilot.Pilot);p.state={}
        indexer=SimpleNamespace(registered_index_activity=Mock(side_effect=OSError('unavailable')))
        with patch.object(pilot,'handoff_module',return_value=indexer),patch.object(pilot,'delivery_decision',return_value={'status':'ACTIVE'}):
            p.index_hub_sources({}, {'threads':{'a':{}}})
        self.assertEqual(p.state['last_source_index_step']['status'],'SOURCE_PENDING')
    def test_simultaneous_changes_and_failed_advance_remain_eligible(self):
        p=pilot.Pilot.__new__(pilot.Pilot)
        old=dict(source_bytes=100,source_mtime_ns=1_000_000_000,source_binding_sha256='a')
        changed=dict(old,source_bytes=200)
        p.state={'source_index_progress':{chat:dict(observed=dict(old),index_complete=True,served_at=90) for chat in ('a','b')}}
        progress=dict(source_bytes=200,source_mtime_ns=changed['source_mtime_ns'],read_bytes=20,forward_bytes_remaining=0,latest_context_pending=False)
        indexer=SimpleNamespace(MAX_SCAN_BYTES=128*1024*1024,registered_index_activity=Mock(side_effect=lambda *_:dict(changed)),advance_registered_index=Mock(side_effect=[dict(progress),OSError('temporary read failure'),dict(progress)]))
        with patch.object(pilot,'handoff_module',return_value=indexer),patch.object(pilot,'delivery_decision',return_value={'status':'ACTIVE'}),patch.object(pilot.time,'time',return_value=100):
            for _ in range(3):p.index_hub_sources({}, {'threads':{'a':{},'b':{}}})
        self.assertEqual(indexer.advance_registered_index.call_count,3)
        self.assertTrue(all(c.kwargs=={'max_scan_bytes':indexer.MAX_SCAN_BYTES} for c in indexer.advance_registered_index.call_args_list))
        self.assertEqual({c.args[1] for c in indexer.advance_registered_index.call_args_list},{'a','b'})
        self.assertTrue(all(m['index_complete'] for m in p.state['source_index_progress'].values()))

    def test_unchanged_complete_source_skips_but_pending_changed_and_periodic_recheck_run(self):
        p=pilot.Pilot.__new__(pilot.Pilot);p.state={}
        info=dict(source_bytes=100,source_mtime_ns=1_000_000_000,source_binding_sha256='a')
        progress=dict(source_bytes=100,source_mtime_ns=info['source_mtime_ns'],read_bytes=20,forward_bytes_remaining=0,latest_context_pending=False,source_bytes_remaining=0)
        indexer=SimpleNamespace(MAX_SCAN_BYTES=128*1024*1024,registered_index_activity=Mock(side_effect=lambda *_:dict(info)),advance_registered_index=Mock(side_effect=lambda *_,**kwargs:dict(progress)))
        with patch.object(pilot,'handoff_module',return_value=indexer),patch.object(pilot,'delivery_decision',return_value={'status':'ACTIVE'}),patch.object(pilot.time,'time',return_value=100):
            p.index_hub_sources({}, {'threads':{'chat':{}}})
            p.index_hub_sources({}, {'threads':{'chat':{}}})
            self.assertEqual(indexer.advance_registered_index.call_count,1)
            self.assertEqual(p.state['index_activity']['unchanged_skips'],1)
            p.state['source_index_progress']['chat']['index_complete']=False
            p.index_hub_sources({}, {'threads':{'chat':{}}})
            self.assertEqual(indexer.advance_registered_index.call_count,2)
            info['source_binding_sha256']='b'
            p.index_hub_sources({}, {'threads':{'chat':{}}})
            self.assertEqual(indexer.advance_registered_index.call_count,3)
        with patch.object(pilot,'handoff_module',return_value=indexer),patch.object(pilot,'delivery_decision',return_value={'status':'ACTIVE'}),patch.object(pilot.time,'time',return_value=2001):
            p.index_hub_sources({}, {'threads':{'chat':{}}})
        self.assertEqual(indexer.advance_registered_index.call_count,4)
        self.assertEqual(p.state['index_activity']['read_bytes'],80)


class HealthTests(unittest.TestCase):
    def test_samples_are_bounded_and_new_process_resets_trend(self):
        from worker_health import health_snapshot
        metric=dict(pid=1,created_at=2,rss=100,private=120,handles=10,threads=3,system_available=1000)
        old={}
        for n in range(90):old=health_snapshot({'status':'ready','reviews':2},old,now=n,metrics=dict(metric,rss=100+n))
        self.assertEqual(len(old['samples']),64)
        self.assertEqual(old['memory_change']['rss_bytes'],63)
        self.assertEqual(old['memory_change']['diagnosis'],'NOT_DETERMINED')
        new=health_snapshot({'status':'ready'},old,now=91,metrics=dict(metric,created_at=3))
        self.assertEqual(len(new['samples']),1)
        self.assertLess(len(json.dumps(old)),20000)

    def test_selection_summary_deduplicates_and_never_infers_use_or_keeps_prompt(self):
        from worker_health import selection_summary
        record=dict(chat_id='chat',selected=[{'address':{'association_id':'A1'}}],omission_count=3,status='COMPOSED',query_preview='private words')
        a=selection_summary({},record,'a',now=1)
        self.assertEqual(a,selection_summary(a,record,'a',now=2))
        for n in range(100):a=selection_summary(a,record,str(n),now=n)
        self.assertEqual(a['sampled_decisions'],64)
        self.assertEqual(a['omissions'],192)
        self.assertEqual(a['use_status'],'NOT_ASSESSED')
        self.assertNotIn('private words',json.dumps(a))

    def test_malformed_optional_summary_is_replaced_by_a_valid_derivative_sample(self):
        from worker_health import selection_summary
        for old in ([],{'events':[None]},{'events':[{'id':'old','offered':'bad'}]}):
            value=selection_summary(old,dict(chat_id='chat',selected=[],omission_count=0),'a',now=1)
            self.assertEqual(value['sampled_decisions'],1)


import test_growing_cue_pilot as growing


class PublicationVerificationTests(unittest.TestCase):
    setUp=growing.GrowingCuePilotTests.setUp
    association=growing.GrowingCuePilotTests.association

    def register_source(self):
        from tests.continuity_fixtures import registry
        reg=registry(self.root,self.ws.store_id);reg['enabled']=True
        reg['allowed_receiving_chat_ids']=['chat','music']
        reg['source_chats']['chat']=reg['source_chats'].pop('talking')
        reg['projects']['project']['chat_ids']=['chat','music']
        reg['association_sources']={'schema':'LUMEN-ASSOCIATION-SOURCES-1','enabled':True,'sources':[
            {'source_id':'test-web','store_id':self.ws.store_id,'owning_chat_id':'chat','manifest_note_id':self.web['note_id'],
             'index_path':str(self.root/'association-index.json'),'map_note_id':self.map['note_id'],'writer_principal':'fixture-single-writer'}]}
        path=self.root/'registry.json';pilot.atomic_json(path,reg)
        self.p.c['handoff_review']={'registry_path':str(path)}

    def test_real_registered_shared_reader_works_under_publication_lock(self):
        self.register_source()
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        with pilot.InstanceLock(self.root/'runtime/publication.lock'):self.p.review('t1')
        check=pilot.read(self.root/'jobs/job-001/publication-verification.json')
        self.assertTrue(check['associations'][0]['shared_reader_verified'])

    def test_registered_shared_cache_corruption_holds_before_completion(self):
        self.register_source();original=self.p.verify_publication
        def corrupt(job,prepared,note):
            (self.root/'association-index.json').write_text('{}')
            return original(job,prepared,note)
        self.p.verify_publication=corrupt
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        with self.assertRaises(ValueError):self.p.review('t1')
        self.assertFalse((self.root/'jobs/job-001/receipt.json').exists())
        self.assertTrue((self.root/'jobs/job-001/publication.json').exists())

    def test_wrong_registered_index_holds_before_completion(self):
        self.register_source();path=Path(self.p.c['handoff_review']['registry_path'])
        reg=pilot.read(path);reg['association_sources']['sources'][0]['index_path']=str(self.root/'wrong-index.json');pilot.atomic_json(path,reg)
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        with self.assertRaises(ValueError):self.p.review('t1')
        self.assertFalse((self.root/'jobs/job-001/receipt.json').exists())

    def test_saved_card_reopens_before_receipt_completes(self):
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        self.p.review('t1')
        check=json.loads((self.root/'jobs/job-001/publication-verification.json').read_text())
        self.assertEqual(check['associations'][0]['id'],'A1')
        self.assertTrue(check['readback_verified'])
        self.assertEqual(self.p.state['last_verified_publication']['association_ids'],['A1'])

    def test_postcommit_read_failure_holds_same_publication_without_model_replay(self):
        self.p.c.update(min_interval=1200,max_interval=3600,turn_batch=4,max_reviews=None)
        self.p.queue_chat=lambda:{'anchor':'t0','waiting':[{'id':'t1'}]}
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]
        original=self.p.verify_publication
        self.p.verify_publication=Mock(side_effect=pilot.sqlite3.OperationalError('database is locked'))
        self.p.guarded_tick(force=True)
        self.assertEqual(self.p.state['status'],'publication_wait')
        self.assertFalse((self.root/'jobs/job-001/receipt.json').exists())
        self.p.verify_publication=original
        with patch.object(pilot.time,'time',return_value=self.p.state['publication_retry']['next_attempt_at']+1):self.p.guarded_tick()
        self.assertEqual(self.p.state['status'],'ready')
        self.assertEqual(len(self.prompts),1)


if __name__ == '__main__':unittest.main()
