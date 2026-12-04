import copy,json,sqlite3,time,unittest
from unittest.mock import patch
import test_growing_cue_pilot as fixture


def busy():
    error=sqlite3.OperationalError('database is locked');error.sqlite_errorcode=sqlite3.SQLITE_BUSY;error.sqlite_errorname='SQLITE_BUSY';return error


class PublicationRecoveryTests(unittest.TestCase):
    association=fixture.GrowingCuePilotTests.association
    setUp=fixture.GrowingCuePilotTests.setUp

    def arrange(self):
        self.p.c.update(min_interval=1200,max_interval=3600,turn_batch=4,max_reviews=None)
        self.p.queue_chat=lambda:{'anchor':'t0','waiting':[{'id':'t1'}]}
        self.outputs=[{'action':None,'association':self.association(),'selected_ids':['NEW']}]

    def fail_after_prepared(self):
        self.arrange();original=self.p.publish
        self.p.publish=lambda job:(_ for _ in ()).throw(busy())
        try:self.p.guarded_tick(force=True)
        except sqlite3.OperationalError:pass
        self.p.publish=original
        return self.root/'jobs/job-001'

    def test_real_reader_lock_waits_then_recovers_after_restart_without_model_replay(self):
        self.arrange();held=sqlite3.connect(self.ws.path);held.execute('BEGIN');held.execute('SELECT * FROM workspace_schema_meta').fetchone()
        original=sqlite3.connect;caught=None
        def connect(*args,**kwargs):kwargs['timeout']=.1;return original(*args,**kwargs)
        try:
            with patch('sqlite3.connect',connect):
                try:self.p.guarded_tick(force=True)
                except sqlite3.OperationalError as error:caught=error
        finally:held.rollback();held.close()
        self.assertEqual(self.p.state['status'],'publication_wait')
        self.assertIsNone(caught);self.assertEqual(len(self.prompts),1)
        retry=copy.deepcopy(self.p.state['publication_retry']);self.assertEqual(retry['sqlite_errorcode'],sqlite3.SQLITE_BUSY)
        self.assertFalse((self.root/'current.json').exists());self.assertNotIn('history_coverage',self.p.state)
        self.p.guarded_tick();self.assertEqual(self.p.state['reviews'],0)
        recovered=copy.copy(self.p);recovered.state=self.mod.read(self.p.state_path)
        with patch.object(self.mod,'NativeModel',side_effect=AssertionError('Must not rerun model')):
            with patch.object(self.mod.time,'time',return_value=retry['next_attempt_at']+1):recovered.guarded_tick()
        self.assertEqual(recovered.state['status'],'ready');self.assertIsNone(recovered.state['inflight'])
        self.assertEqual(recovered.state['reviews'],1);self.assertEqual(len(self.prompts),1)
        self.assertEqual(recovered.state['calls'],self.p.state['calls'])
        self.assertEqual(recovered.state['history_coverage']['next_cursor'],{'sequence':2,'offset':0})

    def test_lost_reply_after_committed_note_replays_same_operation_once(self):
        self.arrange();original=self.p.write_note;once=[False]
        def write(args):
            got=original(args)
            if not once[0]:once[0]=True;raise busy()
            return got
        self.p.write_note=write
        try:self.p.guarded_tick(force=True)
        except sqlite3.OperationalError:pass
        self.assertEqual(self.p.state['status'],'publication_wait')
        retry=self.p.state['publication_retry'];self.p.write_note=original
        with patch.object(self.mod.time,'time',return_value=retry['next_attempt_at']+1):self.p.guarded_tick()
        self.assertEqual(self.p.state['status'],'ready');self.assertEqual(len(self.prompts),1)
        with self.ws.connection() as db:
            self.assertEqual(db.execute('SELECT count(*) FROM workspace_note').fetchone()[0],3)
        manifest=json.loads(self.ws.get(self.web['note_id'])['body']);self.assertEqual(manifest['association_count'],1)

    def test_cold_restart_connection_busy_does_not_leave_half_initialized_clients(self):
        self.fail_after_prepared();self.assertEqual(self.p.state['status'],'publication_wait')
        cold=copy.copy(self.p);cold.__dict__.pop('publish',None);cold.state=self.mod.read(cold.state_path);cold.research=cold.ws=cold.writer=None
        cold.c.update(research_settings='fixture-settings',research_config='fixture-config')
        original_read=self.mod.read
        def read(path):return {} if path=='fixture-settings' else original_read(path)
        with patch.object(self.mod,'read',side_effect=read),patch.object(self.mod,'load_config',return_value='fixture'),patch.object(self.mod,'configured_research',return_value=self.p.research),patch.object(self.mod,'WorkspaceStore',side_effect=[busy(),self.ws]),patch.object(self.mod,'ControllerStore',return_value=self.p.writer.controller.store),patch.object(self.mod,'WorkspaceDispatcher',return_value=self.p.writer),patch.object(self.mod,'NativeModel',side_effect=AssertionError('No inference during recovery')):
            with patch.object(self.mod.time,'time',return_value=cold.state['publication_retry']['next_attempt_at']+1):cold.guarded_tick()
            self.assertEqual(cold.state['status'],'publication_wait');self.assertIsNone(cold.research)
            with patch.object(self.mod.time,'time',return_value=cold.state['publication_retry']['next_attempt_at']+1):cold.guarded_tick()
        self.assertEqual(cold.state['status'],'ready');self.assertIsNone(cold.state['inflight']);self.assertEqual(len(self.prompts),1)

    def test_backoff_is_persisted_bounded_and_stop_prevents_retry(self):
        job=self.fail_after_prepared();self.assertEqual(self.p.state['status'],'publication_wait')
        self.p.publish=lambda job:(_ for _ in ()).throw(busy())
        previous=0
        for i in range(8):
            retry=self.p.state['publication_retry'];stamp=retry['next_attempt_at']+1
            with patch.object(self.mod.time,'time',return_value=stamp):self.p.guarded_tick()
            next_retry=self.p.state['publication_retry'];delay=next_retry['next_attempt_at']-stamp
            self.assertGreaterEqual(delay,previous);self.assertLessEqual(delay,300);previous=delay
        self.assertEqual(len(self.prompts),1);self.assertEqual(self.p.state['reviews'],0)
        attempts=self.p.state['publication_retry']['attempts'];self.mod.atomic_json(self.p.control,{'enabled':False})
        with patch.object(self.mod.time,'time',return_value=self.p.state['publication_retry']['next_attempt_at']+1):self.p.guarded_tick()
        self.assertEqual(self.p.state['publication_retry']['attempts'],attempts)

    def test_shared_queue_timeout_retries_but_unrelated_timeout_stays_fatal(self):
        self.fail_after_prepared();self.assertEqual(self.p.state['status'],'publication_wait')
        self.p.publish=lambda job:(_ for _ in ()).throw(self.mod.DatabaseBusy('Controller database custody is busy'))
        with patch.object(self.mod.time,'time',return_value=self.p.state['publication_retry']['next_attempt_at']+1):self.p.guarded_tick()
        self.assertEqual(self.p.state['status'],'publication_wait');self.assertEqual(self.p.state['publication_retry']['contention_kind'],'coordination')
        self.assertEqual(len(self.prompts),1)
        self.p.publish=lambda job:(_ for _ in ()).throw(TimeoutError('Foreign deadline'))
        with patch.object(self.mod.time,'time',return_value=self.p.state['publication_retry']['next_attempt_at']+1):
            with self.assertRaisesRegex(TimeoutError,'Foreign deadline'):self.p.guarded_tick()
        self.assertEqual(self.p.state['status'],'error')

    def test_changed_prepared_file_pauses_without_replay(self):
        job=self.fail_after_prepared();self.assertEqual(self.p.state['status'],'publication_wait')
        (job/'publication.json').write_text((job/'publication.json').read_text()+'\n')
        with patch.object(self.mod.time,'time',return_value=self.p.state['publication_retry']['next_attempt_at']+1):
            with self.assertRaisesRegex(ValueError,'PUBLICATION_RETRY_DIGEST'):self.p.guarded_tick()
        self.assertEqual(self.p.state['status'],'error');self.assertEqual(len(self.prompts),1)

    def test_non_lock_errors_and_unprepared_review_do_not_auto_replay(self):
        self.arrange();self.p.publish=lambda job:(_ for _ in ()).throw(sqlite3.OperationalError('database disk image is malformed'))
        with self.assertRaises(sqlite3.OperationalError):self.p.guarded_tick(force=True)
        self.assertEqual(self.p.state['status'],'error');self.assertNotIn('publication_retry',self.p.state)
        self.p.state.update(status='ready',inflight=str(self.root/'jobs/unprepared'));self.p.save()
        with self.assertRaisesRegex(ValueError,'INFLIGHT_REQUIRES_REVIEW'):self.p.guarded_tick()
        self.assertEqual(len(self.prompts),1)

if __name__=='__main__':unittest.main()
