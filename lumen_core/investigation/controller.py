"""Explicit local research state machine. Reasoner claims stay attributed claims."""
import base64
import json
import sqlite3
from .contracts import parse_action, ReadRequest, ReadResult, ViewBinding, RunBinding
from .journal import plain, encoded, view_descriptor


def restore_result(raw):
    raw=dict(raw)
    raw['views']=tuple(ViewBinding(**b) for b in raw['views'])
    for name in ('records','relations','sources'):
        raw[name]=tuple(raw[name])
    return ReadResult(**raw)


class Controller:
    def __init__(self,journal,trm):
        self.journal,self.trm=journal,trm

    def execute_read(self,request):
        from .cursor_recovery import validate_recovery_action
        validate_recovery_action(self.journal,request)
        previous=self.journal.get_operation(request.operation_id)
        if previous and previous['state']=='COMMITTED':
            if previous['kind']!='READ' or previous['request']!=encoded(request):
                raise ValueError('Operation ID conflict')
            return restore_result(json.loads(previous['result']))
        from .continuation import routed_trm
        trm=routed_trm(self.journal,self.trm,request.action,request.operation_id)
        trm.guard.validate_request(request)
        trm.validate_cursor(request)
        reserved=self.journal.reserve_read(request)
        if reserved['state']=='COMMITTED':
            return restore_result(reserved['result'])
        aid=self.journal.reserve_attempt(request.operation_id)['attempt_id']
        with self.journal.claim_attempt(request.operation_id,aid):
            try:
                result=trm.retrieve(request)
            except (TimeoutError,sqlite3.OperationalError) as exc:
                status='TIMEOUT' if isinstance(exc,TimeoutError) or 'interrupt' in str(exc).lower() else 'BACKEND_ERROR'
                result=ReadResult(request.operation_id,trm.journal.views.bindings,status,(),(),(),{'gaps':[status],'requirements_satisfied':False,'enumeration_complete':False},{},None)
            self.journal.commit_read(result,source_views=trm.journal.views)
        return result

    def accept_response(self,operation_id):
        self.journal.verify()
        op=self.journal.get_operation(operation_id)
        if op is None or op['kind']!='MODEL' or op['raw'] is None or op['state'] not in ('CAPTURED','ACCEPTED'):
            raise ValueError('No completed raw capture for this invocation')
        if op['state']=='ACCEPTED':
            return self.journal.checkpoint()
        invocation=json.loads(op['request'])
        with self.journal.connection() as db:
            packet=db.execute('SELECT binding FROM context_packet WHERE id=?',(invocation['packet_id'],)).fetchone()
        original=json.loads(packet[0])
        current=plain(self.journal.binding)
        if any(original[key]!=current[key] for key in ('run_id','task_id','task_sha256','view_vector_id')):
            raise ValueError('STALE_INVOCATION_CONTEXT: retain or explicitly dispose original custody before using refreshed context')
        action=parse_action(op['raw'],max_bytes=self.journal.policy.raw_response_bytes)
        if action.kind in ('SEARCH','INSPECT'):
            read_id=operation_id+':read'
            binding=self.journal.binding
            previous=self.journal.get_operation(read_id)
            if previous is not None:
                saved=json.loads(previous['request'])
                if previous['kind']!='READ' or saved.get('action')!=plain(action):
                    raise ValueError('Operation ID conflict')
                binding=RunBinding(**saved['binding'])
            self.execute_read(ReadRequest(read_id,binding,action))
        elif action.kind in ('HOLD','DECIDE'):
            delivered=self.journal.delivered_content_refs()
            if any(ref not in delivered for ref in action.support):
                raise ValueError('Support content was not observed delivered; addresses alone permit inspection')
        with self.journal.connection(True) as db:
            changed=db.execute("UPDATE operation SET state='ACCEPTED' WHERE id=? AND state='CAPTURED'",(operation_id,)).rowcount
            if changed!=1:
                raise ValueError('Invocation state changed before acceptance')
            state='WAITING_USER' if action.kind=='ASK_USER' else ('DECIDED' if action.kind=='DECIDE' else ('HELD' if action.kind=='HOLD' else 'READY'))
            db.execute('UPDATE run SET state=?,step=step+1',(state,))
            self.journal._event(db,'ACTION_ACCEPTED',{'operation':operation_id,'action':plain(action),'attribution':'REASONER_CLAIM','view_vector_id':original['view_vector_id']})
        return self.journal.checkpoint()

    def answer(self,question_id,body,author):
        if not isinstance(body,bytes) or not body or not author.strip():
            raise ValueError('Attributed exact answer bytes required')
        with self.journal.connection(True) as db:
            if db.execute('SELECT state FROM run').fetchone()[0]!='WAITING_USER':
                raise ValueError('Run has no pending question')
            row=db.execute("SELECT payload FROM journal_entry WHERE kind='ACTION_ACCEPTED' ORDER BY sequence DESC LIMIT 1").fetchone()
            p=json.loads(row[0])
            if p['operation']!=question_id or p['action']['kind']!='ASK_USER':
                raise ValueError('Question identity differs')
            self.journal._event(db,'USER_ANSWER',{'question_id':question_id,'author':author,'body_base64':base64.b64encode(body).decode()})
            db.execute("UPDATE run SET state='READY',step=step+1")
        return self.journal.checkpoint()

    def record_disposition(self,operation_id,evidence,author):
        if not isinstance(evidence,bytes) or not evidence or not author.strip():
            raise ValueError('Disposition requires attributed evidence')
        with self.journal.connection(True) as db:
            row=db.execute('SELECT state FROM operation WHERE id=?',(operation_id,)).fetchone()
            if row is None or row[0] not in ('RESERVED','DELIVERED','CAPTURED','CAPTURE_LIMIT','PUBLICATION_PENDING','PIN_PENDING','RELEASE_PENDING'):
                raise ValueError('No uncertain operation to dispose')
            self.journal._event(db,'OPERATOR_DISPOSITION',{'operation':operation_id,'evidence_base64':base64.b64encode(evidence).decode(),'author':author,'outcome':'ABANDONED_UNCERTAIN'})
            db.execute("UPDATE operation SET state='DISPOSITION' WHERE id=?",(operation_id,))
        return self.journal.checkpoint()

    def refresh_boundary(self):
        cp=self.journal.checkpoint()
        if cp.pending_operations:
            raise ValueError('REFRESH_PENDING: settle pending operations first')
        if cp.state not in ('READY','HELD'):
            raise ValueError('REFRESH_STATE: resolve the question or terminal run first')

    def refresh(self,views,author,*,request_id=None,reason=None,source_config=None):
        with self.journal.writer():
            return self._refresh(views,author,request_id=request_id,reason=reason,source_config=source_config)

    def _refresh(self,views,author,*,request_id=None,reason=None,source_config=None):
        from .refresh_authorization import require_refresh_authorization
        approval=require_refresh_authorization(self.journal,{'mode':'refresh','run_id':self.journal.config.run_id,
            'request_id':request_id,'expected_view_vector_id':self.journal.views.vector_id,'reason':reason})
        if author!=approval['author']:
            raise ValueError('Refresh author must match the recorded user approval')
        from .views import verify_views,RouteGuard,history_record_count
        from .history_library import bind_library
        if not author.strip():
            raise ValueError('Refresh attribution required')
        self.refresh_boundary()
        verify_views(views)
        manifest=json.loads(views.manifest_bytes)
        if not views.directory.is_relative_to(self.journal.config.output_parent) or manifest['scope']!=self.journal.config.scope or manifest['selection']!=plain(self.journal.config.selection):
            raise ValueError('Refresh cannot expand original scope/output authority')
        source_config=source_config or self.journal.config
        from .history_status import require_same_history_scope
        require_same_history_scope(self.journal.config,source_config)
        if next(s for s in manifest['stores'] if s['store_kind']=='CORE')['source_identity']!=source_config.core_file_identity:
            raise ValueError('Refresh cannot rebind the approved Core file')
        old={b.store_kind:b.store_id for b in self.journal.views.bindings}
        if {b.store_kind:b.store_id for b in views.bindings}!=old:
            raise ValueError('Refresh cannot rebind stores')
        oldviews=self.journal.views
        oldmanifest=json.loads(oldviews.manifest_bytes)
        previous_head=next(s for s in oldmanifest['stores'] if s['store_kind']=='CORE')['head']
        current_head=next(s for s in manifest['stores'] if s['store_kind']=='CORE')['head']
        if previous_head:
            from .views import _frozen_connection
            from .history_native import is_history_native,history_connection
            import time
            route=(history_connection(views,source_config,time.monotonic()+self.journal.policy.bootstrap_seconds)
                   if is_history_native(views) else _frozen_connection(views,'CORE'))
            with route as db:
                row=db.execute('SELECT event_id,event_hash FROM archive_event WHERE sequence_no=?',(previous_head['sequence_no'],)).fetchone()
            if (not current_head or current_head['sequence_no']<previous_head['sequence_no'] or row is None
                    or tuple(row)!=(previous_head['event_id'],previous_head['event_hash'])):
                raise ValueError('REFRESH_LINEAGE: new view must extend the same History')
        from .search_cache import ensure_cache
        ensure_cache(self.journal)
        self.journal.views=views
        try:
            from .history_native import is_history_native
            publication=self.journal.connection(True)
            with publication as db:
                self.refresh_boundary()
                bind_library(self.journal,views,transaction=db)
                db.execute('UPDATE run SET views=?',(encoded(view_descriptor(views)),))
                # Sealed source views and their exact cursors survive refresh.
                oldmanifest=json.loads(oldviews.manifest_bytes)
                deltas=[{'store_kind':s['store_kind'],'previous_sha256':next(o['sha256'] for o in oldmanifest['stores'] if o['store_kind']==s['store_kind']),'current_sha256':s['sha256']} for s in manifest['stores']]
                self.journal._event(db,'VIEWS_REFRESHED',{'previous':view_descriptor(oldviews),'current':view_descriptor(views),'author':author,'deltas':deltas,
                    'request_id':request_id,'reason':reason,'previous_head':previous_head,'current_head':current_head,
                    'additional_history_events':history_record_count(views)-history_record_count(oldviews),
                    'source_config':plain(source_config),
                    'automatic':author=='USER_ENABLED_AUTOMATIC_HISTORY_REFRESH'})
        except BaseException:
            self.journal.views=oldviews
            raise
        self.trm.guard=RouteGuard(self.journal,self.journal.config,views)
        from .adapters.core import CoreAdapter
        from .adapters.workspace import WorkspaceAdapter
        from .history_native import is_history_native
        if is_history_native(views):
            from .core_runtime import controller
            self.trm=controller(self.journal).trm
        else:
            self.trm.adapters=(CoreAdapter(views,self.trm.guard),)+( (WorkspaceAdapter(views,self.trm.guard),) if 'WORKSPACE' in old else ())
        return self.journal.checkpoint()
