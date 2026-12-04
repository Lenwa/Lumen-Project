"""Bounded journal-only observation. Never resumes or recovers a controller run."""
from contextlib import closing, contextmanager
import json
from .investigation.recovery_diagnostics import bounded_diagnostic
from pathlib import Path
import sqlite3
import sys
import time
from .investigation.paths import open_checked, hold_directory
from .investigation.contracts import Policy, config_from_dict, require_history_only,require_research_read_only
from .investigation.journal import encoded, digest,plain

CUSTODY_RETURN_BYTES=64*1024*1024
CUSTODY_ROW_BYTES=4*1024*1024


class JournalSnapshotBusy(TimeoutError):
    """The bounded, read-only journal snapshot could not finish this time."""


class _CustodyCursor:
    def __init__(self,cursor,connection):
        self.cursor,self.connection=cursor,connection

    def fetchone(self):
        self.connection.check_deadline()
        row=self.cursor.fetchone()
        if row is not None:
            self.connection.remaining-=sum(len(v.encode('utf-8')) if isinstance(v,str)
                else len(v) if isinstance(v,bytes) else 8 for v in row)
            if self.connection.remaining<0:
                raise ValueError('Journal custody exceeds the 64 MiB returned-data limit')
        self.connection.check_deadline()
        return row

    def __iter__(self):return self

    def __next__(self):
        row=self.fetchone()
        if row is None:raise StopIteration
        return row

    def fetchall(self):return list(self)


class _CustodyConnection(sqlite3.Connection):
    def check_deadline(self):
        if time.monotonic()>self.deadline:
            raise JournalSnapshotBusy('Journal snapshot busy; refresh later')

    def execute(self,*args,**kwargs):
        self.check_deadline()
        try:cursor=super().execute(*args,**kwargs)
        except sqlite3.OperationalError:
            self.check_deadline()
            raise
        return _CustodyCursor(cursor,self)


@contextmanager
def _inspection_connection(path,header,deadline,*,machine):
    if machine:
        # One consistent read transaction. Unrelated artifact pages stay on disk;
        # the shared inspector still verifies the entire event chain/checkpoint.
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=0.1,
                                    factory=_CustodyConnection)) as db:
            db.deadline=deadline;db.remaining=CUSTODY_RETURN_BYTES
            db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH,CUSTODY_ROW_BYTES)
            db.execute('PRAGMA query_only=ON')
            db.execute('PRAGMA cache_size=-2048')
            db.execute('BEGIN')
            try:yield db
            except sqlite3.DataError as error:
                raise ValueError('Journal custody row exceeds the 4 MiB inspection limit') from error
    else:
        with closing(sqlite3.connect(':memory:')) as db:
            # Desktop observation retains its whole-copy memory/time contract.
            def progress(status,remaining,total):
                page_size=int.from_bytes(header[16:18],'big')
                page_size=65536 if page_size==1 else page_size
                if total*page_size>64*1024*1024:
                    raise ValueError('Journal exceeds viewer snapshot limit')
                if time.monotonic()>deadline:
                    raise JournalSnapshotBusy('Journal snapshot busy; refresh later')
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=0.1)) as source:
                source.backup(db,pages=16,progress=progress,sleep=0.01)
            yield db


def snapshot(path, *, after_sequence=0, query='', limit=100,expected_config=None,include_observation_context=False,allow_workspace=False):
    return _snapshot(path,after_sequence=after_sequence,query=query,limit=limit,
        expected_config=expected_config,include_observation_context=include_observation_context,
        allow_workspace=allow_workspace,machine=False)


def custody_snapshot(path, *, expected_config,allow_workspace=False):
    """Fixed-profile machine inspection; no writer, recovery, backup or source open."""
    if expected_config is None:raise ValueError('Machine custody requires a fixed profile')
    return _snapshot(path,expected_config=expected_config,allow_workspace=allow_workspace,machine=True)


def _snapshot(path, *, after_sequence=0, query='', limit=100,expected_config=None,
              include_observation_context=False,allow_workspace=False,machine=False):
    if type(allow_workspace) is not bool:raise ValueError('Workspace observation requires an explicit boolean')
    if type(include_observation_context) is not bool:
        raise ValueError('Invalid observation context option')
    if type(after_sequence) is not int or after_sequence<0 or type(limit) is not int or not 1<=limit<=100:
        raise ValueError('Invalid journal page')
    if not isinstance(query,str) or len(query)>200:
        raise ValueError('Search is limited to 200 characters')
    path=Path(path).absolute()
    if not path.is_file():
        raise FileNotFoundError('Choose an existing controller journal.db; nothing is created')
    if path.name!='journal.db':
        raise ValueError('Choose the controller journal.db, not history or Workspace')
    deadline=time.monotonic()+4
    with hold_directory(path.parent,roots=(path.parent,)), open_checked(path,mode='sqlite_shared',roots=(path.parent,)) as checked:
        # Read-only native custody permits controller writes and denies rename.
        if any(path.with_name(path.name+suffix).exists() for suffix in ('-wal','-shm','-journal')):
            raise ValueError('Journal busy or awaiting controller recovery; refresh later')
        if not machine and path.stat().st_size>64*1024*1024:
            raise ValueError('Journal exceeds this viewer\'s 64 MiB inspection limit')
        with path.open('rb') as stream:
            header=stream.read(100)
        if len(header)!=100 or header[:16]!=b'SQLite format 3\x00' or int.from_bytes(header[68:72],'big')!=1280266825 or int.from_bytes(header[60:64],'big') not in (2,3):
            raise ValueError('Not a supported controller Journal database')
        with _inspection_connection(path,header,deadline,machine=machine) as db:
            db.row_factory=sqlite3.Row
            db.execute('PRAGMA query_only=ON')
            db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
            runs=db.execute('SELECT * FROM run').fetchall()
            if len(runs)!=1:
                raise ValueError('Journal run identity unavailable')
            run=runs[0]
            config=config_from_dict(json.loads(run['config']),validate_paths=False)
            validate_scope=require_research_read_only if allow_workspace else require_history_only
            validate_scope(config)
            if expected_config is not None:
                validate_scope(expected_config)
                wanted=plain(expected_config); actual=plain(config)
                wanted.pop('task_path'); actual.pop('task_path')
                if wanted!=actual:
                    raise ValueError('Journal outside the fixed server profile')
            if config.run_id!=run['id'] or config.policy.allow_note_publication or config.policy.allow_live_pin:
                raise ValueError('Journal run identity differs')
            notes=[]
            previous=''
            sequence=0
            last_action={}
            orientation_view=None
            history_head=None
            view_acquired_at=None
            view_history=[]
            checkpoint_receipt=None
            policy=plain(config.policy)
            policy_revision=1
            last_recovery_diagnostic=None
            learning_context=None
            for row in db.execute('SELECT * FROM journal_entry ORDER BY sequence'):
                sequence+=1
                if time.monotonic()>deadline:
                    raise TimeoutError('Journal inspection timed out')
                if row['sequence']!=sequence or row['previous_hash']!=previous or row['hash']!=digest(encoded([sequence,row['kind'],row['recorded_at'],row['payload'],previous]).encode()):
                    raise ValueError('Corrupt journal event chain')
                previous=row['hash']
                payload=json.loads(row['payload'])
                issue=(bounded_diagnostic(payload.get('recovery_diagnostic'))
                       if row['kind'] in ('RESEARCH_TOOL_REPLY','RESEARCH_RECOVERY_BLOCKED') else None)
                if issue is not None:
                    last_recovery_diagnostic={'diagnostic':issue,'sequence':sequence,
                        'recorded_at':row['recorded_at'],
                        'qualification':'HISTORICAL_REPORT; CURRENT_CONDITION_NOT_RETESTED'}
                if row['kind']=='CREATED':
                    learning_context=payload.get('learning_context')
                    history_head=payload.get('history_head')
                    bindings=payload.get('views',{}).get('bindings',[])
                    view_acquired_at=next((b['acquired_at'] for b in bindings if b['store_kind']=='CORE'),None)
                    view_history.append({'view_vector_id':payload.get('vector'),'history_head':history_head,'acquired_at':view_acquired_at})
                if row['kind']=='VIEWS_REFRESHED':
                    history_head=payload.get('current_head')
                    view_acquired_at=next((b['acquired_at'] for b in payload['current']['bindings'] if b['store_kind']=='CORE'),None)
                    view_history.append({'view_vector_id':payload['current']['vector_id'],'history_head':history_head,'acquired_at':view_acquired_at,'refreshed_at':row['recorded_at'],'reason':payload.get('reason')})
                if row['kind']=='CREATED' and payload.get('config_sha256')!=digest(run['config'].encode()):
                    raise ValueError('Corrupt journal configuration receipt')
                if row['kind']=='ACTION_ACCEPTED':
                    last_action=payload.get('action',{})
                    orientation_view=payload.get('view_vector_id')
                if row['kind']=='CHECKPOINT_SAVED':
                    checkpoint_receipt=payload
                if row['kind']=='POLICY_REVISED':
                    policy=plain(Policy(**payload['policy']))
                    policy_revision+=1
                if row['kind']=='CHECKPOINT_SAVED' or sequence<=after_sequence:
                    continue
                text=json.dumps(payload,ensure_ascii=False,indent=2)
                if query.casefold() not in (row['kind']+' '+text).casefold():
                    continue
                if len(notes)<=limit:
                    note={'sequence':sequence,'recorded_at':row['recorded_at'],'kind':row['kind'],
                          'text':text[:4096],'truncated':len(text)>4096}
                    if issue is not None:
                        note['recovery_diagnostic']=issue
                    if include_observation_context:
                        note['observation_context']={'policy':policy.copy(),'policy_revision':policy_revision,
                            'qualification':'Verified Journal capacity policy in force at this event; automatic entrance modes were not historically recorded.'}
                    notes.append(note)
            cp=db.execute('SELECT * FROM checkpoint ORDER BY rowid DESC LIMIT 1').fetchone()
            if cp is None or checkpoint_receipt is None or checkpoint_receipt.get('id')!=cp['id'] or checkpoint_receipt.get('body_sha256')!=digest(cp['body'].encode()):
                raise ValueError('Corrupt journal checkpoint receipt')
            state=json.loads(cp['body'])
            from .investigation.scope_recovery import verify_rejections
            scope_rejections=verify_rejections(db,config)
            if (json.loads(run['policy'])!=policy or run['policy_revision']!=policy_revision
                    or state['binding']['policy_revision']!=policy_revision
                    or policy['allow_live_pin'] or policy['allow_note_publication']):
                raise ValueError('Corrupt or unsupported journal policy receipt')
            if state['binding']['run_id']!=run['id'] or state['binding']['task_sha256']!=run['task_sha256']:
                raise ValueError('Corrupt journal checkpoint identity')
            if state['state']!=run['state'] or state['committed_step']!=run['step']:
                raise ValueError('Journal checkpoint differs from current state')
            task=db.execute('SELECT body,sha256 FROM task_revision WHERE id=?',(state['binding']['task_id'],)).fetchone()
            if task is None or digest(task['body'])!=task['sha256'] or task['sha256']!=run['task_sha256']:
                raise ValueError('Corrupt journal task custody')
            task_text=task['body'].decode('utf-8')
            if learning_context is not None:
                from .lesson_context import validate_research_snapshot,research_context_summary
                validate_research_snapshot(learning_context,task_text)
                learned_summary=research_context_summary(learning_context)
            state.update(task=task_text[:16384],task_display_truncated=len(task_text)>16384,
                         scope=config.scope,orientation=last_action,history_head=history_head,view_acquired_at=view_acquired_at,view_history=view_history)
            more=len(notes)>limit
            notes=notes[:limit]
            checked.verify()
    text='Task\r\n'+state['task']+'\r\n\r\nState: '+state['state']+'    Step: '+str(state['committed_step'])+'\r\nCheckpoint: '+cp['id']+'\r\nRun: '+run['id']+'\r\nScope: '+config.scope+'\r\nView: '+state['binding']['view_vector_id']+'\r\n\r\nRecorded orientation\r\n'+json.dumps(last_action,ensure_ascii=False,indent=2)+'\r\n\r\nPending operations: '+json.dumps(state['pending_operations'])+'\r\nBudget used: '+json.dumps(state['usage'])
    if state['task_display_truncated']:
        text+='\r\n[Task display shortened; original retained in Journal]'
    text+='\r\nHistory head: '+json.dumps(history_head)+'\r\nView captured: '+str(view_acquired_at)+'\r\nRecorded orientation view: '+str(orientation_view)
    return {'read_only':True,'source_identity':checked.identity,'state':state,'policy':policy,'state_text':text,'notes':notes,'more':more,
            **({'learned_context':learned_summary} if learning_context is not None else {}),
            **({'last_recovery_diagnostic':last_recovery_diagnostic} if last_recovery_diagnostic is not None else {}),
            **({'last_action_rejection':scope_rejections[-1]} if scope_rejections else {}),
            'next_sequence':notes[-1]['sequence'] if notes else after_sequence,'through_sequence':sequence,
            'qualification':'Journal event chain and checkpoint receipt checked; no history or Workspace opened'}


def main():
    try:
        request=json.loads(sys.stdin.buffer.read(4097))
        if set(request)-{'path','after_sequence','query','limit'} or 'path' not in request:
            raise ValueError('Explicit journal path required')
        result=snapshot(**request)
    except Exception as exc:
        result={'error':str(exc)}
    sys.stdout.buffer.write(json.dumps(result,ensure_ascii=False).encode('utf-8'))


if __name__=='__main__':
    main()
