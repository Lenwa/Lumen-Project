"""Explicit per-chat work checkpoints in the existing append-only Workspace journal.

Saved work is an attributed report. It does not supply new action permission,
authenticate an author, or turn an interrupted native turn into a completed one.
"""
import copy
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time
from uuid import UUID

SCHEMA='LUMEN-WORK-CHECKPOINT-1'
MARKER=SCHEMA+'\n'
TITLE=SCHEMA
TITLE_PREFIX=TITLE+' '
MAX_BODY=16384
MAX_METADATA=1024*1024
FIELDS={'schema','chat_id','objective','completed','remaining','next_action','references','previous_entry_id'}
QUALIFICATION='Explicitly saved, caller-attributed work report; completed and remaining work are reports, not current verification or fresh permission. Open retained owner routes before acting.'


def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def _text(value,name,limit):
    if not isinstance(value,str) or not value.strip() or len(value.encode('utf-8'))>limit:
        raise ValueError('CHECKPOINT_'+name.upper())
    return value


def _chat(value):
    _text(value,'chat_id',80)
    if not re.fullmatch(r'[A-Za-z0-9-]+',value) or value in {'workspace-connector','workspace-local','unknown'}:
        raise ValueError('CHECKPOINT_EXPLICIT_CHAT_REQUIRED')
    return value


def _entry_id(value):
    _text(value,'entry_id',200)
    if not re.fullmatch(r'J-[A-Za-z0-9-]+',value):raise ValueError('CHECKPOINT_JOURNAL_ID')
    return value


def _pairs(items):
    result={}
    for key,value in items:
        if key in result:raise ValueError('CHECKPOINT_DUPLICATE_FIELD')
        result[key]=value
    return result


def read_json(path,limit=MAX_BODY):
    """Bounded strict input, also used for the explicit local CLI request."""
    with Path(path).open('rb') as stream:raw=stream.read(limit+1)
    if len(raw)>limit:raise ValueError('CHECKPOINT_INPUT_SIZE')
    return json.loads(raw.decode('utf-8-sig'),object_pairs_hook=_pairs,
                      parse_constant=lambda _:(_ for _ in ()).throw(ValueError('CHECKPOINT_NONFINITE_JSON')))


def _reference(ref):
    # Retain original routes without opening them or claiming their contents.
    if not isinstance(ref,dict):raise ValueError('CHECKPOINT_REFERENCE')
    _text(ref.get('kind'),'reference_kind',80)
    if len(canonical(ref).encode('utf-8'))>2000:raise ValueError('CHECKPOINT_REFERENCE_SIZE')
    if any(key in ref for key in ('authority','grants_permission','verified')):
        raise ValueError('CHECKPOINT_REFERENCE_AUTHORITY')
    if ref['kind']=='NOTE':
        for key in ('store_id','object_id'):_text(ref.get(key),key,200)
        if type(ref.get('revision')) is not int or ref['revision']<1:raise ValueError('CHECKPOINT_NOTE_REVISION')
        if not isinstance(ref.get('content_sha256'),str) or not re.fullmatch('[0-9a-f]{64}',ref['content_sha256']):
            raise ValueError('CHECKPOINT_NOTE_DIGEST')
    elif ref['kind']=='JOURNAL':
        _text(ref.get('store_id'),'store_id',200);_entry_id(ref.get('object_id'))
    elif ref['kind'] in {'RECEIPT','LOCAL_ARTIFACT'}:
        _text(ref.get('path'),'receipt_path',1500)
        if not Path(ref['path']).is_absolute() or not isinstance(ref.get('sha256'),str) or not re.fullmatch('[0-9a-f]{64}',ref['sha256']):
            raise ValueError('CHECKPOINT_RECEIPT_ROUTE')


def validate_checkpoint(value):
    if not isinstance(value,dict) or set(value)!=FIELDS or value['schema']!=SCHEMA:
        raise ValueError('CHECKPOINT_SHAPE')
    _chat(value['chat_id']);_text(value['objective'],'objective',2000)
    for key in ('completed','remaining'):
        if not isinstance(value[key],list) or len(value[key])>16:raise ValueError('CHECKPOINT_'+key.upper())
        for item in value[key]:_text(item,key,2000)
    if value['next_action'] is not None:_text(value['next_action'],'next_action',2000)
    if value['remaining'] and value['next_action'] is None:raise ValueError('CHECKPOINT_NEXT_ACTION_REQUIRED')
    if value['previous_entry_id'] is not None:_entry_id(value['previous_entry_id'])
    if not isinstance(value['references'],list) or len(value['references'])>16:raise ValueError('CHECKPOINT_REFERENCES')
    for ref in value['references']:_reference(ref)
    if len((MARKER+canonical(value)).encode('utf-8'))>MAX_BODY:raise ValueError('CHECKPOINT_BODY_SIZE')
    return copy.deepcopy(value)


def prepare_checkpoint(document,*,operation_id,author):
    """Return ordinary journal append arguments; this function writes nothing."""
    value=validate_checkpoint(document)
    _text(operation_id,'operation_id',200);_text(author,'author',500)
    body=MARKER+canonical(value)
    title=TITLE_PREFIX+canonical({'previous_entry_id':value['previous_entry_id'],
                                 'body_sha256':hashlib.sha256(body.encode()).hexdigest()})
    _text(title,'title',500)
    return {'operation':'append','operation_id':operation_id,'author':author,'title':title,'body':body}


def _route(entry_id):
    return {'collection':'journal','operation':'get','entry_id':entry_id}


@contextmanager
def _read_budget(store):
    # Bound SQLite work as well as returned bytes. No index or journal migration
    # is needed; slow/full metadata acquisition remains a gap rather than a cut.
    with store.connection() as db:
        deadline=time.monotonic()+0.75
        db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
        try:yield db,deadline
        finally:db.set_progress_handler(None,0)


def _title_metadata(title):
    _text(title,'metadata_title',500)
    if not title.startswith(TITLE_PREFIX):raise ValueError('UNINDEXED_OR_LEGACY_TITLE')
    value=json.loads(title[len(TITLE_PREFIX):],object_pairs_hook=_pairs)
    if not isinstance(value,dict) or set(value)!={'previous_entry_id','body_sha256'}:
        raise ValueError('METADATA_SHAPE')
    if value['previous_entry_id'] is not None:_entry_id(value['previous_entry_id'])
    if not isinstance(value['body_sha256'],str) or not re.fullmatch('[0-9a-f]{64}',value['body_sha256']):
        raise ValueError('METADATA_DIGEST')
    return value


def read_checkpoint(store,chat_id,*,entry_id=None,max_entries=4096,max_bytes=MAX_BODY,
                    max_metadata_bytes=MAX_METADATA):
    """Select a head from all bounded same-chat metadata; open only its body.

    Historical title links are navigation, not verified historical body content.
    Their bodies remain explicitly NOT_OPENED. Acquisition overflow/timeouts and
    malformed metadata leave a gap, so no older competing head is discarded.
    Explicit entry selection reads one original report without asserting a
    unique current head. Timestamps never select between branches.
    """
    _chat(chat_id)
    if entry_id is not None:_entry_id(entry_id)
    if type(max_entries) is not int or not 1<=max_entries<=4096:raise ValueError('CHECKPOINT_CANDIDATE_BOUND')
    if type(max_bytes) is not int or not 128<=max_bytes<=65536:raise ValueError('CHECKPOINT_READ_BOUND')
    if type(max_metadata_bytes) is not int or not 128<=max_metadata_bytes<=MAX_METADATA:raise ValueError('CHECKPOINT_METADATA_BOUND')
    result={'status':'NOT_FOUND','chat_id':chat_id,'store_id':store.store_id,'qualification':QUALIFICATION}
    def gap(code,**details):return dict(result,status='SOURCE_GAP',gap=code,**details)
    try:
        with _read_budget(store) as (db,deadline):
            # Return metadata only, in bounded batches. Looking at title links
            # avoids a body/lifetime cap on otherwise ordinary long save chains.
            columns=('entry_id,chat_id,title,length(CAST(body AS BLOB)) AS body_bytes,'
                     'substr(body,1,?)=? AS has_marker')
            args=[len(MARKER),MARKER]
            if entry_id:
                query='SELECT '+columns+' FROM workspace_diary_entry WHERE entry_id=?';args.append(entry_id)
            else:
                query=('SELECT '+columns+' FROM workspace_diary_entry WHERE chat_id=? '
                    'AND (title=? OR substr(title,1,?)=? OR substr(body,1,?)=?) LIMIT ?')
                args.extend([chat_id,TITLE,len(TITLE_PREFIX),TITLE_PREFIX,len(MARKER),MARKER,max_entries+1])
            cursor=db.execute(query,args);entries={};metadata_bytes=0
            while True:
                rows=cursor.fetchmany(128)
                if not rows:break
                for row in rows:
                    if time.monotonic()>deadline:return gap('CHECKPOINT_QUERY_TIME_LIMIT')
                    if len(entries)>=max_entries:return gap('CHECKPOINT_CANDIDATE_OVERFLOW')
                    if row['chat_id']!=chat_id:return gap('CHECKPOINT_CHAT_MISMATCH',reader_route=_route(row['entry_id']))
                    metadata_bytes+=len(canonical(dict(row)).encode())
                    if metadata_bytes>max_metadata_bytes:return gap('CHECKPOINT_METADATA_OVERFLOW')
                    try:
                        metadata=_title_metadata(row['title'])
                        if not row['has_marker']:raise ValueError('BODY_MARKER_MISSING')
                    except (ValueError,TypeError,RecursionError) as error:
                        return gap('INVALID_CHECKPOINT_METADATA',detail=str(error),reader_route=_route(row['entry_id']))
                    entries[row['entry_id']]={'metadata':metadata,'body_bytes':row['body_bytes']}
            if not entries:return gap('CHECKPOINT_ENTRY_UNAVAILABLE',reader_route=_route(entry_id)) if entry_id else result
            if entry_id:selected=entry_id
            else:
                parents={}
                for ident,item in entries.items():
                    parent=item['metadata']['previous_entry_id']
                    if parent is not None and parent not in entries:
                        return gap('CHECKPOINT_PREDECESSOR_UNAVAILABLE',reader_route=_route(ident),predecessor_route=_route(parent))
                    parents[ident]=parent
                # Detect cycles even where another disconnected valid head exists.
                checked=set()
                for ident in parents:
                    if time.monotonic()>deadline:return gap('CHECKPOINT_QUERY_TIME_LIMIT')
                    chain=set();cursor=ident
                    while cursor is not None and cursor not in checked:
                        if cursor in chain:return gap('CHECKPOINT_PREDECESSOR_CYCLE')
                        chain.add(cursor);cursor=parents[cursor]
                    checked.update(chain)
                referenced={parent for parent in parents.values() if parent is not None}
                heads=[ident for ident in entries if ident not in referenced]
                if len(heads)!=1:
                    return dict(result,status='AMBIGUOUS',candidates=[{'entry_id':ident,'reader_route':_route(ident)} for ident in heads])
                selected=heads[0]
            if entries[selected]['body_bytes']>max_bytes:return gap('CHECKPOINT_BYTE_OVERFLOW',reader_route=_route(selected))
            entry=dict(db.execute('SELECT * FROM workspace_diary_entry WHERE entry_id=?',(selected,)).fetchone())
            metadata=entries[selected]['metadata'];body=entry['body']
            try:
                if hashlib.sha256(body.encode()).hexdigest()!=metadata['body_sha256']:
                    raise ValueError('BODY_DIGEST_MISMATCH')
                value=json.loads(body[len(MARKER):],object_pairs_hook=_pairs,
                    parse_constant=lambda _:(_ for _ in ()).throw(ValueError('NONFINITE_JSON')))
                value=validate_checkpoint(value)
                if value['chat_id']!=entry['chat_id']:raise ValueError('BODY_CHAT_MISMATCH')
                if value['previous_entry_id']!=metadata['previous_entry_id']:raise ValueError('PREDECESSOR_METADATA_MISMATCH')
                if entry.get('corrects_entry_id') is not None:raise ValueError('UNEXPECTED_CORRECTION')
            except (ValueError,TypeError,UnicodeError,RecursionError) as error:
                return gap('INVALID_CHECKPOINT',detail=str(error),reader_route=_route(selected))
    except (OSError,ValueError,sqlite3.Error):return gap('CHECKPOINT_SOURCE_UNAVAILABLE')
    body=entry['body']
    return dict(result,status='AVAILABLE',entry_id=selected,checkpoint=value,body=body,
                body_sha256=hashlib.sha256(body.encode('utf-8')).hexdigest(),reader_route=_route(selected),
                selection_basis='EXPLICIT_ENTRY' if entry_id else 'SAME_CHAT_TITLE_PREDECESSOR_METADATA',
                metadata_entries=len(entries),metadata_bytes=metadata_bytes,
                history={'body_status':'NOT_OPENED','body_count':len(entries)-1,
                         'utf8_bytes':sum(item['body_bytes'] for ident,item in entries.items() if ident!=selected),
                         'qualification':'Historical title links are navigation; historical body digests and content were not verified.'},
                provenance={key:entry[key] for key in ('author','principal','chat_id','invocation_id','recorded_at','clock_id','sync_status')})


def checkpoint_record(result,*,max_bytes=6000,include_body=True):
    """Expose the whole exact saved source, or an explicit route-only pointer."""
    if result.get('status')!='AVAILABLE':raise ValueError('CHECKPOINT_SOURCE_NOT_AVAILABLE')
    if type(max_bytes) is not int or not 768<=max_bytes<=32768:raise ValueError('CHECKPOINT_RECORD_BOUND')
    if type(include_body) is not bool:raise ValueError('CHECKPOINT_BODY_MODE')
    body=result['body'];size=len(body)
    record={'origin':'SAVED_WORK_CHECKPOINT','ref':{'store_kind':'WORKING_SOURCE','store_id':result['store_id'],
            'kind':'JOURNAL','object_id':result['entry_id'],'body_sha256':result['body_sha256'],
            'span_id':f'characters:0:{size}'},'reader_route':copy.deepcopy(result['reader_route']),
            'text':body,'text_sha256':result['body_sha256'],'source_complete':True,'next_offset':size,
            'total_characters':size,'qualification':QUALIFICATION}
    if include_body and len(canonical(record).encode())<=max_bytes:return record
    record.update(text='',text_sha256=hashlib.sha256(b'').hexdigest(),source_complete=False,next_offset=0,
                  qualification=('Saved work content omitted by byte limit. Open the exact journal route; no work state or permission is inferred.' if include_body else
                    'Latest same-chat saved-work navigation only; body not exposed and relevance not established. Open the exact journal route. Current conversation keeps its subject; saved work is not new permission.'))
    record['ref']['span_id']='characters:0:0'
    if len(canonical(record).encode())>max_bytes:raise ValueError('CHECKPOINT_POINTER_OVER_BUDGET')
    return record


def explicit_resume(prompt):
    """Conservative opt-in for a saved-work return, never a semantic classifier."""
    if not isinstance(prompt,str) or not prompt.strip() or len(prompt.encode())>8000:return False
    text=' '.join(prompt.casefold().replace('’',"'").split())
    if re.search(r"\b(?:do not|don't|never|stop)\s+(?:\w+\s+){0,2}(?:resume|continue|pick up)\b",text):return False
    if re.search(r'\b(?:switch|instead|different topic|rather than|move on to|return to|go back to)\b',text):return False
    pointer=r'(?:the |our |my )?(?:saved |last |work )*(?:checkpoint|handoff)'
    return bool(re.fullmatch(r'(?:please\s+|can (?:you|we)\s+|could (?:you|we)\s+|let(?:\'s| us)\s+)?'
        r'(?:resume(?: (?:from )?'+pointer+r'| (?:the |our |my )?(?:saved |interrupted |previous |last )?work|'
        r' where (?:we|you|i) left off| after (?:the |our )?interruption)?|'
        r'pick up where (?:we|you|i) left off|'
        r'keep going(?: for interrupted|,? (?:we |i |you |it )?got interrupted)|'
        r'continue (?:from '+pointer+r'|after (?:the |our )?interruption))'
        r'(?:,? please)?[.!?]*',text))


def bound_workspace(registry_path,chat_id):
    """Bind an explicit registry and eligible receiver; never initialize/migrate."""
    from .continuity_contract import validate_registry
    from .continuity_membership import delivery_decision,require_scope
    from .workspace_store import WorkspaceStore
    _chat(chat_id);reg=validate_registry(read_json(registry_path,65536))
    if reg['enabled'] is not True:raise ValueError('CHECKPOINT_DELIVERY_DISABLED')
    UUID(reg['workspace_store_id'])
    scope=delivery_decision(reg,chat_id);require_scope(reg,chat_id,scope.get('basis'))
    store=WorkspaceStore(reg['workspace_path'])
    if store.store_id!=reg['workspace_store_id'] or store.path!=Path(reg['workspace_path']).resolve():
        raise ValueError('CHECKPOINT_WORKSPACE_IDENTITY_MISMATCH')
    return reg,store,scope.get('basis')


def save_checkpoint(registry_path,chat_id,document,*,operation_id,author):
    """Save only this explicit document through the existing idempotent writer."""
    from .continuity_membership import require_scope
    from .controller_clock import HostClock
    from .workspace_controller_store import ControllerStore
    from .workspace_controller import WorkspaceController
    from .workspace_mcp import WorkspaceDispatcher
    request=prepare_checkpoint(document,operation_id=operation_id,author=author)
    if document['chat_id']!=chat_id:raise ValueError('CHECKPOINT_CHAT_MISMATCH')
    reg,ws,basis=bound_workspace(registry_path,chat_id)
    parent=document['previous_entry_id']
    if parent is not None and read_checkpoint(ws,chat_id,entry_id=parent)['status']!='AVAILABLE':
        raise ValueError('CHECKPOINT_PREDECESSOR_UNAVAILABLE')
    # The existing owner retains operation IDs, timestamping, append and replay.
    writer=WorkspaceDispatcher(WorkspaceController(ControllerStore(ws.path,ws.store_id,
        clock=HostClock(clock_id='work-checkpoint-host-utc'))),owner='lumen-work-checkpoint-local')
    require_scope(reg,chat_id,basis)
    receipt=writer.call('workspace_journal',request,metadata={'openai/session':chat_id})
    readback=read_checkpoint(ws,chat_id,entry_id=receipt['entry_id'])
    if readback.get('status')!='AVAILABLE' or readback['body']!=request['body']:
        raise ValueError('CHECKPOINT_READBACK_MISMATCH')
    after,again,after_basis=bound_workspace(registry_path,chat_id)
    if after!=reg or again.path!=ws.path or after_basis!=basis:raise ValueError('CHECKPOINT_SCOPE_CHANGED_AFTER_SAVE')
    require_scope(after,chat_id,basis)
    return {'status':'SAVED','entry_id':receipt['entry_id'],'store_id':ws.store_id,
            'operation_id':operation_id,'reader_route':readback['reader_route'],
            'readback_verified':True,'provenance':readback['provenance'],'qualification':QUALIFICATION}
