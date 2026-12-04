"""Read registered public windows; cache derived offsets in the existing runtime.

No source bodies, watcher acknowledgments or reviewed coverage are persisted.
"""
import copy
import hashlib
import json
from pathlib import Path
from lumen_core.continuity_contract import all_refs, canonical, digest, validate_handoff, validate_registry
from lumen_core.native_source import open_source, resolve_source_path, source_stat, stream_stat
from lumen_core.native_public import MAX_MESSAGE_BYTES, MAX_PUBLIC_BYTES

MAX_SCAN_BYTES=128*1024*1024
# An older turn can outlive its recent public-row pointers. Reopen the exact
# original within a bounded acquisition budget, without truncation.
MAX_WINDOW_BYTES=64*1024*1024
META_KEYS=('id','cwd','timestamp','source','originator','cli_version','model_provider','parent_thread_id')


def _identity(registry,chat):
    from lumen_core.continuity_membership import registered_source
    source=registered_source(registry,chat);path=resolve_source_path(registry,chat,source)
    with open_source(path) as stream:
        raw=stream.readline(65537)
    if len(raw)>65536 or not raw.endswith(b'\n'):raise ValueError('Incomplete or oversized session identity')
    meta=json.loads(raw)
    if not isinstance(meta,dict) or meta.get('type')!='session_meta' or not isinstance(meta.get('payload'),dict):raise ValueError('Native session identity required')
    payload=meta['payload'];selected={key:payload.get(key) for key in META_KEYS}
    if (payload.get('id')!=chat or Path(payload.get('cwd','')).resolve()!=Path(source['cwd']).resolve()
            or payload.get('parent_thread_id')
            or hashlib.sha256(json.dumps(selected,sort_keys=True,ensure_ascii=False).encode('utf-8')).hexdigest()!=source['session_metadata_sha256']):
        raise ValueError('Registered session identity mismatch')
    return source,path


def _parse(raw,start,registry,chat):
    """Only return public roles; native completion is required for each closed window."""
    from lumen_core.continuity_membership import registered_source
    from lumen_core.native_public import inspect_record,skippable_prefix,MAX_RECORD_BYTES
    source=registered_source(registry,chat);active=None;opened=None;messages=[];ordinal=0;result={}
    offset=start;corrupt=False
    for line in raw.splitlines(keepends=True):
        line_start=offset;offset+=len(line)
        if not line.endswith(b'\n'):break
        # Oversized/malformed lines cannot become public evidence.
        if len(line)>MAX_RECORD_BYTES and skippable_prefix(line):continue
        try:
            if len(line)>MAX_RECORD_BYTES:raise ValueError('NATIVE_PUBLIC_RECORD_BOUND')
            record=inspect_record(line)
        except (ValueError,UnicodeDecodeError):
            if active:corrupt=True
            continue
        event=record['kind']
        if event=='task_started':
            turn=record.get('turn_id')
            if turn and turn!=active:
                active=turn;opened=line_start;messages=[];ordinal=0;corrupt=False
        elif event=='context':
            # A retained context record cannot establish an omitted native start.
            if active and record.get('turn_id')!=active:corrupt=True
        elif event=='task_complete':
            turn=record.get('turn_id')
            if active==turn and opened is not None:
                size=sum(len(m['text'].encode('utf-8')) for m in messages)
                if corrupt:
                    result[turn]=[{'gap':{'code':'PUBLIC_WINDOW_CORRUPT','turn_id':turn}}]
                elif (offset-opened>MAX_WINDOW_BYTES or size>MAX_PUBLIC_BYTES or len(messages)>16
                        or any(len(m['text'].encode('utf-8'))>MAX_MESSAGE_BYTES for m in messages)):
                    result[turn]=[{'gap':{'code':'PUBLIC_WINDOW_OVERSIZED','turn_id':turn}}]
                else:
                    window_digest=digest(messages)
                    result[turn]=[{'text':m['text'],'complete':True,'ref':{
                        'kind':'PUBLIC_MESSAGE','chat_id':chat,'source_host_id':registry['source_host_id'],
                        'transcript_path':source['transcript_path'],'turn_id':turn,'message_id':m['message_id'],
                        'role':m['role'],'message_sha256':hashlib.sha256(m['text'].encode('utf-8')).hexdigest(),
                        'window_sha256':window_digest,'turn_start_byte':opened,'turn_end_byte':offset}}
                        for m in messages]
                active=None;opened=None;messages=[]
        elif event=='public' and active:
            role=record['role'];text=record['text']
            ordinal+=1
            messages.append({'message_id':record.get('native_id') or f'{active}/{role}/{ordinal}',
                             'role':role,'text':text})
    return result


def _same_source(registry,chat,path,initial):
    """Recheck registered session and nonappend replacement after acquisition."""
    _,checked=_identity(registry,chat)
    if checked!=path:raise ValueError('NATIVE_SOURCE_LOCATION_CHANGED_DURING_READ')
    current=source_stat(path)
    if ((initial.st_dev,initial.st_ino)!=(current.st_dev,current.st_ino) or current.st_size<initial.st_size
            or current.st_size==initial.st_size and current.st_mtime_ns!=initial.st_mtime_ns
            or path.suffix=='.zst' and (current.st_mtime_ns!=initial.st_mtime_ns or current.compressed_bytes!=initial.compressed_bytes)):
        raise ValueError('NATIVE_SOURCE_CHANGED_DURING_READ')


def _tail(registry,chat):
    _,path=_identity(registry,chat)
    with open_source(path) as stream:
        end=stream.seek(0,2);start=max(0,end-MAX_SCAN_BYTES);stream.seek(start)
        if start:stream.readline(MAX_SCAN_BYTES);start=stream.tell()
        raw=stream.read(end-start)
    return _parse(raw,start,registry,chat)


def _known_windows(known_windows):
    """Normalize watcher/public reference pointers; they remain untrusted."""
    if known_windows is None:return {}
    if isinstance(known_windows,dict):
        known_windows=[dict(value,turn_id=key) for key,value in known_windows.items() if isinstance(value,dict)]
    if not isinstance(known_windows,list) or len(known_windows)>16384:raise ValueError('Bounded known native windows required')
    result={}
    for row in known_windows:
        if not isinstance(row,dict):continue
        turn=row.get('turn_id',row.get('id'))
        if not isinstance(turn,str):continue
        result[turn]={'turn_id':turn,'turn_start_byte':row.get('turn_start_byte',row.get('source_start_byte')),
                      'turn_end_byte':row.get('turn_end_byte',row.get('source_end_byte'))}
    return result


def _index_binding(registry, chat, source, path, basis):
    return {'chat_id':chat, 'source_host_id':registry['source_host_id'], 'transcript_path':str(path),
            'session_metadata_sha256':source['session_metadata_sha256'],
            'live_root':str(Path(registry['live_root']).resolve()), 'membership_basis':basis}


def latest_public_exchange(registry, chat_id):
    """Read a verified latest completed public exchange, without advancing state.

    A cached cursor or a <=2MiB original tail must continuously reach the
    observed source cut. An indexed maximum offset alone cannot prove latest.
    Exact row pointers permit public recovery across arbitrarily large private
    tool payloads; source/packet text limits remain unchanged.
    """
    from lumen_core.continuity_membership import delivery_decision, require_scope
    from lumen_core.native_source_index import read_index, index_path, _cursor, _scan, MAX_RECORD_BYTES
    from lumen_core.native_public import read_window
    result = dict(status='SOURCE_INDEX_PENDING', records=[], turn_id=None, timestamp=None, gaps=[], as_of_source_byte=None)
    def unavailable(status, code):
        return dict(result, status=status, records=[], turn_id=None, timestamp=None, gaps=[{'code':code}])
    try:
        registry = validate_registry(registry)
        scope = delivery_decision(registry, chat_id)
        require_scope(registry, chat_id, scope.get('basis'))
        source, path = _identity(registry, chat_id)
        initial = source_stat(path)
        end = initial.st_size
        result['as_of_source_byte'] = end
        binding = _index_binding(registry, chat_id, source, path, scope.get('basis'))
        cache = index_path(registry['runtime_path'], path, binding)
        state = None
        if cache.exists():
            try:state = read_index(path, cache, binding=binding)
            except ValueError as error:
                # A verified native relocation changes only the derived index
                # binding. Its bounded original tail remains independently
                # readable; a changed/invalid matching index still fails closed.
                if str(error) != 'NATIVE_SOURCE_INDEX_UNAVAILABLE':raise
        with open_source(path) as stream:
            header = stream.readline(MAX_RECORD_BYTES + 1)
            if not header.endswith(b'\n') or len(header) > MAX_RECORD_BYTES:
                raise ValueError('NATIVE_IDENTITY_INCOMPLETE_OR_OVERSIZED')
            if state and end - state['forward']['offset'] <= 2 * 1024 * 1024:
                state = copy.deepcopy(state)
                cursor = state['forward']
            else:
                begin = max(len(header), end - 2 * 1024 * 1024)
                stream.seek(begin - 1)
                aligned = begin == len(header) or stream.read(1) == b'\n'
                cursor = _cursor(begin, not aligned)
                state = dict(windows={}, public_windows={}, gap_count=0)
            _scan(stream, cursor, end, 2 * 1024 * 1024, state)
        require_scope(registry, chat_id, scope.get('basis'))
        _same_source(registry, chat_id, path, initial)
        if cursor['offset'] != end or cursor['skipping']:
            return unavailable('SOURCE_INDEX_PENDING', 'NATIVE_LATEST_SCAN_PENDING')
        completed = cursor.get('last_complete')
        if not completed:
            return unavailable('SOURCE_INDEX_PENDING', 'NATIVE_LATEST_COMPLETION_NOT_IN_VERIFIED_SUFFIX')
        uncertain = cursor.get('last_uncertain_byte')
        suffix_gap = uncertain is not None and uncertain >= completed['turn_end_byte']
        turn = completed['turn_id']
        if 'gap' in state['windows'].get(turn, {}):
            return unavailable('SOURCE_GAP', state['windows'][turn]['gap'])
        window = state['public_windows'].get(turn)
        if not window or window['turn_end_byte'] != completed['turn_end_byte']:
            return unavailable('SOURCE_INDEX_PENDING', 'NATIVE_LATEST_PUBLIC_POINTERS_PENDING')
        known_gaps=set(window.get('gaps',[]))
        if ((suffix_gap or (known_gaps and known_gaps<={'MALFORMED_STRUCTURAL_RECORD','OVERSIZED_STRUCTURAL_RECORD'}))
                and 0<end-window['turn_start_byte']<=MAX_WINDOW_BYTES):
            # A newer parser may recognize a former unknown native metadata
            # record. Recheck the entire bounded original window; never clear
            # a stored gap merely because its public row pointers still open.
            replay=dict(windows={},public_windows={},gap_count=0)
            replay_cursor=_cursor(window['turn_start_byte'])
            size=end-window['turn_start_byte']
            with open_source(path) as stream:_scan(stream,replay_cursor,end,size,replay)
            checked=replay['public_windows'].get(turn,{})
            if (replay_cursor['offset']==end and not replay_cursor['skipping']
                    and replay['gap_count']==0 and 'gap' not in replay['windows'].get(turn,{'gap':'MISSING'})
                    and replay_cursor.get('last_complete',{}).get('turn_id')==turn
                    and checked.get('turn_start_byte')==window['turn_start_byte']
                    and checked.get('turn_end_byte')==window['turn_end_byte'] and not checked.get('gaps')
                    and all(checked.get(k)==window.get(k) for k in ('turn_start_sha256','turn_end_sha256'))):
                window=checked;suffix_gap=False
                result['source_revalidation']={'status':'BOUNDED_ORIGINAL_REPLAY','read_bytes':size,'cache_changed':False}
        if suffix_gap:return unavailable('SOURCE_GAP', 'NATIVE_LATEST_STRUCTURAL_GAP')
        if window.get('gaps'):
            return dict(result, status='SOURCE_GAP', gaps=[{'code':code, 'turn_id':turn} for code in window['gaps']])
        records = read_window(path, window, chat_id=chat_id, source_host_id=registry['source_host_id'], transcript_path=source['transcript_path'])
        require_scope(registry, chat_id, scope.get('basis'))
        _same_source(registry, chat_id, path, initial)
        if not records:
            return unavailable('SOURCE_GAP', 'NATIVE_LATEST_NO_BOUNDED_PUBLIC_MESSAGES')
        return dict(result, status='AVAILABLE', records=records, turn_id=turn, timestamp=completed.get('timestamp'))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        return unavailable('SOURCE_GAP', str(error)[:160] or type(error).__name__)


def _indexed(registry,chat,turn_ids,known_windows=None):
    """Return exact public windows, with automatic resumable metadata progress."""
    from lumen_core.native_source_index import advance_index,index_path,read_index
    from lumen_core.native_public import read_window,window_read_bytes
    from lumen_core.continuity_membership import delivery_decision
    before=delivery_decision(registry,chat)
    if before['status'] not in ('ACTIVE','LEGACY'):raise ValueError('REVOKED_HELD:'+before['status'])
    def permitted():
        if delivery_decision(registry,chat,basis=before.get('basis'))['status'] not in ('ACTIVE','LEGACY'):
            raise ValueError('REVOKED_HELD:AFTER_ACQUISITION')
    source,path=_identity(registry,chat);initial=source_stat(path);found={};pointers=_known_windows(known_windows);read_bytes=0
    cached=None
    if pointers:
        binding=_index_binding(registry,chat,source,path,before.get('basis'))
        try:cached=read_index(path,index_path(registry['runtime_path'],path,binding),binding=binding)
        except (OSError,ValueError):pass  # A disposable cache never replaces the original route.
    for turn in turn_ids:
        ref=pointers.get(turn)
        if ref:
            public=(cached or {}).get('public_windows',{}).get(turn)
            if (public and not public.get('gaps') and all(ref.get(k) is None or public.get(k)==ref.get(k)
                    for k in ('turn_start_byte','turn_end_byte'))):
                # Verify exact public rows first instead of spending the batch
                # budget on already-indexed tool/image surroundings again.
                amount=window_read_bytes(public)
                if amount<=MAX_SCAN_BYTES-read_bytes:
                    read_bytes+=amount
                    try:found[turn]=read_window(path,public,chat_id=chat,source_host_id=registry['source_host_id'],transcript_path=source['transcript_path'])
                    except ValueError:pass
                    if turn in found:continue
            size=ref['turn_end_byte']-ref['turn_start_byte'] if type(ref['turn_end_byte']) is int and type(ref['turn_start_byte']) is int else MAX_SCAN_BYTES+1
            if 0<size<=MAX_WINDOW_BYTES and size<=MAX_SCAN_BYTES-read_bytes:
                read_bytes+=size
                records=_exact_window(registry,dict(ref,chat_id=chat))
                if records:found[turn]=records
    permitted()
    state=None
    if any(turn not in found for turn in turn_ids):
        binding={'chat_id':chat,'source_host_id':registry['source_host_id'],
                 'transcript_path':str(path),'session_metadata_sha256':source['session_metadata_sha256'],
                 'live_root':str(Path(registry['live_root']).resolve()),'membership_basis':before.get('basis')}
        state=advance_index(path,index_path(registry['runtime_path'],path,binding),binding=binding,
                            max_scan_bytes=MAX_SCAN_BYTES,permission_check=permitted,
                            probe_turn_ids=turn_ids,tail_scan_bytes=MAX_SCAN_BYTES)
        for turn in turn_ids:
            if turn in found:continue
            pointer=state['windows'].get(turn)
            if not pointer:continue
            if 'gap' in pointer:
                found[turn]=[{'gap':{'code':pointer['gap'],'turn_id':turn}}];continue
            size=pointer['turn_end_byte']-pointer['turn_start_byte']
            public=state.get('public_windows',{}).get(turn)
            if size>MAX_WINDOW_BYTES or (size>16*1024*1024 and public is not None and not public.get('gaps')):
                from lumen_core.native_public import read_window, window_read_bytes
                if not public:
                    found[turn]=[{'gap':{'code':'PUBLIC_ROW_POINTERS_NOT_RETAINED','turn_id':turn}}];continue
                if public.get('gaps'):
                    found[turn]=[{'gap':{'code':'PUBLIC_WINDOW_PARTIAL','turn_id':turn,'details':public['gaps']}}];continue
                amount=window_read_bytes(public)
                if amount>MAX_SCAN_BYTES-read_bytes:
                    found[turn]=[{'gap':{'code':'PUBLIC_WINDOW_READ_BUDGET_PENDING','turn_id':turn}}];continue
                read_bytes+=amount
                found[turn]=read_window(path,public,chat_id=chat,source_host_id=registry['source_host_id'],transcript_path=source['transcript_path'])
                continue
            if size>MAX_SCAN_BYTES-read_bytes:
                found[turn]=[{'gap':{'code':'PUBLIC_WINDOW_READ_BUDGET_PENDING','turn_id':turn}}];continue
            read_bytes+=size
            records=_exact_window(registry,dict(pointer,turn_id=turn,chat_id=chat))
            if records:found[turn]=records
    permitted();_same_source(registry,chat,path,initial)
    return found,state


def acquire_public_windows(registry,chat_id,turn_ids,*,known_windows=None):
    registry=validate_registry(registry)
    if (not isinstance(turn_ids,list) or len(turn_ids)>128 or any(not isinstance(t,str) or not t or len(t)>160 for t in turn_ids)
            or len(set(turn_ids))!=len(turn_ids)):raise ValueError('Bounded unique turn list required')
    found,state=_indexed(registry,chat_id,turn_ids,known_windows)
    result=[]
    for turn in turn_ids:
        code=('NATIVE_INDEX_CAPACITY_PENDING' if state and state['scan_status']=='CAPACITY_PENDING' else
              'NATIVE_INDEX_SCAN_PENDING' if state and state['scan_status']=='SCAN_PENDING' else 'MISSING_UNCOMPLETED_OR_OUTSIDE_BOUND')
        gap={'code':code,'turn_id':turn}
        if state:
            gap.update(source_bytes_remaining=state['source_bytes_remaining'],index_status=state['scan_status'])
            if state['gap_count']:gap.update(index_gap_count=state['gap_count'],last_index_gap=state.get('last_gap'))
        result.extend(found.get(turn) or [{'gap':gap}])
    return result


def registered_index_activity(registry,chat_id):
    """Checked source metadata for the existing index owner's service choice."""
    registry=validate_registry(registry)
    from lumen_core.continuity_membership import delivery_decision,require_scope,registered_source
    scope=delivery_decision(registry,chat_id);require_scope(registry,chat_id,scope.get('basis'))
    # This is a scheduling hint, not source acquisition. Never read every
    # transcript header merely to choose the single fully checked writer.
    source=registered_source(registry,chat_id);path=resolve_source_path(registry,chat_id,source);stat=source_stat(path)
    require_scope(registry,chat_id,scope.get('basis'))
    from lumen_core.native_source_index import index_path
    binding={'chat_id':chat_id,'source_host_id':registry['source_host_id'],'live_root':str(Path(registry['live_root']).resolve())}
    cache=index_path(registry['runtime_path'],path,binding)
    if cache.is_symlink():raise ValueError('NATIVE_INDEX_CACHE_CUSTODY')
    try:
        saved=cache.stat();cache_identity=[saved.st_size,saved.st_mtime_ns,saved.st_dev,saved.st_ino]
    except FileNotFoundError:cache_identity=None
    return {'source_bytes':stat.st_size,'source_mtime_ns':stat.st_mtime_ns,'index_cache':cache_identity,
            'source_binding_sha256':digest([str(path),source['session_metadata_sha256'],scope.get('basis'),stat.st_dev,stat.st_ino])}


def advance_registered_index(registry,chat_id,*,max_scan_bytes=8*1024*1024):
    """One model-free metadata step in the existing owner's ordinary tick.

    Uses the same cache as acquisition, but does no public-window expansion or
    tail probe. The compact receipt is progress, never source/review coverage.
    """
    registry=validate_registry(registry)
    from lumen_core.native_source_index import advance_index,index_path
    from lumen_core.continuity_membership import delivery_decision
    before=delivery_decision(registry,chat_id)
    if before['status'] not in ('ACTIVE','LEGACY'):raise ValueError('REVOKED_HELD:'+before['status'])
    def permitted():
        if delivery_decision(registry,chat_id,basis=before.get('basis'))['status'] not in ('ACTIVE','LEGACY'):
            raise ValueError('REVOKED_HELD:AFTER_ACQUISITION')
    source,path=_identity(registry,chat_id);initial=source_stat(path)
    binding={'chat_id':chat_id,'source_host_id':registry['source_host_id'],
             'transcript_path':str(path),'session_metadata_sha256':source['session_metadata_sha256'],
             'live_root':str(Path(registry['live_root']).resolve()),'membership_basis':before.get('basis')}
    state=advance_index(path,index_path(registry['runtime_path'],path,binding),binding=binding,
                        max_scan_bytes=max_scan_bytes,permission_check=permitted)
    permitted();_same_source(registry,chat_id,path,initial)
    return {'schema':'LUMEN-NATIVE-SOURCE-PROGRESS-1','chat_id':chat_id,'scan_status':state['scan_status'],
            'read_bytes':state['read_bytes'],'source_bytes_remaining':state['source_bytes_remaining'],
            'source_bytes':state['source_size'],'source_mtime_ns':state['mtime_ns'],
            'forward_bytes_remaining':max(0,state['source_size']-state['forward']['offset']),
            'latest_context_pending':not state['backfill_merged'] and state['forward'].get('last_complete') is None,
            'indexed_turns':len(state['windows']),'index_gap_count':state['gap_count'],'last_index_gap':state.get('last_gap'),
            'qualification':'Derived native delimiter offsets only; no public-body expansion, source coverage, acknowledgment, model call or publication.'}


def acquire_native_window(registry,chat_id,turn_id,*,known_windows=None,window_bytes=2*1024*1024,max_scan_bytes=MAX_SCAN_BYTES):
    """Registered old-turn route for hook/public observers, with current scope.

    Exact caller/watcher pointers take precedence. Otherwise one bounded index
    step finds a revalidated window, or reports resumable pending explicitly.
    Returns original filtered native rows, never an index coverage claim.
    """
    registry=validate_registry(registry)
    if not isinstance(turn_id,str) or not 0<len(turn_id)<=160:raise ValueError('Bounded native turn ID required')
    from lumen_core.native_source_index import advance_index,index_path
    from lumen_core.native_window import completed_window
    from lumen_core.continuity_membership import delivery_decision
    before=delivery_decision(registry,chat_id)
    if before['status'] not in ('ACTIVE','LEGACY'):raise ValueError('REVOKED_HELD:'+before['status'])
    def permitted():
        if delivery_decision(registry,chat_id,basis=before.get('basis'))['status'] not in ('ACTIVE','LEGACY'):
            raise ValueError('REVOKED_HELD:AFTER_ACQUISITION')
    source,path=_identity(registry,chat_id);initial=source_stat(path)
    pointer=_known_windows(known_windows).get(turn_id)
    if pointer:
        try:rows=completed_window(path,turn_id,window_bytes=window_bytes,max_scan_bytes=max_scan_bytes,turn_window=pointer)
        except ValueError:pass
        else:permitted();_same_source(registry,chat_id,path,initial);return rows
    permitted()
    binding={'chat_id':chat_id,'source_host_id':registry['source_host_id'],
             'transcript_path':str(path),'session_metadata_sha256':source['session_metadata_sha256'],
             'live_root':str(Path(registry['live_root']).resolve()),'membership_basis':before.get('basis')}
    state=advance_index(path,index_path(registry['runtime_path'],path,binding),binding=binding,
                        max_scan_bytes=min(MAX_SCAN_BYTES,8*1024*1024),permission_check=permitted,
                        probe_turn_ids=[turn_id],tail_scan_bytes=min(MAX_SCAN_BYTES,max_scan_bytes))
    pointer=state['windows'].get(turn_id)
    if not pointer or 'gap' in pointer:
        raise ValueError('COMPLETED_TURN_'+(pointer['gap'] if pointer else state['scan_status']))
    rows=completed_window(path,turn_id,window_bytes=window_bytes,max_scan_bytes=max_scan_bytes,turn_window=pointer)
    permitted();_same_source(registry,chat_id,path,initial);return rows


def _exact_window(registry,ref):
    chat=ref.get('chat_id');source,path=_identity(registry,chat)
    if 'message_start_byte' in ref:
        from lumen_core.native_public import read_reference
        from lumen_core.continuity_membership import delivery_decision,require_scope
        scope=delivery_decision(registry,chat);require_scope(registry,chat,scope.get('basis'))
        initial=source_stat(path)
        try:
            records=read_reference(path,ref,chat_id=chat,source_host_id=registry['source_host_id'],transcript_path=source['transcript_path'])
        except (OSError,ValueError,KeyError,TypeError,AttributeError):return []
        require_scope(registry,chat,scope.get('basis'));_same_source(registry,chat,path,initial)
        return records
    start,end=ref.get('turn_start_byte'),ref.get('turn_end_byte')
    if type(start) is not int or type(end) is not int or not 0<=start<end or end-start>MAX_WINDOW_BYTES:
        return []
    with open_source(path) as stream:
        initial=stream_stat(stream)
        if end>stream.seek(0,2):return []
        if start:
            stream.seek(start-1)
            if stream.read(1)!=b'\n':return []
        stream.seek(start);raw=stream.read(end-start)
    # A caller-chosen offset cannot omit the real start/completion delimiters.
    if not raw.endswith(b'\n'):return []
    try:
        first=json.loads(raw.splitlines()[0]);last=json.loads(raw.splitlines()[-1])
        if (first.get('type')!='event_msg' or first['payload'].get('turn_id')!=ref.get('turn_id')
                or first['payload'].get('type')!='task_started'
                or last.get('type')!='event_msg' or last['payload'].get('type')!='task_complete'
                or last['payload'].get('turn_id')!=ref['turn_id']):return []
    except (ValueError,KeyError,IndexError,AttributeError,TypeError):return []
    result=_parse(raw,start,registry,chat).get(ref['turn_id'],[])
    _same_source(registry,chat,path,initial)
    return result


def _waiting(snapshot,chat):
    """Accept explicit metadata lists, and the checker's per-chat queued records."""
    rows=snapshot.get('waiting',[])
    if isinstance(rows,list):
        for row in rows:
            if isinstance(row,dict) and row.get('chat_id')==chat and isinstance(row.get('turn_id'),str):yield row['turn_id']
    chats=snapshot.get('chats',{})
    state=chats.get(chat,{}) if isinstance(chats,dict) else {}
    for key in ('waiting','detections','pending'):
        rows=state.get(key,[])
        if isinstance(rows,list):
            for row in rows:
                if isinstance(row,dict) and isinstance(row.get('turn_id'),str):yield row['turn_id']
    threads=snapshot.get('threads',{})
    native=threads.get(chat,{}) if isinstance(threads,dict) else {}
    for key in ('waiting','pending'):
        for row in native.get(key,[]):
            if isinstance(row,dict) and isinstance(row.get('id'),str):yield row['id']


def verify_sources(handoff,registry,watcher_snapshot):
    registry=validate_registry(registry);handoff=validate_handoff(handoff,registry=registry)
    from lumen_core.continuity_membership import delivery_decision,require_scope
    scope=delivery_decision(registry,handoff['source_chat_id'])
    require_scope(registry,handoff['source_chat_id'],scope.get('basis'))
    accepted=[];gaps=list(handoff['coverage']['gaps']);verified_turns={};windows={}
    for ref in all_refs(handoff):
        okay=False
        try:
            if ref['kind']=='PUBLIC_MESSAGE':
                key=(ref['chat_id'],ref.get('turn_start_byte'),ref.get('turn_end_byte'),
                     ref.get('message_start_byte'),ref.get('message_end_byte'))
                if key not in windows:windows[key]=_exact_window(registry,ref)
                quotes=[clause['quote'] for item in handoff['claims']
                    for field,clauses in (item.get('continuation') or {}).items() if field!='schema'
                    for clause in clauses if clause['source_ref']==ref]
                okay=any(w.get('ref')==ref and all(quote in w.get('text','') for quote in quotes) for w in windows[key])
                if okay:verified_turns[ref['turn_id']]=ref['turn_start_byte']
            elif ref['kind']=='ARTIFACT_RECEIPT':
                registered=registry.get('registered_artifact_receipts',{}).get(ref.get('receipt_id'))
                if registered and registered['sha256']==ref.get('sha256'):
                    path=Path(registered['path'])
                    if path.stat().st_size<=MAX_WINDOW_BYTES:
                        okay=hashlib.sha256(path.read_bytes()).hexdigest()==registered['sha256']
        except (OSError,ValueError,KeyError,TypeError):okay=False
        if okay:accepted.append(ref)
        else:gaps.append({'code':'SOURCE_NOT_VERIFIED','ref':ref})
    coverage=handoff['coverage'];confirmed=[];last=-1
    for turn in coverage['completed_turn_ids']:
        offset=verified_turns.get(turn)
        if offset is None:gaps.append({'code':'COMPLETED_WINDOW_NOT_VERIFIED','turn_id':turn})
        elif offset<=last:raise ValueError('Completed turn IDs must follow native order')
        else:confirmed.append(turn);last=offset
    for turn in dict.fromkeys(_waiting(watcher_snapshot,handoff['source_chat_id'])):
        if turn not in confirmed:gaps.append({'code':'DETECTED_NOT_COVERED','turn_id':turn})
    require_scope(registry,handoff['source_chat_id'],scope.get('basis'))
    receipt=dict(schema='LUMEN-CONTINUITY-SOURCE-CHECK-1',handoff_sha256=digest(handoff),
                registry_sha256=digest(registry),accepted_refs=accepted,gaps=gaps,
                confirmed_turn_ids=confirmed,pending_turn_id=coverage['pending_turn_id'],
                producer_review_claim={'author':handoff['author'],'claim':coverage['producer_review_claim'],
                                       'qualification':'Attributed producer report; not proof of attention, use, truth or permission.'},
                qualification='Registered source custody only. Sparse coverage retains gaps; no watcher acknowledgment.')
    if 'hub_policy' in registry:receipt['membership_basis']=scope.get('basis')
    return receipt
