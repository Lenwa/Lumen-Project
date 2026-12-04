"""Disposable native turn offsets, with bounded resumable structural scans.

This is a derived reader cache, not reviewed source coverage or a memory store.
No message bodies are persisted. Every consumer must reopen and verify the exact
native start, completion and requested public bytes before trusting an offset.
"""
import copy
import hashlib
import json
from pathlib import Path

from .native_window import _COMPACTION_HEADER
from .native_public import inspect_record, skippable_prefix, descriptor, sha, MAX_RECORD_BYTES, MAX_MESSAGE_BYTES, MAX_PUBLIC_BYTES, MAX_MESSAGES
from .native_source import checked_path, open_source, stream_stat

SCHEMA = 'LUMEN-NATIVE-SOURCE-INDEX-3'
MAX_INDEX_BYTES = 8 * 1024 * 1024
MAX_TURNS = 16384
ANCHOR_BYTES = 4096
MAX_PUBLIC_WINDOWS = 1024


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def index_path(runtime, path, binding):
    path = checked_path(path)
    # One stable cache per registered chat, including across membership epochs
    # and source replacement. The full binding in the file invalidates progress;
    # an epoch change must not create another indefinitely retained active file.
    identity = {key:binding.get(key) for key in ('chat_id','source_host_id','live_root')}
    key = _sha(json.dumps(identity if identity['chat_id'] else [str(path),binding], sort_keys=True, ensure_ascii=False).encode())
    return checked_path(Path(runtime).absolute()) / 'native-source-index' / (key + '.json')


def _anchor(stream, offset):
    begin = max(0, offset - ANCHOR_BYTES)
    stream.seek(begin)
    return {'end': offset, 'sha256': _sha(stream.read(offset - begin))}


def _stamp(stat):
    return [stat.st_dev, stat.st_ino]


def _cursor(offset, skipping=False):
    return dict(offset=offset, skipping=skipping, active=None, last_complete=None,
                last_uncertain_byte=offset if skipping else None)


def _new(binding, stamp, header_sha256, header_end, end, budget):
    # Read recent metadata promptly, while backfilling from the real beginning.
    # The backfill includes the initial tail, so a turn crossing that boundary
    # is eventually observed with both native delimiters.
    begin = max(header_end, end - budget // 2)
    return dict(schema=SCHEMA, binding=binding, file_id=stamp, header_sha256=header_sha256,
                forward=_cursor(begin, begin != header_end), backfill=_cursor(header_end),
                backfill_end=end, backfill_merged=False, windows={}, public_windows={}, gap_count=0)


def _gap(state, code, offset, cursor=None):
    state['gap_count'] += 1
    state['last_gap'] = {'code': code, 'source_byte': offset}
    if cursor is not None:
        cursor['last_uncertain_byte'] = offset
        if cursor.get('active') is not None and code not in cursor['active']['gaps']:
            cursor['active']['gaps'].append(code)


def _complete(state, cursor, record, raw, begin, end):
    turn = record['turn_id']
    cursor['last_complete'] = {'turn_id': turn, 'turn_end_byte': end, 'timestamp': record.get('timestamp')}
    active = cursor['active']
    if not active or active['turn_id'] != turn:
        cursor['active'] = None
        return
    pointer = {'turn_start_byte': active['turn_start_byte'], 'turn_end_byte': end}
    old = state['windows'].get(turn)
    if old and old != pointer:
        state['windows'][turn] = {'gap': 'DUPLICATE_NATIVE_TURN_ID'}
        state['public_windows'].pop(turn, None)
    else:
        state['windows'][turn] = pointer
        window = {k: copy.deepcopy(active[k]) for k in ('turn_id', 'turn_start_byte', 'start_end_byte', 'turn_start_sha256', 'messages', 'gaps')}
        window.update(turn_end_byte=end, completion_start_byte=begin, turn_end_sha256=sha(raw), timestamp=record.get('timestamp'))
        state['public_windows'][turn] = window
        # Body-free recent pointers remain bounded. Published exact row refs are
        # self-contained and can still be reopened after this derived eviction.
        while len(state['public_windows']) > MAX_PUBLIC_WINDOWS:
            oldest = min(state['public_windows'], key=lambda t: state['public_windows'][t]['turn_end_byte'])
            del state['public_windows'][oldest]
    cursor['active'] = None


def _scan(stream, cursor, end, budget, state):
    """Consume <=budget bytes. Incomplete ordinary rows are never persisted."""
    read_bytes = 0
    stream.seek(cursor['offset'])
    record_limit = min(MAX_RECORD_BYTES, budget)
    while read_bytes < budget and stream.tell() < end:
        if len(state['windows']) >= MAX_TURNS:
            break
        begin = stream.tell()
        limit = min(record_limit + 1, budget - read_bytes, end - begin)
        raw = stream.readline(limit)
        read_bytes += len(raw)
        if not raw:
            break
        complete = raw.endswith(b'\n')
        if cursor['skipping']:
            cursor['offset'] = stream.tell()
            cursor['skipping'] = not complete
            continue
        if not complete:
            if len(raw) < record_limit and stream.tell() < end:
                # A remaining tick budget split a potentially ordinary row.
                # Retry that row next time rather than storing private text.
                stream.seek(begin)
                break
            if len(raw) <= record_limit and stream.tell() == end:
                # A native writer may still finish this row on append.
                stream.seek(begin)
                break
            cursor['offset'] = stream.tell()
            cursor['skipping'] = True
            if not (_COMPACTION_HEADER.match(raw[:4096]) or skippable_prefix(raw)):
                _gap(state, 'OVERSIZED_STRUCTURAL_RECORD', begin, cursor)
            continue
        cursor['offset'] = stream.tell()
        try:
            record = inspect_record(raw)
        except (ValueError, UnicodeError, RecursionError):
            _gap(state, 'MALFORMED_STRUCTURAL_RECORD', begin, cursor)
            continue
        kind = record['kind']
        if kind == 'task_started':
            turn = record['turn_id']
            active = cursor['active']
            if not active or active['turn_id'] != turn:
                cursor['active'] = dict(turn_id=turn, turn_start_byte=begin, start_end_byte=stream.tell(),
                                        turn_start_sha256=sha(raw), messages=[], public_bytes=0, gaps=[])
        elif kind == 'task_complete':
            _complete(state, cursor, record, raw, begin, stream.tell())
        elif kind == 'context' and cursor['active'] and record.get('turn_id') != cursor['active']['turn_id']:
            _gap(state, 'NATIVE_TURN_CONTEXT_MISMATCH', begin, cursor)
        elif kind == 'public' and cursor['active']:
            active = cursor['active']
            size = len(record['text'].encode())
            if size > MAX_MESSAGE_BYTES or active['public_bytes'] + size > MAX_PUBLIC_BYTES or len(active['messages']) >= MAX_MESSAGES:
                _gap(state, 'PUBLIC_WINDOW_OVERSIZED', begin, cursor)
            else:
                active['messages'].append(descriptor(record, raw, begin, stream.tell(), active['turn_id']))
                active['public_bytes'] += size
    return read_bytes


def _load(cache_path, binding):
    if not cache_path.exists():
        return None
    with cache_path.open('rb') as cache:
        raw = cache.read(MAX_INDEX_BYTES + 1)
    try:
        candidate = json.loads(raw) if len(raw) <= MAX_INDEX_BYTES else None
        if isinstance(candidate, dict) and candidate.get('schema') == SCHEMA and candidate.get('binding') == binding:
            return candidate
    except (ValueError, UnicodeError):
        pass
    return None


def _valid(state, stream, initial, header):
    try:
        header_end, end = len(header), initial.st_size
        return (state['file_id'] == _stamp(initial) and state['header_sha256'] == _sha(header)
                and type(state['source_size']) is int and header_end <= state['source_size'] <= end
                and (state['source_size'] < end or state['mtime_ns'] == initial.st_mtime_ns)
                and type(state['backfill_end']) is int and header_end <= state['backfill_end'] <= state['source_size']
                and type(state['backfill_merged']) is bool
                and isinstance(state['windows'], dict) and len(state['windows']) <= MAX_TURNS
                and isinstance(state['public_windows'], dict) and len(state['public_windows']) <= MAX_PUBLIC_WINDOWS
                and type(state['gap_count']) is int and state['gap_count'] >= 0
                and all(type(c['offset']) is int and header_end <= c['offset'] <= state['source_size']
                        and type(c['skipping']) is bool and 'last_complete' in c and 'last_uncertain_byte' in c
                        and (c['active'] is None or isinstance(c['active'], dict)
                             and isinstance(c['active']['turn_id'], str)
                             and type(c['active']['turn_start_byte']) is int
                             and header_end <= c['active']['turn_start_byte'] <= c['offset']
                             and isinstance(c['active']['messages'], list) and len(c['active']['messages']) <= MAX_MESSAGES
                             and isinstance(c['active']['gaps'], list))
                        for c in (state['forward'], state['backfill']))
                and isinstance(state['anchors'], list) and 1 <= len(state['anchors']) <= 3
                and all(type(a['end']) is int and header_end <= a['end'] <= state['source_size'] for a in state['anchors'])
                and all(_anchor(stream, anchor['end']) == anchor for anchor in state['anchors']))
    except (KeyError, TypeError, ValueError, OSError):
        return False


def read_index(path, cache_path, *, binding):
    """Read/validate an existing cache only; no directory, lock or cache writes."""
    path, cache_path = checked_path(path), checked_path(Path(cache_path).absolute())
    state = _load(cache_path, binding)
    if state is None:
        raise ValueError('NATIVE_SOURCE_INDEX_UNAVAILABLE')
    with open_source(path) as stream:
        initial = stream_stat(stream)
        header = stream.readline(MAX_RECORD_BYTES + 1)
        if len(header) > MAX_RECORD_BYTES or not header.endswith(b'\n') or not _valid(state, stream, initial, header):
            raise ValueError('NATIVE_SOURCE_INDEX_CHANGED_OR_INVALID')
    return state


def advance_index(path, cache_path, *, binding, max_scan_bytes=8 * 1024 * 1024, permission_check=None,
                  probe_turn_ids=None,tail_scan_bytes=0):
    """Advance a session-bound index, atomically, after a permission recheck.

    Permission is caller-owned; the callback must raise on a revoked/held basis.
    File identity, header, checkpoint anchors, shrink and nonappend modification
    invalidate cached offsets. Exact source reads still verify every pointer.
    """
    if type(max_scan_bytes) is not int or not 128 <= max_scan_bytes <= 128 * 1024 * 1024:
        raise ValueError('NATIVE_INDEX_SCAN_LIMIT')
    if (type(tail_scan_bytes) is not int or not 0<=tail_scan_bytes<=128*1024*1024
            or probe_turn_ids is not None and (not isinstance(probe_turn_ids,list) or len(probe_turn_ids)>MAX_TURNS
                or any(not isinstance(t,str) or not 0<len(t)<=160 for t in probe_turn_ids))):
        raise ValueError('NATIVE_INDEX_PROBE_LIMIT')
    if permission_check:
        permission_check()
    path = checked_path(path)
    cache_path = checked_path(Path(cache_path).absolute())
    from .continuity_store import InstanceLock
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    # Hold existing host custody through load, scan and replacement, so a
    # concurrent reader cannot replace newer progress with an older snapshot.
    lock=InstanceLock(cache_path.with_suffix('.lock'))
    try:lock.__enter__()
    except RuntimeError as error:raise ValueError('NATIVE_SOURCE_INDEX_BUSY') from error
    try:
        return _advance_index(path,cache_path,binding=binding,max_scan_bytes=max_scan_bytes,permission_check=permission_check,
                              probe_turn_ids=probe_turn_ids or [],tail_scan_bytes=tail_scan_bytes)
    finally:lock.__exit__(None,None,None)


def _advance_index(path, cache_path, *, binding, max_scan_bytes, permission_check,probe_turn_ids,tail_scan_bytes):
    state = _load(cache_path, binding)
    with open_source(path) as stream:
        initial = stream_stat(stream)
        end = initial.st_size
        header = stream.readline(MAX_RECORD_BYTES + 1)
        if len(header) > MAX_RECORD_BYTES or not header.endswith(b'\n'):
            raise ValueError('NATIVE_IDENTITY_INCOMPLETE_OR_OVERSIZED')
        header_end = len(header)
        if state and not _valid(state, stream, initial, header):
            state = None
        if state is None:
            state = _new(binding, _stamp(initial), _sha(header), header_end, end, max_scan_bytes)
        probed=state.setdefault('tail_probes',{})
        if not isinstance(probed,dict) or len(probed)>MAX_TURNS:probed=state['tail_probes']={}
        unprobed=[t for t in probe_turn_ids if t not in state['windows'] and t not in probed]
        tail_used=0;tail_cursor=None
        if tail_scan_bytes and unprobed and len(probed)<MAX_TURNS:
            begin=max(header_end,end-tail_scan_bytes)
            stream.seek(max(0,begin-1));aligned=begin==header_end or stream.read(1)==b'\n'
            tail_cursor=_cursor(begin, not aligned)
            tail_used=_scan(stream,tail_cursor,end,tail_scan_bytes,state)
            for turn in unprobed[:MAX_TURNS-len(probed)]:probed[turn]=end
        forward = state['forward']
        backfill = state['backfill']
        pending_backfill = not state['backfill_merged']
        forward_budget = max_scan_bytes // 2 if pending_backfill else max_scan_bytes
        used = _scan(stream, forward, end, forward_budget, state)
        if pending_backfill:
            # The initial cut can split a row. Backfill may finish that row in
            # later appended bytes, then hands over at its actual cursor. Any
            # append already seen by the unbound tail is replayed, not guessed.
            used += _scan(stream, backfill, end, max_scan_bytes - used, state)
            if backfill['offset'] >= state['backfill_end']:
                state['forward'] = forward = copy.deepcopy(backfill)
                state['backfill_merged'] = True
        if (tail_cursor and tail_cursor['offset']==end and forward['offset']==end
                and forward['active'] is None and tail_cursor['active'] is not None):
            forward['active']=copy.deepcopy(tail_cursor['active'])
            if tail_cursor.get('last_complete') and (not forward.get('last_complete') or
                    tail_cursor['last_complete']['turn_end_byte'] > forward['last_complete']['turn_end_byte']):
                forward['last_complete']=copy.deepcopy(tail_cursor['last_complete'])
                forward['last_uncertain_byte']=tail_cursor['last_uncertain_byte']
        state['structural_read_bytes']=used
        state['tail_probe_read_bytes']=tail_used
        state['read_bytes'] = used+tail_used
        state['source_size'] = end
        state['mtime_ns'] = initial.st_mtime_ns
        state['source_bytes_remaining'] = max(0, end - forward['offset']) + max(0, state['backfill_end'] - backfill['offset'])
        state['scan_status'] = ('CAPACITY_PENDING' if len(state['windows']) >= MAX_TURNS else
                                'SCAN_PENDING' if state['source_bytes_remaining'] else 'AT_RECORDED_END')
        state['anchors'] = [_anchor(stream, offset) for offset in sorted({header_end, forward['offset'], backfill['offset']})]
        final = stream_stat(stream)
        if (_stamp(final) != _stamp(initial) or final.st_size < end
                or final.st_size == end and final.st_mtime_ns != initial.st_mtime_ns
                or _stamp(path.stat()) != _stamp(initial)):
            raise ValueError('NATIVE_SOURCE_CHANGED_DURING_INDEX_READ')
    if permission_check:
        permission_check()
    # Match the existing atomic writer's bytes, including indentation/newline.
    # A compact-size check could publish an unreadable over-limit cache.
    encoded = (json.dumps(state,ensure_ascii=False,indent=2)+'\n').encode('utf-8')
    if len(encoded) > MAX_INDEX_BYTES:
        raise ValueError('NATIVE_INDEX_CAPACITY_PENDING')
    from .continuity_store import atomic_json
    atomic_json(cache_path, state)
    return state
