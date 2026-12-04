"""Bounded native-row extraction shared by review and delivery observers."""
from collections import deque
from itertools import chain
import json
import re
from .native_source import open_source


# Only this actual top-level native envelope is skippable without loading its
# payload. Text containing the same words inside a message cannot match.
_COMPACTION_HEADER=re.compile(rb'^\s*\{\s*(?:"timestamp"\s*:\s*"[^"\r\n]*"\s*,\s*)?(?:"ordinal"\s*:\s*[0-9]+\s*,\s*)?"type"\s*:\s*"compacted"\s*,\s*"payload"\s*:')


def _rows(stream,start,end,record_limit,*,aligned=False):
    """Yield exact complete rows, or None for oversized non-compaction data."""
    stream.seek(start)
    if start and not aligned:
        stream.seek(start-1)
        if stream.read(1)!=b'\n':
            while stream.tell()<end:
                part=stream.readline(min(65536,end-stream.tell()))
                if not part or part.endswith(b'\n'):break
    while stream.tell()<end:
        row=stream.readline(min(record_limit+1,end-stream.tell()))
        if not row:break
        oversize=len(row)>record_limit or not row.endswith(b'\n') and stream.tell()<end
        if oversize:
            is_compaction=bool(_COMPACTION_HEADER.match(row[:4096]))
            while not row.endswith(b'\n') and stream.tell()<end:
                row=stream.readline(min(65536,end-stream.tell()))
                if not row:break
            if not is_compaction:yield None
            continue
        yield row.rstrip(b'\r\n')


def completed_window(path,basis,*,window_bytes=2*1024*1024,max_scan_bytes=32*1024*1024,turn_window=None):
    """Retain bounded original rows through an exactly bound completed turn.

    At most max_scan_bytes physical bytes are scanned and window_bytes relevant
    row bytes retained. Native compaction payloads are skipped, never promoted
    from replacement-history text to observed messages. Unknown oversized rows
    break the binding; a later real task_started may establish another turn.
    """
    if not isinstance(basis,str) or not basis or type(window_bytes) is not int or type(max_scan_bytes) is not int or window_bytes<128 or max_scan_bytes<window_bytes:
        raise ValueError('COMPLETED_TURN_WINDOW_LIMIT')
    rows=deque();used=0;active=None;start_row=None
    with open_source(path) as stream:
        end=stream.seek(0,2);begin=max(0,end-max_scan_bytes)
        first=None
        if turn_window is not None:
            if not isinstance(turn_window,dict):raise ValueError('COMPLETED_TURN_INVALID_EXACT_WINDOW')
            begin,stop=turn_window.get('turn_start_byte'),turn_window.get('turn_end_byte')
            if (type(begin) is not int or type(stop) is not int or not 0<=begin<stop<=end
                    or stop-begin>max_scan_bytes):raise ValueError('COMPLETED_TURN_INVALID_EXACT_WINDOW')
            stream.seek(begin)
            if begin:
                stream.seek(begin-1)
                if stream.read(1)!=b'\n':raise ValueError('COMPLETED_TURN_INVALID_EXACT_WINDOW')
            first=stream.readline(min(window_bytes+1,stop-begin))
            try:
                marker=json.loads(first)
                if (not first.endswith(b'\n') or marker.get('type')!='event_msg'
                        or marker['payload'].get('type')!='task_started'
                        or marker['payload'].get('turn_id')!=basis):raise ValueError('COMPLETED_TURN_INVALID_EXACT_WINDOW')
            except (ValueError,TypeError,KeyError,AttributeError):raise ValueError('COMPLETED_TURN_INVALID_EXACT_WINDOW') from None
            # Reusing the verified row must retain _rows' raw-byte limit before
            # stripping its newline or assigning a retained start marker.
            if len(first)>window_bytes:raise ValueError('COMPLETED_TURN_NOT_IN_BOUNDED_TRANSCRIPT')
            end=stop
        iterator=(_rows(stream,begin,end,window_bytes) if first is None else
                  chain([first.rstrip(b'\r\n')],_rows(stream,stream.tell(),end,window_bytes,aligned=True)))
        for row in iterator:
            if row is None:
                rows.clear();used=0;active=None;start_row=None
                continue
            try:event=json.loads(row)
            except (ValueError,UnicodeError):
                # Malformed/truncated data cannot establish a continuous turn.
                rows.clear();used=0;active=None;start_row=None
                continue
            if not isinstance(event,dict):
                rows.clear();used=0;active=None;start_row=None
                continue
            if event.get('type')=='compacted':continue
            p=event.get('payload',{})
            if not isinstance(p,dict):
                rows.clear();used=0;active=None;start_row=None
                continue
            # Consumers need public messages/developer hook delivery and real
            # start/completion markers. Known tool/reasoning/telemetry records
            # must not evict those bindings or become returned working input.
            kind=event.get('type');sub=p.get('type')
            if (kind in ('token_usage_record','world_state','inter_agent_communication_metadata')
                    or kind=='event_msg' and sub not in ('task_started','task_complete')
                    or kind=='response_item' and sub in ('reasoning','function_call','function_call_output','custom_tool_call','custom_tool_call_output','agent_message')
                    or kind=='response_item' and sub=='message' and p.get('role')=='assistant' and p.get('phase') not in ('final_answer','final') and p.get('channel')!='final'):
                continue
            rows.append(row);used+=len(row)+1
            while used>window_bytes and rows:
                removed=rows.popleft();used-=len(removed)+1
                if removed is start_row:start_row=None
            if event.get('type')=='event_msg' and p.get('type')=='task_started':
                active=p.get('turn_id');start_row=row if active==basis else None
            if event.get('type')=='event_msg' and p.get('type')=='task_complete':
                if p.get('turn_id')==basis:
                    if active!=basis or start_row is None:
                        raise ValueError('COMPLETED_TURN_NOT_IN_BOUNDED_TRANSCRIPT')
                    if turn_window is not None and stream.tell()!=end:
                        raise ValueError('COMPLETED_TURN_INVALID_EXACT_WINDOW')
                    return list(rows)
                if p.get('turn_id')==active:active=None;start_row=None
    raise ValueError('COMPLETED_TURN_NOT_IN_BOUNDED_TRANSCRIPT')
