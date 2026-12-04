"""Bounded read-only pages and admission-date enumeration over configured HISTORY."""
from contextlib import contextmanager
import base64
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time

@contextmanager
def _read_view(path):
    path=Path(path).resolve()
    if not path.is_file():
        raise FileNotFoundError('Configured HISTORY database is unavailable')
    deadline=time.monotonic()+5
    db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)
    try:
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
        yield db,deadline,path
    finally:
        db.close()

def _integer(value,low,high,label):
    if type(value) is not int or not low<=value<=high:
        raise ValueError(f'{label} must be an integer from {low} through {high}')

def _text(value,label,maximum):
    if not isinstance(value,str) or not value or len(value)>maximum or any(ord(c)<32 for c in value):
        raise ValueError(f'{label} must be nonempty bounded text')

def read_history_record(path,*,event_id,body_offset=0,body_limit=4000,if_sha256=None):
    """Page one exact extracted history-record JSON string, pinned by its SHA256."""
    _text(event_id,'event_id',256)
    _integer(body_offset,0,2**53-1,'body_offset')
    _integer(body_limit,1,8000,'body_limit')
    if if_sha256 is not None and (not isinstance(if_sha256,str) or not re.fullmatch('[0-9a-f]{64}',if_sha256)):
        raise ValueError('if_sha256 must be a lowercase SHA256')
    if body_offset and if_sha256 is None:
        raise ValueError('Later record pages require if_sha256 from the first page')
    with _read_view(path) as (db,deadline,_):
        rows=db.execute("""SELECT event_id,sequence_no,event_type,recorded_at,source_ref,
            COALESCE(json_extract(payload_json,'$.body.history_record'),json_extract(payload_json,'$.history_record'))
            FROM archive_event WHERE event_id=? LIMIT 2""",(event_id,)).fetchall()
        if not rows:
            return {'schema':'LUMEN-HISTORY-RECORD-PAGE-1','status':'NOT_FOUND','event_id':event_id,
                    'body':None,'continuation':None,'qualification':'No matching admitted event; no source capture was read.'}
        if len(rows)!=1:
            raise ValueError('Ambiguous event_id; record coverage cannot advance')
        event,seq,kind,date,source,raw=rows[0]
        if not isinstance(raw,str) or not isinstance(json.loads(raw),dict):
            raise ValueError('Event does not contain a valid HISTORY record object')
        digest=hashlib.sha256(raw.encode('utf-8')).hexdigest()
        if if_sha256 is not None and if_sha256!=digest:
            raise ValueError('Record changed; restart the read at offset zero')
        if body_offset>len(raw):
            raise ValueError('body_offset is beyond this record')
        end=min(body_offset+body_limit,len(raw))
        continuation=None if end==len(raw) else {'event_id':event,'body_offset':end,
                                                  'body_limit':body_limit,'if_sha256':digest}
        if time.monotonic()>deadline:
            raise TimeoutError('HISTORY record read exceeded five seconds')
        return {'schema':'LUMEN-HISTORY-RECORD-PAGE-1','status':'OK','event_id':event,'sequence':seq,
                'record_type':kind,'recorded_at':date,'source_ref':source,'content_sha256':digest,
                'body_offset':body_offset,'body_characters':len(raw),'returned_characters':end-body_offset,
                'body':raw[body_offset:end],'continuation':continuation,
                'qualification':'Exact JSON text of the admitted derived record, not original encounter/source-capture bytes. Character offsets; pin every later page to this hash.'}

def _utc(value,label):
    _text(value,label,64)
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})',value):
        raise ValueError(f'{label} must be an ISO datetime with explicit timezone and seconds')
    try:
        dt=datetime.fromisoformat(value.replace('Z','+00:00'))
        if dt.tzinfo is None or dt.utcoffset() is None:
            raise ValueError()
        dt=dt.astimezone(timezone.utc)
    except (ValueError,OverflowError):
        raise ValueError(f'{label} must be an ISO datetime with explicit timezone') from None
    return dt,dt.isoformat(timespec='microseconds')


def _head_binding(db,head):
    if not head:
        return hashlib.sha256(b'EMPTY_HISTORY_HEAD').hexdigest()
    columns={row[1] for row in db.execute('PRAGMA table_info(archive_event)')}
    hash_field='event_hash' if 'event_hash' in columns else 'NULL'
    rows=db.execute('SELECT event_id,sequence_no,'+hash_field+',event_type,recorded_at,source_ref,payload_json FROM archive_event WHERE sequence_no=? LIMIT 2',(head,)).fetchall()
    if len(rows)!=1:
        raise ValueError('Selected HISTORY head is missing or ambiguous')
    row=rows[0]
    identity=list(row[:3]) if row[2] else list(row)
    return hashlib.sha256(json.dumps(identity,ensure_ascii=False,separators=(',',':')).encode('utf-8')).hexdigest()

def _cursor_decode(value,binding,current_head):
    if not isinstance(value,str) or not 1<=len(value)<=2048:
        raise ValueError('Invalid listing cursor')
    try:
        obj=json.loads(base64.b64decode(value.encode('ascii'),altchars=b'-_',validate=True))
        if (not isinstance(obj,dict) or set(obj)!={'version','binding','head','after','anchor'}
            or type(obj['version']) is not int or obj['version']!=1 or obj['binding']!=binding
            or not isinstance(obj['anchor'],str) or not re.fullmatch('[0-9a-f]{64}',obj['anchor'])
            or type(obj['head']) is not int or type(obj['after']) is not int
            or not 0<=obj['after']<=obj['head']<=current_head):
            raise ValueError()
    except (ValueError,TypeError,UnicodeError,KeyError):
        raise ValueError('Invalid cursor or changed source/admission window') from None
    return obj

def list_history_entries(path,*,start_time,end_time,limit=25,cursor=None):
    """Enumerate admitted-event metadata for an explicit half-open UTC-aware range."""
    start,start_text=_utc(start_time,'start_time')
    end,end_text=_utc(end_time,'end_time')
    if start>=end:
        raise ValueError('start_time must precede end_time')
    _integer(limit,1,25,'limit')
    with _read_view(path) as (db,deadline,resolved):
        binding=hashlib.sha256(json.dumps([str(resolved),start_text,end_text],ensure_ascii=False).encode()).hexdigest()
        current=db.execute('SELECT COALESCE(MAX(sequence_no),0) FROM archive_event').fetchone()[0]
        pos=_cursor_decode(cursor,binding,current) if cursor is not None else {'head':current,'after':0}
        head=pos['head']
        anchor=_head_binding(db,head)
        if cursor is not None and pos['anchor']!=anchor:
            raise ValueError('Selected HISTORY head changed; restart the listing')
        def admitted_utc(value):
            if time.monotonic()>deadline:
                raise TimeoutError('HISTORY listing exceeded five seconds')
            try:
                return _utc(value,'recorded_at')[1]
            except (ValueError,TypeError):
                return None
        db.create_function('lumen_admitted_utc',1,admitted_utc)
        invalid=db.execute('SELECT COUNT(*) FROM archive_event WHERE sequence_no<=? AND lumen_admitted_utc(recorded_at) IS NULL',(head,)).fetchone()[0]
        rows=db.execute("""SELECT event_id,sequence_no,event_type,recorded_at,source_ref,
            COALESCE(json_extract(payload_json,'$.body.history_record'),json_extract(payload_json,'$.history_record'))
            FROM archive_event WHERE sequence_no>? AND sequence_no<=?
            AND lumen_admitted_utc(recorded_at)>=? AND lumen_admitted_utc(recorded_at)<?
            ORDER BY sequence_no ASC LIMIT ?""",(pos['after'],head,start_text,end_text,limit+1)).fetchall()
        has_more=len(rows)>limit
        entries=[]
        for event,seq,kind,date,source,raw in rows[:limit]:
            record=json.loads(raw) if raw else {}
            if not isinstance(record,dict):raise ValueError('Malformed HISTORY record in listing')
            fields=record.get('fields',{})
            if not isinstance(fields,dict):raise ValueError('Malformed HISTORY fields in listing')
            identity=next((fields[k] for k in ['Observation_ID','Decision_ID','Change_ID','Provenance_ID','Goal_ID','Source_ID']
                           if isinstance(fields.get(k),str)),None)
            summary=record.get('summary','')
            occurrence=fields.get('Date')
            entries.append({'event_id':event,'sequence':seq,'record_type':kind,'recorded_at':date,'source_ref':source,
                'record_identity':identity,'summary':summary[:500] if isinstance(summary,str) else None,
                'occurrence_date':occurrence[:256] if isinstance(occurrence,str) else None,
                'has_history_record':raw is not None})
            if time.monotonic()>deadline:raise TimeoutError('HISTORY listing exceeded five seconds')
        next_cursor=None
        if has_more:
            next_cursor=base64.urlsafe_b64encode(json.dumps({'version':1,'binding':binding,'head':head,
                'after':entries[-1]['sequence'],'anchor':anchor},separators=(',',':')).encode()).decode()
        return {'schema':'LUMEN-HISTORY-ADMISSION-LIST-1','status':'OK','date_basis':'ADMISSION_RECORDED_AT',
            'start_time':start_text,'end_time':end_text,'history_head_sequence':head,'history_head_binding':anchor,'entries':entries,
            'has_more':has_more,'next_cursor':next_cursor,'invalid_recorded_at_count':invalid,
            'date_coverage_complete':not has_more and invalid==0,
            'qualification':'Metadata enumeration of the configured admitted HISTORY at the bounded head. Encounter and nomination dates differ. Invalid admission dates cannot be assigned to a window; returned metadata is not body inspection. Appending entries after the bounded head requires a new listing.'}
