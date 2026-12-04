"""Rebuildable, explicit calendar-date projection; never writes admitted HISTORY."""
from datetime import date, datetime, timezone
import json
import re

VERSION = 1
STATUSES = ('KNOWN','UNKNOWN','INVALID','AMBIGUOUS','CONFLICT')

def _value(value):
    if value is None or value == '': return {'status':'UNKNOWN'}
    if not isinstance(value,str): return {'status':'INVALID'}
    raw=value.strip()
    if not raw: return {'status':'UNKNOWN'}
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}/\d{4}-\d{2}-\d{2}',raw):
        left,right=raw.split('/')
        a,b=_value(left),_value(right)
        if a['status']!='KNOWN' or b['status']!='KNOWN' or left>right: return {'status':'INVALID'}
        return dict(status='KNOWN',start_day=left,end_day=right,precision='DAY_RANGE')
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}',raw):
        try: date.fromisoformat(raw)
        except ValueError:return {'status':'INVALID'}
        return dict(status='KNOWN',start_day=raw,end_day=raw,precision='DAY')
    if re.match(r'^\d{4}-\d{2}-\d{2}T',raw):
        try:
            stamp=datetime.fromisoformat(raw.replace('Z','+00:00'))
            if stamp.tzinfo is None or stamp.utcoffset() is None:return {'status':'AMBIGUOUS'}
            return dict(status='KNOWN',start_day=stamp.date().isoformat(),end_day=stamp.date().isoformat(),
                        precision='TIMESTAMP',instant_utc=stamp.astimezone(timezone.utc).isoformat())
        except (ValueError,OverflowError):return {'status':'INVALID'}
    return {'status':'AMBIGUOUS'}

def project_date(fields,occurred_at=None):
    raw=fields.get('Date') if isinstance(fields,dict) else None
    reported=_value(raw);occurred=_value(occurred_at)
    result=dict(reported,source_field='history_record.fields.Date',original_value=raw,parser_version=VERSION)
    if occurred_at is not None:
        if occurred['status']!='KNOWN':
            result=dict(status='CONFLICT' if reported['status']=='KNOWN' else occurred['status'],
                        parser_version=VERSION,source_field='occurred_at',original_value=occurred_at)
        elif reported['status']=='UNKNOWN':
            result=dict(occurred,source_field='occurred_at',original_value=occurred_at,parser_version=VERSION)
        elif reported['status']!='KNOWN' or not reported['start_day']<=occurred['start_day']<=reported['end_day']:
            result=dict(status='CONFLICT',source_field='occurred_at + history_record.fields.Date',
                        original_value={'occurred_at':occurred_at,'Date':raw},parser_version=VERSION)
        else:
            result=dict(occurred,source_field='occurred_at',original_value=occurred_at,
                        reported_date=raw,parser_version=VERSION)
    result['qualification']='EXPLICIT_REPORTED_DATE; NOT_ADMISSION_TIME; NO_CAUSATION_INFERRED'
    return result

def validate_filter(start=None,end=None,status=None):
    for value in (start,end):
        if value is not None and (not isinstance(value,str) or re.fullmatch(r'\d{4}-\d{2}-\d{2}',value) is None or _value(value).get('precision')!='DAY'):
            raise ValueError('Event-date bounds require valid ISO YYYY-MM-DD calendar days')
    if start is not None and end is not None and start>end:raise ValueError('Event-date bounds are reversed')
    if status is not None and status not in STATUSES:raise ValueError('Unknown event-date status')
    if (start is not None or end is not None) and status not in (None,'KNOWN'):
        raise ValueError('Event-date bounds require KNOWN dates')
    return start is not None or end is not None or status is not None

def date_predicate(start=None,end=None,status=None):
    validate_filter(start,end,status)
    clauses=['status=?'];args=[status or 'KNOWN']
    if start is not None:clauses.append('end_day>=?');args.append(start)
    if end is not None:clauses.append('start_day<=?');args.append(end)
    return ' AND '.join(clauses),args

def matches(metadata,start=None,end=None,status=None):
    validate_filter(start,end,status)
    return (metadata['status']==(status or 'KNOWN') and
            (start is None or metadata.get('end_day','')>=start) and
            (end is None or metadata.get('start_day','9999')<=end))

def update_dates(db,head,source_path=None):
    """Owner-only transaction, incremental compact rows from verified base records."""
    db.execute('CREATE TABLE IF NOT EXISTS search_cache.history_event_date(event_id TEXT PRIMARY KEY,sequence_no INTEGER NOT NULL,source_sha256 TEXT NOT NULL,status TEXT NOT NULL,start_day TEXT,end_day TEXT,metadata TEXT NOT NULL)')
    db.execute('CREATE INDEX IF NOT EXISTS search_cache.history_event_date_range ON history_event_date(status,start_day,end_day,event_id)')
    db.execute('CREATE TABLE IF NOT EXISTS search_cache.history_event_date_meta(id INTEGER PRIMARY KEY CHECK(id=1),parser_version INTEGER NOT NULL,head INTEGER NOT NULL,source_path TEXT)')
    old=db.execute('SELECT parser_version FROM history_event_date_meta WHERE id=1').fetchone()
    if old and old[0]!=VERSION:raise ValueError('EVENT_DATE_INDEX_VERSION: owner migration required')
    changed=0
    rows=db.execute('SELECT b.event_id,b.sequence_no,b.record,b.body FROM history_base b LEFT JOIN history_event_date d ON d.event_id=b.event_id WHERE d.event_id IS NULL AND b.sequence_no<=? ORDER BY b.sequence_no',(head,))
    for ident,seq,record,body in rows:
        record,body=json.loads(record),json.loads(body)
        metadata=project_date(body.get('history_record',{}).get('fields',{}),record.get('occurred_at'))
        db.execute('INSERT INTO history_event_date VALUES(?,?,?,?,?,?,?)',(ident,seq,record['ref']['content_sha256'],metadata['status'],metadata.get('start_day'),metadata.get('end_day'),json.dumps(metadata,sort_keys=True,separators=(',',':'),ensure_ascii=False)))
        changed+=1
    if db.execute('SELECT count(*) FROM history_event_date WHERE sequence_no<=?',(head,)).fetchone()[0]!=head:
        raise ValueError('EVENT_DATE_INDEX_INCOMPLETE: prefix mismatch')
    db.execute('INSERT INTO history_event_date_meta VALUES(1,?,?,?) ON CONFLICT(id) DO UPDATE SET head=excluded.head,source_path=coalesce(excluded.source_path,source_path)',(VERSION,head,source_path))
    return changed

def require_dates(db,head,source_path=None):
    try: row=db.execute('SELECT parser_version,head,source_path FROM history_event_date_meta WHERE id=1').fetchone()
    except Exception as exc:raise ValueError('EVENT_DATE_INDEX_UNAVAILABLE: owner maintenance required') from exc
    if not row or row[0]!=VERSION or row[1]<head:raise ValueError('EVENT_DATE_INDEX_UNAVAILABLE: owner maintenance required')
    if source_path is not None and row[2]!=str(source_path):raise ValueError('EVENT_DATE_INDEX_SCOPE: different source')
    return row[1]
