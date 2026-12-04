"""Bounded read-only word retrieval over admitted HISTORY; no index changes."""
import base64
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from .history_lexical import LexicalQuery

RECORD_TYPES=('OBSERVATION','DECISION_REVISION','PROJECT_CHANGE','PROVENANCE','GOAL_INTEREST','SOURCE')


def search_history(path,query,*,record_type=None,limit=10,before_sequence=None,orientation=False,
                   navigation_path=None,search_context=None,match_mode='words',cursor=None,
                   event_date_from=None,event_date_through=None,event_date_status=None,event_date_library=None):
    from .event_dates import validate_filter,date_predicate,require_dates,project_date,matches
    date_filter=(event_date_from,event_date_through,event_date_status)
    date_active=validate_filter(*date_filter)
    if orientation and date_active:raise ValueError('Event-date filters use plain search; orientation keeps its existing bounded contract')
    requested_query=query
    date_only=date_active and query==''
    if date_only:query='*'
    if type(orientation) is not bool:raise ValueError('orientation must be a boolean')
    if not isinstance(query,str) or not query.strip() or len(query)>500:
        raise ValueError('query must be nonblank text up to 500 characters')
    if len(query.split())>20:raise ValueError('query may contain at most 20 whitespace-separated keywords')
    lexical=LexicalQuery(query,search_context,match_mode)
    if record_type is not None and record_type not in RECORD_TYPES:raise ValueError('record_type must be an advertised HISTORY record type')
    if type(limit) is not int or not 1<=limit<=25:raise ValueError('limit must be an integer from 1 through 25')
    if before_sequence is not None and (type(before_sequence) is not int or before_sequence<1):raise ValueError('before_sequence must be a positive integer')
    if before_sequence is not None and lexical.context is not None:
        raise ValueError('Context-ranked search uses next_cursor, not before_sequence')
    if orientation:
        if record_type is not None or before_sequence is not None or cursor is not None or match_mode!='words':
            raise ValueError('Orientation uses whole words and a current read view; omit record_type, before_sequence, cursor and substring mode')
        from .history_orientation import orient_history
        return orient_history(path,query,limit=limit,navigation_path=navigation_path,search_context=lexical.context)
    path=Path(path).resolve()
    binding_values=[str(path),query,lexical.context,match_mode,record_type]
    if date_active:binding_values.append(date_filter)
    binding=hashlib.sha256(json.dumps(binding_values,ensure_ascii=False).encode()).hexdigest()
    position=None
    if cursor is not None:
        try:
            if not isinstance(cursor,str) or len(cursor)>2048 or before_sequence is not None:raise ValueError()
            position=json.loads(base64.b64decode(cursor.encode('ascii'),altchars=b'-_',validate=True))
            if (not isinstance(position,dict) or set(position)!={'version','binding','head','score','sequence'} or type(position['version']) is not int or position['version']!=1
                    or position['binding']!=binding or any(type(position[k]) is not int or position[k]<1 for k in ['head','score','sequence'])
                    or position['sequence']>position['head']):raise ValueError()
        except (ValueError,TypeError,KeyError,UnicodeError):raise ValueError('Invalid cursor or changed query, context, source, type or mode') from None
    if not path.is_file():raise FileNotFoundError('The configured HISTORY database is unavailable')
    deadline=time.monotonic()+5
    def score(raw,event):
        if time.monotonic()>deadline:raise TimeoutError('HISTORY search exceeded five seconds')
        if date_only:return 1
        if raw is None:return 0
        from .investigation.salience import entry_identity
        record=json.loads(raw)
        return (1000 if lexical.context else 1) if query in (event,entry_identity(record)[1]) else lexical.score(record)
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
        db.create_function('lumen_word_score',2,score)
        current_head=db.execute('SELECT COALESCE(MAX(sequence_no),0) FROM archive_event').fetchone()[0]
        head=position['head'] if position else current_head
        if head>current_head:raise ValueError('Cursor head is no longer available')
        date_coverage=None
        if date_active:
            library=Path(event_date_library) if event_date_library is not None else path.parent/'controller-history/library/published'
            cache=library/'search-cache.db'
            if not cache.is_file():raise ValueError('EVENT_DATE_INDEX_UNAVAILABLE: owner maintenance required')
            db.execute('ATTACH DATABASE ? AS dates',(cache.resolve().as_uri()+'?mode=ro',))
            indexed_head=require_dates(db,0,str(path))
            if position and head>indexed_head:raise ValueError('EVENT_DATE_INDEX_UNAVAILABLE: retained search head missing')
            head=min(head,indexed_head)
            date_coverage=dict(indexed_head=indexed_head,search_head=head,live_head=current_head,
                               lag_events=max(0,current_head-indexed_head),range_semantics='INCLUSIVE_CALENDAR_DAY_OVERLAP; TIMESTAMPS_USE_SOURCE_OFFSET_DAY')
        where='sequence_no<=?';params=[head]
        if record_type is not None:where+=' AND event_type=?';params.append(record_type)
        if before_sequence is not None:where+=' AND sequence_no<?';params.append(before_sequence)
        if date_active:
            predicate,date_args=date_predicate(*date_filter)
            where+=' AND event_id IN (SELECT event_id FROM history_event_date WHERE '+predicate+' AND sequence_no<=?)'
            params.extend(date_args+[head])
        sql="""WITH matches AS MATERIALIZED (SELECT event_id,sequence_no,
            lumen_word_score(COALESCE(json_extract(payload_json,'$.body.history_record'),json_extract(payload_json,'$.history_record')),event_id) AS score
            FROM archive_event WHERE """+where+''') SELECT a.event_id,a.sequence_no,a.event_type,a.recorded_at,a.source_ref,
            COALESCE(json_extract(a.payload_json,'$.body.history_record'),json_extract(a.payload_json,'$.history_record')),m.score
            FROM matches m JOIN archive_event a ON a.event_id=m.event_id WHERE m.score>0'''
        if position:
            sql+=' AND (m.score<? OR (m.score=? AND m.sequence_no<?))'
            params.extend([position['score'],position['score'],position['sequence']])
        sql+=' ORDER BY m.score DESC,m.sequence_no DESC LIMIT ?';params.append(limit+1)
        fetched=list(db.execute(sql,params));has_more=len(fetched)>limit;rows=[]
        for event,seq,kind,date,source,raw,rank in fetched[:limit]:
            truncated=len(raw)>12000
            rows.append(dict(event_id=event,sequence=seq,record_type=kind,recorded_at=date,source_ref=source,
                history_record=None if truncated else json.loads(raw),record_excerpt=raw[:12000] if truncated else None,
                record_truncated=truncated,context_score=max(0,rank-1) if rank!=1000 else 0))
        if date_active:
            for item in rows:
                original=db.execute('SELECT payload_json,occurred_at FROM archive_event WHERE event_id=?',(item['event_id'],)).fetchone()
                payload=json.loads(original[0]);body=payload.get('body',payload)
                metadata=project_date(body.get('history_record',{}).get('fields',{}),original[1])
                saved=db.execute('SELECT metadata FROM history_event_date WHERE event_id=?',(item['event_id'],)).fetchone()
                if not saved or json.loads(saved[0])!=metadata or not matches(metadata,*date_filter):
                    raise ValueError('EVENT_DATE_CONTENT_MISMATCH')
                item['event_date']=metadata
        next_cursor=None
        if has_more:
            last=fetched[limit-1]
            next_cursor=base64.urlsafe_b64encode(json.dumps(dict(version=1,binding=binding,head=head,score=last[6],sequence=last[1]),separators=(',',':')).encode()).decode()
    result=dict(schema='LUMEN-HISTORY-SEARCH-EXPERIMENTAL-1',query=requested_query,scope='ADMITTED_HISTORY',
        match_mode='ALL_KEYWORDS_VALUES_'+('WHOLE_WORDS' if match_mode=='words' else 'CASE_INSENSITIVE_SUBSTRING'),
        search_context=lexical.context,ranking='EXACT_EVENT_THEN_CONTEXT_OVERLAP_THEN_NEWEST' if lexical.context else 'NEWEST_FIRST',history_head_sequence=head,
        results=rows,has_more=has_more,next_cursor=next_cursor,
        next_before_sequence=rows[-1]['sequence'] if has_more and lexical.context is None else None,
        notice=('Exact whole words without stemming; ' if match_mode=='words' else 'Explicit substring matching; ')+
        'context overlap is a caller-supplied ranking hint, not semantic verification. Use next_cursor unchanged for ranked paging; it bounds the head but is not a sealed research view. Historical records are not CURRENT truth.')

    if date_active:result['event_date_coverage']=date_coverage
    return result
