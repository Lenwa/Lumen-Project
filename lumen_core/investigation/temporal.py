"""Literal temporal qualification without inferring valid time or causation."""
from datetime import datetime
from contextlib import nullcontext
from .journal import encoded


def qualify_time(query,record,journal,*,connection=None):
    ref=record.get('ref')
    eligible=True
    gaps=[]
    if query.basis=='RECORDED_STATE':
        stamp=record.get('recorded_at')
        if query.recorded_before:
            if stamp is None:
                eligible=False
                gaps.append('RECORDED_TIME_UNKNOWN')
            else:
                value=datetime.fromisoformat(stamp.replace('Z','+00:00'))
                cut=datetime.fromisoformat(query.recorded_before.replace('Z','+00:00'))
                eligible=value>cut if query.question_class=='SINCE_CONTINUATION' else value<=cut
        if query.sequence_through is not None:
            seq=record.get('sequence_no')
            eligible=eligible and type(seq) is int and (seq>query.sequence_through if query.question_class=='SINCE_CONTINUATION' else seq<=query.sequence_through)
            if seq is None:
                gaps.append('SEQUENCE_UNKNOWN')
    else:
        # A TRM read already owns a verified Journal/index transaction. Reuse
        # that snapshot; standalone callers still open their own guarded read.
        with (nullcontext(connection) if connection is not None else journal.connection()) as db:
            cutoff=db.execute("SELECT sequence FROM journal_entry WHERE kind='DELIVERY_OBSERVED' AND json_extract(payload,'$.operation')=?",(query.invocation_id,)).fetchone()
            aggregate='max' if query.question_class=='SINCE_CONTINUATION' else 'min'
            obs=db.execute('SELECT '+aggregate+"(sequence) FROM observation WHERE ref=? AND role='CONTENT'",(encoded(ref),)).fetchone()
        eligible=cutoff is not None and obs is not None and obs[0] is not None and (obs[0]>cutoff[0] if query.question_class=='SINCE_CONTINUATION' else obs[0]<=cutoff[0])
        if not eligible:
            gaps.append('NO_OBSERVED_EXPOSURE_AT_INVOCATION')
    from ..event_dates import validate_filter,matches
    date_filter=(query.event_date_from,query.event_date_through,query.event_date_status)
    if validate_filter(*date_filter):
        metadata=record.get('event_date')
        if metadata is None:
            eligible=False;gaps.append('EVENT_DATE_UNAVAILABLE_FOR_SOURCE')
        else:eligible=eligible and matches(metadata,*date_filter)
    return {'question_class':query.question_class,'basis':query.basis,'eligible':eligible,'gaps':gaps,
            'recorded_at':record.get('recorded_at'),'occurred_at':record.get('occurred_at'),
            'valid_time':'UNKNOWN','causation':'NOT_INFERRED'}
