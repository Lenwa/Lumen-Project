"""Deterministic retrieval hints and explicit, source-bearing temporal links."""
from collections import defaultdict
from datetime import datetime,timezone
import json
import re

VERSION='lumen-research-4'
TEMPORAL_FIELDS={'Corrects_ID':'CORRECTS','Supersedes_ID':'SUPERSEDES',
                 'Revises_ID':'REVISES','Resolves_ID':'RESOLVES'}
ENTRY_IDS={'OBSERVATION':'Observation_ID','DECISION_REVISION':'Decision_ID',
           'GOAL_INTEREST':'Goal_ID','PROJECT_CHANGE':'Change_ID',
           'PROVENANCE':'Record_ID','SOURCE':'Source_ID'}
CONTENT_FIELDS={'OBSERVATION':('Observation','Context','Interpretation_or_Hypothesis'),
    'DECISION_REVISION':('New_State','Prior_State','Reason_or_Evidence'),
    'GOAL_INTEREST':('Current_Rationale','Origin','Status_Notes'),
    'PROJECT_CHANGE':('Change','Reason'),
    'PROVENANCE':('Current_Attribution','User_Contribution','Assistant_Contribution','Joint_Development_or_Endorsement'),
    'SOURCE':('File_Name','Evidence_Class','Role')}


def tokens(text):
    return set(re.findall(r'\w+',str(text).casefold()))


def entry_identity(history):
    history=history if isinstance(history,dict) else {}
    kind=history.get('record_type')
    field=ENTRY_IDS.get(kind) if isinstance(kind,str) else None
    fields=history.get('fields',{})
    value=fields.get(field) if isinstance(fields,dict) else None
    return field,value.strip() if isinstance(value,str) and value.strip() and not any(c.isspace() for c in value.strip()) else None


def metadata(history,occurred_at=None,*,typed_anchor=True):
    history=history if isinstance(history,dict) else {}
    fields=history.get('fields',{})
    fields=fields if isinstance(fields,dict) else {}
    kind=history.get('record_type')
    state=fields.get('State')
    state=state.strip().upper() if isinstance(state,str) else None
    priority=0; reasons=[]
    if kind=='DECISION_REVISION':
        priority=3; reasons.append('RECORDED_REVISION')
    elif kind=='GOAL_INTEREST' and state in ('OPEN','ACTIVE','UNRESOLVED','PENDING','DEFERRED'):
        priority=2; reasons.append('RECORDED_UNRESOLVED_GOAL')
    elif kind=='PROJECT_CHANGE':
        priority=1; reasons.append('RECORDED_PROJECT_CHANGE')
    event_time=None
    if isinstance(occurred_at,str):
        try:
            value=datetime.fromisoformat(occurred_at.replace('Z','+00:00'))
            if value.tzinfo is not None and value.utcoffset() is not None:
                event_time=value.astimezone(timezone.utc).isoformat()
        except ValueError:
            pass
    result={'schema':'LUMEN-SALIENCE-1','record_type':kind,
            'topic':str(fields.get('Topic',fields.get('Component','')))[:160],
            'trigger':str(fields.get('Retrieval_Trigger',''))[:160],
            'priority':priority,'reasons':reasons,'recorded_goal_state':state,
            'event_time':event_time,'time_basis':'OCCURRED_AT' if event_time else 'UNKNOWN',
            'reported_date':str(fields.get('Date',''))[:240],
            'qualification':'RETRIEVAL_HINT_NOT_CURRENT_STATE_OR_AUTHORITY'}
    if typed_anchor:
        field,ident=entry_identity(history)
        result.update(schema='LUMEN-SALIENCE-2',anchor_id=ident,anchor_id_field=field,
            anchor_basis='DECLARED_TYPED_HISTORY_ID' if ident else 'TYPED_ENTRY_WITHOUT_DECLARED_ID',
            content_fields=[key for key in CONTENT_FIELDS.get(kind,()) if isinstance(fields.get(key),str)],
            content_summary=str(history.get('summary',''))[:240])
    return result


def content_cues(record,hints):
    """Read already-retained typed text; never duplicate large bodies in hints."""
    text=record.get('text','')
    if not isinstance(text,str):
        return ''
    try:
        body=text.partition('\n')[2] if text.startswith('{"event_id":') else text
        history,_=json.JSONDecoder().raw_decode(body.lstrip())
        if isinstance(history,dict) and history.get('record_type')==hints.get('record_type'):
            fields=history.get('fields',{})
            if isinstance(fields,dict):
                return ' '.join(fields[key] for key in hints.get('content_fields',()) if isinstance(fields.get(key),str))
    except (ValueError,TypeError):
        pass
    # Context may contain only an exact excerpt, not a complete typed envelope.
    return text


def rank_key(record,query):
    """Stable relevance first, significance second, known event time third."""
    hints=record.get('salience',{})
    cues=(hints.get('topic','')+' '+hints.get('trigger','')).strip()
    if hints.get('schema')=='LUMEN-SALIENCE-2':
        cues+=' '+hints.get('content_summary','')+' '+content_cues(record,hints)
    overlap=len(tokens(query)&tokens(cues or record.get('text','')))
    when=hints.get('event_time')
    instant=datetime.fromisoformat(when).timestamp() if when else float('-inf')
    identity=record.get('ref',{}).get('object_id','')
    return (query not in record.get('identity_aliases',[]),-overlap,
            -hints.get('priority',0),-instant,identity)


def project_temporal_links(records,bodies):
    aliases=defaultdict(list)
    for r in records:
        if r['ref']['kind']=='archive_event':
            for alias in r.get('identity_aliases',[]):
                aliases[alias].append(r)
    for r in records:
        if r['ref']['kind']!='archive_event':
            continue
        body=bodies.get(r['ref']['object_id'],{})
        history=body.get('history_record',{})
        fields=history.get('fields',{}) if isinstance(history,dict) else {}
        if not isinstance(fields,dict):
            continue
        typed=r.get('salience',{}).get('schema')=='LUMEN-SALIENCE-2'
        links=history.get('temporal_links',{}) if typed else {}
        links=links if isinstance(links,dict) else {}
        for field,label in TEMPORAL_FIELDS.items():
            in_metadata=field in links
            alias=links[field] if in_metadata else fields.get(field)
            if not isinstance(alias,str) or not alias.strip():
                continue
            targets=aliases.get(alias.strip(),[])
            if len(targets)!=1:
                r.setdefault('relation_gaps',[]).append({'reason':'TEMPORAL_TARGET_AMBIGUOUS' if targets else 'TEMPORAL_TARGET_UNRESOLVED',
                                                       'field':field,'target_alias':alias[:160]})
                continue
            target=targets[0]
            if target['ref']==r['ref']:
                r.setdefault('relation_gaps',[]).append({'reason':'TEMPORAL_SELF_LINK','field':field})
                continue
            qualification={'authority':'NAVIGATION_ONLY','basis':'EXPLICIT_HISTORY_FIELD',
                'field':field,'target_alias':alias.strip(),'status':'REPORTED_RELATION_NOT_INDEPENDENTLY_VERIFIED',
                'scope':'ORIGINAL_RECORD_QUALIFICATIONS_APPLY','causation':'NOT_INFERRED'}
            if typed:
                qualification.update(source_anchor_id=r['salience'].get('anchor_id'),
                    target_anchor_id=target.get('salience',{}).get('anchor_id'),
                    location='HISTORY_RECORD_TEMPORAL_LINKS' if in_metadata else 'LEGACY_TYPED_FIELDS')
            r['relations'].append({'source':r['ref'],'target':target['ref'],'label':label,'origin':r['ref'],
                'qualification':qualification})
