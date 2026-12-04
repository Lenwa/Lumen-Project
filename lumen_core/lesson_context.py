"""Pure scoped-lesson input/selection. No Workspace, HISTORY or transport access."""
from datetime import datetime, timezone
import hashlib
import json
import re

def encoded(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False)

def bounded_text(value, label, maximum):
    if not isinstance(value, str) or not value.strip() or len(value.encode('utf-8')) > maximum:
        raise ValueError(label + ' must be bounded nonblank text')
    return value

def validate_proposal(proposal):
    if not isinstance(proposal, dict) or set(proposal) != {'scope', 'cue_groups', 'guidance', 'reason', 'history_subject'}:
        raise ValueError('Lesson must match the proposal schema')
    bounded_text(proposal['scope'], 'scope', 100)
    bounded_text(proposal['guidance'], 'guidance', 1600)
    bounded_text(proposal['reason'], 'reason', 900)
    groups = proposal['cue_groups']
    if not isinstance(groups, list) or not 1 <= len(groups) <= 3:
        raise ValueError('One to three cue groups required; every group must match')
    for group in groups:
        if not isinstance(group, list) or not 1 <= len(group) <= 12:
            raise ValueError('Cue group must contain one to twelve alternatives')
        for cue in group:
            bounded_text(cue, 'cue', 80)
            if not cue.isprintable() or not any(c.isalnum() for c in cue):
                raise ValueError('Cues must be printable literal words or phrases')
    subject = proposal['history_subject']
    if subject is not None:
        bounded_text(subject, 'history_subject', 100)
        if not re.fullmatch(r'O-[A-Za-z0-9-]+', subject):
            raise ValueError('Optional History route must be an exact observation ID')

def matches(prompt, groups):
    return all(any(re.search(r'(?<!\w)' + re.escape(cue.casefold()) + r'(?!\w)', prompt.casefold())
                   for cue in group) for group in groups)

def utc_now():
    return datetime.now(timezone.utc).isoformat()

def _date(value):
    if not isinstance(value,str):raise ValueError('Timezone-qualified lesson date required')
    result=datetime.fromisoformat(value)
    if result.tzinfo is None:raise ValueError('Timezone-qualified lesson date required')
    return result

def skips_learning(prompt):
    normalized=prompt.casefold().replace('’',"'")
    return bool(re.search(r"\b(?:no[- ](?:memory|history)|(?:do not|don't|never)\s+"
        r"(?:use|retrieve|recall|load)\s+(?:(?:our|the|any|shared|saved|old|prior)\s+)*"
        r"(?:history|memory))\b",normalized))

def select_lessons(policy,prompt,*,at=None):
    if not prompt.strip() or skips_learning(prompt):return []
    now=_date(at or utc_now())
    return [lesson for lesson in policy['lessons']
        if _date(lesson['expires_at'])>now and matches(prompt,lesson['proposal']['cue_groups'])][-2:]

def _canonical(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)

def _sha(value):
    return hashlib.sha256(value).hexdigest()

def _hash(value):
    return isinstance(value,str) and bool(re.fullmatch('[a-f0-9]{64}',value))

def _validate_input(value):
    if not isinstance(value,dict) or set(value)!={'policy','selected_lessons'}:
        raise ValueError('learning_context requires exactly policy and selected_lessons')
    if len(_canonical(value).encode('utf-8'))>8192:raise ValueError('Learning input exceeds 8192 bytes')
    p=value['policy']
    if not isinstance(p,dict) or set(p)!={'store_id','note_id','revision','sha256'}:
        raise ValueError('Exact caller-attributed policy metadata required')
    for key in ('store_id','note_id'):bounded_text(p[key],key,200)
    if type(p['revision']) is not int or p['revision']<1 or not _hash(p['sha256']):
        raise ValueError('Policy revision/hash required')
    lessons=value['selected_lessons']
    if not isinstance(lessons,list) or len(lessons)>2:raise ValueError('At most two whole lessons required')
    scopes=set()
    for lesson in lessons:
        if not isinstance(lesson,dict) or set(lesson)!={'proposal','feedback','recorded_at','expires_at','submission_sha256','qualification'}:
            raise ValueError('Exact existing lesson shape required')
        validate_proposal(lesson['proposal'])
        scope=lesson['proposal']['scope']
        if scope in scopes:raise ValueError('Duplicate lesson scope')
        scopes.add(scope)
        f=lesson['feedback']
        if not isinstance(f,dict) or set(f)!={'feedback_id','author','text','source'}:raise ValueError('Attributed feedback required')
        for key,limit in (('feedback_id',200),('author',200),('text',8000),('source',1000)):
            bounded_text(f[key],key,limit)
        if _date(lesson['recorded_at'])>=_date(lesson['expires_at']):raise ValueError('Invalid lesson interval')
        if not _hash(lesson['submission_sha256']):raise ValueError('Original submission identity required')
        if lesson['qualification']!='MODEL_PROPOSED_EXTERNAL_POLICY; CALLER_ATTESTED_FEEDBACK; NON_AUTHORITATIVE':
            raise ValueError('Existing non-authoritative lesson qualification required')

def freeze_research_context(value,task,bound_at):
    _validate_input(value);_date(bound_at)
    raw=_canonical(value).encode('utf-8')
    return dict(schema='LUMEN-RESEARCH-LEARNING-1',input=json.loads(raw),input_sha256=_sha(raw),
        task_sha256=_sha(task.encode('utf-8')),bound_at=bound_at)

def validate_research_snapshot(snapshot,task):
    if (not isinstance(snapshot,dict) or set(snapshot)!={'schema','input','input_sha256','task_sha256','bound_at'}
            or snapshot!=freeze_research_context(snapshot['input'],task,snapshot['bound_at'])):
        raise ValueError('Corrupt learned-context custody')

def research_context_summary(snapshot):
    return dict(input_sha256=snapshot['input_sha256'],policy=snapshot['input']['policy'],
        bound_at=snapshot['bound_at'],recorded_lesson_count=len(snapshot['input']['selected_lessons']),
        source_qualification='CALLER_ATTRIBUTED_WORKSPACE_METADATA; NOT_INDEPENDENTLY_VERIFIED',
        authority='NON_AUTHORITATIVE')

def packet_learning_context(snapshot,task,at,*,instructions=()):
    now=_date(at)
    selected=select_lessons(dict(lessons=snapshot['input']['selected_lessons']),task,at=at)
    selected=[lesson for lesson in selected if _date(lesson['recorded_at'])<=now]
    opted_out=any(skips_learning(text) for text in instructions)
    if opted_out:selected=[]
    return dict(schema='LUMEN-RESEARCH-LEARNING-PACKET-1',**research_context_summary(snapshot),
        evaluated_at=at,selected_lessons=selected,
        status='SKIPPED_CURRENT_RETRIEVAL_REQUEST' if opted_out else 'ELIGIBLE' if selected else 'NO_ELIGIBLE_LESSONS',
        notice='Fallible scoped guidance. Current user instructions prevail. Not HISTORY, evidence, permission, '
               'support or proof of improvement. Literal cues can match incidental mentions; judge applicability. '
               'Check current progress; do not repeat completed work. No source policy reread on resume.')
