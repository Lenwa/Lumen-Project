"""Bounded attributed conversation scope over the existing committed cache.

Structural continuity hints, not a semantic relevance judge or new memory store.
"""
import copy,hashlib,json,re,html
from datetime import datetime
from pathlib import Path

def words(text):return re.findall(r'\w+',html.unescape(text).casefold())

def compile_conversation_scopes(envelopes):
    # Catalog commit order decides which authored handoff is the current hint;
    # timestamps remain visible and cannot grant a future/stale scope validity.
    latest={}
    for e in envelopes:
        h=e['handoff'];chat=h['source_chat_id']
        summary=h['summary'].encode()[:512].decode('utf-8',errors='ignore')
        latest[chat]={'chat_id':chat,'subject_key':h['subject_key'],'as_of':h['created_at'],
                      'names':list(dict.fromkeys([h['subject_key'],*h['related_subjects'][-16:]])),
                      'summary':summary,'source_ref':copy.deepcopy(e['handoff_ref'])}
    return list(latest.values())[-64:]

_GENERIC=set(words('ok okay yes no please thanks thank go ahead do it that this let lets try continue good great sounds fine sure girl reviewer operator look tell me what think want can could would you your we us our now next again right alright all just really make some something thing stuff get back start help talk about is are was be been have has will should did does done check finish finished close first up work ready for the a an and or if then before after step pass passes passed whether how with still held hold together remaining more same keep going'))
_GENERIC.update(words('s to those these changes change checkpoint repair stick'))
_GENERIC.update(words('item items use using through original inspect i my'))
_REFERENTIAL=set(words('approved approval agreed proceed hmm first second third fourth fifth one two three four five both either former latter other ones weakness weaknesses issue issues problem problems point points option options finding findings gap gaps limitation limitations fix address handle review consider particular specifically'))
_REFERENTIAL.update(words('approve accept accepted reject rejected decline declined choose chosen select selected prefer pick instead'))

def distinctive_words(text):
    from association_store import terms,content_terms
    excluded={term for word in _GENERIC for term in terms(word)}
    return [word for word in words(text) if set(content_terms(word))-excluded]

def needs_completed_context(prompt):
    from contextual_query import followup_kind
    if followup_kind(prompt):return True
    from lumen_core.investigation.orientation_query import STOP
    return not {word for word in set(words(prompt))-_GENERIC-_REFERENTIAL-STOP if not word.isdecimal()}

def recruitment_context(prompt,previous=None,*,activity_hint=None,now=None):
    """Query hints from the latest substantive completed request, never evidence."""
    empty={'query':'','basis':'NO_SUBSTANTIVE_CONTEXT','require_all_terms':False,'min_terms':0}
    from contextual_query import plan,followup_kind,CONTEXT_ONLY_KINDS
    if followup_kind(prompt):empty.update(subject_queries=[],context_plan=plan(prompt,None,now))
    if followup_kind(prompt) in CONTEXT_ONLY_KINDS:
        # A reviewed activity must not turn an acknowledgement or an unresolved
        # scheduling fragment into an unsolicited search. Exact context stays
        # available only after the same public-message integrity checks below.
        empty['query_policy']='CONTEXT_ONLY'
        activity_hint=None
    def hint(text,basis,turn=None):
        request=active_request(text)
        # Exact targeting must see the complete request, including later lines.
        target=' '.join(html.unescape(text).split())
        card=re.fullmatch(r'(?:(?:can|could|would|will) (?:you|we) )?(?:please )?(?:(?:open|read|show|find|revisit|look up) (?:me )?)?(?:(?:the )?(?:card|association) )?(A[1-9][0-9]*)(?:(?:, ?| )please)?[.!?]*',target,re.I)
        query=(card[1].upper() if card else ' '.join(distinctive_words(request)))[:6000]
        from association_store import content_terms
        size=len(content_terms(query));out={'query':query,'basis':basis,'require_all_terms':bool(query and size<=2),'min_terms':min(3,(size+1)//2)}
        if turn:out['turn_id']=turn
        return out
    if not needs_completed_context(prompt):return hint(prompt,'CURRENT_PROMPT')
    # Only the caller can supply this after checking current scope and plan
    # dependencies. Preserve its interpretation instead of extracting random
    # emphasized nouns from the last answer.
    if activity_hint and (not previous or previous.get('status') in (None,'AVAILABLE')):
        out=hint(activity_hint,'REVIEWED_ACTIVITY_HINT')
        if followup_kind(prompt):
            context=plan(prompt,previous,now)
            out.update(subject_queries=context['subject_queries'],context_plan=context)
        return out
    if previous and previous.get('reply',{}).get('complete') is True:
        reply=previous['reply'];ref=reply.get('ref',{})
        if ref.get('kind')=='PUBLIC_MESSAGE' and ref.get('role')=='assistant' and ref.get('turn_id')==previous.get('turn_id') and ref.get('message_sha256')==hashlib.sha256(reply.get('text','').encode()).hexdigest():
            out=hint(reply['text'],'COMPLETED_PUBLIC_REPLY',previous['turn_id'])
            if followup_kind(prompt):
                context=plan(prompt,previous,now)
                out.update(query=context['subject_queries'][0] if context['subject_queries'] else '',
                           subject_queries=context['subject_queries'],context_plan=context)
                size=len(out['query'].split());out.update(require_all_terms=bool(size),min_terms=size)
            if empty.get('query_policy'):out['query_policy']=empty['query_policy']
            return out
        return empty
    if previous and previous.get('status') not in (None,'AVAILABLE'):return empty
    if empty.get('query_policy'):return empty
    if activity_hint:return hint(activity_hint,'REVIEWED_ACTIVITY_HINT')
    if not previous:return empty
    now=datetime.now().astimezone()
    for prior in [previous,*list(reversed(previous.get('history',[])))[:3]]:
        try:age=(now-datetime.fromisoformat(prior['timestamp'].replace('Z','+00:00'))).total_seconds()
        except (KeyError,ValueError,TypeError,AttributeError):return empty
        if not 0<=age<86400:return empty
        if not needs_completed_context(prior['text']):return hint(prior['text'],'COMPLETED_REQUEST_CONTINUATION',prior['turn_id'])
    return empty

def scope_terms(text):
    """Context-only morphology; never changes saved graph/search identities."""
    from association_store import terms
    values=[w for w in distinctive_words(text) if w not in {'see','too','where','leaves'}]
    return set(terms(' '.join(w[:-3]+'y' if len(w)>4 and w.endswith('ies') else w for w in values)))

def without_purpose_clauses(text):
    # A subordinate future-purpose clause explains why an action matters; it
    # does not itself request those activities now. Keep later independent
    # sentences/requests and ordinary mixed imperatives available for matching.
    boundary=r'(?=[.;\n]|,\s*(?:but\b|and\s+then\b|also\b|(?:can|could|would|will)\s+(?:you|we|I)\b)|$)'
    return re.sub(r'\b(?:so(?:\s+that)?|in\s+order\s+that)\s+(?:I|we|you|they|he|she|it)\s+(?:can|could|may|might|will|would)\b[^.;\n]*?'+boundary,' ',text,flags=re.I)

def scope_redirection(text):
    return bool(re.search(r'\b(?:switch|return|go back|come back|instead|different|rather|leave|defer|park)\b',without_purpose_clauses(text),re.I))

def active_request(text):
    text=without_purpose_clauses(text)
    # Remove explicit deferrals before matching names, then honor the target
    # of an explicit directional switch. Unresolved mixed mentions stay unknown.
    text=re.sub(r'\b(?:leave|park|defer|set aside)\b[^.;\n]{0,200}?\b(?:for later|until later|until tomorrow|aside)\b',' ',text,flags=re.I)
    switch=re.search(r'\b(?:switch|return|go back|come back)\b[^.;\n]{0,160}?\b(?:back\s+)?to\s+(.+)',text,re.I)
    return switch.group(1) if switch else text

def _canonical(cache,text):
    tokens=set(words(text));matches=[]
    for s in cache.get('subjects',[]):
        label=set(words(s['subject_key']))-{'current','integration','review','source'}
        if label & tokens:matches.append(s['subject_key'])
    return matches

def resolve_conversation_scope(cache,chat_id,prompt,now,*,previous=None):
    result={'subject_keys':[],'basis':None,'source_refs':[]}
    present={s['subject_key'] for s in cache.get('subjects',[])};scopes=[]
    for s in cache.get('conversation_scopes',[]):
        if s.get('chat_id')!=chat_id or s.get('subject_key') not in present:continue
        try:age=(now-datetime.fromisoformat(s['as_of'].replace('Z','+00:00'))).total_seconds()
        except (ValueError,TypeError):continue
        if not 0<=age<86400:continue
        if s.get('source_ref',{}).get('kind')!='NOTE':continue
        scopes.append(s)
    def anchored(text):
        normalized=' '+' '.join(words(text))+' ';found=[]
        for s in scopes:
            if any(set(words(name))-_GENERIC and ' '+' '.join(words(name))+' ' in normalized for name in s['names']):found.append(s)
        return found
    def direct(text):
        focused=active_request(text);explicit=_canonical(cache,focused);matched=anchored(focused)
        keys=set(explicit)|{s['subject_key'] for s in matched}
        if len(keys)!=1 or len(matched)>1:return result
        if explicit:return dict(result,subject_keys=explicit,basis='CURRENT_SUBJECT_LABELS')
        return dict(result,subject_keys=[matched[0]['subject_key']],basis='COMMITTED_HANDOFF_ANCHOR',source_refs=[matched[0]['source_ref']])
    current=direct(prompt)
    if current['subject_keys']:return current
    focused=active_request(prompt)
    if len(set(_canonical(cache,focused))|{s['subject_key'] for s in anchored(focused)})>1:return result
    # Neutral continuation or substantial distinctive overlap with an actual
    # completed request can supply a structural anchor, never an old plan alone.
    if not previous:return result
    if previous.get('status') not in (None,'AVAILABLE'):return result
    if needs_completed_context(focused) and previous.get('reply',{}).get('complete') is True:
        reply=previous['reply'];chosen=direct(reply.get('text',''))
        if chosen['subject_keys']:
            chosen['basis']='COMPLETED_PUBLIC_REPLY';chosen['source_refs'].append(copy.deepcopy(reply['ref']));return chosen
    specific=not needs_completed_context(focused)
    if specific and scope_redirection(prompt):return result
    for prior in [previous,*list(reversed(previous.get('history',[])))[0:3]]:
        try:age=(now-datetime.fromisoformat(prior['timestamp'].replace('Z','+00:00'))).total_seconds()
        except (KeyError,ValueError,TypeError,AttributeError):return result
        if not 0<=age<86400:return result
        chosen=direct(prior['text'])
        if chosen['subject_keys']:
            if specific:
                from association_store import terms
                current_terms=set(terms(' '.join(distinctive_words(focused))))
                prior_terms=set(terms(' '.join(distinctive_words(prior['text']))))
                shared=current_terms&prior_terms
                if len(shared)<2 or len(shared)*2<len(current_terms):return result
            chosen['basis']='COMPLETED_CONTEXT_TERM_OVERLAP' if specific else 'COMPLETED_USER_CONTINUATION'
            chosen['source_refs'].append({'kind':'PUBLIC_MESSAGE','chat_id':chat_id,'turn_id':prior['turn_id'],'role':'user','message_sha256':hashlib.sha256(prior['text'].encode()).hexdigest()})
            return chosen
        if not needs_completed_context(prior['text']):return result
    return result

def last_completed_request(registry,chat_id):
    """Checked latest public context; never bypass a gap with a raw-row fallback."""
    from review_runtime import handoff_module
    source_reader=handoff_module('sources')
    # Preserve the caller's identity-mismatch error; the acquisition result
    # below otherwise carries gaps as data rather than inventing old context.
    source_reader._identity(registry,chat_id)
    exchange=source_reader.latest_public_exchange(registry,chat_id)
    result={'status':exchange['status'],'text':'','turn_id':exchange.get('turn_id'),
            'timestamp':exchange.get('timestamp'),'history':[],
            'gaps':copy.deepcopy(exchange.get('gaps',[])),
            'as_of_source_byte':exchange.get('as_of_source_byte')}
    if exchange['status']=='AVAILABLE':
        users=[r for r in exchange['records'] if r['ref']['role']=='user' and r['text'] and not r['text'].lstrip().startswith('<')]
        replies=[r for r in exchange['records'] if r['ref']['role']=='assistant']
        if users:
            user=users[-1];result.update(text=user['text'] if len(user['text'].encode())<=8000 else '',
                                        request_ref=copy.deepcopy(user['ref']))
        if replies:result['reply']=copy.deepcopy(replies[-1])
    return result
