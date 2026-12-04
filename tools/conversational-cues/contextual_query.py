"""Small explicit retrieval plans over checked public context, without inference.

Reference detection is a navigation hint, not a semantic topic/intent verdict.
Unresolved context supplies no guessed global keyword query.
"""
import re
import html
import copy,hashlib,json
from datetime import datetime,timedelta

WRAPPERS=set('i we you our your my what how why which do does did have has about think thoughts opinion want please can could would tell me more explain any suggestions make list plan execute tackle proceed check look out it this that these those same changes change changed updated update revised revise yesterday today last night made the a an and or of to in on for with is are was were been now just option options first second third keep going got interrupted original propose proposed'.split())

CONTEXT_ONLY_KINDS={'ACKNOWLEDGEMENT','TEMPORAL_FRAGMENT'}

def context_only_kind(prompt):
 """Whole utterances only; these words remain searchable in named requests.

 This is a navigation policy, not acceptance/intent inference. Temporal
 fragments keep their possible referent without guessing an archive topic.
 """
 text=' '.join(html.unescape(prompt).casefold().replace('’',"'").split())
 if re.fullmatch(r"(?:well then|sounds good|fair enough|(?:that )?makes sense|"
     r"got it|understood|thanks|thank you|ok(?:ay)?|all right(?: then)?)[.!?]*",text):return 'ACKNOWLEDGEMENT'
 time=r'(?:morning|tomorrow|tonight|noon|this (?:evening|afternoon)|the morning)'
 if re.fullmatch(r'(?:what do you think[?!.]\s*)?'
     r'(?:(?:should|shall|can|could|do) we )?(?:just )?(?:wait|hold off)'
     r'(?: (?:until|till|for))? '+time+r'[.!?]*',text):return 'TEMPORAL_FRAGMENT'
 if re.fullmatch(r'(?:what|how) about '+time+r'[.!?]*',text):return 'TEMPORAL_FRAGMENT'
 return None

def _named_current_task(prompt,*,min_terms=2):
 """A stated action or subject survives a later local reference.

 This only recognizes explicit clauses; it does not resolve an implicit object
 or treat every noun in a follow-up as a new topic.
 """
 from association_store import content_terms
 from conversation_scope import _GENERIC,_REFERENTIAL
 text=html.unescape(prompt)
 if (re.search(r'\b(?:today|yesterday|last night)\b',text,re.I)
      and re.search(r'\b(?:we|changes?|made|did|happened)\b',text,re.I)):return False
 clauses=re.split(r'[.!?\n]|,\s*(?:then\s+)?|\band\s+then\s+',text,flags=re.I)
 for clause in clauses:
  clause=re.sub(r'^\s*(?:(?:ok(?:ay)?|reviewer|please)\b[,\s]*)+', '',clause,flags=re.I)
  clause=re.sub(r'^\s*(?:can|could|would|will)\s+(?:you|we)\s+(?:please\s+)?','',clause,flags=re.I)
  clause=' '.join(clause.split())
  action=re.match(r'^\s*(?:fix|repair|revise|compare|trace|build|inspect|investigate|check|test|replay|measure|update|review|explain)\s+(.+)',clause,re.I)
  local=False
  if not action:
   nominal=re.match(r'^(?:(?:how|why|when|where)\s+(?:do|does|did|can|could|would|should|will|is|are|was|were)|(?:can|could|would|should|will|does|do|did|is|are|was|were))\s+(.+)',clause,re.I)
   if nominal:
    if re.match(r'^(?:i|we|you|they|he|she|it|this|that|these|those)\b',nominal[1],re.I):continue
    if re.match(r'^(?:(?:the|our|my|your)\s+)?(?:previous|prior|earlier|above|last)\b',nominal[1],re.I):continue
    if re.search(r'\b(?:i|we|you)\s+(?:(?:just|already|previously)\s+)?(?:suggested|mentioned|discussed|recommended|said|showed|used|chose|made)\b',nominal[1],re.I):continue
    action=nominal
   else:
    action=re.match(r'^(?:i|we)\s+(?:need|want)\s+(.+)',clause,re.I)
    if action and re.match(r'^(?:to|how|why|whether|if)\b',action[1],re.I):continue
    if not action:
     state=re.match(r'^(.+?)\s+(?:is|are|was|were|has|have)\b.+',clause,re.I)
     if state:
      head=re.sub(r'^(?:the|a|an|our|my|your)\s+','',state[1],flags=re.I)
      head_words=re.findall(r'\w+',head.casefold())
      if (not head_words or head_words[0] in WRAPPERS|_GENERIC|_REFERENTIAL
          or head_words[0] in {'previous','prior','earlier','above','last'}
          or re.search(r'\b(?:i|we|you|they|he|she)\b',head,re.I)):continue
      action=re.match(r'^(.+)',clause)
   local=bool(action)
  if not action:continue
  obj=re.sub(r'^(?:(?:briefly|simply|clearly|again|in (?:more )?detail|in depth)\s+)+','',action[1].strip(),flags=re.I)
  indefinite=local and bool(re.match(r'^(?:a|an)\s+',obj,re.I))
  # A local antecedent must be introduced before the pronoun/comparative;
  # later words cannot make a leading "that result" into a named subject.
  if local:obj=re.split(r'\b(?:it|its|this|that|these|those|same|again)\b',obj,maxsplit=1,flags=re.I)[0]
  obj=re.sub(r'^(?:the|a|an|our|my|your)\s+','',obj,flags=re.I)
  if re.match(r'^(?:it|this|that|these|those|same|if|when|where|why|how|whether|what|which)\b',obj,re.I):continue
  if not indefinite and re.match(r'^(?:first|second|third)\b',obj,re.I):continue
  words=[w for w in re.findall(r'\w+',obj.casefold()) if w not in WRAPPERS|_GENERIC|_REFERENTIAL]
  count=len(content_terms(' '.join(words)))
  named=bool(re.search(r'\b[A-Z][A-Za-z0-9_]+\b|\d|`[^`]+`',obj))
  if count>=min_terms or (count and named):return True
 return False

def followup_kind(prompt):
 text=html.unescape(prompt).strip();lower=text.casefold()
 quiet=context_only_kind(text)
 if quiet:return quiet
 if re.search(r'\b(?:(?:switch(?:\s+gears)?|return|go back|come back)(?:\s+back)?\s+to|new topic|unrelated question|instead[,;:]?\s+(?:tell|talk|explain)\b)',lower):return None
 if _named_current_task(text):return None
 # Standalone continuation questions have no newly named object. Match the
 # whole request instead of making "else" and "see" global stop words.
 continuation=' '.join(lower.replace('’',"'").split())
 # Ordinal/list instructions refer to the current work, while an explicitly
 # named list or a subject following a colon keeps its ordinary current route.
 if re.fullmatch(r"(?:(?:ok(?:ay)?|reviewer|please)[,\s]+)*"
    r"(?:(?:go(?: for| on to| to)?|move on to|continue(?: with)?|tackle|do) )?"
    r"(?:the )?next(?: (?:item|step|one|task))?(?: on (?:the|our) list)?"
    r"(?: please)?[.!?]*",continuation):return 'CONTINUATION_REFERENCE'
 if re.match(r"^(?:and )?(?:what else|anything else|what(?:'s| is)? next|where were we)\b",continuation):
  target=re.search(r'\b(?:about|in|for|at)\s+([^.!?]+)',text,re.I)
  if target:
   nouns=re.findall(r'\w+',target[1])
   visual=re.search(r'\b(?:painting|photo|photograph|picture|image|drawing|sketch)\b',target[1],re.I)
   named=any((w[:1].isupper() and w.casefold() not in {'a','an','the','this','that','these','those','our','my','your','new'}) or any(c.isdigit() for c in w) for w in nouns)
   if visual or named:return None
 if re.fullmatch(r"(?:ok(?:ay)?[, ]+|and )?(?:"
    r"what else(?: (?:do|can|would) (?:you|we) (?:see|notice|suggest|have))?|"
    r"anything else|what(?:'s| is)? next(?: on (?:the|our) list)?|"
    r"where were we|what (?:do|should|can) we (?:do|tackle|try) next|"
    r"next on (?:the|our) list)[.!?]*",continuation):return 'CONTINUATION_REFERENCE'
 # An explicit subject introduced before a possessive is still the target:
 # "Tell me about Apollo 11 and its lunar module" is not a prior-topic cue.
 if re.search(r'\b(?:tell me about|talk about|explain|discuss)\s+(?!(?:this|that|these|those|it|how|why|what|whether|if|when|where)\b).+\band\s+its\b',lower):return None
 # A leading demonstrative does not erase an explicitly named new subject.
 if re.search(r'\b(?:this|that)\s+(?:painting|book|song|paper|model)\s+(?:by|called|named|is)\s+\S+',lower):return None
 # A named object of a new question is still its subject when a later clause
 # contains a pronoun. This is a structural navigation rule, not topic inference.
 introduced=re.sub(r'\b(explain|describe|define|discuss)\s+(?:(?:briefly|simply|clearly|again|in (?:more )?detail|in depth)\s+)+',r'\1 ',lower)
 if re.search(r'\b(?:explain|describe|define|discuss|tell me about|what (?:is|are)|how (?:do|does))\s+(?!(?:this|that|these|those|it|its|i|we|you|they|he|she|how|why|what|whether|if|when|where)\b)\w+',introduced):return None
 for question in re.finditer(r'\bhow (?:do|does|can|could|should) (?:i|we|you)\b([^.!?]*)',lower):
  if not re.search(r'\b(?:this|that|these|those|it|its|same|again)\b',question[1]):return None
 if re.search(r'\b(?:this|that|these|those|it|its|same)\b',lower):return 'REFERENCE'
 if re.search(r'\b(?:today|yesterday|last night)\b',lower) and re.search(r'\b(?:we|changes?|made|did|happened)\b',lower):return 'TEMPORAL_REFERENCE'
 tokens=re.findall(r'\w+',lower)
 if tokens and set(tokens)<=WRAPPERS:return 'PROCEDURAL_REFERENCE'
 if len(tokens)<=12 and re.match(r'^(?:and\s+)?(?:what about|how about|how does|what of)\s+the\b',lower):return 'POSSIBLE_REFERENCE'
 return None

def temporal_scope(prompt,now=None):
 # Quoted titles are not temporal adverbs (e.g. the song "Yesterday").
 text=re.sub(r'"[^"]*"|“[^”]*”', '',prompt).casefold()
 match=re.search(r'\b(yesterday|today|last night)\b',text)
 if not match:return None
 now=now or datetime.now().astimezone()
 if now.tzinfo is None:raise ValueError('Context query needs qualified local time')
 day=now.date()-timedelta(days=match[1]!='today')
 return {'phrase':match[1],'date':day.isoformat(),'reference_time':now.isoformat(),
         'qualification':'Requested day relative to supplied/local clock; saved-revision date is distinct from encounter date or History admission.'}

def _subject(text):
 from lumen_core.investigation.orientation_query import STOP,SCAFFOLD
 from conversation_scope import _GENERIC,_REFERENTIAL
 from association_store import content_terms
 values=[w for w in re.findall(r'\w+',html.unescape(text).casefold()) if w not in WRAPPERS|STOP|SCAFFOLD|_GENERIC|_REFERENTIAL and not w.isdecimal() and content_terms(w)]
 return ' '.join(dict.fromkeys(values)) if 1<=len(values)<=5 else ''

def _reply_subject_phrases(text):
 """Read structural labels, not arbitrary emphasized examples in a sentence."""
 from lumen_core.investigation.orientation_query import STOP,SCAFFOLD
 from conversation_scope import _GENERIC,_REFERENTIAL
 wrappers=WRAPPERS|STOP|SCAFFOLD|_GENERIC|_REFERENTIAL
 visible=[];fenced=False
 for line in text.splitlines():
  if re.match(r'^\s*(```|~~~)',line):fenced=not fenced;continue
  if fenced or re.match(r'^\s*>',line):continue
  visible.append(line)
 listed=any(re.match(r'^\s*(?:[-+*]|\d+[.)])\s+\*\*',line) for line in visible)
 result=[]
 for line in visible:
  heading=re.match(r'^#{1,6}\s+(.+)',line)
  if heading:
   phrase=heading[1].replace('**','')
   if _subject_label(phrase):result.append(phrase)
   continue
  if listed and not re.match(r'^\s*(?:[-+*]|\d+[.)])\s+',line):continue
  code=[m.span() for m in re.finditer(r'(`+).*?\1',line)]
  for match in re.finditer(r'\*\*([^*\n]{2,100})\*\*',line):
   if any(a<=match.start()<b for a,b in code):continue
   phrase=match[1]
   if not _subject_label(phrase):continue
   prefix=re.sub(r'\*\*[^*\n]*\*\*','',line[:match.start()])
   prefix=re.split(r'(?<=[.!?])\s+',prefix)[-1]
   prefix=re.sub(r'^\s*(?:[-+*]|\d+[.)])\s*','',prefix)
   if any(w not in wrappers for w in re.findall(r'\w+',prefix.casefold())):continue
   result.append(phrase)
 return result

def _subject_label(phrase):
 """Formatting alone cannot promote quotations or complete sentences."""
 text=phrase.strip()
 if not text or text[0] in '\"\'“‘`':return False
 # Preserve internal dots in filenames/model names and leading .NET. Reject
 # sentence punctuation and common clause markers even without punctuation.
 if re.search(r'[!?]|\.(?:\s|$)',text):return False
 if re.search(r'\b(?:i|we|you|it|they|he|she|my|your|our|their|is|are|was|were|has|have|had|will|would|should|could|must)\b',text,re.I):return False
 return True

def subject_query_labels(keys):
 """Opaque conversation addresses are not semantic search phrases."""
 labels=[]
 for key in keys:
  if re.fullmatch(r'conversation-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}',key,re.I):continue
  label=' '.join(w for w in re.findall(r'\w+',key.replace('-',' ')) if w not in ('current','conversation'))
  if label and len(label.split())<=5 and label not in labels:labels.append(label)
 return labels[:3]

def plan(prompt,previous,now=None):
 result={'kind':followup_kind(prompt),'subject_queries':[],'focus':prompt[:600],
         'temporal_scope':temporal_scope(prompt,now),'context_status':'UNRESOLVED'}
 if result['kind'] in CONTEXT_ONLY_KINDS:result['search_status']='NOT_REQUESTED'
 if not previous or previous.get('status') not in (None,'AVAILABLE') or not previous.get('reply'):return result
 text=previous['reply'].get('text','')
 if result['kind'] in CONTEXT_ONLY_KINDS:
  result.update(context_status='CHECKED_PUBLIC_CONTEXT',context_turn_id=previous.get('turn_id'),
                search_status='NOT_REQUESTED',qualification='Checked public context only; no archive subject or approval inferred.')
  return result
 # Exact authored headings/emphasis are candidate subject phrases, not an
 # inferred summary. A long unstructured answer remains available as context.
 phrases=_reply_subject_phrases(text)
 if not phrases:
  # A compact prior request/topic can supply a subject. Plain conversation
  # remains exact context; chopping its sentences into guesses creates noise.
  prior=previous.get('text','').strip()
  question=(bool(re.match(r'^(?:what|how|why|which|when|where|can|could|would|is|are|tell|show|find)\b',prior,re.I))
            and not prior.endswith('!') and not re.match(r'^what\s+(?:a|an)\b',prior,re.I))
  label=(len(re.findall(r'\w+',prior))<=6 and not re.search(r'[.!?](?:\s|$)',prior)
         and not re.match(r'^(?:i|we|you|it|this|that|these|those|they|thanks|thank|yes|no|haha|lol)\b',prior,re.I)
         and not re.search(r'\b(?:sounds|looks|feels|seems|like)\b',prior,re.I))
  phrases=[prior] if not followup_kind(prior) and (question or _named_current_task(prior,min_terms=1) or label) else []
 queries=[]
 wrapper_focus=set(_subject(prompt).split()) if result['kind']=='CONTINUATION_REFERENCE' else set()
 for phrase in phrases:
  # Formatting does not promote a progress count/size to the governing topic.
  # Keep numerical scientific subjects; reject only standalone status metrics.
  if re.fullmatch(r'\s*[\d,.]+\s*(?:checks?|tests?|bytes?|[kmgt]i?b)(?:\s+(?:passed|passing|failed|total))?[.!]?\s*',phrase,re.I):continue
  candidate=_subject(phrase)
  if wrapper_focus and candidate and set(candidate.split())<=wrapper_focus:continue
  if candidate and candidate not in queries:queries.append(candidate)
 focus=set() if result['kind']=='CONTINUATION_REFERENCE' else set(re.findall(r'\w+',_subject(prompt)))
 # Prefer compound subject labels over isolated emphasized verdicts such as
 # "recovered". A one-word candidate explicitly named in the focus remains.
 if any(len(q.split())>1 for q in queries):queries=[q for q in queries if len(q.split())>1 or set(q.split())&focus]
 queries.sort(key=lambda q:-len(set(q.split())&focus))
 result.update(subject_queries=queries[:3],context_status='CHECKED_PUBLIC_CONTEXT',
               context_turn_id=previous.get('turn_id'),qualification='Source-derived query candidates; reference resolution and relevance remain provisional.')
 return result

def focus_correction(prompt):
 return bool(re.match(r"^\s*(?:(?:no|actually|sorry)[,!.]?\s+)?(?:i (?:mean|meant)\b|you misunderstood\b|that['’]s not what i meant\b)",prompt,re.I))

def _utf8_prefix(text,maximum):
 return text.encode('utf-8')[:maximum].decode('utf-8',errors='ignore')

def make_focus(chat,prompt,cache,now,*,subjects,question,recruitment,previous,status=None,interpretation_source=None):
 """One invocation's attributed navigation; no semantic or permission upgrade."""
 refs=[]
 if previous and previous.get('status')=='AVAILABLE':
  for ref in (previous.get('request_ref'),previous.get('reply',{}).get('ref')):
   if ref and ref.get('chat_id')==chat and ref not in refs:refs.append(copy.deepcopy(ref))
 value={'schema':'LUMEN-CONVERSATION-FOCUS-1','chat_id':chat,
  'prompt_sha256':hashlib.sha256(prompt.encode()).hexdigest(),'cache_generation':cache['generation'],
  'created_at':now.isoformat(),'expires_at':(now+timedelta(minutes=5)).isoformat(),
  'subject_keys':list(subjects)[:3],'question':_utf8_prefix(question,600),
  'current_request':_utf8_prefix(prompt,600),
  'recruitment':copy.deepcopy(recruitment),'public_refs':refs,'completed_at':(previous or {}).get('timestamp'),
  'status':status or ('RESOLVED' if subjects or recruitment.get('query') else 'UNRESOLVED'),
  'interpretation_source':interpretation_source,
  'qualification':'Provisional shared navigation; source-derived or reviewer-authored interpretation, not authority, permission or proof of relevance.'}
 if previous:
  value['prior_exchange']={'turn_id':previous.get('turn_id'),'completed_at':previous.get('timestamp'),
                           'status':previous.get('status'),'role':'POSSIBLE_REFERENT; not the current request'}
 # Optional navigation must never discard independently selected authored cues.
 # Omit an oversized query rather than silently change its subject by clipping.
 navigation=value['recruitment'];omitted=[]
 if len(navigation.get('query','').encode('utf-8'))>1200:
  navigation['query']='';omitted.append('query')
 if 'context_plan' in navigation:
  navigation['context_plan']['focus']=_utf8_prefix(navigation['context_plan'].get('focus',''),600)
 for owner in (navigation,navigation.get('context_plan',{})):
  if 'subject_queries' in owner and len(json.dumps(owner['subject_queries'],ensure_ascii=False).encode())>1200:
   owner['subject_queries']=[]
   if 'subject_queries' not in omitted:omitted.append('subject_queries')
 if omitted:value['omitted_fields']=omitted
 if len(json.dumps(value,ensure_ascii=False,separators=(',',':')).encode())>6000:
  value['public_refs']=[];value['public_context_omitted']=True
 if len(json.dumps(value,ensure_ascii=False,separators=(',',':')).encode())>6000:
  value['recruitment']={'query':'','basis':'FOCUS_NAVIGATION_OMITTED','subject_queries':[],
                        'require_all_terms':False,'min_terms':0}
  value['omitted_fields']=list(dict.fromkeys(omitted+['recruitment']))
 return value

def checked_focus(value,chat,prompt,cache,now=None):
 try:
  now=now or datetime.now().astimezone()
  if (not isinstance(value,dict) or value.get('schema')!='LUMEN-CONVERSATION-FOCUS-1'
      or value.get('chat_id')!=chat or value.get('prompt_sha256')!=hashlib.sha256((prompt or '').encode()).hexdigest()
      or value.get('cache_generation')!=cache['generation']
      or not datetime.fromisoformat(value['created_at'])<=now<datetime.fromisoformat(value['expires_at'])
      or datetime.fromisoformat(value['expires_at'])-datetime.fromisoformat(value['created_at'])>timedelta(minutes=5)
      or value.get('status') not in ('RESOLVED','UNRESOLVED','CORRECTION_PENDING')
      or not isinstance(value['question'],str) or len(value['question'])>600
      or not isinstance(value['subject_keys'],list) or len(value['subject_keys'])>3
      or set(value['subject_keys'])-{s['subject_key'] for s in cache['subjects']}
      or not isinstance(value['public_refs'],list) or len(value['public_refs'])>2
      or any(r.get('chat_id')!=chat for r in value['public_refs'])
      or not isinstance(value['recruitment'],dict)
      or not isinstance(value['recruitment'].get('query'),str)
      or len(json.dumps(value,ensure_ascii=False,separators=(',',':')).encode())>6000):return None
  return copy.deepcopy(value)
 except (ValueError,TypeError,KeyError,AttributeError):return None

def reopen_focus_context(registry,focus):
 """Reopen exact public references; transported text/offsets never grant access."""
 from review_runtime import handoff_module
 records=[]
 for ref in focus['public_refs']:
  opened=handoff_module('sources')._exact_window(registry,ref)
  exact=[r for r in opened if r.get('ref')==ref and r.get('complete') is True]
  if len(exact)!=1:raise ValueError('FOCUS_PUBLIC_SOURCE_CHANGED')
  records.append(exact[0])
 if not records:return None
 turns={r['ref']['turn_id'] for r in records}
 if len(turns)!=1:raise ValueError('FOCUS_PUBLIC_TURN_MISMATCH')
 previous={'status':'AVAILABLE','text':'','turn_id':next(iter(turns)),'timestamp':focus.get('completed_at'),'history':[]}
 for row in records:
  if row['ref']['role']=='user':previous.update(text=row['text'],request_ref=row['ref'])
  elif row['ref']['role']=='assistant':previous['reply']=row
 return previous

def saved_in_requested_day(note,scope):
 if scope is None:return True
 try:
  recorded=datetime.fromisoformat(note['recorded_at'].replace('Z','+00:00'))
  reference=datetime.fromisoformat(scope['reference_time'])
  return recorded.tzinfo is not None and recorded.astimezone(reference.tzinfo).date().isoformat()==scope['date']
 except (KeyError,ValueError,AttributeError):return False
