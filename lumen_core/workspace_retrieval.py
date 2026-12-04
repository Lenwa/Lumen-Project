"""Deterministic retrieval hints over original Workspace text, never authority."""
import re
import weakref
from functools import lru_cache
from .investigation.orientation_query import STOP, SCAFFOLD, stem, term_match

WORD=re.compile(r'[^\W_]+',re.UNICODE)
HEADING=re.compile(r'(?m)^(?:#{1,6}\s+[^\n]+|[A-Z][A-Z0-9 /:—–-]{3,100})\s*$')
# Generic requested-detail families, not project aliases or answer signatures.
FACETS=(('timing','time','latency','duration','seconds','median','cost'),
        ('correctness','accuracy'),('limitation','qualification','caveat'))
MEASUREMENT=re.compile(r'\b\d+(?:[.,]\d+)?\s*(?:milliseconds?|seconds?|minutes?|hours?|ms|s)\b',re.I)
FACET_STEMS=tuple(tuple(stem(t) for t in family) for family in FACETS)

class _TextAnalysis:
 """Bounded word reuse owned by one search, never a saved document cache."""
 def __init__(self):
  cached_stem=lru_cache(maxsize=8192)(stem)
  match=lambda word,terms:frozenset(t for t in terms if term_match(word,t))
  cached_matches=lru_cache(maxsize=8192)(match)
  # A whole source body can be one token. Never retain those large strings
  # across the source scan just because the entry count is bounded.
  self.stem=lambda word:cached_stem(word) if len(word)<=128 else stem(word)
  self.matches=lambda word,terms:cached_matches(word,terms) if len(word)<=128 else match(word,terms)
  owner=weakref.proxy(self)
  cached_facets=lru_cache(maxsize=8192)(lambda word,terms:_facets(word,terms,owner))
  self.word_facets=lambda word,terms:cached_facets(word,terms) if len(word)<=128 else _facets(word,terms,owner)

 def matched(self,text,terms):
  if not terms:return frozenset()
  hits=set();wanted=frozenset(terms)
  for m in WORD.finditer(text):
   found=self.matches(self.stem(m.group()),terms)
   if found:
    hits.update(found)
    if hits==wanted:break
  return frozenset(hits)

def _terms(text):
 return tuple(dict.fromkeys(stem(m.group()) for m in WORD.finditer(text)
  if m.group().casefold() not in STOP and m.group().casefold() not in SCAFFOLD))[:24]

def _matched(text,terms):
 if not terms:return frozenset()
 words=tuple(stem(m.group()) for m in WORD.finditer(text))
 return frozenset(t for t in terms if any(term_match(w,t) for w in words))

def _facets(text,terms,analysis=None):
 if not terms:return frozenset()
 matched=analysis.matched if analysis is not None else _matched
 hits=set(matched(text,terms))
 for stems in FACET_STEMS:
  requested=set(terms).intersection(stems)
  if requested and matched(text,stems):hits.update(requested)
 return frozenset(hits)

def _subject_coverage(text,terms,analysis=None):
 """Count nearby subject cues, without joining unrelated paragraphs."""
 best=0;pairs=set();window=max(12,min(32,len(terms)*6))
 for paragraph in re.split(r'\n[ \t]*\n',text):
  seen={}
  for index,match in enumerate(WORD.finditer(paragraph)):
   word=(analysis.stem if analysis is not None else stem)(match.group())
   found=analysis.matches(word,terms) if analysis is not None else (t for t in terms if term_match(word,t))
   for term in found:seen[term]=index
   if seen:best=max(best,sum(index-position<window for position in seen.values()))
   for ordinal,(left,right) in enumerate(zip(terms,terms[1:])):
    if left in seen and right in seen and 0<seen[right]-seen[left]<=4:pairs.add(ordinal)
 return best,len(pairs)

def _extent(raw,start,maximum):
 while start and start<len(raw) and raw[start]&0xc0==0x80:start-=1
 end=min(len(raw),start+maximum)
 while end>start:
  try:return start,end,raw[start:end].decode('utf-8')
  except UnicodeDecodeError:end-=1
 return start,start,''

def select_passages(text,query,*,context='',max_bytes=2048,limit=2,_analysis=None):
 """Return disjoint exact UTF-8 windows, with bounded lexical selection hints."""
 if not all(isinstance(v,str) for v in (text,query,context)):
  raise TypeError('Text, query and context must be strings')
 if type(max_bytes) is not int or not 1<=max_bytes<=65536 or type(limit) is not int or not 1<=limit<=8:
  raise ValueError('Invalid passage byte/count limit')
 terms=_terms(query);facets=tuple(t for t in _terms(context) if t not in terms)
 if not text or not terms:return []
 analysis=_analysis if _analysis is not None else _TextAnalysis()
 matched_text=analysis.matched
 required=len(terms) if len(terms)<=5 else 3
 # Every opening passage needs this many local subject terms. An absent
 # global term cannot appear in any window; avoid constructing those windows.
 if len(matched_text(text,terms))<required:return []
 raw=text.encode('utf-8');prefix=[0]
 for c in text:prefix.append(prefix[-1]+len(c.encode('utf-8')))
 headings=list(HEADING.finditer(text));points={};step=max(64,max_bytes//2)
 heading_matches={h.start():matched_text(h.group(),terms) for h in headings}
 subject_headings=[h for h in headings if len(heading_matches[h.start()])>=min(2,len(terms))]
 for m in WORD.finditer(text):
  word=analysis.stem(m.group())
  if analysis.matches(word,terms) or (facets and analysis.word_facets(m.group(),facets)):
   pos=prefix[m.start()];bucket=pos//step
   points.setdefault(bucket,[m.start(),m.start()])[1]=m.start()
 candidates={}
 for first,last in points.values():
  for position in (first,last):
   heading=next((h for h in reversed(headings) if h.start()<=position),None)
   subject_heading=next((h for h in reversed(subject_headings) if h.start()<=position),None)
   htext=heading.group() if heading else ''
   start=max(0,prefix[position]-min(256,max_bytes//4))
   if heading and prefix[position]-prefix[heading.start()]<max_bytes*3//4:
    start=prefix[heading.start()]
   # A window before the next subject heading cannot borrow that section's
   # matches. Later windows inherit a subject heading only after it begins.
   boundary=next((prefix[h.start()] for h in subject_headings if h.start()>position),len(raw))
   start,end,passage=_extent(raw,start,min(max_bytes,boundary-start))
   if not passage:continue
   matched=matched_text(passage,terms)
   context_hits=_facets(passage,facets,analysis) if facets else frozenset()
   if not matched and not context_hits:continue
   heading_hits=heading_matches[subject_heading.start()] if subject_heading else heading_matches[heading.start()] if heading else frozenset()
   local,pairs=_subject_coverage(passage,terms,analysis)
   candidates[(start,end)]=dict(byte_offset=start,byte_length=end-start,text=passage,
    local_subject_terms=local,subject_pairs=pairs,
    matched_terms=sorted(matched),context_terms=sorted(context_hits),heading_terms=sorted(heading_hits),
    starts_at_heading=bool(heading and start==prefix[heading.start()]),
    requested_measurement=bool(set(facets).intersection(FACET_STEMS[0]) and MEASUREMENT.search(passage)),
    qualification='LEXICAL_NAVIGATION_HINT; NOT_SEMANTIC_SUFFICIENCY_OR_AUTHORITY')
 chosen=[];seen_terms=set();seen_facets=set()
 while candidates and len(chosen)<limit:
  def key(item):
   s=item[1];q=set(s['matched_terms']);f=set(s['context_terms'])
   if not chosen:
    return (s['subject_pairs'],s['local_subject_terms'],len(s['heading_terms']),len(q),s['starts_at_heading'],-s['byte_offset'],len(f))
   return (s['requested_measurement'] and not any(p['requested_measurement'] for p in chosen),len(f-seen_facets),len(q-seen_terms),len(q),
    len(s['heading_terms']),s['starts_at_heading'],len(f),-s['byte_offset'])
  eligible=candidates if chosen else {k:v for k,v in candidates.items() if v['local_subject_terms']>=required}
  if not eligible:break
  address,best=max(eligible.items(),key=key)
  chosen.append(best);seen_terms.update(best['matched_terms']);seen_facets.update(best['context_terms'])
  left,right=address
  candidates={k:v for k,v in candidates.items() if k[1]<=left or k[0]>=right}
 return chosen

def rank_notes(notes,query,*,context='',limit=32,max_bytes=2048,_analysis=None):
 """Rank local evidence coverage; repeated words do not add repeated votes."""
 if type(limit) is not int or limit<1:raise ValueError('Invalid note limit')
 terms=_terms(query);ranked=[]
 analysis=_analysis if _analysis is not None else _TextAnalysis()
 for note in notes:
  # An explicit compound project label may scope a note through its title.
  # It never supplies missing local subject words or an inferred alias.
  passage_query=query
  qualifier=re.match(r'^([a-z][a-z0-9]{1,7}(?:/[a-z][a-z0-9]{1,7})+)\s+(.+)$',query,re.I)
  if (qualifier and len(_terms(qualifier[2]))>=2
      and re.search(r'(?<!\w)'+re.escape(qualifier[1])+r'(?!\w)',note.get('title') or '',re.I)):
   passage_query=qualifier[2]
  passages=select_passages(note.get('body',''),passage_query,context=context,max_bytes=max_bytes,_analysis=analysis)
  if not passages:continue
  title=analysis.matched(note.get('title') or '',terms)
  best=passages[0]
  key=(-best['subject_pairs'],-best['local_subject_terms'],-len(best['matched_terms']),-len(title),-len(best['heading_terms']),
   -len(best['context_terms']),len(note.get('body','')),str(note.get('note_id','')))
  ranked.append((key,dict(note,selected_passages=passages)))
 return [r for _,r in sorted(ranked,key=lambda item:item[0])[:limit]]
