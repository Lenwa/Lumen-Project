"""Revisioned Workspace associations and a rebuildable, bounded-delivery index.

The small manifest commits an append-only Workspace journal head. Unpublished
note writes cannot enter lookup. Index bytes are checked against the manifest;
association bodies are fetched and verified only when selected.
"""
import copy
import hashlib
import json
import html
import re
from collections import Counter
from bisect import bisect_left
from itertools import zip_longest
from context_sources import source_record
from tracker import atomic_json
from lumen_core.investigation.orientation_query import stem,term_match,STOP,SCAFFOLD
from lumen_core.workspace_store import REFERENCE_FIELDS


class LookupDeadline(RuntimeError):
    """Optional discovery was not completed; no partial ranking is valid."""


def canonical(value):return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False)
def digest(value):return hashlib.sha256(canonical(value).encode('utf-8')).hexdigest()
def terms(text):return sorted({stem(w) for w in re.findall(r'\w+',str(text).casefold()) if w not in STOP and w not in SCAFFOLD})

# Query-only filtering: published index terms and their digests stay unchanged.
# Pronouns/deictic filler can locate a conversation turn, but do not identify an
# association's subject (e.g. "here", "reviewer", "them" is only one topic term).
_QUERY_FILLER=set(terms('at here there where elsewhere this that these those them their theirs ours our your yours mine myself yourself yourselves ourselves himself herself itself themselves neither either not also just really very quite anyway already still yet few'))
def content_terms(text):
    return sorted(set(terms(html.unescape(str(text))))-_QUERY_FILLER)

def content_words(text):
    """Keep raw query words for readers with a different lexical tokenizer."""
    return [w for w in re.findall(r'\w+',html.unescape(str(text))) if set(terms(w))-_QUERY_FILLER]

def query_trace(query):
    """Bounded navigation preview; a match does not certify present usefulness."""
    text=query['query'];reason=query['reason']
    return {'query_preview':text[:180],'query_sha256':hashlib.sha256(text.encode('utf-8')).hexdigest(),
            'query_truncated':len(text)>180,'query_reason':reason[:80],
            'query_reason_truncated':len(reason)>80}

def encounter_id(record):
    ref=record.get('underlying_ref',record.get('ref',record))
    identity={k:ref.get(k) for k in ('store_id','kind','object_id','revision')}
    return 'E:'+digest(identity)[:24]

def note_reference(ref,qualification):
    return {'role':'SOURCE','target_kind':'NOTE','target_store_id':ref['store_id'],
            'target_id':ref['object_id'],'target_revision':ref['revision'],
            'target_sha256':ref['content_sha256'],'qualification':qualification}

def endpoint_references(association):
    """Exact routes for current typed endpoints; navigation is not support."""
    result=[]
    for endpoint in association.get('endpoints',[]):
        ref=association.get('endpoint_refs',{}).get(endpoint)
        if isinstance(ref,dict) and ref.get('kind')=='NOTE':
            # The ordinary reader permits optional pins; never promote one here.
            if not (all(isinstance(ref.get(k),str) and ref[k] for k in ('store_id','object_id'))
                    and type(ref.get('revision')) is int and ref['revision']>0
                    and isinstance(ref.get('content_sha256'),str) and re.fullmatch(r'[0-9a-f]{64}',ref['content_sha256'])):continue
            route=note_reference(ref,'Exact association endpoint route; authored interpretation is not independent corroboration.')
            if route not in result:result.append(route)
    return result

def evidence_references(association):
    result=[]
    for item in [*association.get('evidence',[]),*association.get('last_refinement',{}).get('evidence',[])]:
        ref=item['ref']
        amendment=item in association.get('last_refinement',{}).get('evidence',[])
        if ref.get('kind')=='NOTE':route=note_reference(ref,'Exact amendment support route; not independent confirmation of the original science.' if amendment else 'Exact association support route; interpretation is not corroboration.')
        else:route={'role':'SOURCE','target_kind':'EXTERNAL_SOURCE','target_id':canonical(ref),
                    'qualification':'Attributed source reference; no History admission or independent corroboration.'}
        if route not in result:result.append(route)
    result.extend(endpoint_references(association))
    for endpoint in association.get('endpoints',[]):
        result.append({'role':'SUBJECT','target_kind':'EXTERNAL_SOURCE','target_id':endpoint,
                       'qualification':'Authored semantic endpoint; source meaning remains in the association.'})
    return result


class AssociationStore:
    def __init__(self,workspace,write_note,journal,chat_id,index_path,*,read_only=False,max_catalog_commits=None):
        self.ws=workspace;self.write=write_note;self.journal=journal;self.chat=chat_id;self.path=index_path
        self.read_only=read_only;self.max_catalog_commits=max_catalog_commits

    def index(self,manifest):
        if manifest.get('schema')!='LUMEN-CUE-WEB-2' or manifest.get('chat_id')!=self.chat:raise ValueError('ASSOCIATION_MANIFEST_SCOPE')
        head=manifest['catalog_head']
        if self.path.exists():
            try:
                cached=json.loads(self.path.read_text(encoding='utf-8'))
                if cached.get('head')==head and digest(cached['entries'])==manifest['index_sha256']:return cached['entries']
            except (ValueError,KeyError,TypeError):pass
        entries={};seen=set();cursor=head
        while cursor:
            if self.max_catalog_commits is not None and len(seen)>=self.max_catalog_commits:raise ValueError('ASSOCIATION_CATALOG_READ_BOUND')
            if cursor['entry_id'] in seen:raise ValueError('ASSOCIATION_CATALOG_CYCLE')
            seen.add(cursor['entry_id'])
            record=self.journal({'operation':'get','entry_id':cursor['entry_id']})
            body=record.get('body','')
            if hashlib.sha256(body.encode('utf-8')).hexdigest()!=cursor['body_sha256']:raise ValueError('ASSOCIATION_CATALOG_DIGEST')
            commit=json.loads(body)
            if commit.get('schema')!='LUMEN-ASSOCIATION-COMMIT-1' or commit.get('chat_id')!=self.chat:raise ValueError('ASSOCIATION_CATALOG_SCOPE')
            for item in commit['upserts']:entries.setdefault(item['id'],item)
            cursor=commit['previous']
        if digest(entries)!=manifest['index_sha256'] or len(entries)!=manifest['association_count']:raise ValueError('ASSOCIATION_INDEX_MISMATCH')
        if not self.read_only:atomic_json(self.path,{'head':head,'entries':entries})
        return entries

    def get(self,entry,*,_read_note=None):
        ref=entry['ref']
        if ref.get('store_id')!=self.ws.store_id:raise ValueError('ASSOCIATION_STORE_SCOPE')
        note=(_read_note or self.ws.get)(ref['object_id'],revision=ref['revision'])
        if note.get('content_sha256')!=ref.get('content_sha256'):raise ValueError('ASSOCIATION_DIGEST')
        record=source_record(note,self.ws.store_id,max_chars=32000)
        if not record['source_complete']:raise ValueError('ASSOCIATION_BODY_LIMIT')
        envelope=json.loads(note['body'])
        if envelope.get('schema')!='LUMEN-ASSOCIATION-1' or envelope.get('chat_id')!=self.chat or envelope['association']['id']!=entry['id']:raise ValueError('ASSOCIATION_IDENTITY')
        return envelope['association'],record,note_reference(record['ref'],'Verified association note; authored interpretation, not independent evidence.')

    def prepare(self,base,upserts,metadata,operation):
        if self.read_only:raise ValueError('ASSOCIATION_READ_ONLY')
        source_record(base,self.ws.store_id,max_chars=32000)  # validates identity even when the old body is larger
        manifest=json.loads(base['body'])
        if manifest.get('chat_id')!=self.chat or manifest.get('schema') not in ('LUMEN-CUE-WEB-1','LUMEN-CUE-WEB-2'):raise ValueError('ASSOCIATION_MANIFEST_SCOPE')
        index=self.index(manifest) if manifest['schema']=='LUMEN-CUE-WEB-2' else {}
        requests=[];ids=set()
        origin=source_record(base,self.ws.store_id,max_chars=32000)['ref']
        for association in upserts:
            ident=association.get('id')
            if not isinstance(ident,str) or not re.fullmatch(r'A[1-9]\d*',ident) or ident in ids:raise ValueError('ASSOCIATION_ID')
            ids.add(ident);entry=index.get(ident)
            refs=evidence_references(association)
            if entry:refs.append(note_reference(entry['ref'],'Previous published interpretation revision; retained for recovery and development.'))
            else:refs.append(note_reference(origin,'Migration/creation basis; original authorship remains in the association.'))
            request={'operation':'update' if entry else 'create','operation_id':operation+'-'+ident,
                     'author':'Reviewer; Operator-authorized association writer',
                     'body':canonical({'schema':'LUMEN-ASSOCIATION-1','chat_id':self.chat,'association':association}),
                     'references':refs,'title':'Lumen association '+self.chat+' '+ident+' — '+association['title']}
            if len(request['body'])>32000:raise ValueError('ASSOCIATION_BODY_LIMIT')
            if entry:request.update(identifier=entry['ref']['object_id'],expected_revision=entry['ref']['revision'])
            else:request['note_type']='interpretation'
            requests.append(request)
        return {'base':base,'note_requests':requests,'metadata':copy.deepcopy(metadata),'operation':operation}

    def commit(self,prepared):
        if self.read_only:raise ValueError('ASSOCIATION_READ_ONLY')
        if any(len(request['body'])>32000 for request in prepared['note_requests']):raise ValueError('ASSOCIATION_BODY_LIMIT')
        base=prepared['base'];old=json.loads(base['body']);index=dict(self.index(old)) if old['schema']=='LUMEN-CUE-WEB-2' else {}
        heads=[]
        for request in prepared['note_requests']:
            result=self.write(request);note=self.ws.get(result['note_id'],revision=result['revision_no'])
            if note['body']!=request['body']:raise ValueError('ASSOCIATION_READBACK')
            record=source_record(note,self.ws.store_id,max_chars=32000)
            association=json.loads(note['body'])['association']
            head={'id':association['id'],'ref':record['ref'],'title':association['title'],
                  'terms':terms(' '.join(str(association.get(k,'')) for k in ('title','meaning','cue','applies_when'))),
                  'endpoints':association.get('endpoints',[]),'related_ids':association.get('related_ids',[]),
                  'recorded_at':note['recorded_at']}
            heads.append(head);index[head['id']]=head
        commit={'schema':'LUMEN-ASSOCIATION-COMMIT-1','chat_id':self.chat,'previous':old.get('catalog_head'),'upserts':heads}
        body=canonical(commit)
        journal=self.journal({'operation':'append','operation_id':prepared['operation']+'-catalog','author':'Reviewer; Operator-authorized association writer',
                              'title':'Lumen association catalog '+self.chat,'body':body})
        verified=self.journal({'operation':'get','entry_id':journal['entry_id']})
        if verified.get('body')!=body:raise ValueError('ASSOCIATION_CATALOG_READBACK')
        manifest={k:v for k,v in old.items() if k not in ('schema','associations','catalog_head','index_sha256','association_count','next_id')}
        metadata=copy.deepcopy(prepared['metadata'])
        for question in metadata.get('web_review',{}).get('pending',[]):
            if question.get('ref') is None:
                if question.get('id') not in index:raise ValueError('FOLLOW_UP_ASSOCIATION_UNPUBLISHED')
                question['ref']=copy.deepcopy(index[question['id']]['ref'])
        manifest.update(metadata)
        manifest.update(schema='LUMEN-CUE-WEB-2',chat_id=self.chat,catalog_head={'entry_id':journal['entry_id'],'body_sha256':hashlib.sha256(body.encode('utf-8')).hexdigest()},
                        index_sha256=digest(index),association_count=len(index),next_id=max((int(k[1:]) for k in index),default=0)+1)
        refs=[{k:r.get(k) for k in REFERENCE_FIELDS} for r in base.get('references',[]) if (r.get('qualification') or '').startswith('Original authored map')]
        map_source=manifest.get('original_map_source')
        if map_source and map_source.get('kind')=='NOTE' and not any(r['target_id']==map_source['object_id'] for r in refs):
            refs.append(note_reference(map_source,'Original authored map; qualified working interpretation.'))
        refs.extend(note_reference(h['ref'],'Published association revision.') for h in heads)
        request={'operation':'update','identifier':base['note_id'],'expected_revision':base['revision_no'],
                 'operation_id':prepared['operation']+'-manifest','author':'Reviewer; Operator-authorized association writer',
                 'body':canonical(manifest),'references':refs}
        result=self.write(request);note=self.ws.get(result['note_id'],revision=result['revision_no'])
        if note['body']!=request['body']:raise ValueError('ASSOCIATION_MANIFEST_READBACK')
        atomic_json(self.path,{'head':manifest['catalog_head'],'entries':index})
        return note

    def migrate(self,note,operation):
        if self.read_only:raise ValueError('ASSOCIATION_READ_ONLY')
        old=json.loads(note['body'])
        if old.get('schema')=='LUMEN-CUE-WEB-2':self.index(old);return note
        return self.commit(self.prepare(note,old['associations'],{},operation))

    def neighborhood(self,manifest,queries,*,limit=12,max_bytes=24000,explore=True,exploration_cursor=0,offset=0,compact=True,projection='full',match_scope='full',include_recruitment=False,_read_note=None,_budget_check=None):
        if projection not in ('full','foreground'):raise ValueError('ASSOCIATION_PROJECTION')
        if match_scope not in ('full','compact') or type(include_recruitment) is not bool:raise ValueError('ASSOCIATION_MATCH_SCOPE')
        if not 1<=limit<=24 or not 1000<=max_bytes<=48000 or type(offset) is not int or offset<0:raise ValueError('ASSOCIATION_LOOKUP_LIMIT')
        index=self.index(manifest);ranked=[];reasons={};buckets=[];bucket_trails=[];opened={};face_terms={};trails={};short_index={};prefix_index={};query_terms={}
        face_fields=('title','cue','applies_when') if match_scope=='compact' else ('title','meaning','cue','applies_when')
        def read(ident):
            if _budget_check:_budget_check()
            if ident not in opened:
                opened[ident]=self.get(index[ident],_read_note=_read_note) if _read_note is not None else self.get(index[ident])
            if _budget_check:_budget_check()
            return opened[ident]
        def matches(words,wanted):
            # Preserve the index's historical second stemming of short terms.
            key=tuple(words)
            if key not in prefix_index:prefix_index[key]=sorted(words)
            ordered=prefix_index[key]
            short=set()
            if any(len(t)<4 for t in wanted):
                if key not in short_index:short_index[key]={stem(word) for word in words}
                short=short_index[key]
            hit=[]
            for t in wanted:
                if len(t)>=4:
                    position=bisect_left(ordered,t)
                    found=position<len(ordered) and ordered[position].startswith(t)
                else:found=t in short
                if found:hit.append(t)
            return hit
        # Protect the current topic before interleaving archive openings.
        queries=sorted(queries,key=lambda q:q['reason']!='conversation')
        for query in queries:
            if _budget_check:_budget_check()
            text=query['query'];wanted=content_terms(text)
            candidates=[];query_trails={}
            for ident,entry in index.items():
                if _budget_check:_budget_check()
                direct=text==ident or text in entry['endpoints'] or text in entry['related_ids']
                # Generated map addresses navigate their declared bindings;
                # a node such as D must not become an unrelated musical word.
                if query.get('exact_only') and not direct:continue
                hit=matches(entry['terms'],wanted);score=len(hit)
                required=len(wanted) if query.get('require_all_terms') else query.get('min_terms',1)
                if not direct and score<required:continue
                if not direct and not score:continue
                if match_scope=='compact' and not direct:
                    if ident not in face_terms:
                        a=read(ident)[0];face_terms[ident]=terms(' '.join(str(a.get(k,'')) for k in face_fields))
                    hit=matches(face_terms[ident],wanted);score=len(hit)
                    if score<required:continue
                if not direct and not score:continue
                rank=0 if text==ident else 1 if direct else 2
                candidates.append((rank,-score,ident))
                if include_recruitment:
                    kind='EXACT_ASSOCIATION' if text==ident else 'EXACT_ENDPOINT' if text in entry['endpoints'] else 'RELATED_ID_REFERENCE' if direct else 'LEXICAL'
                    trail=dict(query_trace(query),kind=kind,match_scope=match_scope,
                        qualification='Host-derived navigation match; current applicability and usefulness are unreviewed.')
                    if direct:trail['exact_target']=text
                    else:
                        trail.update(matched_terms=hit[:12],matched_term_count=len(hit),required_terms=required)
                        query_terms[trail['query_sha256']]=wanted
                    query_trails[ident]=trail
            ordered=[]
            for _,_,ident in sorted(candidates):
                reasons.setdefault(ident,[]).append(query['reason'])
                ordered.append(ident)
            buckets.append(ordered);bucket_trails.append(query_trails)
        seen=set()
        for row in zip_longest(*buckets):
            for column,ident in enumerate(row):
                if ident is not None and ident not in seen:
                    ranked.append(ident);seen.add(ident)
                    if include_recruitment:trails[ident]=bucket_trails[column][ident]
        exact=[q['query'] for q in queries if q['query'] in index]
        if include_recruitment:
            for ident in dict.fromkeys(exact):
                column=next(i for i,q in enumerate(queries) if q['query']==ident)
                trails[ident]=bucket_trails[column][ident]
        ranked=list(dict.fromkeys([*exact,*ranked]))[offset:]
        hub_counts=Counter();chosen=[];wanted_count=limit-(1 if explore and index else 0)
        for ident in ranked:
            if len(chosen)>=wanted_count:break
            hubs=index[ident]['endpoints']
            if explore and hubs and any(hub_counts[h]>=4 for h in hubs):continue
            chosen.append(ident);hub_counts.update(hubs)
        if explore and index:
            ids=sorted(index,key=lambda k:int(k[1:]));ident=ids[exploration_cursor%len(ids)]
            if ident not in chosen:chosen.append(ident)
            reasons.setdefault(ident,[])
            if 'older-opening' not in reasons[ident]:reasons[ident].append('older-opening')
        result={'associations':[],'records':[],'references':[],'selection_reasons':{},'total_associations':len(index),'unexpanded':[],
                'next_offset':offset,'qualification':'Bounded working interpretations; lookup/use does not strengthen support. Catalog bodies outside this neighborhood remain stored.'}
        for ident in chosen[:limit]:
            association,record,route=read(ident);proposal=copy.deepcopy(result)
            if compact:
                # Cards are qualified navigation, not another delivered source record.
                fields=('id','title','meaning','cue','applies_when','quiet_when','endpoints','related_ids','endpoint_refs','map_source','author','status','source_qualification')
                if projection=='foreground':fields=('id','title','cue','applies_when','quiet_when','source_qualification','related_ids','related_id_qualification','endpoints','map_source')
                delivered={k:association[k] for k in fields if k in association}
                delivered.update(delivery='CANDIDATE_CARD',association_ref=record['ref'])
            else:
                # get() verified the complete saved interpretation. This does
                # not deliver the raw NOTE envelope or endpoint source text.
                # Count the interpretation and routes before admission.
                delivered=dict(association,association_ref=record['ref'],delivery='FULL_INTERPRETATION')
            proposal['associations'].append(delivered);proposal['references'].append(route)
            for endpoint_route in endpoint_references(delivered):
                if endpoint_route not in proposal['references']:proposal['references'].append(endpoint_route)
            proposal['selection_reasons'][ident]=reasons[ident]
            if include_recruitment and ident in trails:
                trail=copy.deepcopy(trails[ident])
                if trail['kind']=='LEXICAL':
                    # Field diagnostics need the verified note only for the
                    # candidate being admitted, never every indexed match.
                    wanted=query_terms[trail['query_sha256']]
                    trail['fields']=[k for k in face_fields if matches(terms(association.get(k,'')),wanted)]
                proposal.setdefault('recruitment',{})[ident]=trail
            if len(canonical(proposal).encode('utf-8'))>max_bytes:
                proposal=copy.deepcopy(result);proposal['unexpanded'].append({'id':ident,'ref':index[ident]['ref'],'gap':'OPEN_NOTE_IN_PASSAGES'})
                proposal['references'].append(route)
                if len(canonical(proposal).encode('utf-8'))>max_bytes:break
                result=proposal
                continue  # Keep a visible route and try smaller relevant candidates.
            proposal['next_offset']=offset+ranked.index(ident)+1 if ident in ranked else result['next_offset']
            result=proposal
        visible={a['id'] for a in result['associations']}|{a['id'] for a in result['unexpanded']}
        consumed=0
        for ident in ranked:
            if ident not in visible:break
            consumed+=1
        result['next_offset']=offset+consumed
        result['remaining_count']=len(ranked)-consumed
        result['candidate_offsets']={ident:offset+ranked.index(ident) for ident in visible if ident in ranked}
        if _budget_check:_budget_check()
        return result
