"""One-hop recollection inside an already authorized, verified cache read."""
from collections import Counter,deque
from itertools import islice
import json
import re
import unicodedata
from .index import RELATION_QUERY
from .journal import encoded
from .salience import rank_key,content_cues
from .cache_verification import checked_documents,checked_relations
from .orientation_query import question_terms,broad_terms,semantic_cues,matches,broad_rank,pair_rows,broad_anchors,prefix_expression,annotation_byte_ranges,broad_subject_match

CANDIDATE_LIMIT=32
LEXICAL_CANDIDATE_LIMIT=16
ANCHOR_LIMIT=3
RECORD_LIMIT=8
TEMPORAL_LABELS=('CORRECTS','SUPERSEDES','REVISES','RESOLVES')
NUMBERED_SUBJECT=re.compile(r'\b(?:Flight|Case|Project)\s+\d+\b',re.IGNORECASE)
IDENTIFIER=re.compile(r'\b(?:[A-Z][A-Z0-9]*-\d+[A-Z0-9]*(?:-\d+)*(?::[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})?|H\d+)\b')


def lexical_expression(query):
    return ' OR '.join('"'+term.replace('"','""')+'"' for term in query.split())


def identity_terms(query):
    identifiers=IDENTIFIER.findall(query)
    return tuple(dict.fromkeys(identifiers)) if len(identifiers)>1 else ()


def subject_expression(query):
    # Qualifiers must not turn "Flight 003 regression" into three unrelated
    # anchor routes. Keep every named numbered subject, including comparisons.
    subjects=list(dict.fromkeys(' '.join(m.group(0).split()) for m in NUMBERED_SUBJECT.finditer(query)))
    terms=subjects or query.split()
    return (' OR ' if subjects else ' AND ').join('"'+term.replace('"','""')+'"' for term in terms)


def _cue_key(value):
    # Ranking only: original match locations and bytes come from SQLite.
    return ''.join(c for c in unicodedata.normalize('NFD',value).casefold() if not unicodedata.combining(c))


def _body_cues(record):
    text=record.get('text','')
    body=text.partition('\n')[2] if text.startswith('{"event_id":') else text
    try:
        history,_=json.JSONDecoder().raw_decode(body.lstrip())
        if isinstance(history,dict):
            history={k:v for k,v in history.items() if k not in ('record_type','temporal_links')}
            if isinstance(history.get('fields'),dict):
                history['fields']={k:v for k,v in history['fields'].items() if not k.endswith('_ID')}
            return encoded(history)
    except (ValueError,TypeError):
        pass
    return body


def subject_match(record,query):
    if query in record.get('identity_aliases',[]):
        return True
    identities=identity_terms(query)
    if identities:
        return bool(set(identities).intersection(record.get('identity_aliases',[])))
    hints=record.get('salience',{})
    if hints.get('schema')=='LUMEN-SALIENCE-2':
        body=content_cues(record,hints) if hints.get('content_fields') else _body_cues(record)
        cues=' '.join(str(hints.get(k,'')) for k in ('topic','trigger','content_summary'))+' '+body
    else:
        cues=record.get('text','')
        if cues.startswith('{"event_id":'):
            cues=cues.partition('\n')[2]
    words=lambda value:re.findall(r'[^\W_]+',_cue_key(value))
    content=words(cues)
    subjects=NUMBERED_SUBJECT.findall(query)
    if subjects:
        return any(any(content[i:i+len(parts)]==parts for i in range(len(content)-len(parts)+1))
                   for parts in (words(subject) for subject in subjects))
    terms=broad_terms(query) if not IDENTIFIER.search(query) else ()
    if terms:
        return broad_subject_match(record,terms)
    return set(words(query)).issubset(words(semantic_cues(record)))


def passage_offset(trm,record,query,maximum,*,literal=False):
    """Use actual FTS hits to select a bounded passage inside the original packet."""
    text=record.get('text','')
    source=record.get('source')
    if not isinstance(text,str) or (isinstance(source,dict) and source.get('status')=='DECODING_GAP'):
        return 0
    raw=text.encode('utf-8')
    if len(raw)<=maximum:
        return 0
    marker='__LUMEN_FTS_MATCH__'
    while marker in text:
        marker+='_'  # Delimiters cannot collide with retained source text.
    opening,closing=marker+'<',marker+'>'
    terms=broad_terms(query) if not literal and not IDENTIFIER.search(query) and not NUMBERED_SUBJECT.search(query) else ()
    expression=prefix_expression(terms) if terms else lexical_expression(query)
    row=trm._index_db.execute('SELECT highlight(search_fts,1,?,?) FROM search_fts '
        'WHERE search_fts MATCH ? AND address=?',(opening,closing,expression,encoded(record['ref']))).fetchone()
    if row is None:
        return 0
    highlighted=row[0]
    if highlighted.replace(opening,'').replace(closing,'')!=text:
        raise ValueError('FTS passage content differs from retained packet')
    # The presentation header identifies the packet; it is not a subject passage.
    header,separator,_=text.partition('\n')
    body_start=len((header+separator).encode('utf-8')) if separator and header.startswith('{"event_id":') else 0
    width=max(1,maximum-min(256,maximum//4))
    query_order={}
    for ordinal,term in enumerate(query.split()):
        query_order.setdefault(_cue_key(term),ordinal)
    def cue_order(cue):
        if terms:
            return next((i for i,term in enumerate(terms) if cue.startswith(term)),len(terms))
        return query_order.get(cue,len(query_order))
    active=deque(); counts=Counter(); best=None; score=(0,0); offset=0; previous=0
    annotations=iter(annotation_byte_ranges(text)); excluded=next(annotations,None)
    pattern=re.escape(opening)+r'(.*?)'+re.escape(closing)
    for match in re.finditer(pattern,highlighted,re.DOTALL):
        trm._deadline()
        offset+=len(highlighted[previous:match.start()].encode('utf-8'))
        value=match.group(1); length=len(value.encode('utf-8')); start=offset
        offset+=length; previous=match.end()
        while excluded is not None and start>=excluded[1]:
            excluded=next(annotations,None)
        if start<body_start or (not literal and excluded is not None and excluded[0]<=start<excluded[1]):
            continue
        cue=_cue_key(value)
        active.append((start,length,cue)); counts[cue]+=1
        while len(active)>1 and offset-active[0][0]>width:
            _,_,expired=active.popleft(); counts[expired]-=1
            if not counts[expired]:
                del counts[expired]
        # When windows tie, retain the earlier subject cue in the caller's query.
        candidate_score=(len(counts),-min(cue_order(cue) for cue in counts))
        if candidate_score>score:
            best=active[0]; score=candidate_score
    if best is None:
        return 0
    start,match_bytes,_=best
    offset=max(0,start-min(256,maximum//4,max(0,maximum-match_bytes)))
    while offset<len(raw) and raw[offset]&0xc0==0x80:
        offset+=1
    return offset


def task_query(task):
    literal=task.strip()
    if len(literal.split())==1 and len(literal.encode('utf-8'))<=500:
        return literal
    # Prefer an explicit subject to instruction vocabulary. Preserve identifier
    # punctuation so exact aliases still take the existing identity path.
    identifiers=IDENTIFIER.findall(task)
    if identifiers:
        return ' '.join(dict.fromkeys(identifiers))[:500]
    subjects=list(dict.fromkeys(m.group(0) for m in NUMBERED_SUBJECT.finditer(task)))
    if subjects:
        return ' '.join(subjects).encode()[:500].decode('utf-8',errors='ignore').strip()
    return question_terms(task) or task.encode()[:500].decode('utf-8',errors='ignore').strip()


def text_rows(db,generation,query,checksums,*,subject=False,discovery=False):
    expression=subject_expression(query) if subject else lexical_expression(query)
    exact=db.execute("SELECT address,generation,record,text FROM search_document WHERE generation=? AND EXISTS "
        "(SELECT 1 FROM json_each(record,'$.identity_aliases') WHERE value=?) ORDER BY address",(generation,query))
    yield from checked_documents(exact,checksums)
    identities=identity_terms(query) if subject else ()
    if identities:
        # Resolve each supplied alias independently in this same retained view.
        # Incidental mentions of the IDs are not alternate identity matches.
        placeholders=','.join('?' for _ in identities)
        yield from checked_documents(db.execute('SELECT d.address,d.generation,d.record,d.text FROM search_document d '
            "WHERE d.generation=? AND EXISTS (SELECT 1 FROM json_each(d.record,'$.identity_aliases') a WHERE a.value IN ("+placeholders+')) '
            "AND NOT EXISTS (SELECT 1 FROM json_each(d.record,'$.identity_aliases') WHERE value=?) ORDER BY d.address",
            (generation,*identities,query)),checksums)
        return
    terms=broad_terms(query) if subject and not NUMBERED_SUBJECT.search(query) and not IDENTIFIER.search(query) else ()
    if terms:
        yield from pair_rows(db,generation,terms,checksums,LEXICAL_CANDIDATE_LIMIT)
        return
    if (subject or discovery) and not IDENTIFIER.search(query) and not NUMBERED_SUBJECT.search(query):
        from .discovery import sql_order
        order,args=sql_order(query,native=hasattr(db,'views'))
        yield from checked_documents(db.execute('SELECT d.address,d.generation,d.record,d.text,f.address,f.text '
            'FROM search_fts f JOIN search_document d ON d.address=f.address '
            "WHERE search_fts MATCH ? AND d.generation=? AND NOT EXISTS "
            "(SELECT 1 FROM json_each(d.record,'$.identity_aliases') WHERE value=?) ORDER BY "+order,
            (expression,generation,query,*args)),checksums,fts=True)
        return
    yield from checked_documents(db.execute('SELECT d.address,d.generation,d.record,d.text,f.address,f.text FROM search_fts f JOIN search_document d ON d.address=f.address '
        "WHERE search_fts MATCH ? AND d.generation=? AND NOT EXISTS "
        "(SELECT 1 FROM json_each(d.record,'$.identity_aliases') WHERE value=?) ORDER BY bm25(search_fts),d.address",
        (expression,generation,query)),checksums,fts=True)


def ranked_text_rows(db,generation,query,checksums,*,discovery=False):
    """Rerank finite lexical windows; pagination never depends on wall-clock time."""
    rows=iter(text_rows(db,generation,query,checksums,discovery=discovery))
    while True:
        window=[json.loads(row[0]) for row in islice(rows,CANDIDATE_LIMIT)]
        if not window:
            return
        from .discovery import headline_rank
        for record in sorted(window,key=lambda r:(headline_rank(r,query) if discovery else rank_key(r,query))):
            yield (encoded(record),)


def _temporal_component(address,neighbors):
    """Order only already selected, qualified endpoints; no library reads."""
    found={address};pending=[address]
    while pending:
        for target in neighbors.get(pending.pop(),()):
            if target not in found:found.add(target);pending.append(target)
    return found


def paired_opening(records):
    """The first two passages share an explicit retained temporal route."""
    if len(records)<2:return False
    addresses={encoded(r['ref']) for r in records};neighbors={key:set() for key in addresses}
    for record in records:
        for edge in record.get('relations',[]):
            if edge.get('label') not in TEMPORAL_LABELS:continue
            source,target=encoded(edge.get('source')),encoded(edge.get('target'))
            if source in neighbors and target in neighbors:
                neighbors[source].add(target);neighbors[target].add(source)
    return encoded(records[1]['ref']) in _temporal_component(encoded(records[0]['ref']),neighbors)


def collect(trm,request,generation):
    db=trm._index_db
    query=request.action.target
    identities=identity_terms(query);alias_counts={}
    pool=[]; excluded=0; rejected=0; checked={}; frontier=False; gaps=[]
    rows=text_rows(db,generation,query,trm._row_checksums,subject=True)
    # Reserve half the candidate budget for graph discovery. Rejected candidates
    # and relation-origin checks count too; one overflow row only signals a frontier.
    for ordinal,row in enumerate(islice(rows,LEXICAL_CANDIDATE_LIMIT+1)):
        trm._deadline()
        if ordinal==LEXICAL_CANDIDATE_LIMIT:
            frontier=True; break
        record=json.loads(row[0]); address=encoded(record['ref'])
        checked[address]=record
        if record['ref']['kind']!='archive_event':
            continue
        # An incidental candidate/source ID in the presentation header is not
        # semantic subject evidence. Exact alias requests remain valid routes.
        if not subject_match(record,query):
            rejected+=1; continue
        eligible,record=trm._qualified(record,request.action)
        if not eligible:
            excluded+=1; continue
        if identities:
            matched=[alias for alias in (query,*identities) if alias in record.get('identity_aliases',[])]
            for alias in matched:
                if alias not in alias_counts:
                    alias_counts[alias]=trm._row_checksums.alias_count(generation,alias)
            record=dict(record,identity_match={'alias':matched[0],'aliases':matched,
                'matches':max(alias_counts[alias] for alias in matched),'qualification':'VIEW_SCOPED_ALIAS_SET_MATCH'})
        pool.append(record)
    terms=broad_terms(query) if not identities and not NUMBERED_SUBJECT.search(query) and not IDENTIFIER.search(query) else ()
    from .discovery import headline_rank
    anchors=(broad_anchors(pool,query,terms,ANCHOR_LIMIT) if terms else
             sorted(pool,key=lambda r:headline_rank(r,query))[:ANCHOR_LIMIT])
    if terms:
        frontier=True
    if len(pool)>len(anchors):
        frontier=True
    selected={encoded(r['ref']):dict(r,orientation={'reason':'SEARCH_ANCHOR'}) for r in anchors}
    temporal_neighbors={encoded(r['ref']):{} for r in anchors}
    def lookup(address):
        nonlocal frontier
        if address not in checked:
            if len(checked)>=CANDIDATE_LIMIT:
                frontier=True
                return None
            trm._deadline()
            found=next(checked_documents(db.execute('SELECT address,generation,record,text FROM search_document WHERE generation=? AND address=?',(generation,address)),trm._row_checksums),None)
            checked[address]=json.loads(found[0]) if found is not None else None
        return checked[address]
    edge_count=0
    for anchor in anchors:
        address=encoded(anchor['ref'])
        # Prefer explicit changes before generic associations at crowded endpoints.
        sql=RELATION_QUERY.rsplit(' ORDER BY id',1)[0]+(
            " ORDER BY CASE WHEN label IN ('CORRECTS','SUPERSEDES','REVISES','RESOLVES') THEN 0 "
            "WHEN label='AUTHORED_LOCAL_LINK' THEN 1 ELSE 2 END,id LIMIT ?")
        neighbors=checked_relations(db.execute(sql,(generation,address,generation,address,CANDIDATE_LIMIT+1)),trm._row_checksums)
        for ordinal,row in enumerate(neighbors):
            trm._deadline()
            if ordinal==CANDIDATE_LIMIT:
                frontier=True; break
            if row[2]=='PREDECESSOR_ORDER':
                continue
            edge_count+=1
            target=row[1] if row[0]==address else row[0]
            metadata=json.loads(row[3])
            origin=metadata.get('origin')
            if request.action.time_query is not None:
                origin_address=encoded(origin) if origin else row[0]
                origin_record=lookup(origin_address)
                if origin_record is None or not trm._qualified(origin_record,request.action)[0]:
                    excluded+=1; continue
            endpoint=json.loads(target)
            qualification=metadata.get('qualification')
            binding=qualification.get('binding',{}) if isinstance(qualification,dict) else {}
            if (isinstance(qualification,dict)
                    and qualification.get('basis')=='DECLARED_EVIDENCE_BINDING_NOT_INDEPENDENT_VERIFICATION'
                    and isinstance(binding,dict) and binding.get('role')==row[2]
                    and endpoint.get('kind')=='operational_journal'
                    and endpoint.get('object_id','').startswith('local:source:')):
                # Registered-source attachments have a separate INSPECT reader.
                # Not expanding them here says nothing about their availability.
                gaps.append('ORIENTATION_SOURCE_ATTACHMENTS_NOT_EXPANDED'); continue
            if target in selected:
                record=selected[target]
                if row[2] in TEMPORAL_LABELS:
                    temporal_neighbors[address][target]=min(
                        temporal_neighbors[address].get(target,True),row[1]!=address)
                if (row[2]!='AUTHORED_LOCAL_LINK' or record.get('decoder_version')!='lumen-research-4'
                        or record['orientation']['reason']!='SEARCH_ANCHOR'
                        or target==encoded(anchors[0]['ref'])):
                    continue
            else:
                record=lookup(target)
                if record is None:
                    if frontier and len(checked)>=CANDIDATE_LIMIT:
                        break
                    gaps.append('ORIENTATION_ENDPOINT_UNAVAILABLE'); continue
                eligible,record=trm._qualified(record,request.action)
                if not eligible:
                    excluded+=1; continue
            if row[2]=='AUTHORED_LOCAL_LINK' and record.get('decoder_version')=='lumen-research-4':
                # Keep the actual incoming edge on the encounter, even when the
                # reached record has no outgoing link back to this anchor.
                relation={'source':json.loads(row[0]),'target':json.loads(row[1]),'label':row[2],
                    'origin':metadata['origin'],'qualification':metadata['qualification']}
                record=dict(record,relations=[relation]+record.get('relations',[]))
            selected[target]=dict(record,orientation={'reason':'RELATED_EVIDENCE','anchor':anchor['ref']['object_id'],'label':row[2]})
            if row[2] in TEMPORAL_LABELS:
                temporal_neighbors[address][target]=min(
                    temporal_neighbors[address].get(target,True),row[1]!=address)
    related=[r for r in selected.values() if r['orientation']['reason']=='RELATED_EVIDENCE']
    packed_anchors=[selected[encoded(r['ref'])] for r in anchors
                    if selected[encoded(r['ref'])]['orientation']['reason']=='SEARCH_ANCHOR']
    related.sort(key=lambda r:(r['orientation'].get('label') not in TEMPORAL_LABELS,rank_key(r,query)))
    # Order the bounded endpoints already discovered for all anchors. A linked
    # anchor may itself have a later change; keep that change ahead of the old
    # intermediate state, without another graph query or a wider frontier.
    neighbors={key:set() for key in selected}
    for source,targets in temporal_neighbors.items():
        for target in targets:
            neighbors[source].add(target);neighbors[target].add(source)
    records=[];seen=set()
    for anchor in packed_anchors:
        linked=[r for r in related if r['orientation'].get('anchor')==anchor['ref']['object_id']]
        address=encoded(anchor['ref'])
        neighborhood=_temporal_component(address,neighbors)-{address}
        changes=sorted((selected[target] for target in neighborhood),key=lambda r:(
            r['orientation'].get('label') not in TEMPORAL_LABELS,
            temporal_neighbors[address].get(encoded(r['ref']),False),rank_key(r,query)))
        group=changes[:1] + [anchor] + changes[1:]
        if anchor.get('decoder_version')=='lumen-research-4':
            group += [r for r in linked if r['orientation'].get('label')=='AUTHORED_LOCAL_LINK']
        for record in group:
            key=encoded(record['ref'])
            if key not in seen:records.append(record);seen.add(key)
    records += [r for r in related if encoded(r['ref']) not in seen]
    if not anchors or anchors[0].get('decoder_version')!='lumen-research-4':
        # Keep predecessor projection ordering unchanged.
        records=([r for r in related if r['orientation'].get('label') in TEMPORAL_LABELS]+
                 packed_anchors+[r for r in related if r['orientation'].get('label') not in TEMPORAL_LABELS])
    if identities:
        # A caller explicitly requested these addresses. Related context must
        # not consume their delivery allowance before either requested record.
        requested = {encoded(r['ref']) for r in anchors}
        records = ([selected[encoded(r['ref'])] for r in anchors] +
                   [r for r in records if encoded(r['ref']) not in requested])
    record_limit=min(RECORD_LIMIT,trm.journal.policy.max_entries)
    if len(records)>record_limit:
        frontier=True
    records=records[:record_limit]
    return records,excluded,{'hops':1,'anchor_limit':ANCHOR_LIMIT,'anchors':len(anchors),
        'lexical_candidate_limit':LEXICAL_CANDIDATE_LIMIT,'candidate_limit':CANDIDATE_LIMIT,
        'candidate_records':len(checked),'record_limit':record_limit,'edges_examined':edge_count,
        'frontier_remaining':frontier,'gaps':sorted(set(gaps)),
        'anchor_matching':('BOUNDED_PAIRS_AND_SUBSTANTIVE_CONTENT_TERMS' if terms else 'EXACT_ALIAS_SET' if identities else 'EXACT_ALIAS_OR_NUMBERED_PHRASE_OR_ALL_SUBJECT_TERMS'),
        'rejected_subject_candidates':rejected,
        'query_strategy':'BOUNDED_SUBJECT_PAIRS' if terms else 'EXPLICIT_SUBJECT',
        'qualification':'BOUNDED_NAVIGATION; SEMANTIC_SUFFICIENCY_NOT_ASSESSED'}
