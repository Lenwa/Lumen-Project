"""Bounded ordinary-chat recollection in one read-only SQLite transaction.

The host supplies its detected subject. This is not a sealed Research view,
does not start a run, and does not observe chat messages independently.
"""
from contextlib import closing
import hashlib
import heapq
import json
from pathlib import Path
import sqlite3
import time

from .investigation.contracts import Policy
from .investigation.orientation import ANCHOR_LIMIT, CANDIDATE_LIMIT, LEXICAL_CANDIDATE_LIMIT, RECORD_LIMIT
from .investigation.salience import ENTRY_IDS, TEMPORAL_FIELDS, entry_identity, metadata, rank_key

HISTORY = "COALESCE(json_extract(payload_json,'$.body.history_record'),json_extract(payload_json,'$.history_record'))"
CANDIDATE = "COALESCE(json_extract(payload_json,'$.body.candidate_id'),json_extract(payload_json,'$.candidate_id'))"
CTE = 'WITH h AS (SELECT event_id,sequence_no,event_type,occurred_at,recorded_at,source_ref,'+HISTORY+' AS history,'+CANDIDATE+' AS candidate_id FROM archive_event WHERE sequence_no<=?) '
ALIAS = "CASE json_extract(history,'$.record_type') "+' '.join(
    "WHEN '"+kind+"' THEN trim(json_extract(history,'$.fields."+field+"'))" for kind,field in ENTRY_IDS.items())+' END'
SELECT = 'SELECT event_id,sequence_no,event_type,occurred_at,recorded_at,source_ref,history,candidate_id FROM h '
ORIENTATION_BACKEND_SECONDS = 15


def _authored_navigation(path,roots,check_time):
    """Read the configured bundle once; never open its embedded original paths."""
    if path is None:
        return {},{},None
    from .investigation.navigation import LIMIT,unpack
    from .investigation.paths import open_checked
    with open_checked(Path(path),mode='rb',roots=roots) as selected:
        raw = selected.file.read(LIMIT+1)
    check_time()
    bundle,documents = unpack(raw)
    digest = hashlib.sha256(raw).hexdigest()
    outgoing,incoming,maps = {},{},{}
    for anchor in bundle['anchors']:
        check_time()
        artifact = anchor['map_artifact']
        if artifact not in maps:
            index = {}
            for entry in documents[artifact]:
                if isinstance(entry,dict) and isinstance(entry.get('candidate_id'),str):
                    index.setdefault(entry['candidate_id'],[]).append(entry)
            maps[artifact] = index
        entries = maps[artifact].get(anchor['candidate_id'],[])
        if len(entries)!=1:
            raise ValueError('Navigation map anchor is absent or ambiguous')
        pointers = entries[0].get('related_local_records',[])
        if not isinstance(pointers,list) or any(not isinstance(p,str) for p in pointers):
            raise ValueError('Navigation pointer inventory shape')
        source = dict(anchor,pointers=pointers)
        outgoing[anchor['event_id']] = source
        for pointer in dict.fromkeys(pointers):
            incoming.setdefault(pointer,[]).append(source)
    check_time()
    return outgoing,incoming,{'bundle_sha256':digest,
        'artifacts':{name:item['sha256'] for name,item in bundle['artifacts'].items()}}


def _link_sql(field):
    return ("CASE WHEN json_type(history,'$.temporal_links."+field+"') IS NOT NULL "
            "THEN json_extract(history,'$.temporal_links."+field+"') "
            "ELSE json_extract(history,'$.fields."+field+"') END")


def _links(record):
    history = record['history_record']
    fields = history.get('fields',{})
    fields = fields if isinstance(fields,dict) else {}
    links = history.get('temporal_links',{})
    links = links if isinstance(links,dict) else {}
    for field,label in TEMPORAL_FIELDS.items():
        if field in links or field in fields:
            yield field,label,links[field] if field in links else fields[field],field in links


def _excerpt(literal,query,maximum):
    raw = literal.encode('utf-8')
    offset = 0
    if len(raw)>maximum:
        folded = literal.casefold()
        hits = [folded.find(term) for term in query.casefold().split() if term in folded]
        if hits:
            position = min(hits)
            # Case folding can expand characters, so map back to original bytes.
            chars = 0
            for char in literal:
                if chars>=position:
                    break
                chars += len(char.casefold())
                offset += len(char.encode('utf-8'))
            offset = max(0,offset-min(256,maximum//4))
            while offset<len(raw) and raw[offset]&0xc0==0x80:
                offset += 1
    text = raw[offset:offset+maximum].decode('utf-8',errors='ignore')
    return text,{'byte_offset':offset,'byte_length':len(text.encode('utf-8')),
                 'total_bytes':len(raw),'text_sha256':hashlib.sha256(raw).hexdigest()}


def orient_history(path,query,*,limit,navigation_path=None,search_context=None):
    path = Path(path).resolve()
    if not path.is_file():
        raise FileNotFoundError('The configured HISTORY database is unavailable')
    policy = Policy()
    deadline = time.monotonic()+ORIENTATION_BACKEND_SECONDS
    from .history_lexical import LexicalQuery
    lexical=LexicalQuery(query,search_context)
    checked,selected,relations,alias_cache = {},{},{},{}
    gaps = set()
    frontier = False

    def check_time():
        if time.monotonic()>deadline:
            raise TimeoutError('HISTORY orientation exceeded fifteen seconds')

    authored_out,authored_in,navigation = _authored_navigation(navigation_path,(path.parent,),check_time)

    def decode(row,history=None):
        if history is None:history = json.loads(row[6]) if row[6] is not None else None
        if not isinstance(history,dict):
            return None
        return {'event_id':row[0],'sequence':row[1],'record_type':row[2],
                'recorded_at':row[4],'source_ref':row[5],'history_record':history,
                'salience':metadata(history,row[3]),'ref':{'object_id':row[0]},
                'candidate_id':row[7],
                'identity_aliases':[a for a in (row[0],entry_identity(history)[1],row[7],'H'+str(row[1]))
                                    if isinstance(a,str) and a],
                'text':json.dumps(history,ensure_ascii=False)}

    with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
        db.execute('PRAGMA query_only=ON')
        db.set_progress_handler(lambda: int(time.monotonic()>deadline),1000)
        db.execute('BEGIN')
        head = db.execute('SELECT COALESCE(MAX(sequence_no),0) FROM archive_event').fetchone()[0]
        pool = [];exact_count=0
        # One read-scoped scan supplies ranking AND complete alias ambiguity.
        # Keep only the bounded best anchor rows, never the full record bodies.
        # ALIAS retains SQLite's space-only trim rather than Python's strip.
        ranked=[]
        with closing(db.execute(CTE+SELECT.replace(' FROM h ', ','+ALIAS+' AS exact_alias FROM h '),(head,))) as rows:
            for row in rows:
                check_time()
                handles={value for value in (row[0],row[8],row[7],'H'+str(row[1])) if isinstance(value,str)}
                for handle in handles:
                    previous=alias_cache.get(handle)
                    if previous is None:alias_cache[handle]=(row[0],1)
                    elif previous[0]!=row[0]:alias_cache[handle]=(None,2)
                exact=query in handles
                history=json.loads(row[6]) if row[6] is not None else None
                score=0
                if isinstance(history,dict):
                    _,ident=entry_identity(history)
                    score=1000 if query in (row[0],ident) else lexical.score(history)
                if not exact and not score:continue
                item=(int(exact),score,row[1],row,history)
                if len(ranked)<LEXICAL_CANDIDATE_LIMIT+1:heapq.heappush(ranked,item)
                elif item[:3]>ranked[0][:3]:heapq.heapreplace(ranked,item)
        check_time()
        for n,(exact,score,sequence,row,history) in enumerate(sorted(ranked,reverse=True)):
            check_time()
            if n==LEXICAL_CANDIDATE_LIMIT:
                frontier = True
                break
            record = decode(row,history) if isinstance(history,dict) else None
            exact_count+=exact
            checked[row[0]] = record
            if record is not None:
                pool.append(record)
        exact_ambiguous=exact_count>1
        if exact_ambiguous:gaps.add('EXACT_ALIAS_AMBIGUOUS')
        anchors = [] if exact_ambiguous else sorted(pool,key=lambda r:(rank_key(r,query)[0],-lexical.context_score(r['history_record']),*rank_key(r,query)[1:]))[:ANCHOR_LIMIT]
        frontier |= len(pool)>len(anchors)
        # Match incoming edges for all selected anchors in one current read.
        # Retain each anchor's own bounded list; a crowded newer neighborhood
        # must not hide an older anchor's correction behind a global SQL LIMIT.
        incoming_ids={anchor['event_id']:[] for anchor in anchors}
        anchor_aliases={anchor['event_id']:set(anchor['identity_aliases']) for anchor in anchors}
        aliases=sorted(set().union(*anchor_aliases.values())) if anchors else []
        if aliases:
            fields=list(TEMPORAL_FIELDS)
            placeholders=','.join('?' for _ in aliases)
            where=' OR '.join('trim('+_link_sql(field)+') IN ('+placeholders+')' for field in fields)
            projected=','.join(_link_sql(field) for field in fields)
            with closing(db.execute(CTE+'SELECT event_id,'+projected+' FROM h WHERE '+where+' ORDER BY sequence_no DESC',
                                    [head]+aliases*len(fields))) as rows:
                for row in rows:
                    check_time()
                    targets={value.strip(' ') for value in row[1:] if isinstance(value,str)}
                    for ident,handles in anchor_aliases.items():
                        if targets & handles and len(incoming_ids[ident])<=CANDIDATE_LIMIT:
                            incoming_ids[ident].append(row[0])
                    if all(len(ids)>CANDIDATE_LIMIT for ids in incoming_ids.values()):
                        break

        for anchor in anchors:
            selected[anchor['event_id']] = dict(anchor,orientation={'reason':'SEARCH_ANCHOR'})

        def lookup(ident):
            nonlocal frontier
            if ident not in checked:
                if len(checked)>=CANDIDATE_LIMIT:
                    frontier = True
                    return None
                check_time()
                row = db.execute(CTE+SELECT+'WHERE event_id=?',(head,ident)).fetchone()
                checked[ident] = decode(row) if row is not None else None
            return checked[ident]

        def resolve(alias,*,authored=False):
            if not isinstance(alias,str) or not alias.strip() or any(c.isspace() for c in alias.strip()):
                gaps.add('LOCAL_TARGET_UNRESOLVED' if authored else 'TEMPORAL_TARGET_UNRESOLVED')
                return None
            alias = alias.strip()
            check_time()
            ident,count = alias_cache.get(alias,(None,0))
            if count!=1:
                gaps.add(('AMBIGUOUS_ALIAS' if count else 'LOCAL_TARGET_UNRESOLVED') if authored
                         else ('TEMPORAL_TARGET_AMBIGUOUS' if count else 'TEMPORAL_TARGET_UNRESOLVED'))
            return ident

        def follow(source,field,label,alias,in_metadata,anchor,*,incoming=False):
            target_id = resolve(alias)
            if target_id is None or (incoming and target_id!=anchor['event_id']):
                return
            if target_id==source['event_id']:
                gaps.add('TEMPORAL_SELF_LINK')
                return
            target = lookup(target_id)
            if target is None:
                return
            other = source if incoming else target
            if other['event_id'] not in selected:
                selected[other['event_id']] = dict(other,orientation={'reason':'RELATED_EVIDENCE',
                    'anchor':anchor['event_id'],'label':label})
            relation = {'source_event_id':source['event_id'],'target_event_id':target_id,'label':label,
                'source_anchor_id':source['salience']['anchor_id'],'target_anchor_id':target['salience']['anchor_id'],
                'qualification':{'authority':'NAVIGATION_ONLY','basis':'EXPLICIT_HISTORY_FIELD','field':field,
                    'location':'HISTORY_RECORD_TEMPORAL_LINKS' if in_metadata else 'LEGACY_TYPED_FIELDS',
                    'status':'REPORTED_RELATION_NOT_INDEPENDENTLY_VERIFIED','causation':'NOT_INFERRED'}}
            relations[(source['event_id'],field,target_id)] = relation

        def authored_link(source_spec,alias,anchor,*,incoming=False):
            source = lookup(source_spec['event_id'])
            if source is None:
                gaps.add('NAVIGATION_ANCHOR_UNAVAILABLE')
                return
            if source['candidate_id']!=source_spec['candidate_id']:
                gaps.add('NAVIGATION_ANCHOR_MISMATCH')
                return
            target_id = resolve(alias,authored=True)
            if target_id is None or (incoming and target_id!=anchor['event_id']):
                return
            if source['event_id']==target_id:
                gaps.add('LOCAL_SELF_LINK')
                return
            target = lookup(target_id)
            if target is None:
                return
            other = source if incoming else target
            if other['event_id'] not in selected:
                selected[other['event_id']] = dict(other,orientation={'reason':'RELATED_EVIDENCE',
                    'anchor':anchor['event_id'],'label':'AUTHORED_LOCAL_LINK'})
            artifact = source_spec['map_artifact']
            relations[(source['event_id'],'AUTHORED_LOCAL_LINK',target_id)] = {
                'source_event_id':source['event_id'],'target_event_id':target_id,'label':'AUTHORED_LOCAL_LINK',
                'source_anchor_id':source['salience']['anchor_id'],'target_anchor_id':target['salience']['anchor_id'],
                'qualification':{'authority':'NAVIGATION_ONLY','basis':'EXPLICIT_SIDECAR_LINK','handle':alias,
                    'bundle_sha256':navigation['bundle_sha256'],'artifact':artifact,
                    'artifact_sha256':navigation['artifacts'][artifact],'limitations':[],
                    'status':'AUTHORED_RELATION_NOT_INDEPENDENTLY_VERIFIED','causation':'NOT_INFERRED'}}

        for anchor in anchors:
            for field,label,alias,in_metadata in _links(anchor):
                follow(anchor,field,label,alias,in_metadata,anchor)
            aliases = [a for a in anchor['identity_aliases'] if a is not None]
            for n,ident in enumerate(incoming_ids[anchor['event_id']]):
                check_time()
                if n==CANDIDATE_LIMIT:
                    frontier = True
                    break
                source = lookup(ident)
                if source is None:
                    break
                for field,label,alias,in_metadata in _links(source):
                    if isinstance(alias,str) and alias.strip() in aliases:
                        follow(source,field,label,alias,in_metadata,anchor,incoming=True)

            authored = []
            if anchor['event_id'] in authored_out:
                source_spec = authored_out[anchor['event_id']]
                authored.extend((source_spec,pointer,False) for pointer in source_spec['pointers'][:CANDIDATE_LIMIT])
                frontier |= len(source_spec['pointers'])>CANDIDATE_LIMIT
            for alias in aliases:
                sources = authored_in.get(alias,[])
                authored.extend((source_spec,alias,True) for source_spec in sources[:CANDIDATE_LIMIT])
                frontier |= len(sources)>CANDIDATE_LIMIT
            frontier |= len(authored)>CANDIDATE_LIMIT
            for source_spec,alias,is_incoming in authored[:CANDIDATE_LIMIT]:
                check_time()
                authored_link(source_spec,alias,anchor,incoming=is_incoming)

    related = sorted((r for r in selected.values() if r['orientation']['reason']=='RELATED_EVIDENCE'),
                     key=lambda r:rank_key(r,query))
    # Preserve a linked change first, then its search anchors, so a crowded
    # authored frontier cannot consume every delivered slot before the anchor.
    ordered = related[:1]+[selected[r['event_id']] for r in anchors]+related[1:]
    record_limit = min(limit,RECORD_LIMIT,policy.max_entries)
    frontier |= len(ordered)>record_limit
    coverage = {'status':'PARTIAL','reasoner_sufficiency':'NOT_ASSESSED','hops':1,
                'anchor_limit':ANCHOR_LIMIT,'anchors':len(anchors),'candidate_limit':CANDIDATE_LIMIT,
                'candidate_records':len(checked),'record_limit':record_limit,
                'frontier_remaining':bool(frontier),'gaps':[]}
    result = {'schema':'LUMEN-HISTORY-ORIENTATION-1','query':query,'search_context':lexical.context,'match_mode':'REGULAR_PLURAL_WORDS_WITH_EXACT_ALIASES','scope':'ADMITTED_HISTORY',
              'history_head_sequence':head,'read_view':'SQLITE_READ_TRANSACTION_NOT_SEALED_RESEARCH_VIEW',
              'results':[],'relations':[],'coverage':coverage,
              'notice':'Host-detected subject; bounded historical evidence, not CURRENT state or independently verified truth. '
                       'Explicit temporal and configured authored links are navigation only. No Research run or copied snapshot is created.'}
    maximum = max(1,min(2048,policy.content_bytes//8))
    def fits():
        metadata_only = dict(result,results=[{k:v for k,v in r.items() if k not in ('history_record','record_excerpt')} for r in result['results']])
        return (len(json.dumps(metadata_only,ensure_ascii=False).encode())<=policy.metadata_bytes-512
                and len(json.dumps(result,ensure_ascii=False).encode())<=policy.context_bytes-512)
    for record in ordered[:record_limit]:
        text,span = _excerpt(record['text'],query,maximum)
        truncated = span['byte_length']!=span['total_bytes']
        row = {key:record[key] for key in ('event_id','sequence','record_type','recorded_at','source_ref','salience','orientation')}
        row.update(history_record=None if truncated else record['history_record'],
                   record_excerpt=text if truncated else None,record_truncated=truncated,span=span,
                   content_qualification='DERIVED_HISTORY_JSON_NOT_ORIGINAL_SOURCE_BYTES')
        result['results'].append(row)
        if not fits():
            result['results'].pop()
            gaps.add('ORIENTATION_METADATA_OR_CONTEXT_LIMIT')
    delivered = {r['event_id'] for r in result['results']}
    for relation in relations.values():
        if relation['source_event_id'] not in delivered and relation['target_event_id'] not in delivered:
            continue
        result['relations'].append(relation)
        if not fits():
            result['relations'].pop()
            gaps.add('ORIENTATION_METADATA_OR_CONTEXT_LIMIT')
    if any(r['record_truncated'] for r in result['results']):
        gaps.add('CONTENT_REMAINS_IN_HISTORY')
    if not anchors:
        gaps.add('NO_SUBJECT_MATCH')
    if coverage['frontier_remaining']:
        gaps.add('ORIENTATION_SCOPE_BOUNDED')
    coverage['gaps'] = sorted(gaps)
    return result
