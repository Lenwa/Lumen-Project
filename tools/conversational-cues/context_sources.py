"""Authored-map projection and bounded retained-History working packets.

No model, writes, source acquisition, authority promotion or propagation here.
The existing pilot owns publication and commits coverage only after readback.
"""
import hashlib
import json
import re
import sys
import time
from lumen_core.investigation.salience import rank_key, tokens
from lumen_core.workspace_store import content_digest,REFERENCE_FIELDS,FIELDS


def _page_parse_fits(value, limit=4*1024*1024):
    """Bound aggregate retained Python objects, including parsed capture graphs."""
    pending=[value];seen=set();size=0
    while pending:
        item=pending.pop()
        if id(item) in seen:continue
        seen.add(id(item));size+=sys.getsizeof(item)
        if size>limit:return False
        if isinstance(item,dict):pending.extend(item.keys());pending.extend(item.values())
        elif isinstance(item,(list,tuple,set)):pending.extend(item)
        elif hasattr(item,'__dict__'):pending.append(vars(item))
    return True


def source_record(note, store_id, *, offset=0, max_chars=12000):
    body=note['body']
    keys=FIELDS|{'note_id','revision_no','recorded_at','edited_by','edited_by_model_instance','supersedes_note_id','supersedes_revision','deleted_at'}
    normalized=[{k:r.get(k) for k in REFERENCE_FIELDS|{'ordinal'}} for r in note.get('references',[])]
    sha=content_digest({k:note[k] for k in keys},normalized)
    if note.get('result')!='OK' or note.get('deleted_at') or sha!=note['content_sha256']:
        raise ValueError('WORKING_SOURCE_IDENTITY_MISMATCH')
    if type(offset) is not int or not 0<=offset<=len(body):raise ValueError('SOURCE_OFFSET')
    if type(max_chars) is not int or not 1<=max_chars<=32000:raise ValueError('SOURCE_LIMIT')
    end=min(len(body),offset+max_chars)
    return {'ref':{'store_kind':'WORKING_SOURCE','store_id':store_id,'kind':'NOTE',
                   'object_id':note['note_id'],'revision':note['revision_no'],
                   'content_sha256':sha,'span_id':f'characters:{offset}:{end}'},
            'text':body[offset:end],'qualification':'Verified Workspace working source, outside the fixed controller view.',
            'source_complete':end==len(body),'next_offset':end,'total_characters':len(body)}


def project_map(note, store_id):
    record=source_record(note,store_id,max_chars=32000)
    if not record['source_complete']:raise ValueError('MAP_EXCEEDS_WORKING_LIMIT')
    body=note['body'];nodes=[];edges=[]
    pattern=r'^\*\*([A-Z]) — (.+?)\.\*\* (.*?)(?=\n\n\*\*[A-Z] —|\n## Connections|\Z)'
    for m in re.finditer(pattern,body,re.M|re.S):
        nodes.append({'id':m[1],'label':m[2],'text':m[3].strip(),
                      'source_chars':[m.start(),m.end()]})
    ids=[n['id'] for n in nodes]
    if not nodes or len(ids)!=len(set(ids)):raise ValueError('MAP_NODE_IDENTITIES')
    for line in body.splitlines():
        if not re.match(r'^\| R\d+ \|',line):continue
        cols=[c.strip() for c in line.strip('|').split('|')]
        if len(cols)!=5 or len(cols[1].split('→'))!=2:raise ValueError('MAP_EDGE_SHAPE')
        a,b=[v.strip() for v in cols[1].split('→')]
        if a not in ids or b not in ids:raise ValueError('MAP_ENDPOINT_MISSING')
        edges.append({'id':'MAP:'+cols[0],'source':a,'target':b,'kind':cols[2],
                      'reason':cols[3],'limits':cols[4]})
    if not edges or len({e['id'] for e in edges})!=len(edges):raise ValueError('MAP_EDGE_IDENTITIES')
    return {'schema':'LUMEN-AUTHORED-MAP-1','source':record['ref'],'nodes':nodes,'edges':edges,
            'references':note.get('references',[]),'records':[record],
            'qualification':'Authored semantic relationships; interpretation and direction preserved. Structural SOURCE references are not semantic edges.'}


def map_binding_current(association, projection):
    linked=any(not str(v).startswith('E:') for v in association.get('endpoints',[])) or any(str(v).startswith('MAP:') for v in association.get('related_ids',[]))
    if not linked:return True
    bound=association.get('map_source',{});current=projection.get('source',{})
    return bool(bound) and all(bound.get(k)==current.get(k) for k in ('store_id','object_id','revision','content_sha256'))


def lookup_web(projection, web, query, *, max_query_chars=300, require_all_terms=False, min_terms=1):
    if type(max_query_chars) is not int or not 1<=max_query_chars<=6000 or not isinstance(query,str) or not 0<len(query)<=max_query_chars:raise ValueError('LOOKUP_QUERY_LIMIT')
    nodes=projection.get('nodes',[]);edges=projection.get('edges',[]);assocs=web.get('associations',[])
    found={n['id'] for n in nodes if query in (n['id'],n['label'])}
    found.update(e['id'] for e in edges if query==e['id'])
    found.update(a['id'] for a in assocs if query==a['id'])
    if not found:
        candidates=[dict(n,text=n['label']+' '+n['text'],ref={'object_id':n['id']}) for n in nodes]
        candidates += [dict(a,text=a.get('title','')+' '+a.get('meaning',''),ref={'object_id':a['id']}) for a in assocs]
        ranked=sorted((x for x in candidates if (tokens(query)<=tokens(x['text']) if require_all_terms else len(tokens(query)&tokens(x['text']))>=min_terms)),key=lambda x:rank_key(x,query))
        found.update(x['id'] for x in ranked[:3])
    selected_edges=[e for e in edges if {e['id'],e['source'],e['target']}&found]
    endpoints=found|{x for e in selected_edges for x in (e['source'],e['target'])}
    matched=[a for a in assocs if {a['id'],*a.get('endpoints',[]),*a.get('related_ids',[])}&endpoints]
    selected_assocs=[a for a in matched if map_binding_current(a,projection)]
    return {'query':query,'nodes':[n for n in nodes if n['id'] in endpoints],
            'edges':selected_edges,'associations':selected_assocs,
            'unresolved_associations':[dict(a,gap='MAP_SOURCE_CHANGED') for a in matched if not map_binding_current(a,projection)],
            'qualification':'Incident-edge discovery works from either endpoint; edge direction/meaning is not reversed. Lookup does not strengthen a connection.'}


def follow_workspace(projection, web, identifier, get, store_id, *, offset=0, max_chars=12000, revision=None):
    routes=[{'target_kind':'NOTE','target_id':projection.get('source',{}).get('object_id'),
             'target_store_id':store_id,'target_revision':projection.get('source',{}).get('revision'),
             'target_sha256':projection.get('source',{}).get('content_sha256')},*projection.get('references',[])]
    for a in web.get('associations',[]):
        for e in [*a.get('evidence',[]),*a.get('last_refinement',{}).get('evidence',[])]:
            r=e.get('ref',{})
            if r.get('kind')=='NOTE':routes.append({'target_kind':'NOTE','target_id':r.get('object_id'),
                'target_store_id':r.get('store_id'),'target_revision':r.get('revision'),'target_sha256':r.get('content_sha256')})
    routes=[r for r in routes if r.get('target_kind')=='NOTE' and r.get('target_id')==identifier and r.get('target_store_id')==store_id and type(r.get('target_revision')) is int]
    if revision is not None:
        if type(revision) is not int:raise ValueError('SOURCE_REVISION_SHAPE')
        routes=[r for r in routes if r['target_revision']==revision]
    if not routes:
        raise ValueError('SOURCE_ROUTE_UNRESOLVED')
    if len({r['target_revision'] for r in routes})>1:raise ValueError('SOURCE_ROUTE_AMBIGUOUS')
    hashes={r['target_sha256'] for r in routes if r.get('target_sha256')}
    if len(hashes)>1:raise ValueError('SOURCE_ROUTE_DIGEST_CONFLICT')
    route=next((r for r in routes if r.get('target_sha256')),routes[0])
    note=get(identifier,revision=route['target_revision'])
    if note.get('note_id')!=identifier or note.get('revision_no')!=route['target_revision']:
        raise ValueError('SOURCE_REVISION_MISMATCH')
    if route.get('target_sha256') and note.get('content_sha256')!=route['target_sha256']:
        raise ValueError('SOURCE_DIGEST_MISMATCH')
    record=source_record(note,store_id,offset=offset,max_chars=max_chars)
    return {'records':[record],'references':note.get('references',[]),
            'source_complete':record['source_complete'],'next_offset':record['next_offset']}


def map_cue(projection, identifier):
    edge=next(e for e in projection['edges'] if e['id']==identifier)
    labels={n['id']:n['label'] for n in projection['nodes']}
    return {'id':identifier,'title':labels[edge['source']]+' → '+labels[edge['target']],
            'cue':(labels[edge['source']]+' → '+labels[edge['target']]+': '+edge['reason'])[:400],
            'applies_when':('When these particular encounters are relevant. '+edge['kind'])[:300],
            'quiet_when':edge['limits'][:300],'source_refs':[projection['source']],
            'qualification':edge['kind'],'full_meaning_and_limits_in_source':True}


def history_page(rows, view_vector_id, head_sequence, cursor=None, *, max_chars=10000, allow_gaps=False):
    cursor=dict(cursor or {'sequence':1,'offset':0});start=dict(cursor);records=[];used=0
    if any(type(cursor.get(k)) is not int for k in ('sequence','offset')) or cursor['sequence']<1 or cursor['offset']<0:
        raise ValueError('HISTORY_CURSOR_SHAPE')
    if not 1<=max_chars<=64000:raise ValueError('HISTORY_PACKET_LIMIT')
    for row in rows:
        sequence=row['sequence_no']
        if sequence<cursor['sequence']:continue
        if sequence>head_sequence:break
        if sequence!=cursor['sequence']:
            if not allow_gaps or cursor['offset']:raise ValueError('HISTORY_COVERAGE_GAP')
            cursor={'sequence':sequence,'offset':0}
        text=row['text'];offset=cursor['offset']
        if offset>len(text):raise ValueError('HISTORY_OFFSET_CHANGED')
        end=min(len(text),offset+max_chars-used);fragment=text[offset:end]
        sha=hashlib.sha256(text.encode()).hexdigest()
        ref=dict(row['ref'],store_kind='WORKING_SOURCE',kind='RETAINED_HISTORY_PASSAGE',
                 source_view_vector_id=view_vector_id,span_id=f'record-text:{sha}:{offset}:{end}')
        records.append({'ref':ref,'underlying_ref':row['ref'],'text':fragment,'sequence_no':sequence,
                        'record_text_sha256':sha,'span_chars':[offset,end],
                        'record_text_complete':end==len(text),'source_routes':row.get('sources',[]),
                        'recorded_at':row.get('recorded_at'),'occurred_at':row.get('occurred_at')})
        used+=len(fragment)
        cursor={'sequence':sequence+1,'offset':0} if end==len(text) else {'sequence':sequence,'offset':end}
        if used>=max_chars:break
    if not records and cursor['sequence']<=head_sequence:raise ValueError('HISTORY_COVERAGE_GAP')
    return {'schema':'LUMEN-HISTORY-COVERAGE-1','view_vector_id':view_vector_id,'head_sequence':head_sequence,
            'from_cursor':start,'next_cursor':cursor,'records':records,'complete':cursor['sequence']>head_sequence,
            'qualification':'Coverage of supplied retained archive-record text, not linked original conversations. Admission and occurrence dates differ; original source routes remain unread unless explicitly followed.'}


def retained_adapter(research, run_id):
    # Same exact-profile custody check used by ResearchProfiles.call. No start,
    # resume, recovery or automatic fall-through to another source selection.
    if not hasattr(research,'primary'):return research
    for adapter in (research.primary,*research.retained):
        try:adapter._recovery_authority(run_id)
        except ValueError as error:
            if str(error)!='No recovery authority for this fixed profile':raise
        else:return adapter
    raise ValueError('Run outside the explicitly retained research profiles')


def episode_page(rows, view_vector_id, head_sequence, cursor=None, *, max_chars=32000,
                 max_episodes=4,max_source_chars=16000,source_offsets=None,source_offset_episodes=None,
                 resolve=None,allow_gaps=False):
    """Consecutive source-defined encounters, with exact original-byte windows.

    Archive sequence is coverage order, not conversation chronology. A source
    group is a structural aid; the reviewer decides whether its ideas connect.
    """
    from lumen_core.investigation.source_navigation import Capture,locators
    if type(max_episodes) is not int or not 1<=max_episodes<=8:raise ValueError('EPISODE_LIMIT')
    if type(max_source_chars) is not int or not 1<=max_source_chars<=32000:raise ValueError('EPISODE_SOURCE_LIMIT')
    eligible=[];keys=[];previous=None;following=None
    for row in rows:
        if cursor and row['sequence_no']<cursor['sequence']:continue
        key=row.get('episode_key') or 'record:'+str(row['sequence_no'])
        if key!=previous:
            if len(keys)>=max_episodes:following=row;break
            keys.append(key);previous=key
        eligible.append(row)
    # Group ownership makes an earlier A offset survive an intervening B row.
    # Ranges describe navigation scope, never supplied or completed source text.
    prior_owners={scope:[owner for owner in owners if isinstance(owner,dict) and
        isinstance(owner.get('key'),str) and type(owner.get('from_sequence')) is int and
        type(owner.get('through_sequence')) is int and 0<owner['from_sequence']<=owner['through_sequence']]
        for scope,owners in (source_offset_episodes or {}).items() if isinstance(owners,list)}
    groups=[];row_groups={}
    for row in eligible:
        key=row.get('episode_key') or 'record:'+str(row['sequence_no']);sequence=row['sequence_no']
        if not groups or groups[-1]['key']!=key:
            previous=[owner['from_sequence'] for owners in prior_owners.values() for owner in owners
                if owner['key']==key and (owner['from_sequence']<=sequence<=owner['through_sequence'] or
                    owner.get('open_end') is True and sequence==owner['through_sequence']+1)]
            groups.append({'key':key,'from_sequence':min(previous,default=sequence),
                           'through_sequence':sequence,'open_end':False})
        groups[-1]['through_sequence']=sequence;row_groups[sequence]=groups[-1]
    if groups:groups[-1]['open_end']=following is None and groups[-1]['through_sequence']<head_sequence
    group_id=lambda owner:(owner['key'],owner['from_sequence'])
    group_index={group_id(owner):owner for owner in groups}
    scope_groups={scope:{group_id(owner) for owner in owners if group_id(owner) in group_index}
                  for scope,owners in prior_owners.items()}
    page=history_page(eligible,view_vector_id,head_sequence,cursor,max_chars=max_chars,allow_gaps=allow_gaps)
    by_seq={r['sequence_no']:r for r in eligible};episodes=[];original=[];remaining=max_source_chars
    offsets=dict(source_offsets or {});pending=False;seen_sources={};parsed=None
    for record in page['records']:
        row=by_seq[record['sequence_no']];key=row.get('episode_key') or 'record:'+str(row['sequence_no'])
        if not episodes or episodes[-1]['key']!=key:
            episodes.append({'key':key,'record_sequences':[],'source_gaps':[],
                             'grouping_basis':'Exact conversation locator or shared declared source; no inferred semantic equivalence.'})
        ep=episodes[-1];ep['record_sequences'].append(record['sequence_no'])
        roles=row.get('source_refs',[])
        if not roles:ep['source_gaps'].append({'status':'SOURCE_BINDING_UNAVAILABLE'})
        for role in roles:
            if role.get('role') in ('FIELDS_SOURCE_ID',):continue
            provenance=row.get('episode_provenance','')
            addresses=locators(provenance)
            anchor_key=addresses[0] if len(addresses)==1 else (addresses or None)
            source_key=json.dumps([role.get('target'),role.get('binding',{}).get('source_hash'),anchor_key],sort_keys=True)
            if source_key in seen_sources:
                scope=seen_sources[source_key]
                if scope is not None:scope_groups.setdefault(scope,set()).add(group_id(row_groups[record['sequence_no']]))
                continue
            seen_sources[source_key]=None
            source=resolve(role) if resolve else {'status':'SOURCE_ROUTE_UNRESOLVED'}
            if source.get('status')!='OK' or not isinstance(source.get('text'),str):
                ep['source_gaps'].append({'source_ref':role.get('target'),'status':source.get('status','SOURCE_ROUTE_UNRESOLVED')});continue
            # One operation-local entry, keyed by target and verified digest.
            # Compare the immutable text too: a resolver's claimed digest alone
            # cannot authorize reuse of different bytes. Roles/anchors stay separate.
            reuse=(parsed is not None and parsed[0]==role.get('target') and
                   parsed[3]==source.get('sha256') and parsed[1]==source['text'])
            if reuse:_,_,raw,sha,is_capture,capture=parsed
            else:
                parsed=None
                raw=source['text'].encode('utf-8');sha=hashlib.sha256(raw).hexdigest()
            expected=role.get('binding',{}).get('source_hash')
            if source.get('sha256')!=sha or expected is not None and expected!='sha256:'+sha:
                ep['source_gaps'].append({'source_ref':role.get('target'),'status':'SOURCE_HASH_MISMATCH'});continue
            if not reuse:
                try:doc=json.loads(source['text'])
                except ValueError:doc=None
                is_capture=isinstance(doc,dict) and doc.get('capture_kind')=='PUBLIC_MESSAGE_PROJECTION_WITH_EXACT_CONTENT_VALUES'
                del doc
                capture=None
            spans=[(0,len(raw),{'source_ref':role['target'],'speaker':'UNSPECIFIED_IN_UNSTRUCTURED_SOURCE'})]
            if is_capture:
                if not locators(provenance):
                    ep['source_gaps'].append({'source_ref':role.get('target'),'status':'EXACT_LOCATOR_UNAVAILABLE'});continue
                try:
                    deadline=time.monotonic()+10
                    if capture is None:capture=Capture(raw,sha,deadline=deadline)
                    else:
                        capture.deadline=deadline;capture.check_deadline()
                    nav=capture.resolve(provenance,16384)
                except ValueError as error:
                    ep['source_gaps'].append({'source_ref':role.get('target'),'status':str(error)});continue
                spans=[(s['byte_offset'],s['byte_offset']+s['byte_length'],
                        {'conversation_id':capture.conversation,**{k:v for k,v in capture.nodes[s['node_id']][0].items() if k in ('node_id','role','channel','parent','create_time','timestamp')}}) for s in nav.get('spans',[])]
            if not reuse:
                # Evict before retaining another target. Large captures remain
                # readable through the original uncached path.
                if len(raw)<=1024*1024 and _page_parse_fits((role.get('target'),source['text'],raw,sha,is_capture,capture)):
                    parsed=(role.get('target'),source['text'],raw,sha,is_capture,capture)
            if not spans:
                ep['source_gaps'].append({'source_ref':role.get('target'),'status':nav['status']});continue
            if is_capture and nav.get('gaps'):ep['source_gaps'].append({'source_ref':role.get('target'),'status':'PARTIAL_NAVIGATION','gaps':nav['gaps']})
            scope_key=hashlib.sha256(json.dumps([source_key,sha,spans]).encode()).hexdigest()
            seen_sources[source_key]=scope_key
            scope_groups.setdefault(scope_key,set()).add(group_id(row_groups[record['sequence_no']]))
            position=offsets.get(scope_key,0);length=sum(len(raw[a:b].decode('utf-8')) for a,b,_ in spans)
            if type(position) is not int or not 0<=position<=length:raise ValueError('EPISODE_SOURCE_OFFSET_CHANGED')
            passed=0
            for start,end,message_identity in spans:
                text=raw[start:end].decode('utf-8');size=len(text)
                if position>=passed+size:passed+=size;continue
                local=max(0,position-passed);take=min(size-local,remaining)
                if take:
                    fragment=text[local:local+take];begin=start+len(text[:local].encode('utf-8'));count=len(fragment.encode('utf-8'))
                    base=dict(row['ref'],kind='operational_journal',object_id='local:source:'+role['target'],content_sha256=sha,revision=None,
                              span_id=f'utf8:{sha}:{begin}:{count}')
                    original.append({'ref':dict(base,store_kind='WORKING_SOURCE',kind='RETAINED_EPISODE_SOURCE',source_view_vector_id=view_vector_id),
                        'underlying_ref':base,'text':fragment,'source_ref':role['target'],'source_sha256':sha,'span_bytes':[begin,begin+count],'message_identity':message_identity,
                        'qualification':'Exact registered original bytes; '+('declared hash verified.' if expected else 'registry identity only; no declared binding hash.')})
                    remaining-=take;position+=take
                passed+=size
            offsets[scope_key]=position
            if position<length:pending=True
    archive_next=page['next_cursor']
    effective_cursor=page['from_cursor'] if pending else archive_next
    active_groups={group_id(owner) for owner in groups if owner['through_sequence']>=effective_cursor['sequence'] or
        owner['open_end'] and owner['through_sequence']+1==effective_cursor['sequence']}
    # Completed scopes live until their episode is left, even when the current
    # window names another source. Unowned legacy offsets survive only if read.
    owners={scope:[group_index[ident] for ident in sorted(identities&active_groups)]
            for scope,identities in scope_groups.items() if scope in offsets and identities&active_groups}
    page.update(schema='LUMEN-HISTORY-EPISODES-1',episodes=episodes,original_records=original,
                archive_next_cursor=archive_next,selected_original_passages_complete=not pending,
                source_offsets={k:v for k,v in offsets.items() if k in owners},source_offset_episodes=owners,
                qualification='Source-defined episode candidates, not semantic conclusions. Coverage is supplied record text plus explicitly listed original windows, never every linked conversation. Admission dates are not event dates; unavailable sources and ambiguous branches remain gaps.')
    if pending:page.update(next_cursor=dict(page['from_cursor']),complete=False)
    return page


def retained_history_page(research, run_id, expected_view, coverage=None, *, max_chars=10000,
                          max_records=48,max_episodes=4,max_source_chars=16000):
    """Read the existing approved prefix; this does not resume or refresh a run."""
    from lumen_core.investigation.history_native import history_connection
    from lumen_core.investigation.adapters.history_native import project_event,bind_record
    research=retained_adapter(research,run_id)
    retained=research._authorized_snapshot(run_id)
    views,fixed=research._status_views(run_id,retained)
    if views.vector_id!=expected_view or not fixed:raise ValueError('HISTORY_VIEW_CHANGED')
    if coverage and coverage['view_vector_id']!=expected_view:raise ValueError('HISTORY_COVERAGE_VIEW_MISMATCH')
    manifest=json.loads(views.manifest_bytes)
    head=next(s for s in manifest['stores'] if s['store_kind']=='CORE')['head']
    head=head['sequence_no'] if head else 0
    cursor=coverage.get('next_cursor') if coverage else None;sequence=(cursor or {}).get('sequence',1)
    if type(max_records) is not int or not 1<=max_records<=96:raise ValueError('HISTORY_RECORD_LIMIT')
    deadline=time.monotonic()+20;rows=[]
    with history_connection(views,research.live_source_config,deadline) as db:
        from lumen_core.investigation.adapters.sources import resolve_binding
        from lumen_core.investigation.source_navigation import locator,provenance_text
        cache={}
        for raw in db.execute('SELECT * FROM archive_event WHERE sequence_no>=? AND sequence_no<=? ORDER BY sequence_no LIMIT ?',(sequence,head,max_records)):
            raw=dict(raw)
            if bytes(raw['exact_bytes']).decode('utf-8')!=raw['payload_json']:raise ValueError('HISTORY_EXACT_BYTES_CHANGED')
            record,metadata=project_event(raw,views);record=bind_record(record,views)
            fields=metadata.get('history_record',{}).get('fields',{})
            provenance=provenance_text(fields)
            address=locator(provenance);roles=record.get('source_refs',[])
            primary=next((r['target'] for r in roles if r.get('role')=='PRIMARY_SEMANTIC_SUPPORT'),None)
            fallback=next((r['target'] for r in roles if r.get('role')!='FIELDS_SOURCE_ID'),None)
            record.update(episode_provenance=provenance,episode_key=('conversation:'+address[0] if address else 'source:'+(primary or fallback)) if address or primary or fallback else 'record:'+str(raw['sequence_no']))
            rows.append(record)
        return episode_page(rows,expected_view,head,cursor,max_chars=max_chars,max_episodes=max_episodes,
                            max_source_chars=max_source_chars,source_offsets=(coverage or {}).get('source_offsets'),
                            source_offset_episodes=(coverage or {}).get('source_offset_episodes'),
                            resolve=lambda role:resolve_binding(role,db,cache))
