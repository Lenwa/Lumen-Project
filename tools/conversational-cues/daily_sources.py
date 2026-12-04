"""Daily decisions as bounded navigation into the existing retained History view."""
import json
import re
import time
import copy

from context_sources import episode_page, history_page, retained_adapter

def episode_packet(epoch,selected_refs,coverage,limits):
    """Bounded selected encounter windows; never sum overlapping stream cursors."""
    key=lambda v:json.dumps(v,sort_keys=True,ensure_ascii=False,separators=(',',':'))
    selected={key(r) for r in selected_refs};streams=coverage.get('streams',{'selected':coverage});records=[];orientation=[];progress={};episodes=[];gaps=[]
    for name,page in streams.items():
        if page.get('view_vector_id')!=epoch['view_vector_id']:raise ValueError('Episode epoch mismatch')
        for field in ('records','original_records'):
            records.extend(r for r in page.get(field,[]) if key(r['ref']) in selected)
        orientation.extend(r for r in page.get('orientation_records',[]) if key(r['ref']) in selected)
        progress[name]={k:copy.deepcopy(v) for k,v in page.items() if k not in ('records','original_records','orientation_records','episodes')}
        episodes.extend(page.get('episodes',[]));gaps.extend(page.get('navigation_gaps',[]))
    unique=lambda rows:list({key(r):copy.deepcopy(r) for r in rows}.values())
    records=unique(records);orientation=unique(orientation)
    delivered={key(r['ref']) for r in records+orientation};missing=[copy.deepcopy(r) for r in selected_refs if key(r) not in delivered]
    original_keys={key(r['ref']) for page in streams.values() for r in page.get('original_records',[])}
    all_gaps=gaps+[g for e in episodes for g in e.get('source_gaps',[])]
    result={'schema':'LUMEN-EPISODE-PACKET-1','epoch':copy.deepcopy(epoch),'records':records,'orientation_records':orientation,
        'selected_encounters':list(dict.fromkeys(r['sequence_no'] for r in records if 'sequence_no' in r)),
        'encounters':copy.deepcopy(episodes),
        'stream_progress':progress,'remaining_ranges':copy.deepcopy(coverage.get('remaining_ranges',[])),
        'source_gaps':all_gaps,'missing_selected_refs':missing,
        'corrections':copy.deepcopy(coverage.get('corrections',[])),'navigation':copy.deepcopy(coverage.get('navigation',{})),
        'complete':bool(records) and not missing and not all_gaps and all(p.get('complete') is True and p.get('selected_original_passages_complete',True) is True for p in streams.values()) and all(r.get('record_text_complete',r.get('source_complete',key(r['ref']) in original_keys)) is True for r in records),
        'qualification':'Selected source windows only. Daily overview is navigation; overlapping streams are not an archive total. No unlisted original, intervening episode or model attention is claimed.'}
    if len(json.dumps(result,ensure_ascii=False).encode())>limits.get('max_bytes',32768):raise ValueError('Episode packet exceeds budget; retain progress and request fewer whole windows')
    return result


def daily_family(row):
    """Recognize the decision itself, not a later mention of a daily review."""
    history=row.get('daily_metadata',{}).get('history_record') or {}
    if not isinstance(history,dict):return None
    summary=history.get('summary');fields=history.get('fields') or {}
    if not isinstance(fields,dict):return None
    observation=fields.get('Observation')
    if not (isinstance(observation,str) and observation.startswith('# Reviewer morning consolidation') or
            isinstance(summary,str) and re.match(r'^(?:\d{1,2}\s+\w+\s+)?daily decision(?:\s*[:—-]|$)',summary.casefold())):
        return None
    families={r['target'].rsplit('/',1)[0]+'/' for r in row.get('source_refs',[])
              if r.get('target','').startswith('lumen-capture:') and '/' in r['target']}
    return next(iter(families)) if len(families)==1 else None


def select_episodes(episodes,coverage,max_episodes,max_records=48):
    if type(max_records) is not int or not 1<=max_records<=96:raise ValueError('HISTORY_RECORD_LIMIT')
    active=set((coverage or {}).get('active_episode_sequences',[]))
    if active:return [r for r in episodes if r['sequence_no'] in active]
    reviewed=set((coverage or {}).get('reviewed_episode_sequences',[]));groups=[]
    for row in episodes:
        if row['sequence_no'] in reviewed:continue
        if not groups or groups[-1][0].get('episode_key')!=row.get('episode_key'):groups.append([])
        groups[-1].append(row)
    count=min(max_episodes,len(groups))
    # Equal-spaced structural groups broaden the first encounter without handpicked topics.
    return [r for i in range(count) for r in groups[i*len(groups)//count]][:max_records]


def consolidation_page(daily, episodes, corrections, view, head, coverage=None, *,
                       max_chars=32000,max_episodes=4,max_source_chars=16000,max_records=48,resolve=None,
                       _selected=None):
    """Explicit sparse coverage of episodes; overview/changes are navigation only."""
    previous=coverage or {}
    if previous and previous['view_vector_id']!=view:raise ValueError('DAILY_VIEW_MISMATCH')
    sequence=daily['sequence_no'];same=previous.get('daily_sequence')==sequence
    prior=previous if same else {}
    selected=select_episodes(episodes,prior,max_episodes,max_records) if _selected is None else _selected
    selected=copy.deepcopy(selected)
    for row in selected:
        row['source_refs']=[r for r in row.get('source_refs',[]) if r.get('role')=='PRIMARY_SEMANTIC_SUPPORT']
    orientation=[];budget=min(12000,max_chars//3)
    offsets=dict(prior.get('orientation_offsets',{}));finished=set(prior.get('orientation_completed_sequences',[]))
    unread=[r for r in corrections if r['sequence_no'] not in finished]
    for row in [daily,*(unread[:4] if unread else corrections[:4])]:
        limit=budget if not orientation else min(2000,max_chars//8)
        seq=row['sequence_no'];offset=offsets.get(str(seq),0) if seq not in finished else 0
        record=history_page([row],view,head,{'sequence':seq,'offset':offset},max_chars=limit)['records'][0]
        record['navigation_role']='DAILY_OVERVIEW' if not orientation else 'LINKED_CHANGE'
        orientation.append(record)
        if seq not in finished:
            offsets[str(seq)]=record['span_chars'][1]
            if record['record_text_complete']:finished.add(seq)
    pending_orientation=any(r['sequence_no'] not in finished for r in [daily,*corrections])
    remaining=max_chars-sum(len(r['text']) for r in orientation)
    if remaining<1:raise ValueError('DAILY_CONTEXT_BUDGET')
    end=max((r['sequence_no'] for r in selected),default=sequence)
    start={'sequence':min((r['sequence_no'] for r in selected),default=end+1),'offset':0}
    page=episode_page(selected,view,end,prior.get('next_cursor',start) if prior.get('active_episode_sequences') else start,
        max_chars=remaining,max_episodes=max_episodes,max_source_chars=max_source_chars,
        source_offsets=previous.get('source_offsets') if same else None,
        source_offset_episodes=previous.get('source_offset_episodes') if same else None,resolve=resolve,allow_gaps=True)
    # The day-local end controls completion, but evidence remains bound to the full retained head.
    completed=list(previous.get('completed_daily_sequences',[]))
    batch_complete=page['complete'] and page['selected_original_passages_complete'] and not pending_orientation
    reviewed=list(prior.get('reviewed_episode_sequences',[]))
    if batch_complete:reviewed=sorted(set(reviewed)|{r['sequence_no'] for r in selected})
    day_complete=len(reviewed)==len(episodes)
    if day_complete and sequence not in completed:completed.append(sequence)
    page.update(schema='LUMEN-DAILY-EPISODES-1',coverage_key='consolidation_coverage',
        head_sequence=head,daily_sequence=sequence,daily_complete=day_complete,
        complete=day_complete,reviewed_episode_sequences=reviewed,
        orientation_offsets=offsets,orientation_completed_sequences=sorted(finished),
        active_episode_sequences=[] if batch_complete else [r['sequence_no'] for r in selected],
        completed_daily_sequences=completed,orientation_records=orientation,
        cohort_sequences=[r['sequence_no'] for r in episodes],
        navigation_gaps=(['NAVIGATION_WINDOWS_PENDING'] if pending_orientation else []),
        qualification='Daily overview and linked changes guide navigation; they are not independent corroboration. '
        'Initial original windows prioritize declared primary semantic support; audit manifests and other supporting routes are not auto-expanded. '
        'Only listed episode text and exact original windows were supplied. Sparse membership does not cover intervening records. '
        'The retained view can omit later corrections; no current-state or whole-day coverage is established.')
    return page


def pending_dailies(db,head,completed,project):
    """Find the next two eligible decisions; completed days cannot hide older ones."""
    sql="SELECT * FROM archive_event WHERE sequence_no<=?"
    args=[head]
    if completed:
        sql+=' AND sequence_no NOT IN ('+','.join('?' for _ in completed)+')';args+=list(completed)
    sql+=" AND (COALESCE(json_extract(payload_json,'$.body.history_record.summary'),json_extract(payload_json,'$.history_record.summary'),'') LIKE '%daily decision%' OR COALESCE(json_extract(payload_json,'$.body.history_record.fields.Observation'),json_extract(payload_json,'$.history_record.fields.Observation'),'') LIKE '# Reviewer morning consolidation%') ORDER BY sequence_no DESC"
    found=[]
    for raw in db.execute(sql,args):
        row=project(raw)
        if row is not None and daily_family(row):found.append(row)
        if len(found)==2:break
    return found


def cohort_chunk(db,head,family,after,project):
    rows=list(db.execute('SELECT * FROM archive_event WHERE sequence_no<=? AND sequence_no>? AND payload_json LIKE ? ORDER BY sequence_no LIMIT 513',
        (head,after,'%'+family+'%')))
    return ([r for raw in rows[:512] if (r:=project(raw)) is not None],len(rows)>512,
            rows[min(512,len(rows))-1]['sequence_no'] if rows else after)


def linked_changes(db,head,aliases,project):
    if not aliases:return []
    conditions=[];args=[head]
    for key in ('Corrects_ID','Revises_ID','Supersedes_ID','Resolves_ID'):
        paths=[f'$.{root}history_record.{section}.{key}' for root in ('body.','') for section in ('temporal_links','fields')]
        expression='COALESCE('+','.join("json_extract(payload_json,'"+p+"')" for p in paths)+')'
        conditions.append(expression+' IN ('+','.join('?' for _ in aliases)+')');args+=list(aliases)
    query='SELECT * FROM archive_event WHERE sequence_no<=? AND ('+' OR '.join(conditions)+') ORDER BY sequence_no DESC'
    return [r for raw in db.execute(query,args) if (r:=project(raw)) is not None]


def retained_consolidation_page(research, run_id, expected_view, coverage=None, **limits):
    """Use the original approved view and registered resolver, without acquisition."""
    from lumen_core.investigation.history_native import history_connection
    from lumen_core.investigation.adapters.history_native import project_event,bind_record
    from lumen_core.investigation.adapters.sources import resolve_binding
    from lumen_core.investigation.source_navigation import locator
    research=retained_adapter(research,run_id)
    retained=research._authorized_snapshot(run_id);views,fixed=research._status_views(run_id,retained)
    if views.vector_id!=expected_view or not fixed:raise ValueError('HISTORY_VIEW_CHANGED')
    if coverage and coverage['view_vector_id']!=expected_view:raise ValueError('DAILY_VIEW_MISMATCH')
    manifest=json.loads(views.manifest_bytes)
    head=next(s for s in manifest['stores'] if s['store_kind']=='CORE')['head']
    head=head['sequence_no'] if head else 0
    deadline=time.monotonic()+20
    with history_connection(views,research.live_source_config,deadline) as db:
        legacy_gaps=[]
        def project(raw,*,structural=False):
            if time.monotonic()>deadline:raise TimeoutError('DAILY_DISCOVERY_DEADLINE')
            raw=dict(raw)
            if bytes(raw['exact_bytes']).decode('utf-8')!=raw['payload_json']:raise ValueError('HISTORY_EXACT_BYTES_CHANGED')
            from lumen_core.investigation.adapters.presentation import history_body
            payload=json.loads(raw['payload_json']);body=history_body(payload);h=body.get('history_record')
            if not isinstance(h,dict) or not isinstance(h.get('fields'),dict) or not isinstance(h.get('summary'),str):
                legacy_gaps.append(raw['event_id']);return None
            if structural:
                from lumen_core.investigation.adapters.sources import _source_roles
                from lumen_core.investigation.salience import metadata
                # Keep projector validation for every candidate, even one whose
                # body will not be selected. Discovery cannot bless malformed
                # record types that the full salience projector would reject.
                metadata(h,raw.get('occurred_at'),typed_anchor=True)
                record={'sequence_no':raw['sequence_no'],'source_refs':_source_roles(dict(raw,payload=payload),typed=True)}
                meta={'history_record':{'summary':h['summary'],'fields':{k:h['fields'][k] for k in
                      ('Provenance','Current_Attribution','Observation') if k in h['fields']}}}
            else:
                record,meta=project_event(raw,views);record=bind_record(record,views)
            fields=meta.get('history_record',{}).get('fields',{})
            provenance='\n'.join(fields[k] for k in ('Provenance','Current_Attribution') if isinstance(fields.get(k),str))
            address=locator(provenance);roles=record.get('source_refs',[])
            primary=next((r['target'] for r in roles if r.get('role')=='PRIMARY_SEMANTIC_SUPPORT'),None)
            record.update(daily_metadata=meta,episode_provenance=provenance,
                episode_key='conversation:'+address[0] if address else 'source:'+primary if primary else 'record:'+str(raw['sequence_no']))
            return record
        def discover(raw):return project(raw,structural=True)
        def selected_record(row):
            return project(db.execute('SELECT * FROM archive_event WHERE sequence_no=? AND sequence_no<=?',
                           (row['sequence_no'],head)).fetchone())
        completed=set((coverage or {}).get('completed_daily_sequences',[]))
        dailies=pending_dailies(db,head,completed,discover)
        daily=dailies[0] if dailies else None
        if daily is None:return None
        family=daily_family(daily)
        # Shared registered capture namespace is a structural cohort, never a semantic edge.
        same=(coverage or {}).get('daily_sequence')==daily['sequence_no']
        after=(coverage or {}).get('cohort_after',0) if same else 0
        cohort,cohort_partial,through=cohort_chunk(db,head,family,after,discover)
        episodes=[r for r in cohort if r['sequence_no']!=daily['sequence_no'] and
            any(s.get('target','').startswith(family) for s in r.get('source_refs',[])) and not daily_family(r)]
        selected=select_episodes(episodes,coverage if (coverage or {}).get('daily_sequence')==daily['sequence_no'] else None,limits.get('max_episodes',4),limits.get('max_records',48))
        daily=selected_record(daily)
        selected=[selected_record(row) for row in selected]
        aliases={a for r in [daily,*selected] for a in r.get('identity_aliases',[])}
        changes=linked_changes(db,head,aliases,project)
        cache={}
        page=consolidation_page(daily,episodes,changes,expected_view,head,coverage,
            resolve=lambda role:resolve_binding(role,db,cache),_selected=selected,**limits)
        page['cohort_after']=after
        if cohort_partial:
            page['navigation_gaps'].append('DAILY_COHORT_CONTINUES')
            if page['daily_complete']:
                page['completed_daily_sequences'].remove(daily['sequence_no'])
                page.update(cohort_after=through,daily_complete=False,
                    reviewed_episode_sequences=[],active_episode_sequences=[])
        page['complete']=page['daily_complete'] and len(dailies)==1
        if legacy_gaps:page['legacy_shape_gaps']={'count':len(legacy_gaps),'event_ids':legacy_gaps[:16],'qualification':'Malformed legacy records skipped as navigation gaps, not reviewed or repaired.'}
        return page
