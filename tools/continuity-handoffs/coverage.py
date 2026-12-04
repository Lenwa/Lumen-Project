"""Consumer coverage over immutable receipts; the completion watcher's queue is read-only."""
import copy
from lumen_core.continuity_contract import canonical,digest

def worker_coverage(cache,runtime):
    """Read exact rich coverage for the worker; never enlarge the hook cache."""
    import hashlib,json
    from lumen_core.continuity_projection import _path
    ref=cache.get('projection_details_ref')
    if ref is None:return copy.deepcopy(cache.get('coverage',{'chats':{}}))
    path=_path(runtime,ref['sha256'])
    with path.open('rb') as stream:
        raw=stream.read(8*1024*1024+1)
    if len(raw)>8*1024*1024 or len(raw)!=ref.get('utf8_bytes') or hashlib.sha256(raw).hexdigest()!=ref['sha256']:raise ValueError('WORKER_COVERAGE_DETAILS_CHANGED_OR_OVER_BOUND')
    details=json.loads(raw)
    if details.get('catalog_head')!=cache.get('catalog_head') or not isinstance(details.get('coverage',{}).get('chats'),dict):raise ValueError('WORKER_COVERAGE_HEAD_MISMATCH')
    return details['coverage']

def compact_handoff_progress(progress,coverage):
    """Published receipts replace only redundant derived attempt identifiers."""
    result=copy.deepcopy(progress);capacity={}
    for chat,cov in coverage.get('chats',{}).items():
        key=digest([chat,'handoff','handoff']);done=result.get('completed',{}).get(key)
        if done is None:continue
        published=set(cov.get('published_turn_ids',[]))
        done['source_cuts']=[cut for cut in done.get('source_cuts',[]) if cut not in published]
        if len(done['source_cuts'])>=512:capacity[chat]='SETTLED_UNPUBLISHED_CAPACITY'
    result['handoff_capacity']=capacity
    return result

def next_handoff_row(waiting,coverage,chat,progress,now,*,source_ready=False):
    """Past publications/settled attempts do not block later eligible sources."""
    covered=set(coverage.get('chats',{}).get(chat,{}).get('published_turn_ids',[]))
    key=digest([chat,'handoff','handoff']);done=progress.get('completed',{}).get(key,{})
    settled=set(done.get('source_cuts',[]));settled.add(done.get('source_cut'))
    settled.discard(None)
    if len(settled-covered)>=512:return None
    blocks=progress.get('blocked',{})
    cut_blocks={k:v for k,v in blocks.items() if v.get('owner_key')==key}
    for row in waiting:
        cut=row['id']
        if cut in covered or cut in settled:continue
        block=blocks.get(digest([key,cut]),blocks.get(key,{}))
        if block.get('source_cut')==cut and block.get('until',0)>now:continue
        if not source_ready and len(cut_blocks)>=512 and digest([key,cut]) not in cut_blocks:continue
        return row
    return None


def review_work_status(progress,now):
    """Local scheduler health, separate from immutable native consumer coverage."""
    days=progress.get('metrics',{});window=min([v.get('first_observed_at',now) for v in days.values()] or [progress.get('observation_started_at',now)])
    elapsed=max(0,now-window);arrivals=sum(v.get('arrivals',0) for v in days.values());completed=sum(v.get('completed',0) for v in days.values())
    pending=list(progress.get('pending',{}).values());blocked=progress.get('blocked',{})
    return {'schema':'LUMEN-HUB-WORK-STATUS-1','observed_at':now,'observation_seconds':elapsed,'initial_backlog_count':progress.get('initial_backlog_count',0),'observed_arrivals':arrivals,'observed_completions':completed,
        'observed_arrivals_per_hour':arrivals*3600/elapsed if elapsed else None,'observed_completions_per_hour':completed*3600/elapsed if elapsed else None,
        'oldest_waiting_age_seconds':max([max(0,now-w['detected_at']) for w in pending] or [0]),'source_blocked_exceptions':len(blocked),'pending_count':len(pending),
        'capacity_status':progress.get('capacity_status','NOT_OBSERVED'),'source_ranges':[{'chat_id':w['chat_id'],'lane':w['lane'],'kind':w['kind'],'pending_source_cut':w['source_cut'],'detected_at':w['detected_at']} for w in sorted(pending,key=lambda w:w['detected_at'])[:16]],'source_ranges_not_inline':max(0,len(pending)-16),
        'qualification':'Observed scheduler work-cut rates over the retained observation window, not native conversation arrival counts or forecast capacity. Initial backlog is separate. Not native delivery/use, complete historical review or a latency guarantee.'}

def _unique(values):return list(dict.fromkeys(values))


def _cut(ordered,known):
    last=None
    for ident in ordered:
        if ident not in known:break
        last=ident
    return last


def coverage_from(watcher_snapshot,catalog,previous):
    """Rebuild receipt-backed progress. Previous projections cannot certify new stages.

    Delivery/use have no writer in M2. They stay unknown even if an old cache or
    caller supplies a delivered flag. M4 must consume its separately verified ledger.
    """
    threads=watcher_snapshot.get('threads',{})
    chats=catalog.get('allowed_chat_ids',list(threads))
    result={}
    for chat in chats:
        native=threads.get(chat,{})
        detected=_unique(row['id'] for row in native.get('waiting',[]) if row.get('status')=='completed')
        actual_pending=_unique(row['id'] for row in native.get('pending',[]) if isinstance(row.get('id'),str))
        acquired=[];published=[];claimed=[];working=[];reviews=[];receipt_gaps=[];source_gaps=[]
        for envelope in catalog.get('handoffs',[]):
            h=envelope['handoff']
            if h['source_chat_id']!=chat:continue
            coverage=h['coverage'];claimed.extend(coverage['completed_turn_ids'])
            for gap in coverage['gaps']:
                source_gaps.append({'reported_gap':copy.deepcopy(gap),'handoff_ref':envelope['handoff_ref']})
            if coverage['pending_turn_id']:working.append(coverage['pending_turn_id'])
            reviews.append(dict(author=h['author'],claim=coverage['producer_review_claim'],handoff_ref=envelope['handoff_ref'],
                                turn_ids=coverage['completed_turn_ids'],qualification='Attributed review report; attention and use not established.'))
            checked=envelope.get('source_check')
            if (not checked or checked.get('schema')!='LUMEN-CONTINUITY-SOURCE-CHECK-1'
                    or checked.get('handoff_sha256')!=digest(h)
                    or checked.get('confirmed_turn_ids')!=coverage['completed_turn_ids']
                    or checked.get('pending_turn_id')!=coverage['pending_turn_id']):
                receipt_gaps.append({'code':'SOURCE_READ_RECEIPT_UNAVAILABLE_OR_MISMATCHED','handoff_ref':envelope['handoff_ref']})
                continue
            acquired.extend(checked['confirmed_turn_ids']);published.extend(checked['confirmed_turn_ids'])
            for gap in checked.get('gaps',[]):
                if not isinstance(gap,dict) or gap.get('code')!='DETECTED_NOT_COVERED':
                    source_gaps.append({'reported_gap':copy.deepcopy(gap),'handoff_ref':envelope['handoff_ref']})
        source_gaps=list({canonical(gap):gap for gap in source_gaps}.values())
        acquired=_unique(acquired);published=_unique(published);claimed=_unique(claimed)
        # The watcher supplies native completed order, never timestamp sorting.
        sort_key=lambda ident:(detected.index(ident) if ident in detected else len(detected),ident)
        acquired.sort(key=sort_key);published.sort(key=sort_key)
        unbound=[ident for ident in _unique(working) if ident not in published]
        pending_detected=[ident for ident in detected if ident not in published]
        result[chat]=dict(baseline={'enrolled_at':native.get('baseline_at'),'status':'BASELINED_NOT_REVIEWED'},
            watcher_available=chat in threads,watcher_error=native.get('error'),
            detected_turn_ids=detected,source_read_turn_ids=acquired,published_turn_ids=published,
            published_claim_turn_ids=claimed,source_read_cut=_cut(detected,set(acquired)),published_cut=_cut(detected,set(published)),
            delivered_turn_ids=[],delivered_cut=None,delivery_status='NOT_OBSERVED',use_status='NOT_ASSESSED',
            pending_detected_turn_ids=pending_detected,native_pending_turn_ids=actual_pending,unbound_working_turn_ids=unbound,
            pending_turn_ids=_unique(actual_pending+unbound),producer_review_claims=reviews,receipt_gaps=receipt_gaps,source_gaps=source_gaps,
            counts={'detected':len(detected),'source_read':len(acquired),'published':len(published),
                    'pending_detected':len(pending_detected),'pending_working':len(unbound),'receipt_gaps':len(receipt_gaps),'reported_source_gaps':len(source_gaps)})
    return dict(schema='LUMEN-CONTINUITY-COVERAGE-1',catalog_head=copy.deepcopy(catalog['catalog_head']),chats=result,
                qualification='Selected consumer progress only. Enrollment is not review; acquisition/publication are not delivery, attention or benefit. No watcher acknowledgment.')
