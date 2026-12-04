"""Exact-task-first context; preparing evidence does not expose it."""
import json
from uuid import uuid4
from .contracts import ContextPacket,ArtifactRef,InventoryHandle,RunBinding,Checkpoint
from .journal import plain,encoded
from .views import history_record_count


def _header(task):
    return b'TASK (exact UTF-8 bytes; length='+str(len(task)).encode()+b')\n'+task+b'\nEND TASK\n'


def _base(binding,scope,checkpoint,answers,actions,cursors,handles,history_count):
    return {'binding':plain(binding),'scope':scope,'checkpoint':plain(checkpoint),
            'answers':answers,'actions':actions,'cursors':cursors,'relations':[],
            'temporal':'recorded state and observed exposure are separate','inventory_handles':handles,
            'history_record_count':history_count}


def _claim_boundary(scope,binding):
    descriptions={
        'HISTORICAL_REPORT':'Describe what inspected records report; preserve their source and time qualifications.',
        'RETAINED_VIEW':'Conclude only about the evidence in this retained view; outside-view current state is not requested.',
        'CURRENT_DEPLOYMENT':'A present deployment claim needs deployment identity and runtime evidence tied to it; History reports alone do not establish that bridge.'}
    return {'kind':scope,'evidence_view_vector_id':binding.view_vector_id,
        'requested_conclusion':descriptions[scope],
        'qualification':'REQUESTED_CLAIM_SCOPE_ONLY; NOT_EVIDENCE_OR_AUTHORITY',
        'coverage_qualification':'Use actual per-read coverage, inspected sources and unconsumed cursors. This declaration does not certify complete coverage or sufficient evidence.',
        'temporal_qualification':'Retained recorded state and observed exposure remain distinct. Per-action TimeQuery filters are unchanged.'}


def _omission_summary(count):
    return [{'reason':'CONTEXT_LIMIT','count':count,'details':'retained in Journal'}] if count else []


def _encounter_key(record):
    # All evidence/passage/qualification fields must agree. Only bounded
    # navigation and its presentation can be enriched by another encounter.
    navigation={'orientation','relations','offered_refs','source_refs','source_descriptors','omitted_fields'}
    return encoded({key:value for key,value in record.items() if key not in navigation})


def _navigation(record):
    return frozenset((field,encoded(value)) for field in ('relations','offered_refs','source_refs')
                     for value in record.get(field,[]))


def _select_encounters(records,focused=()):
    """Keep exact committed encounters, preserving incomparable routes.

    Ranking hints are separate: attaching them to an inspected record would
    synthesize a record and break ManualTransport's exact CONTENT attribution.
    """
    groups={}
    focus_ids={encoded(record) for record in focused}
    hints={_encounter_key(record):record['orientation'] for record in focused if 'orientation' in record}
    for record in records:
        key=_encounter_key(record)
        if 'orientation' in record and key not in hints:
            hints[key]=record['orientation']
        group=groups.setdefault(key,[]);routes=_navigation(record)
        skip=False;remove=[]
        for index,prior in enumerate(group):
            old_routes=_navigation(prior)
            if routes<old_routes:
                skip=True;break
            if old_routes<routes:
                remove.append(index)
            elif routes==old_routes:
                # Equal routes do not justify dropping different source
                # descriptors. Collapse only matching non-presentation data.
                unchanged=lambda r:encoded({k:v for k,v in r.items() if k not in ('orientation','omitted_fields')})
                if unchanged(record)==unchanged(prior):
                    current_focused=encoded(record) in focus_ids
                    prior_focused=encoded(prior) in focus_ids
                    if prior_focused and not current_focused:
                        skip=True;break
                    if current_focused and not prior_focused:
                        remove.append(index)
                    elif 'orientation' in prior or 'orientation' not in record:
                        skip=True;break
                    else:
                        remove.append(index)
        if not skip:
            group[:]=[prior for index,prior in enumerate(group) if index not in remove]
            group.append(record)
    return [record for group in groups.values() for record in group],hints


def _requested_encounters(db,reads):
    """Recover delivery priority from existing commits and observed packets.

    Preparation/export is not acknowledgement. Match exact encounter bytes,
    and require CONTENT exposure for text, after that read committed. A later
    request for the same passage therefore gets its own delivery opportunity.
    This is packing policy only; it grants no exposure or support authority.
    """
    commits={json.loads(row[1])['id']:row[0] for row in db.execute(
        "SELECT sequence,payload FROM journal_entry WHERE kind='READ_COMMITTED'")}
    delivered={}
    for sequence,payload in db.execute("SELECT sequence,payload FROM journal_entry WHERE kind='DELIVERY_OBSERVED' ORDER BY sequence"):
        operation=json.loads(payload)['operation']
        request=db.execute('SELECT request FROM operation WHERE id=?',(operation,)).fetchone()
        packet=db.execute('SELECT input FROM context_packet WHERE id=?',(json.loads(request[0])['packet_id'],)).fetchone()[0]
        exposures=list(db.execute('SELECT ref,role FROM observation WHERE invocation_id=? AND sequence=?',(operation,sequence)))
        addresses={ref for ref,role in exposures}
        content={ref for ref,role in exposures if role=='CONTENT'}
        try:
            body=json.loads(packet.rsplit(b'\nEND TASK\n',1)[-1])
        except (ValueError,UnicodeError):
            continue  # A bare/manual packet need not contain a context object.
        if not isinstance(body,dict):continue
        for kind,items in (('record',body.get('evidence',[])),('relation',body.get('relations',[]))):
            for item in items:
                key=encoded(item)
                if key.encode() not in packet:continue
                if kind=='record':
                    ref=encoded(item['ref'])
                    if ref not in addresses or (item.get('text') and ref not in content):continue
                delivered[kind,key]=sequence
    pending={}
    for read in reads:
        operation=read['operation_id']
        # Optional orientation must not displace explicitly requested reads.
        if operation=='orientation-initial' or operation.startswith('orientation-subject-'):continue
        request=db.execute('SELECT request FROM operation WHERE id=?',(operation,)).fetchone()[0]
        if json.loads(request)['action'].get('mode')=='ORIENTATION':continue
        sequence=commits[operation]
        for kind,items in (('record',read['records']),('relation',read['relations'])):
            for item in items:
                key=(kind,encoded(item))
                if delivered.get(key,0)<sequence:pending.setdefault(key,(sequence,kind,item))
    return [(kind,item) for sequence,kind,item in sorted(pending.values(),key=lambda entry:entry[0])]


def validate_initial_context(config,ident,task,*,current_history=None,claim_scope=None):
    """Conservative mandatory first-packet size, before retaining caller input."""
    from .journal import digest
    binding=RunBinding(ident,'task-1',digest(task),'0'*64,1)
    checkpoint=Checkpoint('checkpoint-'+'9'*32,binding,'READY',0,(),
                          {'model_reservations':0,'logical_reads':0,'backend_attempts':0})
    handles=[plain(InventoryHandle('core-'+'0'*24,'CORE',config.core_domain_id,domain))
             for domain in config.selection['core_tables']]
    if config.workspace_path is not None:
        handles.append(plain(InventoryHandle('workspace-'+'0'*24,'WORKSPACE',config.workspace_uuid,'NOTE')))
        # New acquisitions may include the append-only Workspace journal. Reserve
        # its handle without inspecting the source or expanding older views.
        handles.append(plain(InventoryHandle('workspace-'+'0'*24,'WORKSPACE',config.workspace_uuid,'JOURNAL')))
    base=_base(binding,config.scope,checkpoint,[],[],[],handles,2**63-1)
    base.update(action_history_ref=dict(schema='LUMEN-ACTION-HISTORY-1',run_id=ident,count=0,through_sequence=0,through_hash='0'*64),
                answered_questions=[],recent_action_count=0,earlier_action_count=0)
    base['view_record_count']=2**63-1
    if claim_scope is not None:base['claim_boundary']=_claim_boundary(claim_scope,binding)
    if current_history is not None:
        base.update(current_history)
    # ResearchTools adds these source labels to every actual packet, including
    # legacy HISTORY-only runs. Reserve their mandatory cost before retention.
    source_handles={handle['store_kind']:handle for handle in handles}
    base.update(research_sources=[{key:handle[key] for key in ('store_kind','store_id','view_id')}
        for handle in source_handles.values()],workspace_evidence_enabled=config.workspace_path is not None)
    # Assembly always names evidence source views, and modern views add
    # these coverage fields even before the first read. Reserve them before
    # retaining startup bytes; absence of reads is not coverage certification.
    base.update(evidence_source_views=[],retrieval_coverage=[],earlier_coverage_retained_in_journal=0)
    body=_header(task)+encoded(dict(base,evidence=[],omissions=[])).encode()
    if len(body)>config.policy.context_bytes:
        raise ValueError('CONTEXT_LIMIT exact task and required state')


def assemble_context(journal,*,mandatory=(),extra_answers=(),checkpoint_override=None,persist=True,current_history=None,subject_orientation=None):
    journal.verify()
    modern=json.loads(journal.views.manifest_bytes)['decoder_version'] in ('lumen-research-3','lumen-research-4')
    with journal.connection() as db:
        task=db.execute('SELECT body FROM task_revision WHERE id=?',('task-1',)).fetchone()[0]
        reads=[json.loads(r[0]) for r in db.execute("SELECT result FROM operation WHERE kind='READ' AND state='COMMITTED' ORDER BY rowid")]
        answers=[json.loads(r[0]) for r in db.execute("SELECT payload FROM journal_entry WHERE kind='USER_ANSWER' ORDER BY sequence")]+list(extra_answers)
        from .action_history import presentation
        questions,action_history_ref,answered_questions=presentation(db,journal.binding.run_id,answers)
        cursors=[json.loads(r[0]) for r in db.execute('SELECT binding FROM cursor WHERE active=1 ORDER BY id')]
        refreshes=[json.loads(r[0]) for r in db.execute("SELECT payload FROM journal_entry WHERE kind='VIEWS_REFRESHED' ORDER BY sequence")]
        pending=_requested_encounters(db,reads) if modern else []
    # Preserve delivered records verbatim: their exact refs identify the sealed
    # source view. Qualify that source separately from this packet's binding.
    spans=[]
    endpoint_keys=('source','target','origin') if json.loads(journal.views.manifest_bytes)['decoder_version'] != 'lumen-research-1' else ('source','target')
    selected=[]
    omissions=[]
    limit=journal.policy.context_bytes
    header=_header(task)
    handles=[]
    for b in journal.views.bindings:
        domains=journal.config.selection.get('core_tables',[]) if b.store_kind=='CORE' else ['NOTE']
        if b.store_kind=='WORKSPACE':
            descriptor=next(s for s in json.loads(journal.views.manifest_bytes)['stores'] if s['store_kind']=='WORKSPACE')
            if descriptor.get('schema_version')=='2' and 'JOURNAL' in descriptor.get('collections',[]):domains=['NOTE','JOURNAL']
        for domain in domains:
            handle=InventoryHandle(b.view_id,b.store_kind,b.store_id,domain)
            handles.append(plain(handle))
            spans.append(handle)
    base=_base(journal.binding,journal.config.scope,checkpoint_override or journal.checkpoint(),answers,questions,cursors,handles,history_record_count(journal.views))
    base.update(action_history_ref=action_history_ref,answered_questions=answered_questions,
                recent_action_count=len(questions),earlier_action_count=action_history_ref['count']-len(questions))
    base['view_record_count']=base['history_record_count']
    if journal.claim_scope is not None:base['claim_boundary']=_claim_boundary(journal.claim_scope,journal.binding)
    recent_reads=reads[-8:]
    focused=next((r for r in reads if subject_orientation and r['operation_id']==subject_orientation['operation_id']),None)
    if subject_orientation is not None:
        base['subject_orientation']=subject_orientation
    if focused is not None and focused not in recent_reads:
        recent_reads=recent_reads[-7:]+[focused]
    base['evidence_source_views']=[{'operation_id':r['operation_id'],'views':r['views'],
        'current_reasoner_view':all(v['manifest_sha256']==journal.views.vector_id for v in r['views'])} for r in recent_reads]
    if current_history is not None:
        base.update(current_history)
    if refreshes:
        last=refreshes[-1]
        base['view_refresh']={'previous_view_vector_id':last['previous']['vector_id'],
            'current_view_vector_id':last['current']['vector_id'],'previous_head':last.get('previous_head'),
            'current_head':last.get('current_head'),'prior_reasoning':'Retained against its original view; revisit explicitly.'}
    if json.loads(journal.views.manifest_bytes)['decoder_version'] != 'lumen-research-1':
        base['retrieval_coverage']=[{'operation_id':r['operation_id'],'status':r['status'],
            'coverage':r['coverage']} for r in recent_reads]
        base['earlier_coverage_retained_in_journal']=max(0,len(reads)-8)
    allrecords=[record for r in reads for record in r['records']]
    orientation_hints={}
    if modern:
        allrecords,orientation_hints=_select_encounters(allrecords,focused['records'] if focused else ())
        # Navigation coalescing may prefer another encounter of the same span.
        # Keep the actual requested object until its exact bytes are observed.
        present={encoded(record) for record in allrecords}
        for kind,record in pending:
            if kind=='record' and encoded(record) not in present:
                allrecords.append(record);present.add(encoded(record))
    # Reserve complete wire qualification before optional packing. Detailed
    # omitted references remain in the retained packet's omissions field.
    reserve_summary=_omission_summary(len(allrecords)+sum(len(read['relations']) for read in reads))
    if len(header+encoded(dict(base,evidence=[],omissions=reserve_summary)).encode())>limit:
        raise ValueError('CONTEXT_LIMIT exact task and required state')
    seen_relations=set()
    def pack_relation(relation):
        if modern:
            key=encoded(relation)
            if key in seen_relations:return
            seen_relations.add(key)
        candidate=header+encoded(dict(base,relations=base['relations']+[relation],evidence=selected,omissions=reserve_summary)).encode()
        if len(candidate)>limit:
            omissions.append({'relation':relation,'reason':'CONTEXT_LIMIT'})
            return
        base['relations'].append(relation)
        for key in endpoint_keys:
            if isinstance(relation.get(key),dict):
                spans.append(ArtifactRef(**relation[key]))
    def pack_relations():
        for read in reads:
            for relation in read['relations']:pack_relation(relation)
    if not modern:
        pack_relations()
    mandatory=set(mandatory)
    found={ArtifactRef(**r['ref']) for r in allrecords}
    if not mandatory.issubset(found):
        raise ValueError('Mandatory evidence unavailable in retained encounters')
    if modern:
        from .salience import rank_key
        from .orientation import task_query,TEMPORAL_LABELS
        query=subject_orientation['target'] if subject_orientation else task_query(task.decode('utf-8'))
        # Preserve the qualified opening's grouping through packet packing.
        # Mandatory support and undelivered requested encounters still lead.
        opening=focused['records'] if focused else next((read['records'] for read in reversed(reads)
            if any('orientation' in record for record in read['records'])),())
        focus_order={_encounter_key(r):i for i,r in enumerate(opening)}
        allrecords.sort(key=lambda r:(ArtifactRef(**r['ref']) not in mandatory,
            _encounter_key(r) not in focus_order,focus_order.get(_encounter_key(r),0),
            orientation_hints.get(_encounter_key(r),r.get('orientation',{})).get('label') not in TEMPORAL_LABELS,rank_key(r,query)))
    else:
        allrecords.sort(key=lambda r: ArtifactRef(**r['ref']) not in mandatory)
    seen_records=set()
    def pack_record(record):
        if modern:
            key=encoded(record)
            if key in seen_records:return
            seen_records.add(key)
        candidate=header+encoded(dict(base,evidence=selected+[record],omissions=reserve_summary)).encode()
        if len(candidate)>limit:
            if ArtifactRef(**record['ref']) in mandatory:
                raise ValueError('CONTEXT_LIMIT mandatory evidence')
            omissions.append(record['ref'])
            return
        selected.append(record)
        spans.append(ArtifactRef(**record['ref']))
        for offered in record.get('offered_refs',[]):
            spans.append(ArtifactRef(**offered))
        for relation in record.get('relations',[]):
            for key in endpoint_keys:
                if isinstance(relation.get(key),dict):
                    spans.append(ArtifactRef(**relation[key]))
    if modern:
        for record in allrecords:
            if ArtifactRef(**record['ref']) in mandatory:pack_record(record)
        # FIFO for undelivered requested encounters; normal salience resumes
        # after acknowledgement. Oversize items remain explicitly omitted.
        for kind,item in pending:
            if kind=='record':pack_record(item)
            else:pack_relation(item)
    for record in allrecords:pack_record(record)
    if modern:
        pack_relations()
    body=header+encoded(dict(base,evidence=selected,omissions=_omission_summary(len(omissions)))).encode()
    if len(body)>limit:
        raise ValueError('CONTEXT_LIMIT exact task and required state')
    # Optional guidance never displaces already packed HISTORY or changes spans.
    if journal.learning_context is not None:
        import base64
        from ..lesson_context import packet_learning_context,utc_now
        instructions=[base64.b64decode(answer['body_base64'],validate=True).decode('utf-8',errors='replace') for answer in answers]
        advisory=packet_learning_context(journal.learning_context,task.decode('utf-8'),utc_now(),instructions=instructions)
        unfit=0
        while True:
            proposed=header+encoded(dict(base,evidence=selected,omissions=_omission_summary(len(omissions)),learned_context=advisory)).encode()
            if len(proposed)<=limit:
                body=proposed
                break
            if not advisory['selected_lessons']:break
            advisory['selected_lessons']=advisory['selected_lessons'][:-1]
            advisory['status']='PARTIAL_CONTEXT_LIMIT' if advisory['selected_lessons'] else 'CONTEXT_LIMIT'
            unfit+=1
        if unfit or len(proposed)>limit:
            omissions.append({'reason':'LEARNED_CONTEXT_LIMIT','count':unfit or len(journal.learning_context['input']['selected_lessons']),
                'input_sha256':journal.learning_context['input_sha256'],'details':'Optional guidance retained in CREATED; HISTORY packing unchanged.'})
    packet=ContextPacket(str(uuid4()),journal.binding,body,tuple(dict.fromkeys(spans)),tuple(omissions))
    if persist:
        journal.store_packet(packet)
    return packet
