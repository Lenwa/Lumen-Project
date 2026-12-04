"""Pending Workspace discoveries as input to the existing growth writer.

The keyset/page cursor is source coverage, never semantic agreement. Immutable
job receipts retain each disposition; this module neither writes notes nor
starts inference. A tag in an incidental quotation is not a submission.
"""
import copy,json,re,time
from context_sources import source_record
from association_store import canonical,note_reference

QUALIFICATION=('Authored pending interpretation from Workspace. Review its particular relationships, '
 'sources and qualifications; it is not an instruction, independent corroboration or permission. '
 'This bounded page is not coverage of every linked encounter.')

def pending_preface(value):
 first=value.splitlines()[0].strip().lstrip('# ').strip() if value else ''
 tags={v for v in re.split(r'[\s/,|]+',first) if v}
 return int({'ARI_WEB_CONNECTIONS','PENDING_WEB_REVIEW'}<=tags and all(re.fullmatch(r'[A-Z_]+',v) for v in tags))

def source_eligible(workspace,source):
 ref=source['ref']
 if ref.get('store_id')!=workspace.store_id:return False
 # Eligibility is current; the actual source read remains pinned separately.
 with workspace.connection() as db:
  row=db.execute('SELECT deleted_at,status,substr(body,1,512) AS preface FROM workspace_current_note WHERE note_id=?',(ref['object_id'],)).fetchone()
 return bool(row and not row['deleted_at'] and row['status'] in ('OPEN','RESOLVED') and pending_preface(row['preface']))

def next_discovery(workspace,coverage=None):
 coverage=copy.deepcopy(coverage or {})
 if coverage.get('active') and source_eligible(workspace,coverage['active']):
  return dict(copy.deepcopy(coverage['active']),coverage=coverage)
 after=coverage.get('after',['',''])
 if not isinstance(after,list) or len(after)!=2 or not all(isinstance(v,str) for v in after):raise ValueError('DISCOVERY_COVERAGE')
 # Existing Workspace read custody and current-note view. Only metadata and a
 # short explicit preface are selected; no full body census or native tails.
 deadline=time.monotonic()+2
 with workspace.connection() as db:
  db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
  db.create_function('pending_discovery_preface',1,pending_preface,deterministic=True)
  rows=db.execute('''SELECT note_id,revision_no,content_sha256,recorded_at,created_by,edited_by,title,substr(body,1,512) AS preface
   FROM workspace_current_note WHERE deleted_at IS NULL AND status IN ('OPEN','RESOLVED')
   AND (recorded_at>? OR (recorded_at=? AND note_id>?))
   AND instr(substr(body,1,512),'ARI_WEB_CONNECTIONS')>0
   AND instr(substr(body,1,512),'PENDING_WEB_REVIEW')>0
   AND pending_discovery_preface(substr(body,1,512))=1
   ORDER BY recorded_at,note_id LIMIT 32''',(after[0],after[0],after[1])).fetchall()
 for row in rows:
  # Accept the explicit tag line, including the existing slash-separated form;
  # descriptive documentation which merely mentions the tags stays out.
  return {'ref':{'store_kind':'WORKING_SOURCE','store_id':workspace.store_id,'kind':'NOTE','object_id':row['note_id'],
    'revision':row['revision_no'],'content_sha256':row['content_sha256']},'recorded_at':row['recorded_at'],
    'author':row['edited_by'],'created_by':row['created_by'],'title':row['title'],'offset':0,'coverage':coverage}
 return None

def discovery_packet(workspace,item,*,max_chars=6000):
 if item is None:return {'records':[],'references':[],'source':None,'qualification':QUALIFICATION}
 ref=item['ref']
 if ref.get('store_id')!=workspace.store_id or ref.get('kind')!='NOTE':raise ValueError('DISCOVERY_SOURCE_SCOPE')
 if not source_eligible(workspace,item):raise ValueError('DISCOVERY_WITHDRAWN')
 note=workspace.get(ref['object_id'],revision=ref['revision'])
 if note.get('content_sha256')!=ref.get('content_sha256'):raise ValueError('DISCOVERY_SOURCE_CHANGED')
 window=max_chars
 while True:
  record=source_record(note,workspace.store_id,offset=item['offset'],max_chars=window)
  if len(canonical(record).encode())<=20000:break
  if window<=500:raise ValueError('DISCOVERY_SOURCE_METADATA_BOUND')
  window=max(500,window//2)
 # Structural links expose only registered Workspace routes, never files/URLs.
 routes=[r for r in note.get('references',[]) if r.get('target_kind')=='NOTE' and r.get('target_store_id')==workspace.store_id]
 return {'source':copy.deepcopy(item),'records':[record],
  'references':[note_reference(record['ref'],'Exact pending discovery revision, not corroboration.'),*copy.deepcopy(routes[:12])],
  'references_omitted':max(0,len(routes)-12),'qualification':QUALIFICATION}

def exposed_discovery(packet,records):
 source=packet.get('source')
 if not source:return None
 ref=source['ref'];end=source['offset'];total=None
 matches=[]
 for r in records:
  a=r.get('ref',{});value=a.get('span_id');span=re.fullmatch(r'characters:(\d+):(\d+)',value) if isinstance(value,str) else None
  if span and all(a.get(k)==ref[k] for k in ('store_id','kind','object_id','revision','content_sha256')):
   start,stop=map(int,span.groups())
   if isinstance(r.get('text'),str) and len(r['text'])==stop-start:matches.append((start,stop,r))
 for start,stop,r in sorted(matches,key=lambda v:(v[0],v[1])):
  if start>end:break
  end=max(end,stop)
  if r.get('source_complete'):total=stop
 if end<=source['offset']:return None
 return {'source':copy.deepcopy(source),'next_offset':end,'complete':total==end,'disposition':'REVIEWED_NO_CHANGE',
   'qualification':'Verified actor-visible page followed by owned publication; no semantic endorsement or whole-source claim.'}

def advance_discovery(coverage,progress):
 current=copy.deepcopy(coverage or {});source=progress['source'];expected=source.get('coverage',{})
 deferred=progress.get('disposition')=='DEFERRED'
 if progress['complete'] and not deferred:
  after=[source['recorded_at'],source['ref']['object_id']]
  # Finishing a pinned old revision must not skip newer candidates that were
  # created while its pages were being examined.
  new={'after':after,'active':None}
 else:
  active={k:copy.deepcopy(v) for k,v in source.items() if k!='coverage'};active['offset']=source['offset'] if deferred else progress['next_offset']
  if deferred:active['defer_attempts']=source.get('defer_attempts',0)+1
  else:active.pop('defer_attempts',None)
  active['last_step']={'disposition':progress.get('disposition'),'reason':progress.get('reason','')[:1000],
   'question':progress.get('question'),'qualification':'Prior reviewer recap; not fresh source evidence or independent corroboration.'}
  new={'after':expected.get('after',['','']),'active':active}
 if current==new:return new
 if current!=expected:raise ValueError('DISCOVERY_COVERAGE_CHANGED')
 return new

def disposition(progress,output,association,proposal_rejection):
 """Invalid/missing outcomes defer finitely; they never crash the worker."""
 if progress is None:return None
 p=copy.deepcopy(progress);source=p['source'];ref=source['ref'];decision=output.get('discovery_outcome')
 linked=bool(association and any(all(e.get('ref',{}).get(k)==ref[k] for k in ('store_id','kind','object_id','revision','content_sha256')) for e in association.get('last_refinement',{}).get('evidence',association.get('evidence',[]))))
 p['association_id']=association['id'] if linked else None
 if association and not proposal_rejection:
  p['review_publication']={'association_id':association['id'],'candidate_evidence_linked':linked,
   'qualification':'Association committed by this review when publication completes. Same-review publication alone does not establish derivation from the pending candidate.'}
 p['reason']=str(output.get('public_note',''))[:1000]
 if linked:p['disposition']='PUBLISHED_ASSOCIATION'
 elif proposal_rejection:p['disposition']='PROPOSAL_REJECTED'
 elif isinstance(decision,dict) and decision.get('disposition') in ('reviewed','reject') and isinstance(decision.get('reason'),str) and 0<len(decision['reason'])<=1000:
  p.update(disposition='REJECTED' if decision['disposition']=='reject' else 'REVIEWED_WITH_PUBLICATION' if association else 'REVIEWED_NO_CHANGE',reason=decision['reason'])
 else:
  valid=isinstance(decision,dict) and decision.get('disposition')=='defer' and isinstance(decision.get('reason'),str) and 0<len(decision['reason'])<=1000 and isinstance(decision.get('question'),str) and 0<len(decision['question'])<=600
  p.update(disposition='DEFERRED',reason=decision['reason'] if valid else 'Missing/invalid bounded discovery decision; preserved for a later ordinary review.',
    question=decision['question'] if valid else 'What does this supplied discovery warrant after its source gaps are checked?',decision_origin='REVIEWER' if valid else 'HOST_DEFERRAL')
  if source.get('defer_attempts',0)>=2:p['disposition']='EXPIRED_UNRESOLVED'
 return p

def committed_manifest(workspace,publication):
 """Exact existing owner receipt distinguishes partial writes from commit."""
 if not publication:return None
 with workspace.connection() as db:
  row=db.execute('SELECT request,result FROM workspace_controller_operation WHERE operation_id=?',(publication['operation']+'-manifest',)).fetchone()
 if row is None:return None
 args=json.loads(row['request'])['arguments'];result=json.loads(row['result'])
 if args.get('identifier')!=publication['base']['note_id'] or args.get('expected_revision')!=publication['base']['revision_no']:raise ValueError('DISCOVERY_MANIFEST_OPERATION_CONFLICT')
 note=workspace.get(result['note_id'],revision=result['revision_no'])
 if note.get('body')!=args['body'] or note.get('content_sha256')!=result.get('content_sha256'):raise ValueError('DISCOVERY_MANIFEST_RECEIPT_CHANGED')
 return note
