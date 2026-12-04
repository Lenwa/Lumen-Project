"""Qualified shared access to existing published associations; no semantic writes."""
import copy,hashlib,json,sys,re,time,math
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT),str(ROOT/'tools/continuation-checker')]
from association_store import AssociationStore,canonical,content_words,query_trace,LookupDeadline
from lumen_core.investigation.salience import tokens
from context_sources import source_record,project_map,map_binding_current,follow_workspace,lookup_web
from lumen_core.continuity_contract import validate_registry
from lumen_core.continuity_membership import delivery_decision,require_scope,member_key

QUALIFICATION='Published authored associations are possible branches, not instructions, permission or newly verified facts. Shared knowledge and receiver attention are separate.'
REF_FIELDS=('store_id','kind','object_id','revision','content_sha256')
def exact_ref(ref):return {k:ref[k] for k in REF_FIELDS}
def qualified_address(catalog_ref,association):
 return {'store_id':catalog_ref['store_id'],'owning_chat_id':association['owning_chat_id'],'association_id':association['id'],
         'exact_note_ref':exact_ref(association['association_ref']),'catalog_ref':exact_ref(catalog_ref)}

def catalog_control(manifest):
 """Verified control projection, never a fabricated literal source passage.

 Audits/coverage stay in the original revision. Shared readers require the
 committed index/head and navigation fields, not that operational history.
 """
 if manifest.get('schema')=='LUMEN-CUE-WEB-2':
  fields=('schema','chat_id','catalog_head','index_sha256','association_count','next_id',
          'selected_ids','original_map_source','reviewed_basis_turn','reviewed_at','qualification')
  result={k:copy.deepcopy(manifest[k]) for k in fields if k in manifest}
 else:result=manifest
 if len(canonical(result))>32000:raise ValueError('SHARED_MANIFEST_BOUND')
 return result

class HubSources:
 def __init__(self,registry,receiver,workspace,journal,*,require_cached_index=False,retained_reader=None):
  self.retained_reader=retained_reader
  self.reg=validate_registry(registry);self.receiver=receiver;self.ws=workspace;self.journal=journal;self.require_cached_index=require_cached_index
  if workspace.store_id!=self.reg['workspace_store_id']:raise ValueError('SHARED_WORKSPACE_SCOPE')
  scope=delivery_decision(self.reg,receiver)
  if scope['status'] not in ('ACTIVE','LEGACY'):raise ValueError('SHARED_RECEIVER_'+scope['status'])
  self.basis=scope.get('basis');require_scope(self.reg,receiver,self.basis)
  self.registration=self.reg.get('association_sources',{'enabled':False,'sources':[]})
 def check(self):require_scope(self.reg,self.receiver,self.basis)
 def routes(self):
  self.check();key=member_key(self.reg['source_host_id'],self.receiver,self.reg['live_root'])
  return {'schema':'LUMEN-SHARED-ASSOCIATION-ROUTES-1','enabled':self.registration['enabled'],'receiver_chat_id':self.receiver,
   'membership_basis':self.basis,'sources':copy.deepcopy(self.registration['sources']) if self.registration['enabled'] else [],
   'attention_path':str(Path(self.reg['runtime_path'])/'attention'/key/'current.json'),'attention_status':'NOT_YET_PUBLISHED',
   'reader_route':'tools/conversational-cues/hub_sources.py','qualification':QUALIFICATION}
 def open(self,source,catalog_ref=None):
  self.check()
  if catalog_ref and (catalog_ref.get('store_id')!=source['store_id'] or catalog_ref.get('object_id')!=source['manifest_note_id']):raise ValueError('SHARED_CATALOG_SCOPE')
  note=self.ws.get(source['manifest_note_id'],**({'revision':catalog_ref['revision']} if catalog_ref else {}))
  ref={'store_id':self.ws.store_id,'kind':'NOTE','object_id':note['note_id'],'revision':note['revision_no'],'content_sha256':note['content_sha256']}
  if catalog_ref and exact_ref(ref)!=exact_ref(catalog_ref):raise ValueError('SHARED_CATALOG_CHANGED')
  manifest=catalog_control(json.loads(note['body']))
  if manifest.get('chat_id')!=source['owning_chat_id']:raise ValueError('SHARED_CATALOG_OWNER')
  def forbidden(*a,**kw):raise ValueError('ASSOCIATION_READ_ONLY')
  path=Path(source['index_path'])
  if path.exists() and path.stat().st_size>8*1024*1024:raise ValueError('SHARED_INDEX_BOUND')
  store=AssociationStore(self.ws,forbidden,self.journal,source['owning_chat_id'],path,read_only=True,max_catalog_commits=0 if self.require_cached_index else 512)
  return store,manifest,ref
 def lookup(self,queries,*,limit=12,max_bytes=24000,continuation=None,projection=None,match_scope=None,include_recruitment=None,deadline=None):
  self.check()
  if deadline is not None and (type(deadline) not in (int,float) or not math.isfinite(deadline)):raise ValueError('SHARED_DEADLINE')
  def budget_check():
   if deadline is not None and time.monotonic()>=deadline:raise LookupDeadline('DISCOVERY_TIME_BUDGET')
  if continuation is not None and not isinstance(continuation,dict):raise ValueError('SHARED_CONTINUATION_SCOPE')
  if projection is None:projection=(continuation or {}).get('projection','full')
  if projection not in ('full','foreground'):raise ValueError('SHARED_PROJECTION')
  if match_scope is None:match_scope=(continuation or {}).get('match_scope','full')
  if include_recruitment is None:include_recruitment=(continuation or {}).get('include_recruitment',False)
  if match_scope not in ('full','compact') or type(include_recruitment) is not bool:raise ValueError('SHARED_MATCH_SCOPE')
  projection_mode=projection
  if not isinstance(queries,list) or len(queries)>4 or any(not isinstance(q,dict) or not isinstance(q.get('query'),str) or len(q['query'])>6000 or not isinstance(q.get('reason'),str) for q in queries):raise ValueError('SHARED_QUERY_BOUND')
  if type(limit) is not int or not 1<=limit<=12 or type(max_bytes) is not int or not 1000<=max_bytes<=48000:raise ValueError('SHARED_LOOKUP_BOUND')
  binding={'query_sha256':hashlib.sha256(canonical(queries).encode()).hexdigest(),'registration_sha256':hashlib.sha256(canonical(self.registration).encode()).hexdigest(),'projection':projection}
  if match_scope!='full' or include_recruitment:binding.update(match_scope=match_scope,include_recruitment=include_recruitment)
  if continuation is not None and (continuation.get('match_scope','full')!=match_scope or continuation.get('include_recruitment',False)!=include_recruitment):raise ValueError('SHARED_CONTINUATION_SCOPE')
  if continuation is not None and (not isinstance(continuation,dict) or any(continuation.get(k,'full' if k=='projection' else None)!=v for k,v in binding.items()) or not isinstance(continuation.get('sources'),dict)):raise ValueError('SHARED_CONTINUATION_SCOPE')
  states=copy.deepcopy(continuation['sources']) if continuation else {};next_states={};origins={};candidate_offsets={}
  result={'schema':'LUMEN-SHARED-ASSOCIATIONS-1','status':'AVAILABLE' if self.registration['enabled'] else 'DISABLED','receiver_chat_id':self.receiver,'membership_basis':self.basis,'candidates':[],'gaps':[],'omitted_count':0,'continuation':None,'qualification':QUALIFICATION}
  if not self.registration['enabled']:return result
  budget_check()
  for source in self.registration['sources']:
   budget_check()
   if continuation is not None and source['source_id'] not in states:continue
   try:
    saved=states.get(source['source_id']);old_ref=dict(store_id=source['store_id'],kind='NOTE',object_id=source['manifest_note_id'],revision=saved['catalog_revision'],content_sha256=saved['catalog_sha256']) if saved else None
    store,manifest,catalog_ref=self.open(source,old_ref)
    current_projection=project_map(self.ws.get(source['map_note_id']),self.ws.store_id)
    projection=project_map(self.ws.get(source['map_note_id'],revision=saved['map_revision']),self.ws.store_id) if saved else current_projection
    if saved and projection['source']['content_sha256']!=saved['map_sha256']:raise ValueError('SHARED_CONTINUATION_MAP_CHANGED')
    offset=saved['offset'] if saved else 0
    page_state={'catalog_revision':catalog_ref['revision'],'catalog_sha256':catalog_ref['content_sha256'],'map_revision':projection['source']['revision'],'map_sha256':projection['source']['content_sha256'],'offset':offset}
    origins[source['source_id']]=dict(page_state)
    # Use the original incident-edge traversal to recruit the authored route
    # from either encounter. Direction and meaning remain in the original edge.
    expanded=list(queries);map_paths={}
    exact_map={value for n in projection['nodes'] for value in (n['id'],n['label'])}|{e['id'] for e in projection['edges']}
    for q in queries:
     budget_check()
     literal=q['query'];filtered=' '.join(content_words(literal))
     # Filter before map traversal can turn weak matches into exact endpoints.
     # Keep explicit addresses/labels; an empty lexical query is a healthy no-op.
     if literal not in exact_map and not tokens(filtered):continue
     incident=lookup_web(projection,{'associations':[]},literal if literal in exact_map else filtered,max_query_chars=6000,require_all_terms=q.get('require_all_terms',False),min_terms=q.get('min_terms',1))
     incident_routes={}
     if include_recruitment:
      for edge in incident['edges']:
       slim={k:edge[k] for k in ('id','source','target','kind')}
       for target in dict.fromkeys((edge['id'],edge['source'],edge['target'])):incident_routes.setdefault(target,[]).append(slim)
     for value in [*[n['id'] for n in incident['nodes']],*[e['id'] for e in incident['edges']]]:
      if not any(r['query']==value for r in expanded):
       expanded.append({'reason':'existing-incident-edge','query':value,'exact_only':True})
       if include_recruitment:
        ref=projection['source'];edges=incident_routes.get(value,[])
        map_paths[value]=dict(query_trace(q),map_note=[ref['object_id'],ref['revision'],ref['content_sha256']],
           via=value,edges=edges,qualification='Original directed incident routes; full reasons and limits remain in the exact map note. Navigation is not a relevance verdict.')
    remaining_slots=limit-len(result['candidates'])
    if remaining_slots<=0:next_states[source['source_id']]=page_state;result['omitted_count']+=1;continue
    # One invocation-local read transaction holds the normal Workspace custody
    # and store-identity checks. Each exact revision still uses the same digest,
    # reference and association validation; no connection survives this block.
    with self.ws.connection() as db:
     read_note=lambda identifier,**kw:self.ws._get(db,identifier,**kw)
     found=store.neighborhood(manifest,expanded,limit=remaining_slots,max_bytes=48000,explore=False,offset=offset,projection=projection_mode,match_scope=match_scope,include_recruitment=include_recruitment,_read_note=read_note,_budget_check=budget_check if deadline is not None else None)
    candidate_offsets[source['source_id']]=found['candidate_offsets']
    page_state['offset']=found['next_offset']
    if found['remaining_count']:next_states[source['source_id']]=page_state;result['omitted_count']+=found['remaining_count']
    for a in found['associations']:
     address=qualified_address(catalog_ref,dict(a,owning_chat_id=source['owning_chat_id']))
     if not map_binding_current(a,current_projection):
      gap={'source_id':source['source_id'],'code':'MAP_SOURCE_CHANGED','address':address}
      if len(canonical(dict(result,gaps=[*result['gaps'],gap])).encode())<=max_bytes:result['gaps'].append(gap)
      else:result['omitted_count']+=1
      continue
     candidate={'address':address,'candidate_origin':'REGISTERED_SHARED_SOURCE','source_id':source['source_id'],
       'association':a,'relationships':[e for e in projection['edges'] if e['id'] in a.get('related_ids',[]) or {e['source'],e['target']}&set(a.get('endpoints',[]))],
       'qualification':'Original owning catalog and evidence retained. Current discovery does not strengthen the association.'}
     if include_recruitment:
      trail=copy.deepcopy(found.get('recruitment',{}).get(a['id'],{}))
      if trail.get('exact_target') in map_paths:
       path=copy.deepcopy(map_paths[trail['exact_target']])
       edges=[e for e in path['edges'] if e['id'] in a.get('related_ids',[]) or {e['source'],e['target']}&set(a.get('endpoints',[]))]
       path.update(edges=edges[:3],edges_omitted=max(0,len(edges)-3));trail['map_path']=path
      candidate['recruitment']=trail
     if projection_mode=='foreground':
      candidate['association']={k:copy.deepcopy(a[k]) for k in ('id','title','cue','applies_when','quiet_when','source_qualification','related_ids','related_id_qualification') if k in a}
      candidate['relationships']=[]
     if len(result['candidates'])>=limit:result['omitted_count']+=1;continue
     if len(canonical(dict(result,candidates=[*result['candidates'],candidate])).encode())>max_bytes:
      gap={'code':'SOURCE_OVER_BUDGET','address':address}
      if len(canonical(dict(result,gaps=[*result['gaps'],gap])).encode())<=max_bytes:result['gaps'].append(gap)
      else:
       result['omitted_count']+=1
       retry=found['candidate_offsets'][a['id']];prior=next_states.get(source['source_id'],page_state)['offset']
       next_states[source['source_id']]=dict(page_state,offset=min(prior,retry))
      continue
     result['candidates'].append(candidate)
    for gap in found['unexpanded']:
     route={'source_id':source['source_id'],'code':gap['gap'],'association_id':gap['id'],'source_ref':gap['ref'],'catalog_ref':exact_ref(catalog_ref)}
     if len(canonical(dict(result,gaps=[*result['gaps'],route])).encode())<=max_bytes:result['gaps'].append(route)
     else:result['omitted_count']+=1
   except (KeyError,ValueError,OSError,TypeError) as error:
    gap={'source_id':source['source_id'],'code':'SHARED_SOURCE_UNAVAILABLE','detail':str(error)[:180]}
    if len(canonical(dict(result,gaps=[*result['gaps'],gap])).encode())<=max_bytes:result['gaps'].append(gap)
    else:result['omitted_count']+=1
  if next_states:
   result['continuation']=dict(binding,sources=next_states)
   while len(canonical(result).encode())>max_bytes and result['candidates']:
    removed=result['candidates'].pop();result['omitted_count']+=1
    source=next(s for s in self.registration['sources'] if s['source_id']==removed['source_id'])
    retry=candidate_offsets[source['source_id']][removed['address']['association_id']]
    prior=next_states.get(source['source_id'],origins[source['source_id']])
    next_states[source['source_id']]=dict(prior,offset=min(prior['offset'],retry))
   while len(canonical(result).encode())>max_bytes and result['gaps']:result['gaps'].pop();result['omitted_count']+=1
   if len(canonical(result).encode())>max_bytes:
    required=len(canonical(result).encode());result.update(status='BUDGET_PENDING',candidates=[],continuation=None,gaps=[{'code':'SHARED_CONTINUATION_OVER_BUDGET','required_bytes':required,'qualification':'No discovery cut advanced. Retry the same query with a larger byte budget.'}])
  budget_check();self.check();return result
 def related(self,parent,association_id):
  """Resolve a declared child exactly within the verified parent catalog."""
  self.check()
  if not self.registration['enabled']:return None
  sources=[s for s in self.registration['sources'] if (s['store_id'],s['owning_chat_id'],s['manifest_note_id'])==(parent.get('store_id'),parent.get('owning_chat_id'),parent.get('catalog_ref',{}).get('object_id'))]
  if len(sources)!=1:raise ValueError('SHARED_ADDRESS_SCOPE')
  source=sources[0];store,manifest,catalog_ref=self.open(source,parent['catalog_ref']);index=store.index(manifest)
  entry=index[parent['association_id']]
  if exact_ref(entry['ref'])!=exact_ref(parent['exact_note_ref']):raise ValueError('SHARED_ASSOCIATION_CHANGED')
  original=store.get(entry)[0]
  if association_id not in original.get('related_ids',[]) or association_id not in index:return None
  projection=project_map(self.ws.get(source['map_note_id']),self.ws.store_id)
  child=store.get(index[association_id])[0]
  if child['id']!=association_id:raise ValueError('SHARED_ASSOCIATION_CHANGED')
  if not map_binding_current(original,projection) or not map_binding_current(child,projection):return None
  address=qualified_address(catalog_ref,dict(child,owning_chat_id=source['owning_chat_id'],association_ref=index[association_id]['ref']))
  face={k:copy.deepcopy(child[k]) for k in ('id','title','cue','applies_when','quiet_when','source_qualification','related_ids','related_id_qualification') if k in child}
  result={'address':address,'candidate_origin':'REGISTERED_SHARED_SOURCE','source_id':source['source_id'],'association':face,'relationships':[],
          'qualification':'Original owning catalog and evidence retained. Current discovery does not strengthen the association.'}
  self.check()
  return result if len(canonical(result).encode())<=6000 else None
 def get(self,source_id,association_id,*,catalog_ref=None,offset=0,max_chars=12000):
  self.check()
  if not self.registration['enabled']:raise ValueError('SHARED_SOURCE_DISABLED')
  matches=[s for s in self.registration['sources'] if s['source_id']==source_id]
  if len(matches)!=1:raise ValueError('SHARED_SOURCE_ID')
  source=matches[0];store,manifest,ref=self.open(source,catalog_ref);entry=store.index(manifest)[association_id]
  address=qualified_address(ref,{'owning_chat_id':source['owning_chat_id'],'id':association_id,'association_ref':entry['ref']})
  return self.follow(address,address['exact_note_ref'],offset=offset,max_chars=max_chars)
 def follow(self,address,source_ref,*,offset=0,max_chars=12000):
  self.check()
  if not self.registration['enabled']:raise ValueError('SHARED_SOURCE_DISABLED')
  matches=[s for s in self.registration['sources'] if (s['store_id'],s['owning_chat_id'],s['manifest_note_id'])==(address.get('store_id'),address.get('owning_chat_id'),address.get('catalog_ref',{}).get('object_id'))]
  if len(matches)!=1:raise ValueError('SHARED_ADDRESS_SCOPE')
  store,manifest,catalog_ref=self.open(matches[0],address['catalog_ref']);requested_address=None
  try:index=store.index(manifest)
  except ValueError as error:
   if not self.require_cached_index or str(error)!='ASSOCIATION_CATALOG_READ_BOUND':raise
   # An unrelated publication can move the one current index. Rebind only the
   # identical exact association in that verified current catalog; never scan
   # old commits, substitute a revised note, or claim the old index was read.
   store,manifest,catalog_ref=self.open(matches[0]);index=store.index(manifest)
   if exact_ref(index[address['association_id']]['ref'])!=exact_ref(address['exact_note_ref']):raise ValueError('SHARED_ASSOCIATION_CHANGED')
   requested_address=copy.deepcopy(address);address=dict(address,catalog_ref=copy.deepcopy(catalog_ref))
  entry=index[address['association_id']]
  if exact_ref(entry['ref'])!=exact_ref(address['exact_note_ref']):raise ValueError('SHARED_ASSOCIATION_CHANGED')
  association,record,route=store.get(entry)
  if source_ref.get('kind')=='NOTE' and exact_ref(source_ref)==exact_ref(record['ref']):
   note=self.ws.get(source_ref['object_id'],revision=source_ref['revision']);record=source_record(note,self.ws.store_id,offset=offset,max_chars=max_chars)
   result={'records':[record],'references':[route],'source_complete':record['source_complete'],'next_offset':record['next_offset']}
  else:
   linked=[e['ref'] for e in [*association.get('evidence',[]),*association.get('last_refinement',{}).get('evidence',[])] if isinstance(e.get('ref'),dict)]
   if association.get('map_source'):linked.append(association['map_source'])
   if not any((exact_ref(r)==exact_ref(source_ref) if r.get('kind')==source_ref.get('kind')=='NOTE' else canonical(r)==canonical(source_ref)) for r in linked):raise ValueError('SHARED_SOURCE_NOT_LINKED')
   if source_ref.get('kind')=='NOTE':
    projection={'source':association.get('map_source',{}),'references':[]}
    result=follow_workspace(projection,{'associations':[association]},source_ref['object_id'],self.ws.get,self.ws.store_id,offset=offset,max_chars=max_chars,revision=source_ref['revision'])
   elif source_ref.get('store_kind')=='CONVERSATION' and source_ref.get('kind') in ('HOOK_DELIVERY','PUBLIC_EXCHANGE') and 'source_ref' not in source_ref:
    result=follow_native_reference(self.reg,source_ref,offset=offset,max_chars=max_chars)
   elif source_ref.get('store_kind')=='CONVERSATION' and source_ref.get('source_ref',{}).get('kind')=='PUBLIC_MESSAGE':
    from review_runtime import handoff_module
    native=source_ref['source_ref'];scope=delivery_decision(self.reg,native['chat_id']);require_scope(self.reg,native['chat_id'],scope.get('basis'))
    native_rows=handoff_module('sources')._exact_window(self.reg,native)
    rows=[r for r in native_rows if r.get('ref')==native]
    if len(rows)!=1:raise ValueError('NATIVE_SOURCE_HASH_OR_WINDOW_MISMATCH')
    text=rows[0]['text']
    if type(offset) is not int or not 0<=offset<=len(text) or type(max_chars) is not int or not 1<=max_chars<=32000:raise ValueError('SOURCE_OFFSET_OR_LIMIT')
    end=min(len(text),offset+max_chars);record={'ref':dict(copy.deepcopy(source_ref),span_id=f'characters:{offset}:{end}'),'text':text[offset:end],'source_complete':end==len(text),'next_offset':end,'total_characters':len(text)}
    require_scope(self.reg,native['chat_id'],scope.get('basis'));result={'records':[record],'references':[],'source_complete':record['source_complete'],'next_offset':end}
   elif self.retained_reader is not None:
    result=self.retained_reader(copy.deepcopy(source_ref),offset=offset,max_chars=max_chars)
   else:result={'records':[],'gap':'USE_RETAINED_CONTROLLER_ROUTE','source_ref':copy.deepcopy(source_ref),'qualification':'This original source kind requires its retained controller/binding; no source body was acquired.'}
  result.update(address=copy.deepcopy(address),receiver_chat_id=self.receiver,qualification=QUALIFICATION)
  if requested_address:
   result.update(requested_address=requested_address,catalog_binding='CURRENT_CATALOG_IDENTICAL_ASSOCIATION')
  self.check();return result


def follow_native_reference(registry,ref,*,offset=0,max_chars=12000):
 """Bind flat existing references through registered completed native readers."""
 from review_runtime import handoff_module
 from lumen_core.native_window import completed_window
 from lumen_core.native_source_index import index_path,SCHEMA
 from lumen_core.continuity_membership import bounded
 chat=ref.get('store_id');scope=delivery_decision(registry,chat);require_scope(registry,chat,scope.get('basis'))
 source,path=handoff_module('sources')._identity(registry,chat);initial=path.stat()
 if not isinstance(ref.get('source_path'),str) or Path(ref['source_path']).resolve()!=path.resolve():raise ValueError('NATIVE_SOURCE_PATH_MISMATCH')
 match=re.fullmatch(r'([^/]+)/(hook|user|assistant)/([0-9a-f]{12})',str(ref.get('object_id','')))
 if not match or not re.fullmatch('[0-9a-f]{64}',str(ref.get('content_sha256',''))) or match[3]!=ref['content_sha256'][:12]:raise ValueError('NATIVE_SOURCE_IDENTITY')
 turn,role=match[1],match[2];binding={'chat_id':chat,'source_host_id':registry['source_host_id'],'transcript_path':str(path),
  'session_metadata_sha256':source['session_metadata_sha256'],'live_root':str(Path(registry['live_root']).resolve()),'membership_basis':scope.get('basis')}
 pointer=None;cache=index_path(registry['runtime_path'],path,binding)
 if cache.exists():
  saved=bounded(cache,8*1024*1024)
  if saved.get('schema')==SCHEMA and saved.get('binding')==binding:pointer=saved.get('windows',{}).get(turn)
 if pointer and 'gap' in pointer:pointer=None
 rows=completed_window(path,turn,turn_window=pointer)
 if ref['kind']=='HOOK_DELIVERY':
  if role!='hook':raise ValueError('NATIVE_SOURCE_ROLE')
  from web_review import read_deliveries
  candidates=read_deliveries(path,chat,turn,native_rows=rows,max_output_bytes=65536,max_records=16)
 else:
  if role not in ('user','assistant'):raise ValueError('NATIVE_SOURCE_ROLE')
  candidates=[];active=None
  for raw in rows:
   event=json.loads(raw);p=event.get('payload',{})
   if event.get('type')=='event_msg' and p.get('type')=='task_started':active=p.get('turn_id')
   if active!=turn or event.get('type')!='response_item' or p.get('type')!='message' or p.get('role')!=role:continue
   if role=='assistant' and p.get('phase') not in ('final','final_answer') and p.get('channel')!='final':continue
   text='\n'.join(c.get('text','') for c in p.get('content',[]) if c.get('type') in ('input_text','output_text','text'))
   if text and not text.lstrip().startswith('<environment_context>'):
    candidates.append({'text':text,'ref':{'content_sha256':hashlib.sha256(text.encode()).hexdigest(),'timestamp':event.get('timestamp')}})
 matches=[r for r in candidates if r['ref'].get('content_sha256')==ref['content_sha256'] and r['ref'].get('timestamp')==ref.get('timestamp')]
 if len(matches)!=1:raise ValueError('NATIVE_SOURCE_HASH_OR_WINDOW_MISMATCH')
 text=matches[0]['text']
 if type(offset) is not int or not 0<=offset<=len(text) or type(max_chars) is not int or not 1<=max_chars<=32000:raise ValueError('SOURCE_OFFSET_OR_LIMIT')
 end=min(len(text),offset+max_chars);record={'ref':dict(copy.deepcopy(ref),span_id=f'characters:{offset}:{end}'),'text':text[offset:end],
  'source_complete':end==len(text),'next_offset':end,'total_characters':len(text),'qualification':'Exact completed native public/hook source; delivery and reported content do not establish truth, use or benefit.'}
 require_scope(registry,chat,scope.get('basis'));handoff_module('sources')._same_source(registry,chat,path,initial)
 return {'records':[record],'references':[],'source_complete':record['source_complete'],'next_offset':end}

def lookup_shared_sources(registrations,queries,limits,*,reader):
 if registrations!=reader.registration['sources']:raise ValueError('SHARED_REGISTRATIONS_CHANGED')
 return reader.lookup(queries,**limits)
def follow_shared_source(address,source_ref,offset,limits,*,reader):return reader.follow(address,source_ref,offset=offset,**limits)

def _member_turns(turns):
 if (not isinstance(turns,list) or not 1<=len(turns)<=128
     or any(not isinstance(t,str) or not t or len(t)>160 for t in turns)
     or len(set(turns))!=len(turns)):raise ValueError('MEMBER_TURN_BOUND')
 return turns

def acquire_member_encounters(registry,cuts,*,max_bytes=16000):
 from review_runtime import handoff_module
 reader=handoff_module('sources')
 if not isinstance(cuts,list) or len(cuts)>2 or type(max_bytes) is not int or not 1<=max_bytes<=16000:raise ValueError('MEMBER_SOURCE_BOUND')
 result={'records':[],'cuts':[],'gaps':[],'qualification':'Whole completed public windows supplied to the one existing semantic writer. Actual source chat and speaker retained; no History admission or coverage claim beyond these windows.'}
 for cut in cuts:
  chat=cut['chat_id'];turns=_member_turns(cut['turn_ids'])
  scope=delivery_decision(registry,chat)
  if scope['status'] not in ('ACTIVE','LEGACY'):result['gaps'].append({'chat_id':chat,'code':scope['status']});continue
  try:
   rows=reader.acquire_public_windows(registry,chat,turns)
   # One acquisition shares the existing native read budget across alternatives.
   # A blocked oldest turn remains a gap while a later complete turn can fit.
   by_turn={turn:[] for turn in turns}
   for row in rows:
    turn=row['gap'].get('turn_id') if 'gap' in row else row['ref'].get('turn_id')
    if turn not in by_turn:raise ValueError('MEMBER_SOURCE_TURN_MISMATCH')
    by_turn[turn].append(row)
   for turn in turns:
    selected=by_turn[turn]
    if not selected or any('gap' in r for r in selected):
     result['gaps'].append({'chat_id':chat,'code':'COMPLETED_SOURCE_GAP','turn_ids':[turn],
       'details':[r['gap'] for r in selected if 'gap' in r] or [{'code':'NO_COMPLETE_PUBLIC_MESSAGES'}]});continue
    records=[]
    for row in selected:
     ref=row['ref'];sha=hashlib.sha256(row['text'].encode('utf-8')).hexdigest()
     records.append({'text':row['text'],'source_complete':True,'ref':{'store_kind':'CONVERSATION','store_id':chat,'kind':'PUBLIC_EXCHANGE',
        'object_id':ref['turn_id']+'/'+ref['role']+'/'+ref['message_id']+'/'+sha[:12],'chat_id':chat,'role':ref['role'],'source_ref':copy.deepcopy(ref)},
        'qualification':'Attributed completed public message; original native source route retained. Speaker claims remain claims.'})
    if len(canonical([*result['records'],*records]).encode())>max_bytes:
     result['gaps'].append({'chat_id':chat,'code':'MEMBER_SOURCE_OVER_BUDGET','turn_ids':[turn]});continue
    require_scope(registry,chat,scope.get('basis'))
    result['records'].extend(records);result['cuts'].append({'chat_id':chat,'turn_ids':[turn],'basis':scope.get('basis')})
    break  # At most one complete encounter per selected member.
  except (OSError,ValueError,KeyError,TypeError) as error:result['gaps'].append({'chat_id':chat,'code':'MEMBER_SOURCE_UNAVAILABLE','detail':str(error)[:160]})
 return result

def pending_member_encounters(registry,owner_chat,*,cursor=0):
 from lumen_core.continuity_membership import bounded,consumer_path
 all_paths=sorted((Path(registry['runtime_path'])/'members').glob('*/ticket.json'))
 start=cursor%len(all_paths) if all_paths else 0
 paths=(all_paths[start:]+all_paths[:start])[:64]
 gaps=[]
 if len(all_paths)>64:gaps.append({'code':'MEMBER_INVENTORY_ROTATING','total':len(all_paths),'examined':len(paths)})
 candidates=[];examined=0
 for p in paths:
  examined+=1
  try:
   ticket=bounded(p);chat=ticket['chat_id'];scope=delivery_decision(registry,chat)
   if chat==owner_chat or scope['status']!='ACTIVE':continue
   consumer=bounded(consumer_path(registry,chat),32768)
   if consumer.get('basis')!=scope.get('basis'):continue
   if consumer.get('pending'):candidates.append({'chat_id':chat,'turn_ids':_member_turns([p['id'] for p in consumer['pending']])})
  except (ValueError,OSError,KeyError,TypeError):gaps.append({'code':'MEMBER_CONSUMER_UNAVAILABLE'})
  if len(candidates)>=2:break
 result=acquire_member_encounters(registry,candidates);result['gaps']=gaps[:2]+result['gaps'];result['next_cursor']=cursor+max(1,examined)
 return result

def check_member_cuts(registry,cuts):
 for cut in cuts:require_scope(registry,cut['chat_id'],cut['basis'])

def exposed_member_encounters(batch,actor_records):
 visible={(canonical(r['ref']),r['text']) for r in actor_records if isinstance(r.get('ref'),dict) and isinstance(r.get('text'),str)}
 result={k:copy.deepcopy(v) for k,v in batch.items() if k in ('next_cursor','gaps')};result['cuts']=[]
 for cut in batch.get('cuts',[]):
  expected=[r for r in batch.get('records',[]) if r['ref'].get('store_id')==cut['chat_id'] and r['ref'].get('source_ref',{}).get('turn_id') in cut['turn_ids']]
  if expected and all((canonical(r['ref']),r['text']) in visible for r in expected):result['cuts'].append(copy.deepcopy(cut))
  else:result.setdefault('gaps',[]).append({'chat_id':cut['chat_id'],'turn_ids':cut['turn_ids'],'code':'MEMBER_BODY_NOT_EXPOSED; remains pending'})
 return result

def acknowledge_member_cuts(registry,cuts,receipt_route):
 # Caller already holds the existing continuity publication lock. This advances
 # only the separate hub consumer after verified semantic publication.
 from lumen_core.continuity_membership import consumer_path,bounded,consumer_custody
 from tracker import atomic_json
 check_member_cuts(registry,cuts)
 for cut in cuts:
  with consumer_custody(registry,cut['chat_id']):
   path=consumer_path(registry,cut['chat_id'])
   if not path.exists():continue
   consumer=bounded(path,32768)
   if consumer['basis']!=cut['basis']:raise ValueError('MEMBER_CONSUMER_EPOCH_CHANGED')
   consumer['pending']=[p for p in consumer['pending'] if p['id'] not in cut['turn_ids']]
   consumer['last_review_receipt']={'path':str(receipt_route),'turn_ids':cut['turn_ids'],'qualification':'Whole actor-exposed windows in a settled review; not proof every linked source was read or useful.'}
   atomic_json(path,consumer)

if __name__=='__main__':
 import argparse,sys
 ROOT=Path(__file__).resolve().parents[2];sys.path.insert(0,str(ROOT))
 from lumen_core.workspace_store import WorkspaceStore
 from lumen_core.workspace_controller_store import ControllerStore
 from lumen_core.workspace_controller import WorkspaceController
 from lumen_core.workspace_mcp import WorkspaceDispatcher
 parser=argparse.ArgumentParser();parser.add_argument('--registry',required=True);parser.add_argument('--receiver',required=True);parser.add_argument('--query');parser.add_argument('--queries');parser.add_argument('--projection',choices=['full','foreground']);parser.add_argument('--continuation');parser.add_argument('--max-bytes',type=int,default=24000);parser.add_argument('--source-id');parser.add_argument('--association-id');parser.add_argument('--address');parser.add_argument('--source');parser.add_argument('--offset',type=int,default=0);args=parser.parse_args()
 registry=json.loads(Path(args.registry).read_text(encoding='utf-8'));ws=WorkspaceStore(registry['workspace_path'])
 dispatcher=WorkspaceDispatcher(WorkspaceController(ControllerStore(ws.path,ws.store_id)),owner='lumen-shared-source-reader')
 def journal(args):
  if args.get('operation')!='get':raise ValueError('READ_ONLY_JOURNAL')
  return dispatcher.call('workspace_journal',args,metadata={'openai/session':'lumen-shared-source-reader'})
 reader=HubSources(registry,args.receiver,ws,journal)
 if args.association_id:result=reader.get(args.source_id,args.association_id,offset=args.offset)
 elif args.address:result=reader.follow(json.loads(Path(args.address).read_text()),json.loads(Path(args.source).read_text()),offset=args.offset)
 elif args.query is not None or args.queries:result=reader.lookup(json.loads(Path(args.queries).read_text()) if args.queries else [{'reason':'conversation','query':args.query}],max_bytes=args.max_bytes,continuation=json.loads(Path(args.continuation).read_text()) if args.continuation else None,projection=args.projection)
 else:result=reader.routes()
 print(json.dumps(result,ensure_ascii=True))
