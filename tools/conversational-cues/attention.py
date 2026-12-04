"""Receiver-specific contextual judgments over registered shared branches.

Attention is derived working interpretation. It neither updates associations nor
decides what a native prompt ultimately receives; foreground composition is M13.
"""
import copy,hashlib,json,re,time
from datetime import datetime,timezone,timedelta
from pathlib import Path
if __name__ == '__main__':
    import sys
    root = Path(__file__).resolve().parents[2]
    sys.path[:0] = [str(root), str(root / 'tools/continuation-checker')]

from lumen_core.conditional_continuity import context_text

class AttentionStale(ValueError):
 """A relevant dependency changed; preserve the plan, never replay inference."""

def canonical(value):return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def digest(value):return hashlib.sha256(canonical(value).encode('utf-8')).hexdigest()
MAX_PLAN_BYTES=65536
def plan_bytes(plan):
 raw=(canonical(plan)+'\n').encode('utf-8')
 if len(raw)>MAX_PLAN_BYTES:raise ValueError('ATTENTION_PLAN_OVER_BUDGET')
 return raw
def bounded_source_page(reader,offset,*,max_bytes=20000,max_chars=16000):
 if type(offset) is not int or offset<0:raise ValueError('ATTENTION_SOURCE_OFFSET')
 size=max_chars
 while size>=1:
  result=reader(offset,size)
  if len(json.dumps(result,ensure_ascii=False).encode('utf-8'))<=max_bytes:return result
  size//=2
 raise ValueError('ATTENTION_SOURCE_METADATA_OVER_BUDGET')
def address_key(address):return digest([address['store_id'],address['owning_chat_id'],address['association_id']])

def compact_dependency(item):
 """Host binding only: source text remains in the actor-visible record."""
 result={k:copy.deepcopy(v) for k,v in item.items() if k!='statement'}
 if 'statement' in item:
  if not isinstance(item['statement'],str):raise ValueError('ATTENTION_DEPENDENCY_STATEMENT')
  wanted=digest(item['statement'])
  if item.get('statement_sha256') not in (None,wanted):raise ValueError('ATTENTION_DEPENDENCY_DIGEST')
  result['statement_sha256']=wanted
 elif not re.fullmatch('[0-9a-f]{64}',str(item.get('statement_sha256',''))):raise ValueError('ATTENTION_DEPENDENCY_DIGEST')
 return result
def text(value,maximum):
 if not isinstance(value,str) or not value.strip() or len(value)>maximum:raise ValueError('ATTENTION_TEXT_BOUND')
 return value

def context_binding(item):
 result={k:copy.deepcopy(item[k]) for k in ('collection','item_id','item_ref','operation','statement')}
 if 'continuation' in item:result['continuation_sha256']=digest(item['continuation'])
 if item.get('context_role')=='historical_predecessor':result['context_role']='historical_predecessor'
 return result

def context_items(subject,wanted,*,maximum=12,byte_limit=12000):
 """Keep source families and explicit lineage, without inventing semantic links."""
 from association_store import terms
 collections=('action_boundaries','claims','next_options','closed_items','open_questions','unresolved_conflicts')
 current=[i for c in collections for i in subject[c] if 'statement' in i and 'item_ref' in i]
 identity=lambda i:canonical(i['item_ref'])
 history={identity(i):i for i in subject.get('history',[]) if 'item_ref' in i}
 parents={};by_note={}
 def find(key):
  parents.setdefault(key,key)
  if parents[key]!=key:parents[key]=find(parents[key])
  return parents[key]
 def join(a,b):parents[find(a)]=find(b)
 # Group only by exact source note, explicit previous_ref, or competing leaves
 # of an existing item. A shared word is used for ranking, never for lineage.
 by_item={}
 for item in [*history.values(),*current]:
  note=canonical(item['item_ref']['note_ref']);find(note)
  if item.get('previous_ref'):join(note,canonical(item['previous_ref']['note_ref']))
  key=(item['collection'],item['item_id'])
  if key in by_item:join(note,by_item[key])
  by_item[key]=note
 families={}
 for item in current:families.setdefault(find(canonical(item['item_ref']['note_ref'])),[]).append(item)
 def overlap(item):return len(wanted & set(terms(item['statement'])))
 def dated(item):return item.get('provenance',{}).get('created_at','')
 groups=sorted(families.values(),key=lambda items:(-max(map(overlap,items)),
     -max((int(re.sub(r'\D','',dated(i))[:14] or '0') for i in items),default=0),
     min(identity(i) for i in items)))
 selected=[];seen=set();used=0
 def take(item,historical=False):
  nonlocal used
  key=identity(item);cost=len(context_text(item).encode())
  if key in seen or len(selected)>=maximum or used+cost>byte_limit:return
  value=copy.deepcopy(item)
  if historical:value['context_role']='historical_predecessor'
  selected.append(value);seen.add(key);used+=cost
 def lineage(item):
  take(item)
  prior=item.get('previous_ref');walked=set()
  while prior and canonical(prior) not in walked:
   key=canonical(prior);walked.add(key);ancestor=history.get(key)
   if ancestor is None:break
   take(ancestor,True);prior=ancestor.get('previous_ref')
 for item in current:
  if item['collection']=='action_boundaries':lineage(item)
 for items in groups:
  buckets={c:sorted([i for i in items if i['collection']==c],key=lambda i:(-overlap(i),
      -int(re.sub(r'\D','',dated(i))[:14] or '0'),identity(i))) for c in collections}
  while any(buckets.values()):
   for collection in collections:
    if buckets[collection]:lineage(buckets[collection].pop(0))
   if len(selected)>=maximum:break
  if len(selected)>=maximum:break
 omitted=[i for i in current if identity(i) not in seen]
 return selected,omitted

def recruitment_text(records,maximum=6000):
 """Fair bounded lexical hints across sources; exact evidence stays in records."""
 parts=[' '.join(dict.fromkeys(re.findall(r"[\w'-]+",r['text']))) for r in records]
 parts=[p for p in parts if p]
 if not parts:return ''
 if len(' '.join(parts))<=maximum:return ' '.join(parts)
 allowance=max(1,(maximum-len(parts)+1)//len(parts))
 return ' '.join(p[:allowance].rsplit(' ',1)[0] if len(p)>allowance and ' ' in p[:allowance]
                 else p[:allowance] for p in parts)[:maximum]

def require_attention_sources(result):
 """Honor existing lookup/follow failure shapes; bounded omissions aren't failures."""
 if not isinstance(result,dict) or result.get('gap') or result.get('status') not in (None,'AVAILABLE'):raise ValueError('ATTENTION_SOURCE_ACTION_GAP')
 omissions={'SOURCE_OVER_BUDGET','OPEN_NOTE_IN_PASSAGES','ATTENTION_CANDIDATE_BOUND'}
 gaps=result.get('gaps',[])
 if not isinstance(gaps,list) or any(not isinstance(g,dict) or g.get('code') not in omissions for g in gaps):raise ValueError('ATTENTION_SOURCE_ACTION_GAP:'+canonical(gaps))

def prepare_attention_input(receiver,subject_state,completed_rows,catalogs,limits):
 receiver=copy.deepcopy(receiver)
 if set(receiver)-{'chat_id','host_id','root','membership_basis'} or not all(isinstance(receiver.get(k),str) and receiver[k] for k in ('chat_id','host_id','root')):raise ValueError('ATTENTION_RECEIVER_IDENTITY')
 if not Path(receiver['root']).is_absolute():raise ValueError('ATTENTION_ROOT')
 count=limits.get('max_candidates',12);maximum=limits.get('max_bytes',96000)
 if type(count) is not int or not 1<=count<=12 or type(maximum) is not int or not 2048<=maximum<=196608:raise ValueError('ATTENTION_INPUT_LIMIT')
 if not isinstance(completed_rows,list) or len(completed_rows)>16 or not isinstance(catalogs,list) or len(catalogs)>8:raise ValueError('ATTENTION_SOURCE_LIMIT')
 for row in completed_rows:
  ref=row.get('ref',{})
  if row.get('complete') is not True or ref.get('kind')!='PUBLIC_MESSAGE' or ref.get('chat_id')!=receiver['chat_id'] or ref.get('role') not in ('user','assistant','assistant_final') or not isinstance(row.get('text'),str):raise ValueError('ATTENTION_UNBOUND_COMPLETED_SOURCE')
 subjects=copy.deepcopy(subject_state.get('subjects',[]))
 if len(subjects)>3:raise ValueError('ATTENTION_SUBJECT_BOUND')
 records=copy.deepcopy(completed_rows);fingerprints={};subjects_out=[]
 for subject in subjects:
  key=text(subject['subject_key'],200)
  if key in fingerprints:raise ValueError('ATTENTION_SUBJECT_DUPLICATE')
  fingerprints[key]=text(subject['fingerprint'],128);records.extend(copy.deepcopy(subject.get('records',[])))
  subjects_out.append({'subject_key':key,'fingerprint':subject['fingerprint'],'as_of':subject.get('as_of'),'qualification':subject.get('qualification','Attributed committed handoff state; claims remain claims.')})
 cards=[];gaps=[];seen=set();legacy=[]
 for catalog in catalogs:
  gaps.extend(copy.deepcopy(catalog.get('gaps',[])))
  for candidate in catalog.get('candidates',[]):
   address=copy.deepcopy(candidate['address']);key=address_key(address)
   if key in seen:continue
   seen.add(key)
   if len(cards)>=count:gaps.append({'code':'ATTENTION_CANDIDATE_BOUND','address':address});continue
   a=candidate['association']
   cards.append({'address':address,'candidate_origin':candidate.get('candidate_origin','REGISTERED_SHARED_SOURCE'),
    'title':a['title'],'meaning':a.get('meaning',''),'cue':a['cue'],'applies_when':a['applies_when'],'quiet_when':a['quiet_when'],
    'relationships':copy.deepcopy(candidate.get('relationships',[])),'qualification':a.get('source_qualification',candidate.get('qualification','Tentative authored branch.'))})
  for address in catalog.get('legacy_selected',[]):legacy.append({'address':copy.deepcopy(address),'reason':'UNKNOWN','qualification':'Legacy navigation choice, not a new receiver-specific judgment.'})
 queries=[{'reason':'conversation','query':' '.join(r['text'] for r in completed_rows)[:6000]},
          {'reason':'committed-claims-and-questions','query':recruitment_text([r for s in subjects for r in s.get('records',[])])}]
 basis={'receiver_key':digest([receiver['host_id'],receiver['chat_id'],str(Path(receiver['root']).resolve())]),'receiver':receiver,
   'handoff_generation':subject_state.get('generation'),'handoff_catalog_head':copy.deepcopy(subject_state.get('catalog_head')),
   'relevant_subject_fingerprints':fingerprints,'completed_refs':[copy.deepcopy(r['ref']) for r in completed_rows],
   'context_refs':[copy.deepcopy(r['ref']) for r in records],
   'context_subjects':{digest(r['ref']):s['subject_key'] for s in subjects for r in s.get('records',[])},
   'candidate_index':{address_key(c['address']):c for c in cards},'created_at':datetime.now(timezone.utc).isoformat()}
 packet={'schema':'LUMEN-ATTENTION-INPUT-1','source_chat_id':receiver['chat_id'],'receiver':receiver,'subjects':subjects_out,'records':records,
   'candidate_cards':cards,'legacy_choices':legacy,'gaps':gaps,'recruitment_queries':queries,
   'qualification':'Source-backed authored context and possible branches. Cards are navigation, not full source exposure; no change to memory meanings or action authority.'}
 if subject_state.get('coverage'):packet['handoff_coverage']=copy.deepcopy(subject_state['coverage'])
 basis['input_digest']=digest(packet);packet['basis']=basis
 if len(canonical(packet).encode())>maximum:raise ValueError('ATTENTION_INPUT_OVER_BUDGET')
 return packet

def validate_attention_plan(draft,exposed_records,basis):
 if not isinstance(draft,dict) or set(draft)-{'activity_description','subject_keys','candidates','action','context_outcomes'}:raise ValueError('ATTENTION_OUTPUT_SHAPE')
 activity=text(draft.get('activity_description'),2000);subjects=draft.get('subject_keys',[]);candidates=draft.get('candidates',[])
 if not isinstance(subjects,list) or len(subjects)>3 or len(set(subjects))!=len(subjects) or any(s not in basis['relevant_subject_fingerprints'] for s in subjects):raise ValueError('ATTENTION_SUBJECT_SCOPE')
 if not isinstance(candidates,list) or len(candidates)>12:raise ValueError('ATTENTION_CANDIDATE_BOUND')
 known=basis['candidate_index'];accepted=[];seen=set();ranks=set()
 for candidate in candidates:
  if not isinstance(candidate,dict) or set(candidate)!={'address','rank','decision','reason','evidence'}:raise ValueError('ATTENTION_CANDIDATE_SHAPE')
  key=address_key(candidate['address']);card=known.get(key)
  if not card or candidate['address']!=card['address'] or key in seen:raise ValueError('ATTENTION_ADDRESS_NOT_EXPOSED')
  seen.add(key);rank=candidate['rank']
  if type(rank) is not int or not 1<=rank<=12 or rank in ranks:raise ValueError('ATTENTION_RANK')
  ranks.add(rank)
  if candidate['decision'] not in ('open','quiet'):raise ValueError('ATTENTION_DECISION')
  reason=text(candidate['reason'],1500);evidence=candidate['evidence']
  if not isinstance(evidence,list) or not 1<=len(evidence)<=4:raise ValueError('ATTENTION_CONTEXT_SUPPORT_REQUIRED')
  for item in evidence:
   quote=text(item.get('quote'),1000)
   if not any(r.get('ref')==item.get('ref') and quote in r.get('text','') for r in exposed_records):raise ValueError('ATTENTION_SUPPORT_NOT_ACTOR_VISIBLE')
  if not any(item.get('ref') in basis.get('context_refs',basis['completed_refs']) for item in evidence):raise ValueError('ATTENTION_CONTEXT_SUPPORT_REQUIRED')
  subject_map=basis.get('context_subjects',{})
  cited={subject_map.get(digest(item.get('ref')),subject_map.get(canonical(item.get('ref')))) for item in evidence}
  if any(s is not None and s not in subjects for s in cited):raise ValueError('ATTENTION_SUBJECT_SCOPE_MISSING_CITED_CONTEXT')
  note=card['address']['exact_note_ref'];full=False
  for row in exposed_records:
   ref=row.get('ref',{})
   if all(ref.get(k)==note.get(k) for k in ('store_id','kind','object_id','revision','content_sha256')) and row.get('source_complete') is True and ref.get('span_id','').startswith('characters:0:'):full=True
  accepted.append({'address':copy.deepcopy(card['address']),'rank':rank,'decision':candidate['decision'],'reason':reason,
   'evidence':copy.deepcopy(evidence),'read_basis':'FULL_ASSOCIATION' if full else 'CARD_ONLY','candidate_origin':card['candidate_origin'],
   'applies_when':card['applies_when'],'quiet_when':card['quiet_when'],'cue':card['cue'],'title':card['title'],'qualification':card['qualification']})
 outcomes=checked_context_outcomes(draft.get('context_outcomes',[]),exposed_records,basis)
 subjects=list(dict.fromkeys(subjects+[s for outcome in outcomes for s in outcome['subject_keys']]))
 if len(subjects)>3:raise ValueError('ATTENTION_SUBJECT_SCOPE')
 now=datetime.fromisoformat(basis['created_at'])
 if now.tzinfo is None:raise ValueError('ATTENTION_TIME')
 saved_basis={k:copy.deepcopy(v) for k,v in basis.items() if k not in ('candidate_index','relevant_subject_fingerprints','context_refs','context_subjects','feedback_state','feedback_review_id','context_source_routes','context_source_subjects')}
 # Host-derived terms from the exposed completed exchange, preserving speaker
 # identity. They keep follow-ups to either contributor recognizable.
 from conversation_scope import distinctive_words,scope_terms
 from association_store import terms
 saved_basis['conversation_anchors']=[{'ref':copy.deepcopy(r['ref']),'terms':sorted(scope_terms(r['text']))[:96]} for r in exposed_records
   if r.get('ref') in basis['completed_refs'] and r['ref'].get('role') in ('user','assistant','assistant_final')][-4:]
 saved_basis['relevant_subject_fingerprints']={s:basis['relevant_subject_fingerprints'][s] for s in subjects}
 if 'subject_dependency_items' in saved_basis:
  saved_basis['subject_dependency_items']={s:[compact_dependency(item) for item in saved_basis['subject_dependency_items'][s]] for s in subjects}
 saved_basis['association_dependencies']={address_key(c['address']):copy.deepcopy(c['address']['exact_note_ref']) for c in accepted}
 plan={'schema':'LUMEN-ATTENTION-PLAN-1','receiver_key':basis['receiver_key'],'basis':saved_basis,'subject_keys':subjects,
   'activity_description':activity,'activity_author':'Reviewer; existing semantic reviewer','candidates':sorted(accepted,key=lambda c:c['rank']),
   'created_at':now.isoformat(),'expires_at':(now+timedelta(hours=24)).isoformat(),
   'qualification':'Attributed contextual judgment. Candidate-card availability is not full source reading, permission, native delivery, use or demonstrated benefit.'}
 if outcomes:
  plan['context_outcomes']=outcomes
  for outcome in outcomes:
   address=outcome.get('address')
   if address:
    if not isinstance(address.get('exact_note_ref'),dict):raise ValueError('FEEDBACK_EXACT_ASSOCIATION_REQUIRED')
    saved_basis['association_dependencies'][address_key(address)]=copy.deepcopy(address['exact_note_ref'])
 plan_bytes(plan)
 return plan

def validate_current_attention(plan,subject_fingerprints,association_dependencies):
 for key,value in plan['basis']['relevant_subject_fingerprints'].items():
  if subject_fingerprints.get(key)!=value:raise AttentionStale('ATTENTION_SUBJECT_CHANGED')
 for key,value in plan['basis']['association_dependencies'].items():
  if association_dependencies.get(key)!=value:raise AttentionStale('ATTENTION_ASSOCIATION_CHANGED')
 return True

def publish_attention(plan,operation_id,publisher):
 text(operation_id,200)
 result=publisher(copy.deepcopy(plan),operation_id)
 if not isinstance(result,dict) or result.get('readback_verified') is not True or result.get('plan_sha256')!=digest(plan):raise ValueError('ATTENTION_PUBLICATION_UNVERIFIED')
 return result

def attention_basis(plan,subjects,catalog_head,generation):
 """Owner-side derived item checks. Hook reads this bounded result, never folds history."""
 bykey={s['subject_key']:s for s in subjects};validity={}
 for candidate in plan['candidates']:
  cited={canonical(e['ref']) for e in candidate['evidence']};bindings=[]
  for subject,items in plan['basis'].get('subject_dependency_items',{}).items():
   for item in items:
    ref=dict(item['item_ref']['note_ref'],span_id='handoff-item:'+item['collection']+':'+item['item_id'])
    if canonical(ref) in cited:bindings.append((subject,item))
  if not bindings:bindings=[(subject,item) for subject,items in plan['basis'].get('subject_dependency_items',{}).items() for item in items]
  reason='VALID'
  for key,bound in bindings:
   current=bykey.get(key)
   pool=[] if current is None else (current.get('history',[]) if bound.get('context_role')=='historical_predecessor' else
       [i for field in ('claims','open_questions','next_options','action_boundaries','unresolved_conflicts','closed_items') for i in current[field]])
   matches=[i for i in pool if i.get('collection')==bound['collection'] and i.get('item_id')==bound['item_id']
       and (bound.get('context_role')!='historical_predecessor' or i.get('item_ref')==bound['item_ref'])]
   if len(matches)!=1 or any(matches[0].get(k)!=bound.get(k) for k in ('item_ref','operation')) or (digest(matches[0].get('statement'))!=bound['statement_sha256'] if 'statement_sha256' in bound else matches[0].get('statement')!=bound.get('statement')):reason='HANDOFF_ITEM_CHANGED';break
   if digest(matches[0].get('continuation'))!=bound.get('continuation_sha256',digest(None)):reason='HANDOFF_ITEM_CHANGED';break
  validity[address_key(candidate['address'])]=reason
 return {'schema':'LUMEN-ATTENTION-BASIS-1','plan_sha256':digest(plan),'catalog_head':copy.deepcopy(catalog_head),'cache_generation':generation,'candidate_validity':validity,'qualification':'Current captured-item checks from committed owner projection; no new semantic judgment.'}

def refresh_attention_bases(subjects,registry,cache):
 from lumen_core.continuity_store import atomic_json
 root=Path(registry['runtime_path'])/'attention'
 for folder in sorted(root.glob('*'))[:64]:
  path=folder/'current.json'
  if not folder.is_dir() or folder.is_symlink() or not path.is_file() or path.stat().st_size>MAX_PLAN_BYTES:continue
  try:
   plan=json.loads(path.read_text(encoding='utf-8'))
   if plan.get('schema')!='LUMEN-ATTENTION-PLAN-1' or folder.name!=plan['receiver_key']:continue
   basis=attention_basis(plan,subjects,cache['catalog_head'],cache['generation'])
   if len(canonical(basis).encode())>4096:continue
   atomic_json(folder/'basis.json',basis)
  except (OSError,ValueError,KeyError,TypeError):continue

def committed_subject_state(registry,receiver,completed_rows,workspace,journal,*,publication_locked=False):
 """Project bounded real leaf items through the existing catalog, not a new DB."""
 from lumen_core.continuity_store import HandoffCatalog
 from review_runtime import handoff_module
 from association_store import terms
 def forbidden(*args,**kwargs):raise ValueError('ATTENTION_SOURCE_READER_CANNOT_WRITE')
 cat=HandoffCatalog(workspace,forbidden,journal,Path(registry['runtime_path']),registry=registry,scope={'principal':'lumen-attention-source-reader','chat_id':receiver['chat_id']})
 catalog=cat.materialize(cat._catalog() if publication_locked else cat.catalog());groups={}
 for envelope in catalog['handoffs']:
  h=envelope['handoff'];groups.setdefault((h['project_id'],h['subject_key']),[]).append(envelope)
 selection=handoff_module('select');subjects=[selection.fold_subject(g) for g in groups.values()]
 wanted=set(terms(' '.join(r['text'] for r in completed_rows)))
 def score(s):
  content=' '.join(i['statement'] for k in ('claims','open_questions','next_options') for i in s[k])
  return (-int(receiver['chat_id'] in s['source_chat_ids']),-len(wanted&set(terms(s['subject_key']+' '+content))),s['subject_key'])
 relevant=sorted(subjects,key=score)[:3];output=[];coverage=[]
 for subject in relevant:
  records=[];bindings=[]
  chosen,remaining=context_items(subject,wanted)
  omitted=[{'collection':item['collection'],'item_id':item['item_id'],'note_ref':copy.deepcopy(item['item_ref']['note_ref']),
            'reason':'STATEMENT_COUNT' if len(chosen)>=12 else 'STATEMENT_BYTES'} for item in remaining]
  for item in chosen:
    raw=context_text(item)
    note_ref=item['item_ref']['note_ref'];ref=dict(copy.deepcopy(note_ref),span_id='handoff-item:'+item['collection']+':'+item['item_id'])
    record={'ref':ref,'text':raw,'author':item['provenance']['author'],'source_chat_id':item['provenance']['source_chat_id'],'handoff_authored_at':item['provenance']['created_at'],
      'qualification':'Exact statement and any attributed condition metadata from a verified committed handoff. Labels are a host projection; quotes retain their source references. No independent factual, applicability or permission verification.'}
    if item.get('context_role'):
     record['context_role']=item['context_role'];record['qualification']+=' Historical predecessor; the later revision/closure remains distinct.'
    records.append(record);bindings.append(context_binding(item))
  # Visible omission addresses are host-verified navigation, not source exposure.
  route_bindings=[context_binding(item) for item in remaining[:4]]
  if records:output.append({'subject_key':subject['subject_key'],'fingerprint':digest(bindings+route_bindings),'records':records,
      'dependency_items':bindings+route_bindings,'omitted_source_refs':[copy.deepcopy(i['item_ref']['note_ref']) for i in remaining[:4]],'as_of':subject['as_of']})
  coverage.append({'subject_key':subject['subject_key'],'available_statement_count':len(chosen)+len(omitted),'selected_statement_count':len(records),
   'selected_historical_count':sum(i.get('context_role')=='historical_predecessor' for i in chosen),
   'omitted_statement_count':len(omitted),'omitted_routes':omitted[:4],'omitted_routes_not_inline':max(0,len(omitted)-4),
   'return_route':{'reader':'tools/continuity-handoffs/publish.py','operation':'projection-details','catalog_head':copy.deepcopy(catalog['catalog_head']),'manifest_ref':copy.deepcopy(catalog['manifest_ref']),'project_id':subject['project_id'],'subject_key':subject['subject_key']},
   'qualification':'Selection omitted these items; they remain open/stored under their original owners. Routes are navigation, not actor exposure.'})
 cache_path=Path(registry['runtime_path'])/'cache.json';cache=json.loads(cache_path.read_text(encoding='utf-8'))
 if cache['catalog_head']!=catalog['catalog_head']:raise ValueError('ATTENTION_HANDOFF_PROJECTION_BEHIND_CATALOG')
 return {'generation':cache['generation'],'catalog_head':catalog['catalog_head'],'subjects':output,'_folded_subjects':subjects,'coverage':{'available_subject_count':len(subjects),'selected_subject_count':len(output),'omitted_subject_count':max(0,len(subjects)-len(output)),'subjects':coverage,'projection_details_ref':cache.get('projection_details_ref'),'qualification':'Bounded selected working state; omitted material remains retrievable and was not read by this actor.'}}

def prepare_receiver_packet(registry,chat_id,turn_ids,workspace,journal,*,candidate_limit=8):
 from lumen_core.continuity_membership import delivery_decision,require_scope
 from review_runtime import handoff_module
 from hub_sources import HubSources,qualified_address
 scope=delivery_decision(registry,chat_id);require_scope(registry,chat_id,scope.get('basis'))
 receiver={'chat_id':chat_id,'host_id':registry['source_host_id'],'root':registry['live_root'],'membership_basis':scope.get('basis')}
 rows=handoff_module('sources').acquire_public_windows(registry,chat_id,turn_ids)
 if not rows or any('gap' in r for r in rows):raise ValueError('ATTENTION_COMPLETED_SOURCE_GAP')
 state=committed_subject_state(registry,receiver,rows,workspace,journal)
 provisional=prepare_attention_input(receiver,state,rows,[],{'max_candidates':12,'max_bytes':196608})
 reader=HubSources(registry,chat_id,workspace,journal);found=reader.lookup(provisional['recruitment_queries'],limit=candidate_limit,max_bytes=24000,projection='foreground')
 require_attention_sources(found)
 found['legacy_selected']=[];known={address_key(c['address']) for c in found['candidates']}
 for source in reader.registration['sources']:
  store,manifest,catalog_ref=reader.open(source);index=store.index(manifest)
  for ident in manifest.get('selected_ids',[])[:4]:
   if ident not in index:continue
   address=qualified_address(catalog_ref,{'owning_chat_id':source['owning_chat_id'],'id':ident,'association_ref':index[ident]['ref']})
   found['legacy_selected'].append(address)
   if address_key(address) not in known and len(found['candidates'])<12:
    extra=reader.lookup([{'reason':'legacy-choice-unknown-reason','query':ident}],limit=1,max_bytes=6000,projection='foreground')
    require_attention_sources(extra);found['gaps'].extend(extra.get('gaps',[]))
    for candidate in extra['candidates']:
     if address_key(candidate['address']) not in known:
      candidate['candidate_origin']='LEGACY_SELECTION_UNKNOWN_REASON';found['candidates'].append(candidate);known.add(address_key(candidate['address']))
 packet=prepare_attention_input(receiver,state,rows,[found],{'max_candidates':12,'max_bytes':196608})
 packet['basis']['subject_dependency_items']={s['subject_key']:[compact_dependency(item) for item in s['dependency_items']] for s in state['subjects']}
 packet['basis']['context_source_routes']=list({digest(ref):ref for s in state['subjects'] for ref in s.get('omitted_source_refs',[])}.values())
 packet['basis']['context_source_subjects']={digest(ref):s['subject_key'] for s in state['subjects'] for ref in s.get('omitted_source_refs',[])}
 metadata=[]
 if registry.get('watcher_state_path'):
  watcher=json.loads(Path(registry['watcher_state_path']).read_text(encoding='utf-8'))
  for row in watcher.get('threads',{}).get(chat_id,{}).get('waiting',[]):
   if row.get('id') in turn_ids:metadata.append({k:row.get(k) for k in ('id','startedAt','completedAt','detected_at')})
 packet['encounter_metadata']=metadata or [{'turn_ids':turn_ids,'status':'TIMING_NOT_AVAILABLE_IN_CURRENT_WATCHER'}]
 packet['time_qualification']='Native completion/watcher times and handoff authored/as-of dates have separate provenance. Recording dates are not automatically event dates; do not silently treat an older encounter and later handoff as contemporaneous.'
 attach_context_feedback(packet,registry,chat_id,turn_ids)
 packet['basis']['input_digest']=digest({k:v for k,v in packet.items() if k!='basis'})
 require_scope(registry,chat_id,scope.get('basis'));return packet

def current_dependencies(plan,registry,workspace,journal,*,publication_locked=False):
 from hub_sources import HubSources
 from context_sources import project_map,map_binding_current
 receiver=plan['basis']['receiver'];state=committed_subject_state(registry,receiver,[],workspace,journal,publication_locked=publication_locked)
 bykey={s['subject_key']:s for s in state['_folded_subjects']};fingerprints={}
 for key,bindings in plan['basis'].get('subject_dependency_items',{}).items():
  if key not in plan['subject_keys']:continue
  current=bykey.get(key);tokens=[]
  for bound in bindings:
   pool=[] if current is None else (current.get('history',[]) if bound.get('context_role')=='historical_predecessor' else
       [i for collection in ('claims','open_questions','next_options','action_boundaries','unresolved_conflicts','closed_items') for i in current[collection]])
   matches=[i for i in pool
      if i.get('collection')==bound['collection'] and i.get('item_id')==bound['item_id']]
   if bound.get('context_role')=='historical_predecessor':matches=[i for i in matches if i['item_ref']==bound['item_ref']]
   if len(matches)!=1:tokens.append({'gap':'MATERIAL_ITEM_CHANGED','item_id':bound['item_id']});continue
   item=copy.deepcopy(matches[0])
   if bound.get('context_role'):item['context_role']=bound['context_role']
   tokens.append(context_binding(item))
  fingerprints[key]=digest(tokens)
 reader=HubSources(registry,receiver['chat_id'],workspace,journal);deps={}
 candidates=plan['candidates']+[o for o in plan.get('context_outcomes',[]) if o.get('address')]
 if candidates and not reader.registration['enabled']:raise AttentionStale('ATTENTION_ASSOCIATION_SOURCE_DISABLED')
 for candidate in candidates:
  address=candidate['address'];source=next((s for s in reader.registration['sources'] if s['store_id']==address['store_id'] and s['owning_chat_id']==address['owning_chat_id'] and s['manifest_note_id']==address['catalog_ref']['object_id']),None)
  if source is None:continue
  store,manifest,ref=reader.open(source);entry=store.index(manifest).get(address['association_id'])
  if entry:
   association=store.get(entry)[0];projection=project_map(workspace.get(source['map_note_id']),workspace.store_id)
   if not map_binding_current(association,projection):raise AttentionStale('ATTENTION_MAP_SOURCE_CHANGED')
   deps[address_key(address)]={k:entry['ref'][k] for k in ('store_id','kind','object_id','revision','content_sha256')}
 return fingerprints,deps

def read_attention(registry,chat_id,*,now=None):
 from lumen_core.continuity_membership import delivery_decision,require_scope,member_key,bounded
 scope=delivery_decision(registry,chat_id);require_scope(registry,chat_id,scope.get('basis'))
 key=member_key(registry['source_host_id'],chat_id,registry['live_root']);path=Path(registry['runtime_path'])/'attention'/key/'current.json'
 if not path.exists():return {'status':'NOT_YET_PUBLISHED','receiver_key':key,'path':str(path)}
 plan=bounded(path,MAX_PLAN_BYTES)
 if plan.get('schema')!='LUMEN-ATTENTION-PLAN-1' or plan.get('receiver_key')!=key:raise ValueError('ATTENTION_SAVED_SCOPE')
 try:
  created=datetime.fromisoformat(plan['created_at']);expires=datetime.fromisoformat(plan['expires_at'])
  if created.tzinfo is None or expires.tzinfo is None or expires<=created:raise ValueError('ATTENTION_SAVED_TIME')
  candidates=plan['candidates']
  if (not isinstance(plan.get('activity_description'),str) or not isinstance(candidates,list) or len(candidates)>24
      or any(not isinstance(c,dict) or c.get('decision') not in ('open','quiet')
          or type(c.get('rank')) is not int or c['rank']<1 or not isinstance(c.get('address'),dict)
          or not isinstance(c.get('reason'),str) or not isinstance(c.get('read_basis'),str) for c in candidates)):
   raise ValueError('ATTENTION_SAVED_SHAPE')
 except (KeyError,TypeError,ValueError) as error:raise ValueError('ATTENTION_SAVED_SHAPE') from error
 require_scope(registry,chat_id,plan['basis']['receiver'].get('membership_basis'))
 now=now or datetime.now(timezone.utc)
 if not created<=now<expires:return {'status':'EXPIRED','receiver_key':key,'path':str(path)}
 return {'status':'AVAILABLE_UNCHECKED_DEPENDENCIES','receiver_key':key,'path':str(path),'plan_sha256':digest(plan),'plan':plan,
   'qualification':'Saved attention; current granular dependencies still require checking before foreground use.'}

def decision_folder(registry,chat_id,basis=None):
 from lumen_core.continuity_membership import delivery_decision,require_scope,member_key
 scope=delivery_decision(registry,chat_id);require_scope(registry,chat_id,basis if basis is not None else scope.get('basis'))
 key=member_key(registry['source_host_id'],chat_id,registry['live_root']);root=Path(registry['runtime_path'])/'attention';folder=root/key/'decisions'
 if root.is_symlink() or (root/key).is_symlink() or folder.is_symlink():raise ValueError('ATTENTION_DECISION_CUSTODY')
 if folder.resolve()!=root.resolve()/key/'decisions':raise ValueError('ATTENTION_DECISION_CUSTODY')
 return folder,key

DECISION_MAX_BYTES=32768

def recruitment_metadata(value):
 """Retain the navigation trail without copying prompt previews to disk."""
 if isinstance(value,dict):return {k:recruitment_metadata(v) for k,v in value.items() if k!='query_preview'}
 if isinstance(value,list):return [recruitment_metadata(v) for v in value]
 return value

def record_decision(registry,chat_id,snapshot,*,details=None):
 from tracker import atomic_json
 if snapshot.get('schema')!='LUMEN-CUES-1' or snapshot.get('chat_id')!=chat_id:raise ValueError('ATTENTION_DECISION_SCOPE')
 folder,key=decision_folder(registry,chat_id,snapshot.get('membership_basis'));r=copy.deepcopy(snapshot['decision_receipt'])
 if details is not None:
  if not isinstance(details,dict) or set(details)-{'omitted','omission_count','omission_details_not_inline','reviewed_context'}:raise ValueError('ATTENTION_DECISION_DETAILS')
  if 'reviewed_context' in details and not isinstance(details['reviewed_context'],dict):raise ValueError('ATTENTION_DECISION_DETAILS')
  r.update(copy.deepcopy(details))
 record={'schema':'LUMEN-ATTENTION-DECISION-1','receiver_key':key,'chat_id':chat_id,'membership_basis':snapshot.get('membership_basis'),'created_at':snapshot['created_at'],'prompt_sha256':r['prompt_sha256'],'plan_sha256':r.get('plan_sha256'),'handoff_generation':r.get('handoff_generation'),'catalog_head':r.get('catalog_head'),'catalogs':copy.deepcopy(r.get('catalogs',[])),
   'selected':[dict(address=copy.deepcopy(c['address']),origin=c['selection_origin'],**({'recruitment':recruitment_metadata(c['recruitment'])} if c.get('recruitment') else {})) for c in snapshot['cues']],
   'omitted':copy.deepcopy(r.get('omitted',[])),'omission_count':r.get('omission_count',0),'omission_details_not_inline':r.get('omission_details_not_inline',0),'status':'COMPOSED','qualification':'Metadata about selection/helper output. Not proof of hook emission, native inclusion, use or benefit. No raw prompt or transcript bodies.'}
 for field in ('subject_basis','scope_source_refs','scoped_suppressions','scoped_suppression_count','suppression_qualification','discovery_gaps','discovery_gaps_not_inline','discovery_omitted_count','discovery_continuation','discovery_status'):
  if field in r:record[field]=copy.deepcopy(r[field])
 if 'reviewed_context' in r:record['reviewed_context']=copy.deepcopy(r['reviewed_context'])
 if len((canonical(record)+'\n').encode('utf-8'))>DECISION_MAX_BYTES:raise ValueError('ATTENTION_DECISION_BUDGET')
 ident=digest(record);path=folder/('decision-'+ident+'.json');folder.mkdir(parents=True,exist_ok=True)
 decision_folder(registry,chat_id,snapshot.get('membership_basis'))
 if path.is_symlink():raise ValueError('ATTENTION_DECISION_CUSTODY')
 atomic_json(path,record,compact=True)
 if json.loads(path.read_text(encoding='utf-8'))!=record:raise ValueError('ATTENTION_DECISION_READBACK')
 # Composition statistics reuse the existing receipt write; no reread of old
 # decisions, model call, prompt storage or inferred positive reward.
 try:
  from worker_health import selection_summary
  target=folder/'selection-summary.json'
  if target.is_symlink():raise ValueError('ATTENTION_SUMMARY_CUSTODY')
  with target.open('rb') as stream:raw=stream.read(32769)
  if len(raw)>32768:raise ValueError('ATTENTION_SUMMARY_BOUND')
  prior=json.loads(raw)
 except FileNotFoundError:prior={}
 except (OSError,ValueError,TypeError):prior=None
 if prior is not None:
  try:
   summary=selection_summary(prior,record,ident,now=time.time())
   if summary!=prior:atomic_json(target,summary,compact=True)
  except (OSError,ValueError,TypeError,KeyError):pass
 old=sorted((p for p in folder.glob('decision-*.json') if re.fullmatch(r'decision-[0-9a-f]{64}\.json',p.name) and not p.is_symlink()),key=lambda p:(p.stat().st_mtime_ns,p.name))
 for item in old[:-64]:
  try:
   from runtime_maintenance import archive_file
   archive_file(item,max_bytes=DECISION_MAX_BYTES)
  except FileNotFoundError:pass
 return {'status':'SAVED','decision_id':ident,'readback_verified':True,'decision_ref':{'decision_id':ident,'receiver_key':key,'reader_route':'tools/conversational-cues/attention.py'}}

def read_decision(registry,chat_id,identifier):
 from runtime_maintenance import read_bytes
 if not isinstance(identifier,str) or not re.fullmatch('[0-9a-f]{64}',identifier):raise ValueError('ATTENTION_DECISION_ID')
 folder,key=decision_folder(registry,chat_id);record=json.loads(read_bytes(folder/('decision-'+identifier+'.json'),max_bytes=DECISION_MAX_BYTES))
 if record.get('schema')!='LUMEN-ATTENTION-DECISION-1' or record.get('chat_id')!=chat_id or record.get('receiver_key')!=key or digest(record)!=identifier:raise ValueError('ATTENTION_DECISION_IDENTITY')
 return record

def decision_status(registry,chat_id):
 folder,key=decision_folder(registry,chat_id)
 paths=sorted((p for p in folder.glob('decision-*.json') if re.fullmatch(r'decision-[0-9a-f]{64}\.json',p.name) and not p.is_symlink()),key=lambda p:(p.stat().st_mtime_ns,p.name))
 latest=None
 if paths:
  path=paths[-1]
  if path.stat().st_size>DECISION_MAX_BYTES:raise ValueError('ATTENTION_DECISION_BUDGET')
  latest=json.loads(path.read_text(encoding='utf-8'))
  if latest.get('receiver_key')!=key:raise ValueError('ATTENTION_DECISION_SCOPE')
 return {'status':'AVAILABLE' if latest else 'NO_RECORDED_DECISION','receiver_key':key,'retained_decisions':len(paths),'latest_decision':latest,'qualification':'Selection metadata only; native inclusion/use require their separate receipts.'}

def choose_attention_work(receivers,waiting_by_chat,progress,handoff_head,*,cursor=0):
 if not isinstance(receivers,list) or len(receivers)>64:raise ValueError('ATTENTION_RECEIVER_SCAN_BOUND')
 if not receivers:return None
 start=cursor%len(receivers)
 for index in range(len(receivers)):
  chat=receivers[(start+index)%len(receivers)];waiting=waiting_by_chat.get(chat,[])
  if not waiting:continue
  turn=waiting[-1].get('id')
  if not isinstance(turn,str) or not turn:continue
  previous=progress.get(chat,{})
  changed=turn not in previous.get('turn_ids',[])
  if changed or previous.get('handoff_head')!=handoff_head:
   return {'chat_id':chat,'turn_ids':[turn],'reason':'NEW_COMPLETED_SOURCE' if changed else 'CHECK_CURRENT_DEPENDENCIES','next_cursor':(start+index+1)%len(receivers)}
 return None

def read_context_feedback(registry,chat_id):
 folder,key=decision_folder(registry,chat_id);path=folder.parent/'feedback.json'
 return read_feedback_state(path,key,chat_id)

def read_feedback_state(path,key,chat_id):
 from lumen_core.continuity_membership import bounded
 path=Path(path)
 if any(p.is_symlink() for p in (path,path.parent,path.parent.parent)):raise ValueError('FEEDBACK_CUSTODY')
 if not path.exists():return {'schema':'LUMEN-CONTEXT-FEEDBACK-1','receiver_key':key,'chat_id':chat_id,'events':[],'suppressions':[]}
 value=bounded(path,32768)
 if value.get('schema')!='LUMEN-CONTEXT-FEEDBACK-1' or value.get('receiver_key')!=key or value.get('chat_id')!=chat_id:raise ValueError('FEEDBACK_RECEIVER_SCOPE')
 if not isinstance(value.get('events'),list) or len(value['events'])>64 or not isinstance(value.get('suppressions'),list) or len(value['suppressions'])>64:raise ValueError('FEEDBACK_STATE_BOUND')
 for item in value['suppressions']:
  address_key(item['address'])
  if item.get('decision')!='suppress' or not isinstance(item.get('subject_keys'),list) or not 1<=len(item['subject_keys'])<=3 or any(not isinstance(s,str) for s in item['subject_keys']):raise ValueError('FEEDBACK_SUPPRESSION_SHAPE')
 return value

def resolve_feedback_state(basis):
 """Reopen a host-only binding; old prepared inputs retain their full state."""
 value=basis.get('feedback_state')
 if not isinstance(value,dict):raise ValueError('FEEDBACK_REVIEW_BASIS_REQUIRED')
 if value.get('schema')=='LUMEN-CONTEXT-FEEDBACK-1':return copy.deepcopy(value)
 if (set(value)!={'schema','path','state_sha256'} or value.get('schema')!='LUMEN-FEEDBACK-STATE-BINDING-1'
     or not isinstance(value.get('path'),str) or not re.fullmatch('[0-9a-f]{64}',str(value.get('state_sha256','')))):
  raise ValueError('FEEDBACK_STATE_BINDING')
 receiver=basis['receiver'];key=basis['receiver_key'];path=Path(value['path'])
 if (key!=digest([receiver['host_id'],receiver['chat_id'],str(Path(receiver['root']).resolve())])
     or not path.is_absolute() or path.name!='feedback.json' or path.parent.name!=key
     or path.parent.parent.name!='attention'):
  raise ValueError('FEEDBACK_RECEIVER_SCOPE')
 state=read_feedback_state(path,key,receiver['chat_id'])
 if digest(state)!=value['state_sha256']:raise ValueError('FEEDBACK_STATE_CHANGED')
 return state

def attach_context_feedback(packet,registry,chat_id,turn_ids):
 from web_review import read_deliveries
 if len(canonical(packet).encode())>196608:raise ValueError('ATTENTION_FEEDBACK_INPUT_OVER_BUDGET')
 state=read_context_feedback(registry,chat_id);folder,_=decision_folder(registry,chat_id)
 # Actor-visible feedback stays whole. Bind its mutable host state instead of
 # copying every retained reason and source route into the same envelope twice.
 packet['basis']['feedback_state']={'schema':'LUMEN-FEEDBACK-STATE-BINDING-1',
   'path':str((folder.parent/'feedback.json').absolute()),'state_sha256':digest(state)}
 packet['context_feedback']={'suppressions':copy.deepcopy(state['suppressions']),'recent_outcomes':copy.deepcopy(state['events'][-8:]),'qualification':'Prior sourced interpretations, not rewards or fresh primary evidence; reconsider explicitly using a newer completed encounter.'}
 try:
  from lumen_core.memory_use import recent_observations
  from lumen_core.workspace_store import WorkspaceStore
  observations=recent_observations(WorkspaceStore(registry['workspace_path']),chat_id,limit=4)
  if len(canonical(dict(packet,memory_observations=observations)).encode())<=196608:packet['memory_observations']=observations
 except (OSError,ValueError,KeyError,TypeError):packet['memory_observations']={'status':'UNAVAILABLE'}
 try:
  from review_runtime import handoff_module
  sources=handoff_module('sources');_,source_path=sources._identity(registry,chat_id)
  native=sources.acquire_native_window(registry,chat_id,turn_ids[-1])
  deliveries=read_deliveries(source_path,chat_id,turn_ids[-1],max_records=4,max_output_bytes=20000,native_rows=native)
  from foreground import expand_cue_snapshot
  packet['delivery_address_index']=[{'delivery_ref':copy.deepcopy(item['ref']),'cues':[{'id':c['id'],'address':c['address']} for c in expand_cue_snapshot(json.loads(item['text'])).get('cues',[]) if c.get('address')]} for item in deliveries]
  for item in deliveries:packet['records'].append({'ref':copy.deepcopy(item['ref']),'text':item['text'],'complete':True,'qualification':item['qualification']})
  packet['native_delivery_count']=len(deliveries)
 except (OSError,ValueError,IndexError) as error:
  packet['feedback_source_gap']=str(error)[:200];packet['native_delivery_count']=0
 if len(canonical(packet).encode())>196608:raise ValueError('ATTENTION_FEEDBACK_INPUT_OVER_BUDGET')

def checked_context_outcomes(drafts,records,basis):
 if not isinstance(drafts,list) or len(drafts)>4:raise ValueError('FEEDBACK_OUTCOME_BOUND')
 if not drafts:return []
 if not basis.get('feedback_review_id'):raise ValueError('FEEDBACK_REVIEW_BASIS_REQUIRED')
 state=resolve_feedback_state(basis)
 result=[]
 for draft in drafts:
  if not isinstance(draft,dict) or set(draft)!={'address','subject_keys','kind','reason','delivery_ref','evidence'}:raise ValueError('FEEDBACK_OUTCOME_SHAPE')
  if any(s not in basis['relevant_subject_fingerprints'] for s in draft['subject_keys']):raise ValueError('FEEDBACK_SUBJECT_SCOPE')
  outcome=dict(copy.deepcopy(draft),receiver_key=basis['receiver_key'],chat_id=basis['receiver']['chat_id'],review_id=basis['feedback_review_id'],created_at=basis['created_at'])
  state=apply_context_feedback(state,outcome,records);result.append(outcome)
 return result

def apply_context_feedback(attention_state,outcome,completed_records):
 """Apply a sourced reviewer interpretation; no source edits or positive reward."""
 state=copy.deepcopy(attention_state)
 if state.get('schema')!='LUMEN-CONTEXT-FEEDBACK-1' or any(state.get(k)!=outcome.get(k) for k in ('receiver_key','chat_id')):raise ValueError('FEEDBACK_RECEIVER_SCOPE')
 kind=outcome.get('kind')
 if kind not in ('unknown','use','mismatch','context_mismatch','misapplication','source_correction','reconsidered'):raise ValueError('FEEDBACK_KIND')
 subjects=outcome.get('subject_keys');reason=text(outcome.get('reason'),800)
 if not isinstance(subjects,list) or not 1<=len(subjects)<=3 or len(set(subjects))!=len(subjects) or any(not isinstance(s,str) or not 0<len(s)<=200 for s in subjects):raise ValueError('FEEDBACK_SUBJECT_SCOPE')
 when=datetime.fromisoformat(outcome['created_at'])
 if when.tzinfo is None:raise ValueError('FEEDBACK_TIME')
 text(outcome.get('review_id'),200);delivery=outcome.get('delivery_ref');independent=kind=='source_correction' and delivery is None
 if outcome.get('address') is None and not independent:raise ValueError('FEEDBACK_DELIVERED_ADDRESS_REQUIRED')
 key=address_key(outcome['address']) if outcome.get('address') else None
 matching=[s for s in state.get('suppressions',[]) if address_key(s['address'])==key and set(s['subject_keys'])==set(subjects)] if key else []
 if not independent:
  rows=[r for r in completed_records if r.get('ref')==delivery and r.get('complete') is True]
  saved_exposure=kind=='reconsidered' and matching and all(s.get('delivery_ref')==delivery for s in matching)
  if not isinstance(delivery,dict) or delivery.get('kind')!='HOOK_DELIVERY' or delivery.get('store_id')!=state['chat_id'] or not saved_exposure and len(rows)!=1:raise ValueError('FEEDBACK_NATIVE_DELIVERY_REQUIRED')
  if not saved_exposure:
   from foreground import expand_cue_snapshot
   packet=expand_cue_snapshot(json.loads(rows[0]['text']))
   if packet.get('schema')!='LUMEN-CUES-1' or packet.get('chat_id')!=state['chat_id'] or not any(c.get('address')==outcome['address'] for c in packet.get('cues',[])):raise ValueError('FEEDBACK_DELIVERED_ADDRESS_REQUIRED')
 evidence=outcome.get('evidence',[])
 if not isinstance(evidence,list) or not 1<=len(evidence)<=4:raise ValueError('FEEDBACK_PUBLIC_SUPPORT_REQUIRED')
 target_cues=[c for c in packet.get('cues',[]) if c.get('address')==outcome['address']] if kind=='context_mismatch' else []
 scope_texts=[target_cues[0].get(field,'') for field in ('applies_when','quiet_when')] if len(target_cues)==1 else []
 def exact_decoded_scope(item):return item.get('ref')==delivery and any(isinstance(scope,str) and item['quote'] in scope for scope in scope_texts)
 public=[];sources=[]
 for item in evidence:
  quote=text(item.get('quote'),1000);ref=item.get('ref',{})
  if not any((independent or r.get('complete') is True) and r.get('ref')==ref and quote in r.get('text','') for r in completed_records) and not (kind=='context_mismatch' and exact_decoded_scope(item)):raise ValueError('FEEDBACK_SUPPORT_NOT_COMPLETED_VISIBLE')
  if ref.get('kind')=='PUBLIC_MESSAGE' and ref.get('chat_id')==state['chat_id'] and ref.get('role') in ('user','assistant','assistant_final'):public.append(ref)
  if ref.get('kind') in ('NOTE','RETAINED_EPISODE_SOURCE','FROZEN_CHECK_RECEIPT') and re.fullmatch(r'[0-9a-f]{64}',ref.get('content_sha256','')):sources.append(ref)
 if independent and not sources or not independent and (not public or kind=='mismatch' and not any(r['role']=='user' for r in public)):raise ValueError('FEEDBACK_PUBLIC_SUPPORT_REQUIRED')
 if kind=='context_mismatch':
  # Source exposure is structural; whether these scopes conflict is explicitly
  # the reviewer's interpretation, never a claimed user rejection.
  quoted_scope=any(exact_decoded_scope(item) for item in evidence)
  if not any(r['role']=='user' for r in public) or not quoted_scope:raise ValueError('FEEDBACK_PAIRED_CONTEXT_SCOPE_REQUIRED')
 ident=digest(outcome)
 if any(e['outcome_id']==ident for e in state.get('events',[])):return state
 minimal={k:outcome['address'][k] for k in ('store_id','owning_chat_id','association_id')} if outcome.get('address') else None
 event={'outcome_id':ident,'kind':kind,'address':minimal,'subject_keys':sorted(subjects),'reason':reason[:400],'review_id':outcome['review_id'],'created_at':outcome['created_at'],'delivery_ref':copy.deepcopy(delivery),'public_refs':copy.deepcopy(public),'source_refs':copy.deepcopy(sources),'qualification':'Source-checked reviewer interpretation, not a reward or source-support change.'}
 if kind=='context_mismatch':event.update(judgment_author='semantic_reviewer',user_rejection_observed=False)
 events=state.setdefault('events',[]);suppressions=state.setdefault('suppressions',[])
 if kind=='reconsidered':
  turns={r.get('turn_id') for r in public}
  if not matching or any(outcome['review_id']==s['review_id'] or when<=datetime.fromisoformat(s['created_at']) or turns<=set(s['public_turn_ids']) for s in matching):raise ValueError('FEEDBACK_NEW_COMPLETED_REVIEW_REQUIRED')
  suppressions[:]=[s for s in suppressions if s not in matching]
 elif kind in ('mismatch','context_mismatch','misapplication'):
  turns={r['turn_id'] for r in public}
  prior=[e for e in events if e['kind']=='misapplication' and address_key(e['address'])==key and set(e['subject_keys'])==set(subjects) and not turns.intersection(r['turn_id'] for r in e['public_refs'])]
  distinct={canonical(e['delivery_ref']) for e in prior}|{canonical(delivery)}
  if kind in ('mismatch','context_mismatch') or len(distinct)>=2:
   item={'address':minimal,'subject_keys':sorted(subjects),'decision':'suppress','reason':reason[:400],'review_id':outcome['review_id'],'created_at':outcome['created_at'],'outcome_id':ident,'public_turn_ids':sorted({r['turn_id'] for r in public}),'delivery_ref':copy.deepcopy(delivery),'qualification':'Only this receiver/subject availability; original source remains intact.'}
   if kind=='context_mismatch':item.update(judgment_author='semantic_reviewer',user_rejection_observed=False)
   suppressions[:]=[s for s in suppressions if s not in matching];suppressions.append(item)
 events.append(event);state['events']=events[-64:]
 while len((json.dumps(state,ensure_ascii=False,indent=2)+'\n').encode())>32768 and state['events']:state['events'].pop(0)
 if len((json.dumps(state,ensure_ascii=False,indent=2)+'\n').encode())>32768:raise ValueError('FEEDBACK_CAPACITY_PENDING')
 return state

def _hub_key(work):return digest([work['chat_id'],work['lane'],work['kind']])

def choose_hub_work(queue,budget,progress):
 """Pure oldest-opportunity selection over the existing quota; no reservation."""
 from review_runtime import handoff_module
 p=copy.deepcopy(progress);p.setdefault('pending',{});p.setdefault('completed',{});p.setdefault('blocked',{});p.setdefault('service_days',{});p.setdefault('metrics',{})
 if not isinstance(queue,list) or len(queue)>192:return {'decision':'defer','reason':'CAPACITY_PENDING','progress':p}
 initializing=not p.get('queue_initialized');p['queue_initialized']=True;p.setdefault('initial_backlog_count',0);p.setdefault('observation_started_at',budget['now'])
 now=budget['now'];day=budget['day'];allocation=budget['allocation'];owner=budget['state'];backstop=handoff_module();usage=backstop.lane_usage(owner,day)
 candidates=[];keys=set();metrics=p['metrics'].setdefault(day,{'arrivals':0,'completed':0,'source_gaps':0,'first_observed_at':now})
 for item in queue:
  if item.get('lane') not in backstop.LANES or item.get('kind') not in ('attention','associations','handoff','web') or not isinstance(item.get('chat_id'),str) or not isinstance(item.get('source_cut'),str) or type(item.get('priority',0)) is not int or not 0<=item.get('priority',0)<=2 or not isinstance(item.get('detected_at'),(int,float)):raise ValueError('HUB_QUEUE_SHAPE')
  key=_hub_key(item)
  if key in keys:raise ValueError('HUB_QUEUE_DUPLICATE')
  keys.add(key)
  if p['completed'].get(key,{}).get('source_cut')==item['source_cut'] or key+':'+item['source_cut'] in p.get('retired_growth_cuts',{}):continue
  old=p['pending'].get(key);work=copy.deepcopy(item)
  if old:work['detected_at']=min(old['detected_at'],work['detected_at'])
  if not old or old['source_cut']!=work['source_cut']:
   if initializing:p['initial_backlog_count']+=1
   else:metrics['arrivals']+=1
  p['pending'][key]=work
  blocked=p['blocked'].get(key,{})
  # A source failure yields the owner, even if each scan discovers a different
  # cut. Otherwise an unavailable backlog can monopolize free preflight work.
  if blocked.get('until',0)>now or any(v.get('owner_key')==key and v.get('until',0)>now for v in p['blocked'].values()):continue
  candidates.append(work)
 p['pending']={k:v for k,v in p['pending'].items() if k in keys}
 p['oldest_eligible_age_seconds']=max([max(0,now-w['detected_at']) for w in candidates] or [0]);p['pending_count']=len(p['pending'])
 p['capacity_status']='BACKLOG_ABOVE_DAILY_SERVICE_CAPACITY' if metrics['arrivals']>allocation['total'] and metrics['completed']<metrics['arrivals'] else 'BOUNDED_VIEW_NO_LATENCY_GUARANTEE'
 if not p['pending']:return {'decision':'no_work','reason':'UNCHANGED_OR_EMPTY','progress':p}
 if any(w.get('pending_publication_ref') for w in p['pending'].values()):return {'decision':'defer','reason':'EXACT_PUBLICATION_RECOVERY_REQUIRED','progress':p}
 if owner.get('automatic_review_pause') or any(r.get('pause_automatic') or r.get('status')=='RESERVED' and r.get('model_invoked') for r in owner.get('review_reservations',{}).values()):return {'decision':'defer','reason':'USAGE_INSPECTION_REQUIRED','progress':p}
 if usage['total']>=allocation['total'] or usage['calls']>allocation['max_calls_per_day']-3:return {'decision':'defer','reason':'DAILY_LIMIT','progress':p}
 candidates=[w for w in candidates if backstop.lane_available(w['lane'],allocation,usage)]
 if not candidates:return {'decision':'defer','reason':'SOURCE_BACKOFF_OR_LANE_LIMIT','progress':p}
 served=p['service_days'].get(day,{})
 reserved=[w for w in candidates if w['lane'] not in served]
 if reserved:
  chosen=min(reserved,key=lambda w:(w['detected_at'],backstop.LANES.index(w['lane']),w['chat_id'],w['kind']));reason='OLDEST_LANE_OPPORTUNITY'
 else:
  lane=backstop.choose_lane(owner,day,allocation,{k:any(w['lane']==k for w in candidates) for k in backstop.LANES})
  pool=[w for w in candidates if w['lane']==lane]
  if lane=='growth' and {w['kind'] for w in pool}>={'attention','associations'}:
   alternate='associations' if p.get('growth_last_kind')=='attention' else 'attention' if p.get('growth_last_kind')=='associations' else None
   if alternate:pool=[w for w in pool if w['kind']==alternate]
  if lane=='handoff':
   # Keep source order within each chat, but a persistent older backlog must
   # yield after service so another receiver can obtain a handoff opportunity.
   oldest_service=min(p['completed'].get(_hub_key(w),{}).get('at',0) for w in pool)
   pool=[w for w in pool if p['completed'].get(_hub_key(w),{}).get('at',0)==oldest_service]
  chosen=min(pool,key=lambda w:(-w.get('priority',0),w['detected_at'],(w['chat_id'],w['kind'])<=tuple(p.get('rotation_after',['',''])),w['chat_id'],w['kind']));reason='PRIORITY_THEN_AGE_ROTATION'
 return {'decision':'run','reason':reason,'work':chosen,'progress':p}

def schedule_hub_work(queue,budget,progress,policy):
 """Opt-in timing/fairness over the same serial reviewer and real quotas."""
 base=choose_hub_work(queue,budget,progress)
 if base['decision']!='run':return base
 p=base['progress'];now=budget['now'];owner=budget['state'];day=budget['day']
 limits={'active_window':3600,'min_interval':60,'chat_interval':120,'background_interval':1200,'background_reserve':72,'max_foreground_burst':2}
 settings={k:policy.get(k,v) for k,v in limits.items()}
 if any(type(v) is not int or v<1 for v in settings.values()) or settings['background_reserve']>budget['allocation']['total']:raise ValueError('ACTIVE_SCHEDULING_POLICY')
 p.setdefault('last_background_at',owner.get('last_review_at',0))
 last={v['chat_id']:v.get('finished_at',0) for v in owner.get('attention_progress',{}).values() if v.get('chat_id')}
 def fresh(w):
  at=w.get('activity_at')
  return w['kind']=='attention' and type(at) in (int,float) and 0<=now-at<=settings['active_window']
 def blocked(w):
  key=_hub_key(w)
  return p['blocked'].get(key,{}).get('until',0)>now or any(v.get('owner_key')==key and v.get('until',0)>now for v in p['blocked'].values())
 pending=[w for k,w in p['pending'].items() if p['completed'].get(k,{}).get('source_cut')!=w['source_cut'] and k+':'+w['source_cut'] not in p.get('retired_growth_cuts',{}) and not blocked(w)]
 fast=[w for w in pending if fresh(w) and now-last.get(w['chat_id'],0)>=settings['chat_interval']]
 fast_due=now-owner.get('last_review_at',0)>=settings['min_interval']
 from review_runtime import handoff_module
 backstop=handoff_module();usage=backstop.lane_usage(owner,day);foreground=p.get('foreground_attempts',{}).get(day,0)
 fast=[w for w in fast if backstop.lane_available(w['lane'],budget['allocation'],usage)]
 if type(foreground) is not int or not 0<=foreground<=usage['total']:raise ValueError('UNKNOWN_FOREGROUND_USAGE')
 protected=max(0,settings['background_reserve']-(usage['total']-foreground))
 room=budget['allocation']['total']-usage['total']>protected and budget['allocation']['max_calls_per_day']-usage['calls']>=3*(protected+1)
 background_due=now-p['last_background_at']>=settings['background_interval']
 background=[w for w in queue if not fresh(w)]
 bg=choose_hub_work(background,budget,p) if background_due and background else None
 if bg is not None:
  # Subset selection must not erase other receivers' pending work or ages.
  bg['progress']['pending']=copy.deepcopy(p['pending'])
 if bg and bg['decision']=='run' and (not fast or not fast_due or not room or p.get('foreground_since_background',0)>=settings['max_foreground_burst']):
  bg['work']=dict(bg['work'],scheduling_class='background');bg['reason']='BACKGROUND_SERVICE_DUE';return bg
 if fast and fast_due and room:
  chosen=min(fast,key=lambda w:(last.get(w['chat_id'],0),w['detected_at'],w['chat_id']))
  return {'decision':'run','reason':'ACTIVE_CONVERSATION','work':dict(chosen,scheduling_class='foreground'),'progress':p}
 if bg and bg['decision']=='run':
  bg['work']=dict(bg['work'],scheduling_class='background');bg['reason']='BACKGROUND_SERVICE_DUE';return bg
 return {'decision':'defer','reason':'BACKGROUND_CAPACITY_RESERVED' if fast and not room else 'REVIEW_INTERVAL_NOT_DUE','progress':p}

def record_hub_progress(progress,work,budget,status,*,reason):
 p=copy.deepcopy(progress);key=_hub_key(work);day=budget['day'];now=budget['now']
 text(reason,800)
 if status not in ('completed','source_gap','attempted','publication_wait'):raise ValueError('HUB_PROGRESS_STATUS')
 if status!='source_gap':p.setdefault('service_days',{}).setdefault(day,{}).setdefault(work['lane'],{'chat_id':work['chat_id'],'source_cut':work['source_cut'],'at':now,'status':status})
 p['rotation_after']=[work['chat_id'],work['kind']]
 if status=='source_gap':
  block={'source_cut':work['source_cut'],'until':now+300,'reason':reason[:400]}
  if work['kind']=='handoff':
   block['owner_key']=key;cut_key=digest([key,work['source_cut']]);blocks=p.setdefault('blocked',{})
   if cut_key not in blocks and sum(v.get('owner_key')==key for v in blocks.values())>=512:
    # Preserve the full cut-gap register. One replaceable owner retry marker
    # holds new failures without crashing or growing another cut collection.
    blocks[key]={k:v for k,v in block.items() if k!='owner_key'}
    blocks[key]['capacity_status']='HANDOFF_GAP_CAPACITY_PENDING'
   else:blocks[cut_key]=block
  else:p.setdefault('blocked',{})[key]=block
  p.setdefault('metrics',{}).setdefault(day,{'arrivals':0,'completed':0,'source_gaps':0})['source_gaps']+=1
 elif status in ('completed','attempted'):
  prior=p.setdefault('completed',{}).get(key,{})
  settled={'source_cut':work['source_cut'],'at':now,'status':status,'reason':reason[:400]}
  service_class=work.get('scheduling_class');already=prior.get('source_cut')==work['source_cut'] and prior.get('spent_attempt') is True
  if service_class in ('foreground','background'):
   settled.update(scheduling_class=service_class,spent_attempt=bool(work.get('spent_attempt')) or already)
   if work.get('spent_attempt') and not already:
    if service_class=='foreground':
     counts=p.setdefault('foreground_attempts',{});counts[day]=counts.get(day,0)+1;p['foreground_since_background']=p.get('foreground_since_background',0)+1
    else:p.update(last_background_at=now,foreground_since_background=0)
  p.setdefault('completed',{})[key]=settled;p.setdefault('pending',{}).pop(key,None);p.setdefault('blocked',{}).pop(key,None)
  if work['kind']=='handoff':
   cuts=list(dict.fromkeys([*prior.get('source_cuts',[]),*([prior['source_cut']] if prior.get('source_cut') else []),work['source_cut']]))
   if len(cuts)>512:raise ValueError('HANDOFF_SETTLED_CAPACITY_PENDING')
   p['completed'][key]['source_cuts']=cuts;p['blocked'].pop(digest([key,work['source_cut']]),None)
  if work['lane']=='growth':p['growth_last_kind']=work['kind']
  p.setdefault('metrics',{}).setdefault(day,{'arrivals':0,'completed':0,'source_gaps':0})['completed']+=1
 for field in ('service_days','metrics','foreground_attempts'):
  values=p.setdefault(field,{});p[field]={k:values[k] for k in sorted(values)[-14:]}
 return p

if __name__=='__main__':
 import argparse
 parser=argparse.ArgumentParser();parser.add_argument('--registry',required=True);parser.add_argument('--receiver',required=True);parser.add_argument('--status',action='store_true');parser.add_argument('--decision');args=parser.parse_args()
 reg=json.loads(Path(args.registry).read_text(encoding='utf-8'));result=read_decision(reg,args.receiver,args.decision) if args.decision else read_attention(reg,args.receiver)
 if args.status:
  feedback=read_context_feedback(reg,args.receiver)
  result={'attention':result,'decisions':decision_status(reg,args.receiver),'context_feedback':{'outcomes_retained':len(feedback['events']),'scoped_suppressions':len(feedback['suppressions']),'qualification':'Source-qualified contextual interpretations; no reward, source truth or native-use certification.'}}
 print(json.dumps(result,ensure_ascii=True))
