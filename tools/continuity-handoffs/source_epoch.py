"""Explicit source-boundary records. No acquisition, refresh, cursor write or model call."""
import copy
from collections.abc import Mapping
from lumen_core.continuity_contract import digest,canonical

IDENTITY=('origin','store_id','object_id','revision','content_sha256','text_sha256','span_sha256','qualification')
def _text(v):
 if not isinstance(v,str) or not v.strip():raise ValueError('Nonblank identity/provenance required')
 return v
def _mapping(v):
 if not isinstance(v,Mapping):raise ValueError('Mapping required')
 return v
def _epoch(v):
 _mapping(v)
 for k in ('epoch_id','owner','run_id','view_vector_id'):_text(v.get(k))
 for k in ('history_head','workspace_boundary','scope','approval_provenance','sources'):_mapping(v.get(k))
 if type(v.get('fixed_view')) is not bool:raise ValueError('Explicit fixed-view policy required')
def _identity(v):
 if not isinstance(v,Mapping) or any(k not in v for k in IDENTITY):return False
 if any(not isinstance(v[k],str) or not v[k].strip() for k in IDENTITY if k!='revision'):return False
 if not ((type(v['revision']) is int and v['revision']>0) or (v['revision'] is None and v['origin']=='HISTORY')):return False
 return all(len(v[k])==64 and all(c in '0123456789abcdef' for c in v[k]) for k in ('content_sha256','text_sha256','span_sha256'))

def prepare_epoch_transition(old_epoch,proposal,coverage):
 _epoch(old_epoch);_mapping(proposal);_mapping(coverage)
 for k in ('epoch_id','request_id','mode','owner','reason'):_text(proposal.get(k))
 _mapping(proposal.get('scope'))
 if proposal['mode']!='SUCCESSOR':raise ValueError('Only an explicit successor is supported; no refresh or replacement')
 if proposal['epoch_id']==old_epoch['epoch_id'] or proposal['owner']!=old_epoch['owner']:raise ValueError('Successor identity/profile mismatch')
 if proposal['scope']!=old_epoch['scope']:raise ValueError('Scope expansion requires its separate gate')
 result=dict(schema='LUMEN-SOURCE-EPOCH-PROPOSAL-1',previous_epoch=copy.deepcopy(old_epoch),request=copy.deepcopy(proposal),coverage=copy.deepcopy(coverage),
  status='PREPARED_NOT_ACQUIRED',qualification='Proposal only. Exact human approval and owning-reader acquisition receipts are separate requirements; old run remains untouched.')
 result['proposal_sha256']=digest(result);return result

def migrate_source_progress(previous,acquired_sources):
 _mapping(previous);_mapping(acquired_sources);preserved=copy.deepcopy(previous);offsets={};gaps=[];bindings=[];ambiguous=set()
 for old_id,progress in _mapping(previous.get('sources',{})).items():
  _mapping(progress);identity=progress.get('identity');offset=progress.get('offset')
  same=[key for key,value in acquired_sources.items() if _identity(identity) and _identity(value) and all(identity[k]==value[k] for k in IDENTITY)]
  if len(same)==1 and type(offset) is int and offset>=0:
   key=same[0]
   if key in offsets or key in ambiguous:
    offsets.pop(key,None);ambiguous.add(key);bindings=[b for b in bindings if b['current_source_id']!=key];gaps.append(dict(source_id=old_id,status='AMBIGUOUS_PROGRESS',target=key));continue
   offsets[key]=offset;bindings.append(dict(previous_source_id=old_id,current_source_id=key,identity=copy.deepcopy(identity)))
  else:gaps.append(dict(source_id=old_id,status='SOURCE_CHANGED_OR_UNAVAILABLE' if not same else 'AMBIGUOUS_OR_INVALID_PROGRESS',previous=copy.deepcopy(progress)))
 return dict(preserved_progress=preserved,migrated_offsets=offsets,gaps=gaps,bindings=bindings,
  qualification='Only exact source-object/revision/content/text/span/qualification matches reuse offsets. Sequential/daily cursors remain preserved in the predecessor, not silently moved into a new view.')

def accept_epoch_transition(proposal,approval,acquired_sources):
 _mapping(proposal);_mapping(approval);_mapping(acquired_sources)
 if proposal.get('schema')!='LUMEN-SOURCE-EPOCH-PROPOSAL-1' or digest({k:v for k,v in proposal.items() if k!='proposal_sha256'})!=proposal.get('proposal_sha256'):raise ValueError('Prepared bytes changed')
 old=proposal['previous_epoch'];request=proposal['request'];_epoch(old)
 if (approval.get('approved') is not True or approval.get('request_id')!=request['request_id']
     or approval.get('proposal_sha256')!=proposal['proposal_sha256'] or approval.get('previous_view_vector_id')!=old['view_vector_id']):raise ValueError('Exact approval binding required')
 for k in ('author','source'):_text(approval.get(k))
 for k in ('run_id','view_vector_id'):_text(acquired_sources.get(k))
 if (acquired_sources.get('request_id')!=request['request_id'] or acquired_sources.get('owner')!=request['owner']
     or acquired_sources.get('scope')!=request['scope'] or acquired_sources['run_id']==old['run_id']
     or acquired_sources.get('fixed_view') is not True):raise ValueError('Actual successor acquisition does not match approved scope')
 for k in ('history_head','workspace_boundary','sources'):_mapping(acquired_sources.get(k))
 epoch=dict(epoch_id=request['epoch_id'],owner=request['owner'],run_id=acquired_sources['run_id'],view_vector_id=acquired_sources['view_vector_id'],
  history_head=copy.deepcopy(acquired_sources['history_head']),workspace_boundary=copy.deepcopy(acquired_sources['workspace_boundary']),
  predecessor=old['epoch_id'],scope=copy.deepcopy(request['scope']),approval_provenance=copy.deepcopy(approval),sources=copy.deepcopy(acquired_sources['sources']),fixed_view=True)
 return dict(status='ACCEPTED_RECORDED',epoch=epoch,previous_epoch=copy.deepcopy(old),migration=migrate_source_progress(proposal['coverage'],epoch['sources']),
  qualification='Caller-supplied owning-reader receipts and approval provenance are recorded, not authority to acquire. No old run/cache/cursor is modified.')
