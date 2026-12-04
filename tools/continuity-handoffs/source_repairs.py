"""Classify source gaps and verify exact owning-reader readbacks; never register or rewrite sources."""
import copy,hashlib
from collections.abc import Mapping
from lumen_core.continuity_contract import canonical,digest
STATES={'INCOMPLETE_READ','UNRESOLVED_BINDING','SOURCE_TOO_LARGE','IDENTITY_UNKNOWN','HASH_MISMATCH','AVAILABLE_EXACT','REPAIRED_VERIFIED','UNAVAILABLE_UNRESOLVED'}
def _hash(v):
 if not isinstance(v,str):return None
 v=v.removeprefix('sha256:')
 return v if len(v)==64 and all(c in '0123456789abcdef' for c in v) else None
def _identity(v):
 if not isinstance(v,Mapping) or any(not isinstance(v.get(k),str) or not v[k].strip() for k in ('store_id','object_id')):return False
 revision=v.get('revision')
 return (type(revision) is int and revision>0) or ('revision' in v and revision is None and _hash(v.get('content_sha256')) is not None)
def _same(d,c):return bool(d.get('source_ref')) and c.get('source_ref')==d['source_ref'] and _identity(d.get('identity')) and _identity(c.get('identity')) and c['identity']==d['identity']
def merge_declarations(declarations):
 result={}
 for row in declarations:
  key=canonical([row['source_ref'],row.get('expected_sha256'),row.get('identity')])
  item=result.setdefault(key,copy.deepcopy(dict(row,declarations=[])))
  for declarer in row.get('declarations',[]):
   if declarer not in item['declarations']:item['declarations'].append(copy.deepcopy(declarer))
 return list(result.values())
def classify_gap(declaration,attempts):
 if not isinstance(declaration,Mapping) or not isinstance(attempts,list):raise ValueError('Declaration and attributed attempts required')
 status=declaration.get('status','UNRESOLVED_BINDING');status=status if status in STATES else 'UNRESOLVED_BINDING'
 expected=_hash(declaration.get('expected_sha256'))
 for a in attempts:
  if a.get('status')=='SOURCE_TOO_LARGE':status='SOURCE_TOO_LARGE';continue
  if a.get('status') in ('UNAVAILABLE','SOURCE_ROUTE_UNRESOLVED','ACCESS_BARRIER'):status='UNAVAILABLE_UNRESOLVED';continue
  if not _same(declaration,a):status='IDENTITY_UNKNOWN';continue
  if not expected:status='IDENTITY_UNKNOWN';continue
  if _hash(a.get('sha256'))!=expected:status='HASH_MISMATCH';continue
  if a.get('complete') is not True:status='INCOMPLETE_READ';continue
  if isinstance(a.get('text'),str) and hashlib.sha256(a['text'].encode('utf-8')).hexdigest()!=expected:status='HASH_MISMATCH';continue
  # Availability is not repair: a verified prepared binding is still required.
  status='AVAILABLE_EXACT' if a.get('registered') is True else 'UNRESOLVED_BINDING'
 return dict(status=status,declaration=copy.deepcopy(declaration),attempts=copy.deepcopy(attempts),permanently_lost=False,
  qualification='Read/access status, not permanent loss or a substitute original. Candidate metadata is not a successful registered readback.')
def prepare_source_repair(declaration,candidate):
 if not isinstance(declaration,Mapping) or not isinstance(candidate,Mapping):raise ValueError('Mappings required')
 expected=_hash(declaration.get('expected_sha256'))
 if not _same(declaration,candidate) or not expected or _hash(candidate.get('sha256'))!=expected:raise ValueError('Exact original identity and declared hash required')
 if not isinstance(candidate.get('route'),str) or not candidate['route'].strip():raise ValueError('Explicit registered candidate route required')
 result=dict(schema='LUMEN-SOURCE-REPAIR-1',declaration=copy.deepcopy(declaration),candidate=copy.deepcopy(candidate),status='AVAILABLE_EXACT')
 result['prepared_sha256']=digest(result);return result
def verify_source_repair(prepared,registered_read):
 if prepared.get('schema')!='LUMEN-SOURCE-REPAIR-1' or digest({k:v for k,v in prepared.items() if k!='prepared_sha256'})!=prepared.get('prepared_sha256'):raise ValueError('Prepared binding changed')
 d=prepared['declaration'];c=prepared['candidate'];r=registered_read;expected=_hash(d['expected_sha256']);receipt=r.get('reader_receipt',{})
 text=r.get('text');read_hash=hashlib.sha256(text.encode('utf-8')).hexdigest() if isinstance(text,str) else None
 okay=(_same(d,r) and r.get('registered') is True and r.get('route')==c['route'] and r.get('complete') is True
  and _hash(r.get('sha256'))==expected==read_hash and isinstance(receipt,Mapping) and bool(receipt.get('owner'))
  and receipt.get('source_ref')==d['source_ref'] and bool(receipt.get('view_vector_id')))
 return dict(status='REPAIRED_VERIFIED' if okay else classify_gap(d,[r])['status'],prepared_sha256=prepared['prepared_sha256'],
  declaration=copy.deepcopy(d),candidate=copy.deepcopy(c),readback=copy.deepcopy(r),permanently_lost=False,
  qualification='Exact complete UTF-8 original readback through the caller-attributed registered reader; no History/index mutation, authority grant or semantic endorsement.')
