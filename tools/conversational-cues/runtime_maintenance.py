"""Verified cold retention for owned reviewer artifacts; no inference or memory edits.

Hot-work limits remain independent of retained evidence. Logical file routes
resolve through the adjacent archive; failed/prepared work is never aged out.
"""
import copy,gzip,hashlib,json,os,re,shutil,tempfile
from datetime import date,datetime,timezone
from pathlib import Path
from tracker import atomic_json

MAX_FILE=4*1024*1024

def published_handoff(receipt):
 # Existing HandoffCatalog receipts predate the generic readback boolean.
 # Their exact committed/visible head equality is the publication readback.
 if receipt.get('phase')!='PUBLISHED':return False
 if receipt.get('readback_verified') is True:return True
 ref=receipt.get('handoff_ref',{});head=receipt.get('committed_head',{})
 return bool(head and head==receipt.get('visible_head') and isinstance(head.get('entry_id'),str)
  and re.fullmatch('[0-9a-f]{64}',head.get('body_sha256',''))
  and ref.get('kind')=='NOTE' and isinstance(ref.get('object_id'),str) and isinstance(ref.get('store_id'),str)
  and type(ref.get('revision')) is int and ref['revision']>0 and re.fullmatch('[0-9a-f]{64}',ref.get('content_sha256',''))
  and re.fullmatch('[0-9a-f]{64}',receipt.get('cache_generation','')))
def _custody(path):
 path=Path(path)
 if path.is_symlink() or path.parent.is_symlink() or (path.parent/'archive').is_symlink():raise ValueError('ARCHIVE_CUSTODY')
 if not path.name or path.name in ('.','..'):raise ValueError('ARCHIVE_NAME')
 return path

def read_bytes(path,*,max_bytes=MAX_FILE):
 path=_custody(path)
 if path.is_file():
  with path.open('rb') as stream:raw=stream.read(max_bytes+1)
 else:
  archive=path.parent/'archive'/(path.name+'.gz');meta=archive.with_suffix('.meta.json')
  if archive.is_symlink() or meta.is_symlink():raise ValueError('ARCHIVE_CUSTODY')
  with meta.open('rb') as stream:metadata=json.loads(stream.read(4097))
  if metadata.get('schema')!='LUMEN-OWNED-ARCHIVE-1' or metadata.get('name')!=path.name or metadata.get('bytes',max_bytes+1)>max_bytes:raise ValueError('ARCHIVE_METADATA')
  with gzip.open(archive,'rb') as stream:raw=stream.read(max_bytes+1)
  if len(raw)!=metadata['bytes'] or hashlib.sha256(raw).hexdigest()!=metadata['sha256']:raise ValueError('ARCHIVE_DIGEST')
 if len(raw)>max_bytes:raise ValueError('ARCHIVE_READ_BOUND')
 return raw

def archive_file(path,*,max_bytes=MAX_FILE):
 path=_custody(path);raw=read_bytes(path,max_bytes=max_bytes)
 metadata={'schema':'LUMEN-OWNED-ARCHIVE-1','name':path.name,'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest(),'readback_verified':True}
 folder=path.parent/'archive';folder.mkdir(exist_ok=True);archive=folder/(path.name+'.gz');meta=archive.with_suffix('.meta.json')
 if archive.is_symlink() or meta.is_symlink():raise ValueError('ARCHIVE_CUSTODY')
 if not archive.exists():
  fd,temporary=tempfile.mkstemp(dir=folder,prefix='.archive-',suffix='.tmp')
  try:
   with os.fdopen(fd,'wb') as stream:stream.write(gzip.compress(raw,mtime=0));stream.flush();os.fsync(stream.fileno())
   with gzip.open(temporary,'rb') as stream:verified=stream.read(max_bytes+1)
   if verified!=raw:raise ValueError('ARCHIVE_READBACK')
   os.replace(temporary,archive)
  finally:
   if Path(temporary).exists():Path(temporary).unlink()
 else:
  with gzip.open(archive,'rb') as stream:
   if stream.read(max_bytes+1)!=raw:raise ValueError('ARCHIVE_COLLISION')
 atomic_json(meta,metadata)
 # Verify the cold route before removing only this exact flushed hot file.
 with gzip.open(archive,'rb') as stream:
  if stream.read(max_bytes+1)!=raw:raise ValueError('ARCHIVE_READBACK')
 if path.exists():
  if path.read_bytes()!=raw:raise ValueError('ARCHIVE_SOURCE_CHANGED')
  path.unlink()
 if read_bytes(path,max_bytes=max_bytes)!=raw:raise ValueError('ARCHIVE_ROUTE_READBACK')
 return metadata

def maintain_jobs(runtime,*,now,retention_days=14,max_active_bytes=None,protected_paths=()):
 runtime=Path(runtime);result={'archived_jobs':0,'archived_handoffs':0,'gaps':[]}
 protected={str(Path(p).resolve()) for p in protected_paths};pressure=active_bytes(runtime)
 target=int(max_active_bytes*.75) if max_active_bytes is not None else None
 jobs=runtime/'jobs'
 for folder in sorted(jobs.iterdir(),key=lambda p:p.stat().st_mtime) if jobs.exists() else []:
  if not re.fullmatch(r'job-\d+(?:-attempt-\d+)?',folder.name) or not folder.is_dir() or folder.is_symlink():continue
  if str(folder.resolve()) in protected:continue
  try:
   # Failed/pre-inference jobs can legitimately have no terminal receipt.
   # Existing cold routes still require verification, including corrupt ones.
   if not (folder/'receipt.json').exists() and not (folder/'archive').exists():continue
   receipt=json.loads(read_bytes(folder/'receipt.json',max_bytes=262144))
   if receipt.get('managed')!='LUMEN-CUE-JOB-1' or receipt.get('status')!='completed' or receipt.get('readback_verified') is not True:continue
   if now-receipt.get('finished_at',now)<retention_days*86400 and not (target is not None and pressure>target):continue
   if (folder/'archive'/'job-seal.json').is_file():continue
   sources=[p for p in folder.iterdir() if p.is_file() and not p.is_symlink()]
   hot=sum(p.stat().st_size for p in folder.rglob('*') if p.is_file() and not p.is_symlink())
   records={p.name:archive_file(p) for p in sources}
   atomic_json(folder/'archive'/'job-seal.json',{'schema':'LUMEN-COLD-JOB-1','job':folder.name,'files':records,'qualification':'Exact terminal verified publication retained; not new verification of its claims.'})
   result['archived_jobs']+=1
   pressure=max(0,pressure-hot)
  except (OSError,ValueError,KeyError,TypeError,EOFError) as error:result['gaps'].append({'job':folder.name,'reason':str(error)[:160]})
 from review_runtime import handoff_module
 for path in sorted((runtime/'handoff-jobs').glob('*.json')):
  if not re.fullmatch(r'[0-9a-f]{64}\.json',path.name) or str(path.resolve()) in protected or path.is_symlink():continue
  try:
   value=json.loads(read_bytes(path));settlement=value.get('settlement',{});receipt=settlement.get('publication_receipt',{})
   if value.get('status')!='PUBLISHED' or settlement.get('pause_automatic') is not False or not handoff_module()._known_usage(settlement.get('usage')) or not published_handoff(receipt):continue
   day=settlement.get('day') or value.get('reservation',{}).get('day')
   if not day or now-datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp()<retention_days*86400 and not (target is not None and pressure>target):continue
   hot=path.stat().st_size;archive_file(path);pressure=max(0,pressure-hot);result['archived_handoffs']+=1
  except (OSError,ValueError,KeyError,TypeError,EOFError) as error:result['gaps'].append({'job':path.name,'reason':str(error)[:160]})
 result['active_bytes_after']=active_bytes(runtime)
 return result

def active_bytes(runtime):
 root=Path(runtime);total=0
 def visit(folder):
  nonlocal total
  for p in folder.iterdir():
   if p.is_symlink():continue
   if p.is_dir():
    # Only an owned terminal job sealed after full archive readback is cold.
    seal=p/'archive'/'job-seal.json'
    try:
     cold=json.loads(seal.read_text(encoding='utf-8')) if seal.is_file() and not seal.is_symlink() else {}
     if p.parent.name=='jobs' and re.fullmatch(r'job-\d+(?:-attempt-\d+)?',p.name) and cold.get('schema')=='LUMEN-COLD-JOB-1' and cold.get('job')==p.name:continue
    except (OSError,ValueError):pass
    if p==root/'usage-archive':continue
    if p==root/'handoff-jobs'/'archive':continue
    visit(p)
   elif p.is_file():total+=p.stat().st_size
 if root.exists():visit(root)
 return total

def archive_usage(state,runtime,*,today,retain_days=14):
 from review_runtime import handoff_module
 new=copy.deepcopy(state);cutoff=date.fromisoformat(today).toordinal()-retain_days;retired={}
 active={str(state.get(k)) for k in ('inflight','attention_inflight','handoff_inflight') if state.get(k)}
 for ident,reservation in state.get('review_reservations',{}).items():
  try:old=date.fromisoformat(reservation['day']).toordinal()<cutoff
  except (KeyError,TypeError,ValueError):continue
  if not old or reservation.get('pause_automatic') or reservation.get('status')=='RESERVED' or reservation.get('request_id') in active:continue
  if reservation.get('model_invoked',True) and not handoff_module()._known_usage(reservation.get('usage')):continue
  retired.setdefault(reservation['day'],{})[ident]=reservation
 for day,entries in retired.items():
  raw=json.dumps({'schema':'LUMEN-COLD-USAGE-1','day':day,'reservations':entries},sort_keys=True,ensure_ascii=False).encode();sha=hashlib.sha256(raw).hexdigest()
  folder=Path(runtime)/'usage-archive'/day;folder.mkdir(parents=True,exist_ok=True);path=folder/('ledger-'+sha+'.json')
  if not path.exists() and not (folder/'archive'/(path.name+'.gz')).exists():path.write_bytes(raw)
  record=archive_file(path,max_bytes=16*1024*1024)
  if read_bytes(path,max_bytes=16*1024*1024)!=raw:raise ValueError('USAGE_ARCHIVE_READBACK')
  for ident in entries:new['review_reservations'].pop(ident)
  status=new.setdefault('usage_archive',{'reservations':0,'recent':[]});status['reservations']+=len(entries);status['recent']=[*status['recent'],{'day':day,'path':str(path),'sha256':record['sha256']}][-16:]
 return new

def roster_page(values,cursor,limit=64):
 values=sorted(set(values))
 if not values:return [],0
 start=cursor%len(values);ordered=values[start:]+values[:start]
 page=ordered[:limit];return page,(start+len(page))%len(values)
