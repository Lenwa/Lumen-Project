"""Explicit, pre-submission recovery; never replays a submitted model turn."""
import copy,hashlib,json
from pathlib import Path

def allocate_review_job(jobs,number):
 jobs=Path(jobs);jobs.mkdir(parents=True,exist_ok=True)
 for attempt in range(1,10001):
  path=jobs/(f'job-{number:03d}' if attempt==1 else f'job-{number:03d}-attempt-{attempt:03d}')
  try:path.mkdir();return path
  except FileExistsError:continue
 raise ValueError('REVIEW_JOB_ATTEMPT_CAPACITY')

def settle_unsubmitted_job(state,job,expected_files,expected_counters):
 job=Path(job)
 error=state.get('last_error','')
 if state.get('status')!='error' or not error.startswith('RuntimeError: MODEL_HOST_CLOSED') or state.get('inflight')!=str(job):raise ValueError('NOT_VERIFIED_STARTUP_FAILURE')
 allowed={'failure.json','membership-basis.json','recent.json','source-context.json'}
 if job.is_symlink() or not job.is_dir() or {p.name for p in job.iterdir()}!=allowed:raise ValueError('UNPROVEN_PRE_SUBMISSION')
 if any(p.is_symlink() or not p.is_file() for p in job.iterdir()):raise ValueError('STARTUP_JOB_ALIAS')
 hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in job.iterdir()}
 if hashes!=expected_files:raise ValueError('STARTUP_EVIDENCE_CHANGED')
 if json.loads((job/'failure.json').read_text(encoding='utf-8')).get('error')!=error:raise ValueError('STARTUP_FAILURE_CHANGED')
 if any(r.get('request_id')==str(job) for r in state.get('review_reservations',{}).values()):raise ValueError('REVIEW_WAS_RESERVED')
 if expected_counters!={k:state.get(k) for k in ('calls','review_attempts')}:raise ValueError('STARTUP_COUNTERS_CHANGED')
 result=copy.deepcopy(state);result.update(inflight=None,status='ready',last_error=None)
 result['last_unsubmitted_settlement']={'job':str(job),'files':hashes,'no_model_replay':True,'counters_preserved':True}
 return result

def preflight_host(factory):
 model=factory()
 model.close()
