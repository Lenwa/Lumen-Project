"""Bounded optional workers and source-free, invocation-bound stage diagnostics."""
import json
import math
import os
import re
import subprocess
import sys
import time

PREFIX='LUMEN_HOOK_STAGE_V1 '
NONCE_ENV='LUMEN_HOOK_STAGE_NONCE'
STAGES=frozenset({'START','READY','SAVED_SOURCE','MIRROR_VERIFY','PUBLIC_CONTEXT',
                  'VALIDATE_REVIEW','VALIDATE_CATALOG','DISCOVERY','COMPOSE','DONE'})
_STARTED=time.monotonic()


def report_stage(stage):
    nonce=os.environ.get(NONCE_ENV,'')
    if not isinstance(stage,str) or stage not in STAGES or not re.fullmatch('[0-9a-f]{32}',nonce):return
    value={'nonce':nonce,'stage':stage,'elapsed_ms':max(0,int((time.monotonic()-_STARTED)*1000))}
    try:
        sys.stderr.write(PREFIX+json.dumps(value,separators=(',',':'))+'\n')
        sys.stderr.flush()
    except (OSError,ValueError):pass  # Diagnostics never become a delivery guard.


def last_stage(raw,nonce):
    if not re.fullmatch('[0-9a-f]{32}',str(nonce)):return None
    if isinstance(raw,bytes):raw=raw[-4096:].decode('utf8',errors='replace')
    elif isinstance(raw,str):raw=raw[-4096:]
    else:return None
    selected=None
    for line in raw.splitlines():
        if not line.startswith(PREFIX):continue
        try:value=json.loads(line[len(PREFIX):])
        except (ValueError,TypeError):continue
        if (not isinstance(value,dict) or set(value)!={'nonce','stage','elapsed_ms'}
                or value['nonce']!=nonce or not isinstance(value['stage'],str) or value['stage'] not in STAGES
                or type(value['elapsed_ms']) is not int or not 0<=value['elapsed_ms']<=15000):continue
        selected=value['stage']
    return selected


def run_worker(command,**kwargs):
    timeout=kwargs.get('timeout')
    if type(timeout) not in (int,float) or not math.isfinite(timeout) or timeout<=0:
        raise ValueError('Bounded worker timeout required')
    nonce=os.urandom(16).hex()
    supplied_environment=kwargs.pop('env',None)
    environment=dict(os.environ if supplied_environment is None else supplied_environment)
    environment[NONCE_ENV]=nonce
    started=time.monotonic()
    try:return subprocess.run(command,env=environment,**kwargs)
    except subprocess.TimeoutExpired as error:
        error.hook_stage=last_stage(error.stderr,nonce) or 'NOT_REACHED'
        error.hook_elapsed_ms=max(0,int((time.monotonic()-started)*1000))
        raise


def timeout_detail(error):
    stage=getattr(error,'hook_stage','NOT_REACHED')
    if stage not in STAGES:stage='NOT_REACHED'
    return 'last_stage='+stage+';elapsed_ms='+str(getattr(error,'hook_elapsed_ms',0))
