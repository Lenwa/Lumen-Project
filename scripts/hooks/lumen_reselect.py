"""Short-lived read-only selector; parent supplies a strict wall timeout."""
import json,re,time,math
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT),str(ROOT/'tools/conversational-cues'),str(ROOT/'tools/continuation-checker')]
from lumen_core.hook_runtime import report_stage
report_stage('START')
from foreground import select_snapshot
report_stage('READY')

if __name__=='__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    raw=sys.stdin.read(131073)
    if len(raw)>131072:raise ValueError('RESELECTION_INPUT_LIMIT')
    incoming=json.loads(raw)
    if incoming.get('operation')=='sources':
        from foreground_sources import prepare_source_packet
        ready=(lambda packet:print(json.dumps(packet,ensure_ascii=False,separators=(',',':')),flush=True)) if incoming.get('stream_partial') is True else None
        result=prepare_source_packet(incoming['config'],incoming['chat_id'],incoming.get('prompt'),incoming['snapshot'],max_bytes=incoming.get('max_bytes',8192),on_ready=ready,focus=incoming.get('focus'))
        print(json.dumps(result,ensure_ascii=False,separators=(',',':')))
        raise SystemExit(0)
    try:
        deadline=incoming.get('discovery_deadline')
        if deadline is not None and (type(deadline) not in (int,float) or not math.isfinite(deadline) or deadline<=0 or deadline>time.monotonic()+3):raise ValueError('DISCOVERY_DEADLINE')
        details={}
        snapshot=select_snapshot(incoming['config'],incoming['chat_id'],incoming.get('prompt'),decision_details=details,discovery_deadline=deadline,on_stage=report_stage,focus=incoming.get('focus'))
        report_stage('DONE')
        print(json.dumps({'snapshot':snapshot,'decision_details':details},ensure_ascii=False,separators=(',',':')))
    except (OSError,ValueError,KeyError,TypeError) as error:
        code=str(error)
        if not re.fullmatch('[A-Z][A-Z0-9_]{0,70}',code):code=type(error).__name__.upper()
        print(json.dumps({'status':'UNAVAILABLE','reason':code}))
        raise SystemExit(1)
