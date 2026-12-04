"""Observed retained-source gaps, never an acquisition queue or source substitute."""
import hashlib
import json
from pathlib import Path
import sys
from datetime import datetime,timezone
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'continuation-checker'))
from tracker import atomic_json


def record_gaps(path,history):
    path=Path(path)
    value=json.loads(path.read_text(encoding='utf-8')) if path.exists() else {'schema':'LUMEN-SOURCE-GAPS-1','sources':{}}
    stamp=datetime.now(timezone.utc).isoformat();records={r['sequence_no']:r for r in history.get('records',[])}
    for episode in history.get('episodes',[]):
        for gap in episode.get('source_gaps',[]):
            target=gap.get('source_ref')
            if not target:continue
            for sequence in episode['record_sequences']:
                row=records.get(sequence,{})
                routes=[r for r in row.get('source_routes',[]) if r.get('source_ref')==target]
                for route in routes:
                    expected=route.get('binding',{}).get('source_hash')
                    key=hashlib.sha256(json.dumps([target,expected]).encode()).hexdigest()
                    entry=value['sources'].setdefault(key,{'source_ref':target,'expected_sha256':expected,'declarations':[],
                        'gap_statuses':[],'original_recovered':False,'first_observed_at':stamp,
                        'qualification':'Registered-route failure or navigation gap; not proof an original is lost, and not permission to acquire or substitute sources.'})
                    declaration={'view_vector_id':history['view_vector_id'],'sequence':sequence,'underlying_ref':row.get('underlying_ref')}
                    if declaration not in entry['declarations']:entry['declarations'].append(declaration)
                    if gap['status'] not in entry['gap_statuses']:entry['gap_statuses'].append(gap['status'])
                    entry['last_observed_at']=stamp
    atomic_json(path,value)
    return value
