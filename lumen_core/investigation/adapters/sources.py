"""Registered byte recovery; arbitrary locator strings never grant file access."""
import base64
from contextlib import closing
import hashlib
import json
import sqlite3
from ..views import _frozen_connection


def _resolve_source(ref,views):
    manifest = json.loads(views.manifest_bytes)
    store = next((s for s in manifest['stores'] if s['store_kind']=='CORE' and s['view_id']==ref.view_id),None)
    if store is None:
        return {'status':'SOURCE_ROUTE_UNRESOLVED','source_ref':ref.object_id}
    if 'operational_journal' not in manifest['selection']['core_tables']:
        return {'status':'SOURCE_ROUTE_UNRESOLVED','source_ref':ref.object_id,'qualification':'OUTSIDE_SELECTED_DOMAIN'}
    source_id = ref.object_id
    with _frozen_connection(views,'CORE') as db:
        return _resolve_source_from_db(source_id,db)


def _resolve_source_from_db(source_id,db):
    key = source_id if source_id.startswith('local:source:') else 'local:source:'+source_id
    row = db.execute('SELECT payload_json FROM operational_journal WHERE journal_id=? AND record_type=?',(key,'LOCAL_SOURCE_REGISTERED')).fetchone()
    if row is None:
        return {'status':'SOURCE_ROUTE_UNRESOLVED','source_ref':source_id,'qualification':'NO_APPROVED_RETAINED_LOCATOR'}
    payload = json.loads(row[0])
    if not isinstance(payload.get('source_ref'),str) or key!='local:source:'+payload['source_ref']:
        raise ValueError('Registered source identity binding mismatch')
    raw = base64.b64decode(payload['content_b64'],validate=True)
    answer = {'source_ref':payload['source_ref'],'bytes_b64':base64.b64encode(raw).decode('ascii'),
              'sha256':hashlib.sha256(raw).hexdigest(),'byte_count':len(raw),'role':'REGISTERED_SOURCE',
              'decoder_version':'UTF8_STRICT_1'}
    try:
        answer.update(status='OK',text=raw.decode('utf-8'))
    except UnicodeDecodeError:
        answer.update(status='DECODING_GAP',text=None,gap='UNSUPPORTED_NON_UTF8_BYTES')
    return answer


def _source_roles(record, *, typed=False):
    roles = []
    if record.get('source_ref'):
        roles.append({'role':'EVENT_SOURCE_REF','target':record['source_ref']})
    payload = record.get('payload',{})
    if isinstance(payload,dict):
        body = payload.get('body',payload)
        history = body.get('history_record',{}) if isinstance(body,dict) else {}
        if isinstance(history,dict):
            for key in ('source_ref','source_refs','sources'):
                value = history.get(key)
                if isinstance(value,str):
                    roles.append({'role':'NESTED_SEMANTIC_SOURCE','target':value})
                elif isinstance(value,list):
                    for item in value:
                        if isinstance(item,str):
                            roles.append({'role':'NESTED_SEMANTIC_SOURCE','target':item})
            fields = history.get('fields',{})
            if isinstance(fields,dict) and isinstance(fields.get('Source_ID'),str):
                roles.append({'role':'FIELDS_SOURCE_ID','target':fields['Source_ID']})
    if typed:
        from .presentation import history_body
        coverage = history_body(payload).get('evidence_coverage', {})
        bindings = coverage.get('source_bindings', []) if isinstance(coverage, dict) else []
        explicit = [{'role': b.get('role', 'UNSPECIFIED'), 'target': b['source_ref'],
                     'source_id': b.get('source_id'), 'binding': dict(b)}
                    for b in bindings if isinstance(b, dict) and isinstance(b.get('source_ref'), str)]
        if explicit:
            targets = {r['target'] for r in explicit}
            roles = explicit + [r for r in roles if r['target'] not in targets and r['role'] != 'FIELDS_SOURCE_ID']
    return roles


def resolve_binding(role, db, cache):
    """Resolve only registered bytes; preserve the declared evidence boundary."""
    target = role['target']
    if target not in cache:
        cache[target] = _resolve_source_from_db(target, db)
    source = dict(cache[target])
    source.update({k: role[k] for k in ('role', 'source_id', 'binding') if k in role})
    expected = role.get('binding', {}).get('source_hash')
    if expected is not None and source.get('sha256') is not None:
        if not isinstance(expected, str) or expected != 'sha256:' + source['sha256']:
            source.update(status='SOURCE_HASH_MISMATCH', qualification='REGISTERED_BYTES_DO_NOT_MATCH_DECLARED_BINDING')
            source.pop('text', None)
            source.pop('bytes_b64', None)
    if 'binding' in role and expected is None:
        source['qualification'] = 'NO_DECLARED_BINDING_HASH; REGISTRY_IDENTITY_ONLY'
    return source
