"""Explicitly selected, sealed navigation evidence. Never reads embedded locators."""
import base64
import hashlib
import json
import re
import time
from collections import defaultdict
from pathlib import Path

from .paths import open_checked

LIMIT = 16 * 1024 * 1024
HANDLE = re.compile(r'(?<![A-Za-z0-9_-])R\d{3}-(?:[A-Z]+|\d{2})-\d{3}(?![A-Za-z0-9_-])')


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _json(raw):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError('Duplicate navigation JSON key')
            value[key] = item
        return value
    return json.loads(raw, object_pairs_hook=unique)


def unpack(raw):
    if len(raw) > LIMIT:
        raise ValueError('Navigation bundle limit')
    bundle = _json(raw)
    if not isinstance(bundle, dict) or set(bundle) != {'schema', 'artifacts', 'anchors'} or bundle['schema'] != 1:
        raise ValueError('Navigation bundle schema')
    if not isinstance(bundle['artifacts'], dict) or not isinstance(bundle['anchors'], list):
        raise ValueError('Navigation bundle collections')
    documents = {}
    for name, artifact in bundle['artifacts'].items():
        if not isinstance(artifact, dict) or set(artifact) != {'sha256','content_b64','original_path'}:
            raise ValueError('Navigation artifact schema')
        data = base64.b64decode(artifact['content_b64'], validate=True)
        if _sha(data) != artifact['sha256']:
            raise ValueError('Navigation artifact hash mismatch')
        documents[name] = _json(data)
    seen = set()
    for anchor in bundle['anchors']:
        if not isinstance(anchor, dict) or set(anchor) != {'candidate_id','event_id','legacy_artifact','map_artifact'}:
            raise ValueError('Navigation anchor schema')
        if any(not isinstance(v, str) or not v for v in anchor.values()) or anchor['event_id'] in seen:
            raise ValueError('Navigation anchor identity')
        seen.add(anchor['event_id'])
        if not isinstance(documents.get(anchor['legacy_artifact']), dict) or not isinstance(documents.get(anchor['map_artifact']), list):
            raise ValueError('Navigation anchor artifact missing or wrong shape')
    return bundle, documents


def capture(config, path, directory, deadline):
    from .views import _write_new
    with open_checked(Path(path),mode='rb',roots=config.approved_roots) as checked:
        raw = checked.file.read(LIMIT + 1)
    unpack(raw)
    if time.monotonic() > deadline:
        raise TimeoutError('Navigation capture deadline')
    _write_new(directory/'navigation.json', raw, directory)
    with open_checked(directory/'navigation.json',mode='rb',roots=(directory,)) as checked:
        return {'file':'navigation.json','sha256':_sha(raw),'byte_count':len(raw),'file_identity':checked.identity}


def retained_bytes(directory, descriptor, *, legacy_library_copy=False):
    if not isinstance(descriptor,dict) or descriptor.get('file') != 'navigation.json':
        raise ValueError('Navigation manifest route')
    # Early library readers copied bytes but retained the publisher file's
    # identity. Their sealed manifest cannot be rewritten during recovery.
    # Authenticate those copies by the retained length/hash under checked local
    # custody. New copies and all non-library views retain strict identity checks.
    identity=None if legacy_library_copy else descriptor.get('file_identity')
    with open_checked(directory/'navigation.json',mode='rb',roots=(directory,),
                      expected_identity=identity) as checked:
        raw = checked.file.read(LIMIT + 1)
        if len(raw) != descriptor.get('byte_count') or _sha(raw) != descriptor.get('sha256'):
            raise ValueError('Navigation retained bytes changed')
    return raw


def project(records, bodies, views, deadline=None):
    manifest = json.loads(views.manifest_bytes)
    descriptor = manifest.get('navigation')
    if descriptor is None:
        return
    legacy=bool(manifest.get('library')) and 'publisher_file_identity' not in descriptor
    bundle, docs = unpack(retained_bytes(views.directory, descriptor,legacy_library_copy=legacy))
    events = {r['ref']['object_id']:r for r in records if r['ref']['kind']=='archive_event'}
    aliases, mentions = defaultdict(set), defaultdict(set)
    for ident, body in bodies.items():
        candidate = body.get('candidate_id')
        if isinstance(candidate, str):
            aliases[candidate].add(ident)
        history = body.get('history_record', {})
        fields = history.get('fields', {}) if isinstance(history, dict) else {}
        if isinstance(fields, dict):
            for key, value in fields.items():
                if key.endswith('_ID') and key != 'Source_ID' and isinstance(value, str):
                    aliases[value].add(ident)
        for handle in HANDLE.findall(json.dumps(history, ensure_ascii=False)):
            mentions[handle].add(ident)
    for anchor in bundle['anchors']:
        if deadline is not None and time.monotonic() > deadline:
            raise TimeoutError('Navigation projection deadline')
        ident = anchor['event_id']
        if ident not in events or bodies.get(ident,{}).get('candidate_id') != anchor['candidate_id']:
            raise ValueError('Navigation anchor unavailable or candidate identity mismatch')
        record = events[ident]
        maps = [r for r in docs[anchor['map_artifact']] if isinstance(r,dict) and r.get('candidate_id')==anchor['candidate_id']]
        if len(maps) != 1:
            raise ValueError('Navigation map anchor is absent or ambiguous')
        mapping = maps[0]
        inventory = []
        gaps = record.setdefault('relation_gaps', [])
        legacy = defaultdict(dict)
        for items in docs[anchor['legacy_artifact']].values():
            if not isinstance(items,list):
                raise ValueError('Navigation legacy inventory shape')
            for item in items:
                if not isinstance(item,dict) or not isinstance(item.get('candidate_id'),str):
                    raise ValueError('Navigation legacy entry shape')
                legacy[item['candidate_id']][json.dumps(item,sort_keys=True)] = item

        def edge(target, label, handle, limitations, artifact):
            qualification = {'authority':'NAVIGATION_ONLY','handle':handle,
                'basis':'EXPLICIT_SIDECAR_LINK' if label=='AUTHORED_LOCAL_LINK' else 'SHARED_LITERAL_HANDLE_NOT_CAUSATION',
                'bundle_sha256':descriptor['sha256'],'artifact':artifact,
                'artifact_sha256':bundle['artifacts'][artifact]['sha256'],'limitations':limitations,
                'detail_location':'Origin record navigation inventory'}
            record['relations'].append({'source':record['ref'],'target':events[target]['ref'],
                'label':label,'qualification':qualification,'origin':record['ref']})

        handles = mapping.get('legacy_candidates', [])
        local = mapping.get('related_local_records', [])
        if not isinstance(handles,list) or not isinstance(local,list) or any(not isinstance(h,str) for h in handles+local):
            raise ValueError('Navigation pointer inventory shape')
        # Start with pointers the HISTORY producer deferred to the sidecar.
        # The exact original inventory order remains in map_entry below.
        ordered_handles=sorted(enumerate(handles),key=lambda pair:(ident in mentions.get(pair[1],set()),pair[0]))
        for ordinal,handle in ordered_handles:
            entries = list(legacy.get(handle,{}).values())
            if len(entries) != 1:
                reason = 'LEGACY_POINTER_UNRESOLVED' if not entries else 'AMBIGUOUS_LEGACY_POINTER'
                gaps.append({'reason':reason,'handle':handle})
                inventory.append({'handle':handle,'status':reason,'retained_entries':entries})
                continue
            targets = sorted((mentions.get(handle,set()) & events.keys()) - {ident})
            item = entries[0]
            status = 'SHARED_HANDLE_TARGETS' if targets else 'NO_OTHER_TARGET_IN_SELECTED_VIEW'
            inventory.append({'handle':handle,'status':status,'target_event_ids':targets,'retained_entry':item})
            if not targets:
                gaps.append({'reason':'LEGACY_TARGET_UNRESOLVED','handle':handle})
            for target in targets:
                edge(target,'SHARED_LEGACY_HANDLE',handle,item.get('limitations',[]),anchor['legacy_artifact'])
        for alias in local:
            targets = sorted(aliases.get(alias,set()) & events.keys())
            status = 'RESOLVED' if len(targets)==1 else ('AMBIGUOUS_ALIAS' if targets else 'LOCAL_TARGET_UNRESOLVED')
            inventory.append({'local_alias':alias,'status':status,'candidate_event_ids':targets})
            if len(targets)==1:
                if targets[0] != ident:
                    edge(targets[0],'AUTHORED_LOCAL_LINK',alias,[],anchor['map_artifact'])
            else:
                gaps.append({'reason':status,'handle':alias})
        record['navigation_summary'] = {'legacy_pointer_entries':len(handles),'local_pointer_entries':len(local),
            'bundle_sha256':descriptor['sha256'],'authority':'NAVIGATION_ONLY',
            'qualification':'Full inventory follows the HISTORY content; source status is historical.'}
        record['text'] += '\nNAVIGATION INVENTORY — derived, not admitted HISTORY\n' + json.dumps(
            {'bundle_sha256':descriptor['sha256'],'map_entry':mapping,'entries':inventory},ensure_ascii=False,indent=2)
