"""Validate one retained navigation suffix without replaying the source corpus.

Authored sidecar data and positive target membership are checked. Historical
target-set completeness and uniqueness are deliberately not certified here.
"""
import json
import time

from .adapters.presentation import history_body
from .navigation import HANDLE, LIMIT, retained_bytes, unpack


MARKER='\nNAVIGATION INVENTORY — derived, not admitted HISTORY\n'


def _mismatch(detail):
    raise ValueError('LIBRARY_CONTENT_MISMATCH: navigation '+detail)


def _deadline(deadline):
    if time.monotonic()>deadline:
        raise TimeoutError('Selected navigation evidence deadline')


def _strict_json(raw):
    def unique(pairs):
        value={}
        for key,item in pairs:
            if key in value:_mismatch('duplicate JSON key')
            value[key]=item
        return value
    def invalid_constant(value):
        _mismatch('non-JSON constant')
    return json.loads(raw,object_pairs_hook=unique,parse_constant=invalid_constant)


def _aliases(body):
    aliases=set()
    candidate=body.get('candidate_id')
    if isinstance(candidate,str):aliases.add(candidate)
    history=body.get('history_record',{})
    fields=history.get('fields',{}) if isinstance(history,dict) else {}
    if isinstance(fields,dict):
        aliases.update(value for key,value in fields.items()
                       if key.endswith('_ID') and key!='Source_ID' and isinstance(value,str))
    return aliases


def _mentions(body):
    return set(HANDLE.findall(json.dumps(body.get('history_record',{}),ensure_ascii=False)))


def verify_navigation(text,base_text,original_data,views,db,deadline):
    """Keep original text bytes; return whether a qualified suffix is present."""
    _deadline(deadline)
    if not isinstance(text,str) or not isinstance(base_text,str):
        _mismatch('text must be a string')
    try:
        return _verify(text,base_text,original_data,views,db,deadline)
    except ValueError as exc:
        if str(exc).startswith('LIBRARY_CONTENT_MISMATCH:'):
            raise
        raise ValueError('LIBRARY_CONTENT_MISMATCH: navigation data differs') from exc
    except (KeyError,TypeError,UnicodeError,json.JSONDecodeError,RecursionError) as exc:
        raise ValueError('LIBRARY_CONTENT_MISMATCH: navigation shape differs') from exc


def _verify(text,base_text,original_data,views,db,deadline):
    manifest=json.loads(views.manifest_bytes)
    descriptor=manifest.get('navigation')
    if descriptor is None:
        if text!=base_text:_mismatch('unexpected suffix')
        return False
    legacy=bool(manifest.get('library')) and 'publisher_file_identity' not in descriptor
    bundle,docs=unpack(retained_bytes(views.directory,descriptor,legacy_library_copy=legacy))
    _deadline(deadline)
    ident=original_data['event_id']
    anchor=next((item for item in bundle['anchors'] if item['event_id']==ident),None)
    if anchor is None:
        if text!=base_text:_mismatch('suffix has no selected anchor')
        return False
    body=history_body(json.loads(original_data['payload_json']))
    if body.get('candidate_id')!=anchor['candidate_id']:
        _mismatch('anchor candidate differs')
    prefix=base_text+MARKER
    if not text.startswith(prefix) or len(text)-len(prefix)>LIMIT:
        _mismatch('suffix marker or size differs')
    suffix=text[len(prefix):]
    if len(suffix.encode('utf-8'))>LIMIT:_mismatch('suffix limit')
    value=_strict_json(suffix)
    if not isinstance(value,dict) or set(value)!={'bundle_sha256','map_entry','entries'}:
        _mismatch('inventory envelope differs')
    maps=[item for item in docs[anchor['map_artifact']]
          if isinstance(item,dict) and item.get('candidate_id')==anchor['candidate_id']]
    if len(maps)!=1:_mismatch('map anchor is absent or ambiguous')
    mapping=maps[0]
    handles=mapping.get('legacy_candidates',[])
    local=mapping.get('related_local_records',[])
    if (not isinstance(handles,list) or not isinstance(local,list)
            or any(not isinstance(item,str) for item in handles+local)):
        _mismatch('pointer inventory shape')
    inventory=value['entries']
    if not isinstance(inventory,list) or len(inventory)!=len(handles)+len(local):
        _mismatch('inventory membership differs')
    authored={}
    for items in docs[anchor['legacy_artifact']].values():
        _deadline(deadline)
        if not isinstance(items,list):_mismatch('legacy inventory shape')
        for item in items:
            _deadline(deadline)
            if not isinstance(item,dict) or not isinstance(item.get('candidate_id'),str):
                _mismatch('legacy entry shape')
            authored.setdefault(item['candidate_id'],{})[json.dumps(item,sort_keys=True)]=item
    originals={ident:body}

    def targets(entry,key,*,handle=None,alias=None):
        _deadline(deadline)
        values=entry[key]
        if (not isinstance(values,list) or any(not isinstance(item,str) or not item for item in values)
                or values!=sorted(set(values))):
            _mismatch('target list must be sorted unique identities')
        for target in values:
            _deadline(deadline)
            if target not in originals:
                row=db.execute('SELECT payload_json FROM archive_event WHERE event_id=?',(target,)).fetchone()
                if row is None:_mismatch('positive target unavailable')
                originals[target]=history_body(json.loads(row['payload_json']))
            target_body=originals[target]
            if ((handle is not None and (target==ident or handle not in _mentions(target_body)))
                    or (alias is not None and alias not in _aliases(target_body))):
                _mismatch('positive target does not match original HISTORY')
        return values

    expected=[]
    mentioned=_mentions(body)
    ordered=sorted(enumerate(handles),key=lambda pair:(pair[1] in mentioned,pair[0]))
    for _,handle in ordered:
        _deadline(deadline)
        entry=inventory[len(expected)]
        if not isinstance(entry,dict):_mismatch('inventory entry shape')
        entries=list(authored.get(handle,{}).values())
        if len(entries)!=1:
            reason='LEGACY_POINTER_UNRESOLVED' if not entries else 'AMBIGUOUS_LEGACY_POINTER'
            expected.append({'handle':handle,'status':reason,'retained_entries':entries})
        else:
            values=targets(entry,'target_event_ids',handle=handle)
            expected.append({'handle':handle,'status':'SHARED_HANDLE_TARGETS' if values else 'NO_OTHER_TARGET_IN_SELECTED_VIEW',
                             'target_event_ids':values,'retained_entry':entries[0]})
    for alias in local:
        _deadline(deadline)
        entry=inventory[len(expected)]
        if not isinstance(entry,dict):_mismatch('inventory entry shape')
        values=targets(entry,'candidate_event_ids',alias=alias)
        status='RESOLVED' if len(values)==1 else ('AMBIGUOUS_ALIAS' if values else 'LOCAL_TARGET_UNRESOLVED')
        expected.append({'local_alias':alias,'status':status,'candidate_event_ids':values})
    expected={'bundle_sha256':descriptor['sha256'],'map_entry':mapping,'entries':expected}
    if text!=prefix+json.dumps(expected,ensure_ascii=False,indent=2,allow_nan=False):
        _mismatch('authored inventory or presentation differs')
    _deadline(deadline)
    return True
