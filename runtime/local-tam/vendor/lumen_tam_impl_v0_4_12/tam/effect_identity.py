import hashlib, json, unicodedata
from typing import Any, Mapping
from .enums import Destination, SemanticEquivalence

CANONICAL_EFFECT_VERSION='1'

class EffectIdentityError(ValueError): pass

def _normalize_scalar(v):
    if isinstance(v, str):
        return unicodedata.normalize('NFC', v)
    return v

def canonicalize(value: Any, *, defaults: Mapping[str,Any]|None=None):
    """Deterministic structural canonicalization.

    A route-specific policy must define semantic equivalence. This function never claims
    arbitrary semantic synonymy; unknown route semantics fail autonomous readiness.
    """
    if isinstance(value, dict):
        merged=dict(defaults or {})
        merged.update(value)
        return {str(k): canonicalize(merged[k]) for k in sorted(merged, key=str)}
    if isinstance(value, (list, tuple)):
        return [canonicalize(x) for x in value]
    return _normalize_scalar(value)

def canonical_effect_document(destination:Destination|str, subject:str, operation:str, parameters:Any, *, defaults:Mapping[str,Any]|None=None, version:str=CANONICAL_EFFECT_VERSION):
    return {
        'canonical_effect_version': version,
        'destination': str(destination.value if isinstance(destination,Destination) else destination),
        'governed_subject': unicodedata.normalize('NFC', subject.strip()),
        'operation': unicodedata.normalize('NFC', operation.strip().upper()),
        'parameters': canonicalize(parameters, defaults=defaults),
    }

def canonical_semantic_effect_key(destination:Destination|str, subject:str, operation:str, parameters:Any, *, defaults:Mapping[str,Any]|None=None, version:str=CANONICAL_EFFECT_VERSION):
    doc=canonical_effect_document(destination,subject,operation,parameters,defaults=defaults,version=version)
    raw=json.dumps(doc,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode('utf-8')
    return 'sha256:'+hashlib.sha256(raw).hexdigest()

def canonical_semantic_identity_ref(destination:Destination|str, subject:str, operation:str, parameters:Any, *, defaults:Mapping[str,Any]|None=None):
    """Version-stable semantic identity for route-defined equivalent effects.

    The canonicalizer version is deliberately excluded. Cross-version policy migrations must
    preserve or explicitly remap this identity; changing canonicalizer version cannot restore budget.
    """
    doc=canonical_effect_document(destination,subject,operation,parameters,defaults=defaults,version='IGNORED')
    doc.pop('canonical_effect_version',None)
    raw=json.dumps(doc,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode('utf-8')
    return 'semid:'+hashlib.sha256(raw).hexdigest()

def effect_scope_key(authority_instance_ref:str, semantic_identity_ref:str):
    if not authority_instance_ref or not semantic_identity_ref:
        raise EffectIdentityError('authority instance and semantic identity are required')
    raw=(authority_instance_ref+'\x1f'+semantic_identity_ref).encode('utf-8')
    return 'scope:'+hashlib.sha256(raw).hexdigest()

def semantic_set_digest(ids):
    vals=sorted(str(x) for x in ids)
    raw=json.dumps(vals,separators=(',',':'),ensure_ascii=False).encode()
    return 'sha256:'+hashlib.sha256(raw).hexdigest()
