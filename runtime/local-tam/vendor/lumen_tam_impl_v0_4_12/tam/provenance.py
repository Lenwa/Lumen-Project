import hashlib, json
from .policy import authority_non_amplifying, independent_count, AUTH_RANK
from .enums import IndependenceStatus, CompletenessStatus
from .models import EvidenceSetManifest

REQUIRED_CAPSULE_VERSION='4'

class ProvenanceError(ValueError): pass

def _root_material(root_origin_ref, root_snapshot_id, issuer_ref):
    return json.dumps({'issuer_ref':issuer_ref,'root_origin_ref':root_origin_ref,'root_snapshot_id':root_snapshot_id},
                      sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()

def make_root_attestation(root_origin_ref, root_snapshot_id, *, issuer_ref, signing_key):
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    except ImportError as exc:
        raise ProvenanceError('Ed25519 signing provider is unavailable') from exc
    if not issuer_ref or signing_key is None: raise ProvenanceError('issuer and signing key required')
    if isinstance(signing_key,(bytes,bytearray)):
        signing_key=Ed25519PrivateKey.from_private_bytes(bytes(signing_key))
    if not isinstance(signing_key,Ed25519PrivateKey): raise ProvenanceError('Ed25519 private signing key required')
    sig=signing_key.sign(_root_material(root_origin_ref,root_snapshot_id,issuer_ref)).hex()
    return f'ed25519:{issuer_ref}:{sig}'

def verify_root_attestation(root_origin_ref, root_snapshot_id, attestation_ref, *, trusted_root_keys:dict[str,bytes]):
    if not attestation_ref or not trusted_root_keys: return False
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
        alg,issuer,sig_hex=attestation_ref.split(':',2)
        if alg!='ed25519' or issuer not in trusted_root_keys: return False
        key=trusted_root_keys[issuer]
        if isinstance(key,(bytes,bytearray)):
            key=Ed25519PublicKey.from_public_bytes(bytes(key))
        if not isinstance(key,Ed25519PublicKey): return False
        key.verify(bytes.fromhex(sig_hex),_root_material(root_origin_ref,root_snapshot_id,issuer))
        return True
    except Exception:
        return False

def _root_attestation_ok(root_origin_ref, root_snapshot_id, attestation_ref, *, trusted_root_keys=None, root_attestation_verifier=None):
    if callable(root_attestation_verifier):
        try: return bool(root_attestation_verifier(root_origin_ref,root_snapshot_id,attestation_ref))
        except Exception: return False
    return verify_root_attestation(root_origin_ref,root_snapshot_id,attestation_ref,trusted_root_keys=trusted_root_keys or {})

def contribution_identity(c):
    return c.contribution_id or c.root_snapshot_id or c.root_origin_ref or c.source_snapshot_id or c.origin_ref

def contribution_fingerprint(c):
    # Commit all immutable inference/security-relevant contribution fields, not a selected subset.
    payload={
      'contribution_id': contribution_identity(c),
      'origin_ref': c.origin_ref,
      'origin_authority_class': c.origin_authority_class,
      'current_authority_class': c.current_authority_class,
      'independence_group_id': c.independence_group_id,
      'independence_status': c.independence_status.value if hasattr(c.independence_status,'value') else str(c.independence_status),
      'transformation_refs': list(c.transformation_refs or ()),
      'elevation_event_ref': c.elevation_event_ref,
      'recorded_at': c.recorded_at,
      'observed_at': c.observed_at,
      'valid_from': c.valid_from,
      'valid_to': c.valid_to,
      'source_snapshot_id': c.source_snapshot_id,
      'root_origin_ref': c.root_origin_ref,
      'root_snapshot_id': c.root_snapshot_id,
      'lineage_path_refs': list(c.lineage_path_refs or ()),
      'root_attestation_ref': c.root_attestation_ref,
    }
    raw=json.dumps(payload,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
    return 'sha256:'+hashlib.sha256(raw).hexdigest()

def fingerprint_set_digest(fingerprints):
    vals=sorted(str(x) for x in fingerprints)
    raw=json.dumps(vals,separators=(',',':'),ensure_ascii=False).encode()
    return 'sha256:'+hashlib.sha256(raw).hexdigest()

def make_evidence_set_manifest(contributions, *, manifest_id='manifest:auto', snapshot_ref=None,
                               adjudication_snapshot_ref=None, adjudication_id=None, completeness_required=True):
    ids=tuple(sorted(contribution_identity(c) for c in contributions))
    fps=tuple(sorted(contribution_fingerprint(c) for c in contributions))
    adj_ref=adjudication_snapshot_ref or snapshot_ref
    return EvidenceSetManifest(manifest_id,ids,fingerprint_set_digest(fps),len(ids),completeness_required,
      snapshot_ref, fps, adj_ref, adjudication_id)


def manifest_to_jsonable(manifest):
    return {
      'manifest_id':manifest.manifest_id,
      'expected_contribution_ids':list(manifest.expected_contribution_ids),
      'expected_set_digest':manifest.expected_set_digest,
      'expected_count':manifest.expected_count,
      'completeness_required':manifest.completeness_required,
      'snapshot_ref':manifest.snapshot_ref,
      'expected_contribution_fingerprints':list(manifest.expected_contribution_fingerprints),
      'adjudication_snapshot_ref':manifest.adjudication_snapshot_ref,
      'adjudication_id':manifest.adjudication_id,
    }

def manifest_from_jsonable(d):
    return EvidenceSetManifest(d['manifest_id'],tuple(d.get('expected_contribution_ids') or ()),d['expected_set_digest'],
      int(d['expected_count']),bool(d.get('completeness_required',True)),d.get('snapshot_ref'),
      tuple(d.get('expected_contribution_fingerprints') or ()),d.get('adjudication_snapshot_ref'),d.get('adjudication_id'))

def manifest_digest(manifest):
    raw=json.dumps(manifest_to_jsonable(manifest),sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
    return 'sha256:'+hashlib.sha256(raw).hexdigest()

def _lineage_valid(c, *, trusted_root_keys=None, root_attestation_verifier=None):
    cid=contribution_identity(c)
    path=tuple(c.lineage_path_refs or ())
    root=c.root_snapshot_id or c.root_origin_ref
    if c.transformation_refs and not path: return False
    if path:
        if len(set(path)) != len(path): return False
        if cid and path[-1] != cid: return False
        if root and path[0] != root: return False
    if root and not _root_attestation_ok(c.root_origin_ref,c.root_snapshot_id,c.root_attestation_ref, trusted_root_keys=trusted_root_keys, root_attestation_verifier=root_attestation_verifier):
        return False
    return True

def validate_contributions(contributions, *, require_snapshots=False, require_lineage=True, trusted_root_keys=None, root_attestation_verifier=None):
    if not contributions: return False
    ids=[contribution_identity(c) for c in contributions]
    if any(not x for x in ids) or len(set(ids))!=len(ids): return False
    for c in contributions:
        if not c.origin_ref: return False
        if c.origin_authority_class not in AUTH_RANK or c.current_authority_class not in AUTH_RANK: return False
        if not authority_non_amplifying(c.origin_authority_class,c.current_authority_class,c.elevation_event_ref): return False
        if require_snapshots and not c.source_snapshot_id: return False
        if c.independence_status==IndependenceStatus.VERIFIED_INDEPENDENT:
            if not c.independence_group_id or not c.root_origin_ref or not c.root_snapshot_id or not c.root_attestation_ref: return False
            if not _root_attestation_ok(c.root_origin_ref,c.root_snapshot_id,c.root_attestation_ref,trusted_root_keys=trusted_root_keys,root_attestation_verifier=root_attestation_verifier): return False
        if require_lineage and (c.root_snapshot_id or c.root_origin_ref or c.lineage_path_refs or c.root_attestation_ref):
            if not _lineage_valid(c,trusted_root_keys=trusted_root_keys,root_attestation_verifier=root_attestation_verifier): return False
    return True

def provenance_capsule(evidence, *, manifest=None, adjudication_snapshot_ref=None, adjudication_id=None):
    adj_ref=adjudication_snapshot_ref or (manifest.adjudication_snapshot_ref if manifest else None) or evidence.source_snapshot_id
    manifest=manifest or evidence.evidence_set_manifest or make_evidence_set_manifest(
      evidence.source_contributions,manifest_id=f'manifest:{evidence.evidence_id}',snapshot_ref=evidence.source_snapshot_id,
      adjudication_snapshot_ref=adj_ref,adjudication_id=adjudication_id)
    return {
      'capsule_version': REQUIRED_CAPSULE_VERSION,
      'evidence_id': evidence.evidence_id,
      'source_ref': evidence.source_ref,
      'source_snapshot_id': evidence.source_snapshot_id,
      'adjudication_snapshot_ref': adj_ref,
      'adjudication_id': adjudication_id or manifest.adjudication_id,
      'source_contributions': [
        {'contribution_id':contribution_identity(c),'contribution_fingerprint':contribution_fingerprint(c),
         'origin_ref':c.origin_ref,'root_origin_ref':c.root_origin_ref,'root_snapshot_id':c.root_snapshot_id,
         'root_attestation_ref':c.root_attestation_ref,'lineage_path_refs':list(c.lineage_path_refs),
         'origin_authority_class':c.origin_authority_class,'current_authority_class':c.current_authority_class,
         'independence_group_id':c.independence_group_id,'independence_status':c.independence_status.value,
         'transformation_refs':list(c.transformation_refs),'elevation_event_ref':c.elevation_event_ref,
         'recorded_at':c.recorded_at,'observed_at':c.observed_at,'valid_from':c.valid_from,'valid_to':c.valid_to,
         'source_snapshot_id':c.source_snapshot_id}
        for c in evidence.source_contributions],
      'aggregate_authority_class': evidence.aggregate_authority_class,
      'contamination_refs': list(evidence.contamination_refs),
      'evidence_set_manifest': {
        'manifest_id':manifest.manifest_id,
        'expected_contribution_ids':list(manifest.expected_contribution_ids),
        'expected_contribution_fingerprints':list(manifest.expected_contribution_fingerprints),
        'expected_set_digest':manifest.expected_set_digest,
        'expected_count':manifest.expected_count,
        'completeness_required':manifest.completeness_required,
        'snapshot_ref':manifest.snapshot_ref,
        'adjudication_snapshot_ref':manifest.adjudication_snapshot_ref,
        'adjudication_id':manifest.adjudication_id,
      }
    }

def _manifest_status(capsule):
    manifest=capsule.get('evidence_set_manifest') or {}
    expected_ids=manifest.get('expected_contribution_ids'); expected_fps=manifest.get('expected_contribution_fingerprints')
    if not isinstance(expected_ids,list) or not isinstance(expected_fps,list): return CompletenessStatus.UNKNOWN_COMPLETENESS
    if manifest.get('expected_count') != len(expected_ids) or len(expected_fps)!=len(expected_ids): return CompletenessStatus.UNKNOWN_COMPLETENESS
    if fingerprint_set_digest(expected_fps) != manifest.get('expected_set_digest'): return CompletenessStatus.UNKNOWN_COMPLETENESS
    if not manifest.get('adjudication_snapshot_ref'): return CompletenessStatus.UNKNOWN_COMPLETENESS
    if manifest.get('adjudication_snapshot_ref') != capsule.get('adjudication_snapshot_ref'): return CompletenessStatus.UNKNOWN_COMPLETENESS
    if manifest.get('adjudication_id') and manifest.get('adjudication_id') != capsule.get('adjudication_id'): return CompletenessStatus.UNKNOWN_COMPLETENESS
    got_ids=[c.get('contribution_id') for c in capsule.get('source_contributions',[]) if c.get('contribution_id')]
    got_fps=[c.get('contribution_fingerprint') for c in capsule.get('source_contributions',[]) if c.get('contribution_fingerprint')]
    if sorted(got_ids)!=sorted(expected_ids): return CompletenessStatus.PARTIAL
    if sorted(got_fps)!=sorted(expected_fps): return CompletenessStatus.PARTIAL
    return CompletenessStatus.COMPLETE

def _capsule_lineage_valid(c, *, trusted_root_keys=None, root_attestation_verifier=None):
    path=c.get('lineage_path_refs') or []; root=c.get('root_snapshot_id') or c.get('root_origin_ref'); cid=c.get('contribution_id')
    if c.get('transformation_refs') and not path: return False
    if path:
        if len(set(path))!=len(path): return False
        if cid and path[-1]!=cid: return False
        if root and path[0]!=root: return False
    if root and not _root_attestation_ok(c.get('root_origin_ref'),c.get('root_snapshot_id'),c.get('root_attestation_ref'),trusted_root_keys=trusted_root_keys,root_attestation_verifier=root_attestation_verifier): return False
    return True

def validate_provenance_capsule(capsule, *, require_snapshots=True, require_complete_set=True, trusted_root_keys=None, root_attestation_verifier=None, authoritative_manifest=None):
    if not isinstance(capsule,dict) or capsule.get('capsule_version')!=REQUIRED_CAPSULE_VERSION: return False
    if not capsule.get('evidence_id') or not capsule.get('source_ref'): return False
    cs=capsule.get('source_contributions')
    if not isinstance(cs,list) or not cs: return False
    ids=[c.get('contribution_id') for c in cs]
    if any(not x for x in ids) or len(set(ids))!=len(ids): return False
    for c in cs:
        if not c.get('contribution_id') or not c.get('contribution_fingerprint') or not c.get('origin_ref'): return False
        if c.get('origin_authority_class') not in AUTH_RANK or c.get('current_authority_class') not in AUTH_RANK: return False
        if AUTH_RANK[c['current_authority_class']]>AUTH_RANK[c['origin_authority_class']] and not c.get('elevation_event_ref'): return False
        if require_snapshots and not c.get('source_snapshot_id'): return False
        if c.get('independence_status')=='VERIFIED_INDEPENDENT':
            if not c.get('independence_group_id') or not c.get('root_origin_ref') or not c.get('root_snapshot_id') or not c.get('root_attestation_ref'): return False
            if not _root_attestation_ok(c.get('root_origin_ref'),c.get('root_snapshot_id'),c.get('root_attestation_ref'),trusted_root_keys=trusted_root_keys,root_attestation_verifier=root_attestation_verifier): return False
        if (c.get('root_snapshot_id') or c.get('root_origin_ref') or c.get('lineage_path_refs') or c.get('root_attestation_ref')) and not _capsule_lineage_valid(c,trusted_root_keys=trusted_root_keys,root_attestation_verifier=root_attestation_verifier): return False
        class O: pass
        o=O()
        for k in ('contribution_id','origin_ref','origin_authority_class','current_authority_class','independence_group_id',
                  'elevation_event_ref','recorded_at','observed_at','valid_from','valid_to','source_snapshot_id',
                  'root_origin_ref','root_snapshot_id','root_attestation_ref'):
            setattr(o,k,c.get(k))
        o.independence_status=IndependenceStatus(c.get('independence_status'))
        o.transformation_refs=tuple(c.get('transformation_refs') or ())
        o.lineage_path_refs=tuple(c.get('lineage_path_refs') or ())
        if contribution_fingerprint(o)!=c.get('contribution_fingerprint'): return False
    if require_complete_set:
        manifest=capsule.get('evidence_set_manifest') or {}
        if manifest.get('completeness_required',True) and _manifest_status(capsule)!=CompletenessStatus.COMPLETE: return False
        if authoritative_manifest is not None:
            embedded=manifest_from_jsonable(manifest)
            if manifest_digest(embedded)!=manifest_digest(authoritative_manifest): return False
            if embedded.adjudication_id!=authoritative_manifest.adjudication_id or embedded.adjudication_snapshot_ref!=authoritative_manifest.adjudication_snapshot_ref: return False
    return True

def inference_visibility_allowed(capsule, *, ledgers, adjudication_id):
    if ledgers is None or not adjudication_id: return False
    try:
        authoritative_manifest=ledgers.adjudication_manifest(adjudication_id)
        root_verifier=ledgers.verify_provenance_root_attestation
    except Exception:
        return False
    if capsule.get('adjudication_id')!=adjudication_id: return False
    return validate_provenance_capsule(capsule,require_snapshots=True,require_complete_set=True,
      root_attestation_verifier=root_verifier,authoritative_manifest=authoritative_manifest)

def inference_visibility_allowed_simulation(capsule, *, trusted_root_keys=None, authoritative_manifest=None):
    return validate_provenance_capsule(capsule,require_snapshots=True,require_complete_set=True,
      trusted_root_keys=trusted_root_keys,authoritative_manifest=authoritative_manifest)

def verify_snapshot(content:str,snapshot_id:str)->bool:
    return snapshot_id == 'sha256:'+hashlib.sha256(content.encode()).hexdigest()
