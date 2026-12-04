from datetime import timedelta
from .enums import *
from .models import PolicyRecord, AuthorizationRecord
from .trust import parse_utc

AUTH_RANK={'LOW':0,'WORKING':1,'AUTHORITATIVE':2,'CONSTITUTIONAL':3}

def authority_non_amplifying(origin, current, elevation_event_ref=None):
    if AUTH_RANK.get(current,-1) <= AUTH_RANK.get(origin,-1): return True
    return bool(elevation_event_ref)

def independent_count(contributions):
    # VERIFIED_INDEPENDENT only counts when the contribution carries an authenticated-root shape.
    # Cryptographic verification of the root attestation is performed by provenance validation.
    seen_upstream=set(); count=0
    for c in contributions:
        if c.independence_status != IndependenceStatus.VERIFIED_INDEPENDENT: continue
        if not c.independence_group_id or not c.root_origin_ref or not c.root_snapshot_id or not c.root_attestation_ref: continue
        upstream=(c.root_origin_ref,c.root_snapshot_id)
        if upstream in seen_upstream: continue
        seen_upstream.add(upstream); count += 1
    return count

def defer_state(reason_kind):
    if reason_kind in {'TRANSIENT','RETRYABLE'}: return GovernanceState.ACTIVE_PENDING
    return GovernanceState.BLOCKED_STABLE

def autonomous_ready(readiness, enforcement, trusted_core_occluded, ledger_failure_domain_ok, semantic_equivalence_defined=True, evidence_lifetime_ok=True):
    return readiness==RouteReadiness.READY and enforcement==EnforcementLevel.HARD_ENFORCED and trusted_core_occluded and ledger_failure_domain_ok and semantic_equivalence_defined and evidence_lifetime_ok

def compensation_authorized(auth, *, preauthorized=False, fresh_transition=False):
    return (preauthorized and auth.compensation_budget>0) or fresh_transition

def trusted_issuer(auth:AuthorizationRecord, trusted_issuers:set[str]):
    return bool(auth.issuer_ref and auth.issuer_ref in trusted_issuers)

def _version_tuple(v):
    try: return tuple(int(x) for x in str(v).split('.'))
    except Exception: return None

def validate_policy_upgrade(old:PolicyRecord, new:PolicyRecord, *, external_change_authority_ref:str):
    if old.policy_id != new.policy_id: return False
    ov,nv=_version_tuple(old.version),_version_tuple(new.version)
    if ov is not None and nv is not None and nv <= ov: return False
    if new.parent_version != old.version or new.supersedes != old.version: return False
    if old.change_authority_ref != external_change_authority_ref: return False
    if new.change_authority_ref != external_change_authority_ref: return False
    if external_change_authority_ref in {'self',old.policy_id,old.version}: return False
    return True

def evidence_lifetime_ready(valid_until, *, now, destination_effect_survival_until=None, safety_margin_seconds=1):
    if not valid_until or not destination_effect_survival_until: return False
    try:
        expiry=parse_utc(valid_until); current=parse_utc(now); survival=parse_utc(destination_effect_survival_until)
    except Exception:
        return False
    if expiry <= current: return False
    return expiry > survival + timedelta(seconds=max(0,int(safety_margin_seconds)))
