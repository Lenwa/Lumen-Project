from __future__ import annotations
from datetime import datetime
import hashlib, json
from .models import CapabilitySnapshot
from .enums import EnforcementLevel
from .trust import canonical_utc, parse_utc

DEFAULT_CAPABILITY_ISSUER='TAM_CAPABILITY_AUDIT_LOCAL'

class CapabilityError(ValueError): pass

def _canon_payload(fields:dict)->bytes:
    return json.dumps(fields,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode('utf-8')

def capability_digest_fields(*, capability_epoch, enforcement_level, trusted_core_occluded, destination_occluded,
                             ledger_failure_domain_ok, semantic_equivalence_defined, destination_effect_survival_until,
                             durability_profile_version, measured_at, valid_until, issuer_ref, safety_margin_seconds=1):
    payload={
      'capability_epoch':str(capability_epoch),
      'enforcement_level':enforcement_level.value if hasattr(enforcement_level,'value') else str(enforcement_level),
      'trusted_core_occluded':bool(trusted_core_occluded),
      'destination_occluded':bool(destination_occluded),
      'ledger_failure_domain_ok':bool(ledger_failure_domain_ok),
      'semantic_equivalence_defined':bool(semantic_equivalence_defined),
      'destination_effect_survival_until':destination_effect_survival_until,
      'durability_profile_version':str(durability_profile_version),
      'measured_at':measured_at,
      'valid_until':valid_until,
      'issuer_ref':issuer_ref,
      'safety_margin_seconds':int(safety_margin_seconds),
    }
    return 'sha256:'+hashlib.sha256(_canon_payload(payload)).hexdigest()

def make_capability_snapshot(*, capability_epoch='cap:reference:1', enforcement_level=EnforcementLevel.MEDIATED,
                             trusted_core_occluded=False, destination_occluded=False, ledger_failure_domain_ok=False,
                             semantic_equivalence_defined=True, destination_effect_survival_until='2030-01-01T00:00:00.000000Z',
                             durability_profile_version='1', measured_at='2026-09-07T22:34:00.000000Z',
                             valid_until='2030-01-01T00:00:00.000000Z', issuer_ref=DEFAULT_CAPABILITY_ISSUER,
                             safety_margin_seconds=1):
    destination_effect_survival_until = (canonical_utc(destination_effect_survival_until) if destination_effect_survival_until else None)
    measured_at = canonical_utc(measured_at)
    valid_until = canonical_utc(valid_until)
    digest=capability_digest_fields(capability_epoch=capability_epoch,enforcement_level=enforcement_level,
      trusted_core_occluded=trusted_core_occluded,destination_occluded=destination_occluded,
      ledger_failure_domain_ok=ledger_failure_domain_ok,semantic_equivalence_defined=semantic_equivalence_defined,
      destination_effect_survival_until=destination_effect_survival_until,durability_profile_version=durability_profile_version,
      measured_at=measured_at,valid_until=valid_until,issuer_ref=issuer_ref,safety_margin_seconds=safety_margin_seconds)
    return CapabilitySnapshot(snapshot_ref='capsnap:'+digest.split(':',1)[1], capability_epoch=str(capability_epoch),
      enforcement_level=enforcement_level, trusted_core_occluded=trusted_core_occluded,
      destination_occluded=destination_occluded, ledger_failure_domain_ok=ledger_failure_domain_ok,
      semantic_equivalence_defined=semantic_equivalence_defined,
      destination_effect_survival_until=destination_effect_survival_until,
      durability_profile_version=str(durability_profile_version), measured_at=measured_at, valid_until=valid_until,
      issuer_ref=issuer_ref, snapshot_digest=digest, safety_margin_seconds=int(safety_margin_seconds))

def verify_capability_snapshot(snapshot:CapabilitySnapshot, *, trusted_issuers=None, now):
    if not snapshot: return False
    if trusted_issuers is not None and snapshot.issuer_ref not in set(trusted_issuers): return False
    expected=capability_digest_fields(capability_epoch=snapshot.capability_epoch,enforcement_level=snapshot.enforcement_level,
      trusted_core_occluded=snapshot.trusted_core_occluded,destination_occluded=snapshot.destination_occluded,
      ledger_failure_domain_ok=snapshot.ledger_failure_domain_ok,semantic_equivalence_defined=snapshot.semantic_equivalence_defined,
      destination_effect_survival_until=snapshot.destination_effect_survival_until,durability_profile_version=snapshot.durability_profile_version,
      measured_at=snapshot.measured_at,valid_until=snapshot.valid_until,issuer_ref=snapshot.issuer_ref,
      safety_margin_seconds=snapshot.safety_margin_seconds)
    if expected != snapshot.snapshot_digest: return False
    if snapshot.snapshot_ref != 'capsnap:'+expected.split(':',1)[1]: return False
    try:
        n=parse_utc(now); measured=parse_utc(snapshot.measured_at); vu=parse_utc(snapshot.valid_until)
    except Exception:
        return False
    return measured <= n < vu

class StaticCapabilityProvider:
    """Test/reference provider only. Never accepted for non-test autonomous execution."""
    attestation_kind='STATIC_TEST_ONLY'
    def __init__(self,snapshot): self.snapshot=snapshot
    def current_snapshot(self): return self.snapshot

class LedgerCapabilityProvider:
    """Controlled capability interface backed by the trusted-core ledger measurement registry.

    This is a correctness boundary in the current MEDIATED host, not physical isolation.
    """
    attestation_kind='CONTROLLED_MEASUREMENT_STORE'
    def __init__(self,ledgers): self.ledgers=ledgers
    def current_snapshot(self): return self.ledgers.current_capability_snapshot()
