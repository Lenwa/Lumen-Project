import os, json, sys
from pathlib import Path
from datetime import datetime, timezone, timedelta
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from tam.capabilities import make_capability_snapshot
from tam.enums import EnforcementLevel
from tam.models import as_jsonable
from tam.trust import iso_utc

def audit(base):
    base=Path(base)
    paths=[base/'trusted/policy',base/'trusted/effects',base/'trusted/lifecycle',base/'trusted/audit',base/'trusted/adapters',base/'trusted/completion_policy']
    for p in paths: p.mkdir(parents=True,exist_ok=True)
    writable=[str(p) for p in paths if os.access(p,os.W_OK)]
    current_uid=os.geteuid()
    trusted_core_occluded=(len(writable)==0)
    # Generic container audit cannot establish destination bypass occlusion or external failure-domain parity.
    destination_occluded=False
    ledger_failure_domain_ok=False
    enforcement=EnforcementLevel.HARD_ENFORCED if (trusted_core_occluded and destination_occluded and ledger_failure_domain_ok) else EnforcementLevel.MEDIATED
    now=datetime.now(timezone.utc); valid=now+timedelta(minutes=15)
    cap=make_capability_snapshot(capability_epoch=f'audit:{int(now.timestamp())}',enforcement_level=enforcement,
      trusted_core_occluded=trusted_core_occluded,destination_occluded=destination_occluded,
      ledger_failure_domain_ok=ledger_failure_domain_ok,semantic_equivalence_defined=False,
      destination_effect_survival_until=None,durability_profile_version='UNESTABLISHED',
      measured_at=iso_utc(now),valid_until=iso_utc(valid))
    return {
      'current_uid':current_uid,
      'trusted_core_paths_writable_by_current_principal':writable,
      'unknown_capabilities_fail_closed':True,
      'destination_bypass_occlusion':'NOT_ESTABLISHED_ON_GENERIC_HOST',
      'trusted_core_occlusion':'ESTABLISHED' if trusted_core_occluded else 'NOT_ESTABLISHED',
      'failure_domain_parity':'NOT_ESTABLISHED_FOR_EXTERNAL_DURABLE_DESTINATIONS',
      'dedupe_evidence_lifetime':'ROUTE_SPECIFIC_AND_NOT_ESTABLISHED_FOR_EXTERNAL_DESTINATIONS',
      'classification':enforcement.value,
      'autonomous_production_ready':False,
      'capability_snapshot':as_jsonable(cap),
      'note':'Execution must bind to this measured capability snapshot/epoch. Current ChatGPT/container principal can mutate reachable local trusted-core paths; this remains a correctness/dry-run substrate, not an adversarial production trust boundary.'
    }
if __name__=='__main__': print(json.dumps(audit(sys.argv[1] if len(sys.argv)>1 else '.'),indent=2))
