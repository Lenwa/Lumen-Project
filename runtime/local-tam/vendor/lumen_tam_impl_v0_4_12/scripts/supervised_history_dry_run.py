"""Capability-fenced HISTORY simulation harness v0.4.10.

No Lumen HISTORY/CURRENT/native file or real adapter is opened. The harness exercises the capability
fence in the actual LocalAdapter execution path by constructing a destination marked live and proving
that the write is denied before destination mutation.
"""
import json, tempfile, sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from tam.ledgers import LocalLedgers
from tam.adapters import LocalAdapter, InMemoryDestination, AdapterError
from tam.fence import CapabilityFence
from tests.helpers import auth, provider, REFERENCE_CAPABILITY
from tam.capabilities import LedgerCapabilityProvider

def main():
    with tempfile.TemporaryDirectory(prefix='lumen-tam-dryrun-') as td:
        l=LocalLedgers(Path(td)/'dryrun.db',test_mode=True)
        l.register_capability_measurement(REFERENCE_CAPABILITY,measurement_proof_ref='dry-cap-proof',measurement_source_ref='dry-cap-source')
        fence=CapabilityFence(live_allowed_destinations=())
        # Simulation path remains non-live.
        d=InMemoryDestination({})
        ar=auth('dry-a','dry-t','dry-x',authority_instance='dry-auth-instance',decision_ref='dry-supervised-decision')
        l.issue_authorization(ar)
        adapter=LocalAdapter('HISTORY_SIMULATION_ONLY',d,l,capability_provider=provider(REFERENCE_CAPABILITY),capability_fence=fence)
        result=adapter.execute(ar.authorization_id,payload_identity=ar.payload_identity,value='v',current_preconditions={'subject_version':1},autonomous=False)
        # Explicit live-path fence exercise: denial occurs inside execute() before write().
        live=InMemoryDestination({},is_live=True)
        lar=auth('dry-live-a','dry-live-t','dry-live-x',authority_instance='dry-live-auth-instance',decision_ref='dry-live-decision')
        l.issue_authorization(lar)
        live_adapter=LocalAdapter('HISTORY_LIVE_SELECTOR_PROBE',live,l,capability_provider=LedgerCapabilityProvider(l),capability_fence=fence)
        escape_blocked=False
        try:
            live_adapter.execute(lar.authorization_id,payload_identity=lar.payload_identity,value='v',current_preconditions={'subject_version':1})
        except AdapterError:
            escape_blocked=True
        report={
          'status':'PASS' if result=='COMMITTED' and d.read(ar.governed_subject) and escape_blocked and not live.state else 'FAIL',
          'mode':'SUPERVISED_CAPABILITY_FENCED_SIMULATION',
          'live_selector_history_escape_blocked_in_execution_path':escape_blocked,
          'live_history_probe_destination_mutated':bool(live.state),
          'destination_owned_lease_admission':bool(getattr(d,'governed_mode',False) and getattr(d,'lease_authority',None) is l),
          'live_history_mutated':False,'live_current_mutated':False,'live_native_memory_mutated':False,
          'network_required':False,'host_enforcement_claim':'MEDIATED','autonomous_production_ready':False,
          'simulated_result':result,'simulated_effect_state':l.effect_state(ar.transition_id),
          'reservation_epoch_ref':l.current_reservation_epoch(ar.authorization_id),
        }
        return report
if __name__=='__main__': print(json.dumps(main(),indent=2))
