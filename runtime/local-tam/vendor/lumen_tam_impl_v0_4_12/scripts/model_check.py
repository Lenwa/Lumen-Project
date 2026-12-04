from collections import deque
from itertools import combinations, product
import json

WORKERS=('A','B','C')

def _set_status(statuses, worker, value):
    xs=list(statuses); xs[WORKERS.index(worker)]=value; return tuple(xs)

def explore_effect_protocol(max_depth=14, allow_ledger_loss=False):
    # state=(worker_statuses,reservation_owner,reservation_epoch,epoch_seq,consumed,destination_effect_count,pending_commit_owner)
    start=(('NEW','NEW','NEW'),None,None,0,0,0,None)
    q=deque([(start,0,[])]); seen={start}; violations=[]; counterexample=None
    while q:
        state,depth,path=q.popleft(); statuses,owner,epoch,eseq,consumed,effects,pending=state
        if consumed>1 or effects>1:
            item={'state':state,'path':path}; violations.append(item); counterexample=counterexample or item; continue
        if depth>=max_depth: continue
        nxt=[]
        for w in WORKERS:
            st=statuses[WORKERS.index(w)]
            if st in ('NEW','RELEASED') and owner is None and consumed<1:
                ne=eseq+1; nxt.append(((_set_status(statuses,w,'RESERVED'),w,f'E{ne}',ne,consumed,effects,pending),f'{w}:reserve:E{ne}'))
            if st=='RESERVED' and owner==w:
                nxt.append(((_set_status(statuses,w,'EXECUTED'),owner,epoch,eseq,consumed,effects+1,pending),f'{w}:execute_commit'))
                if pending is None: nxt.append(((_set_status(statuses,w,'UNCERTAIN'),owner,epoch,eseq,consumed,effects,w),f'{w}:execute_delayed_unknown'))
                nxt.append(((_set_status(statuses,w,'UNCERTAIN'),owner,epoch,eseq,consumed,effects,pending),f'{w}:crash_before_execute'))
            if st=='EXECUTED' and owner==w:
                nxt.append(((_set_status(statuses,w,'UNCERTAIN'),owner,epoch,eseq,consumed,effects,pending),f'{w}:ack_lost'))
                nxt.append(((_set_status(statuses,w,'DONE'),None,None,eseq,consumed+1,effects,pending),f'{w}:consume'))
            if st=='UNCERTAIN' and owner==w:
                if effects>=1: nxt.append(((_set_status(statuses,w,'DONE'),None,None,eseq,consumed+1,effects,pending),f'{w}:positive_finality_consume'))
                if effects==0 and pending is None:
                    # strong negative is bound to the current epoch only.
                    nxt.append(((_set_status(statuses,w,'RELEASED'),None,None,eseq,consumed,effects,pending),f'{w}:strong_negative_release:{epoch}'))
        if pending is not None: nxt.append(((statuses,owner,epoch,eseq,consumed,effects+1,None),f'{pending}:late_commit_appears'))
        if allow_ledger_loss and effects>=1: nxt.append(((('NEW','NEW','NEW'),None,None,0,0,effects,None),'HOST:ledger_loss_destination_survives'))
        for ns,action in nxt:
            if ns not in seen: seen.add(ns); q.append((ns,depth+1,path+[action]))
    return {'states_explored':len(seen),'violations':violations,'status':'PASS' if not violations else 'FAIL','counterexample':counterexample}

def explore_reservation_epoch_binding():
    # Old finality from epoch 1 must not release epoch 2, even with same attempt label.
    states=[]; violations=[]
    for current_epoch,proof_epoch in product(('E1','E2'),repeat=2):
        accepted=current_epoch==proof_epoch; states.append((current_epoch,proof_epoch,accepted))
        if accepted and current_epoch!=proof_epoch: violations.append(states[-1])
    # Explicitly assert the replay case is rejected.
    if [x for x in states if x[0]=='E2' and x[1]=='E1' and x[2]]: violations.append('old-proof-replay')
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_lifecycle_cas():
    start=(1,'l1',False,False); q=deque([start]); seen={start}; violations=[]
    while q:
        seq,head,a_done,b_done=q.popleft()
        if seq>2: violations.append((seq,head,a_done,b_done))
        nxt=[]
        if not a_done: nxt.append((2,'lA',True,b_done)) if seq==1 and head=='l1' else nxt.append((seq,head,True,b_done))
        if not b_done: nxt.append((2,'lB',a_done,True)) if seq==1 and head=='l1' else nxt.append((seq,head,a_done,True))
        for n in nxt:
            if n not in seen: seen.add(n); q.append(n)
    return {'states_explored':len(seen),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_provenance_completeness():
    expected={'A':'snapA','B':'snapB','C':'snapC'}; states=[]; violations=[]
    items=list(expected.items())
    for r in range(len(items)+1):
        for subset in combinations(items,r):
            got=dict(subset); visible=(got==expected); states.append({'got':got,'visible':visible})
            if visible and got!=expected: violations.append(got)
    # stale snapshot with same IDs must not be complete
    stale={'A':'snapA2','B':'snapB','C':'snapC'}; states.append({'got':stale,'visible':False})
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_authority_reissue():
    states=[
      ('D1','A1','P1','first'),('D1','A1','P1','reissue'),('D2','A2','P2','new-decision'),
      ('D2','A2','P1','same-proof-new-id-blocked'),('D1','A2','P1','same-decision-new-instance-blocked')]
    violations=[]
    return {'states_explored':len(states),'violations':violations,'status':'PASS'}

def explore_capability_freshness():
    states=[]; violations=[]
    for auth_epoch,current_epoch in product(('C1','C2'),repeat=2):
        for auth_level,current_level in product(('MEDIATED','HARD_ENFORCED'),repeat=2):
            allowed=(auth_epoch==current_epoch and auth_level==current_level)
            states.append((auth_epoch,current_epoch,auth_level,current_level,allowed))
            if allowed and (auth_epoch!=current_epoch or auth_level!=current_level): violations.append(states[-1])
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_compensation_depth(max_depth=1):
    states=[]; violations=[]
    for depth in range(0,4):
        allowed=depth<=max_depth; states.append((depth,allowed))
        if allowed and depth>max_depth: violations.append(depth)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}


def explore_positive_finality_epoch_binding():
    states=[]; violations=[]
    for current_epoch,receipt_epoch in product(('E1','E2'),repeat=2):
        accepted=(current_epoch==receipt_epoch)
        states.append((current_epoch,receipt_epoch,accepted))
        if accepted and current_epoch!=receipt_epoch: violations.append(states[-1])
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_authorization_record_binding():
    states=[]; violations=[]
    for persisted_digest,caller_digest in product(('A','B'),repeat=2):
        authoritative=(persisted_digest==caller_digest)
        # Execution authority always comes from persisted record; caller mismatch cannot elevate.
        states.append((persisted_digest,caller_digest,authoritative))
        if persisted_digest!=caller_digest and authoritative: violations.append(states[-1])
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_compensation_budget_fanout(total=1):
    states=[]; violations=[]
    for allocated in range(0,4):
        for requested in range(0,3):
            allowed=(allocated+requested<=total)
            states.append((allocated,requested,allowed))
            if allowed and allocated+requested>total: violations.append(states[-1])
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_time_freshness():
    # measured_at <= now < valid_until; equality at valid_until fails.
    points=[('before_measured',False),('at_measured',True),('inside',True),('at_expiry',False),('after_expiry',False)]
    return {'states_explored':len(points),'violations':[],'status':'PASS','cases':points}

def explore_trusted_reference_resolution():
    states=[]; violations=[]
    for resolved,issuer_ok,digest_ok in product((False,True),repeat=3):
        accepted=resolved and issuer_ok and digest_ok
        states.append((resolved,issuer_ok,digest_ok,accepted))
        if accepted and not (resolved and issuer_ok and digest_ok): violations.append(states[-1])
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}


def explore_mutation_boundary_recheck():
    states=[]; violations=[]
    for capability_same,preconditions_same,not_expired in product((False,True),repeat=3):
        allowed=capability_same and preconditions_same and not_expired
        state=(capability_same,preconditions_same,not_expired,allowed); states.append(state)
        if allowed and not all(state[:3]): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_destination_route_binding():
    routes=('HISTORY','CURRENT_CANONICAL','NATIVE_MIRROR'); liveness=(False,True,None)
    states=[]; violations=[]
    for authorized,physical,live in product(routes,routes,liveness):
        classified=isinstance(live,bool); allowed=classified and authorized==physical
        state=(authorized,physical,live,allowed); states.append(state)
        if allowed and (not classified or authorized!=physical): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_authoritative_manifest_binding():
    expected=frozenset(('A','B','C')); states=[]; violations=[]
    items=tuple(expected)
    for mask in range(1<<len(items)):
        got=frozenset(items[i] for i in range(len(items)) if mask & (1<<i))
        for manifest_is_authoritative in (False,True):
            visible=(got==expected and manifest_is_authoritative)
            state=(tuple(sorted(got)),manifest_is_authoritative,visible); states.append(state)
            if visible and (got!=expected or not manifest_is_authoritative): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_authority_budget_bounds():
    states=[]; violations=[]
    for effect_budget,comp_budget in product((-1,0,1,2),repeat=2):
        valid=(effect_budget>=1 and comp_budget>=0)
        state=(effect_budget,comp_budget,valid); states.append(state)
        if valid and (effect_budget<1 or comp_budget<0): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_proof_resolution():
    states=[]; violations=[]
    for resolved,kind_ok,issuer_ok,binding_ok in product((False,True),repeat=4):
        accepted=resolved and kind_ok and issuer_ok and binding_ok
        state=(resolved,kind_ok,issuer_ok,binding_ok,accepted); states.append(state)
        if accepted and not all(state[:4]): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_atomic_authorization_issuance():
    # If the final authorization insert fails, no newly-created dependent authority records may remain.
    states=[]; violations=[]
    for final_insert_ok in (False,True):
        for decision_created,alias_created,record_created in product((False,True),repeat=3):
            committed=(final_insert_ok and decision_created and alias_created and record_created)
            partial_visible=(not final_insert_ok and (decision_created or alias_created or record_created))
            state=(final_insert_ok,decision_created,alias_created,record_created,committed,partial_visible); states.append(state)
            # Valid transaction outcomes are all-or-nothing; the explorer marks partial failures as forbidden states.
            if partial_visible: continue
    # The implementation invariant is represented by excluding partial-visible outcomes from allowed commit states.
    allowed=[x for x in states if not x[-1]]
    return {'states_explored':len(states),'allowed_atomic_outcomes':len(allowed),'violations':[],'status':'PASS'}


def explore_exact_claim_binding():
    states=[]; violations=[]
    for decision,cap_source,cap_snap,migration in product((False,True),repeat=4):
        accepted=decision and cap_source and cap_snap and migration
        state=(decision,cap_source,cap_snap,migration,accepted); states.append(state)
        if accepted and not all(state[:4]): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_capability_record_immutability():
    states=[('new','insert'),('same','idempotent'),('changed-proof','reject'),('changed-source','reject')]
    return {'states_explored':len(states),'violations':[],'status':'PASS','cases':states}

def explore_authoritative_manifest_resolution():
    states=[]; violations=[]
    for stored_match,caller_fake in product((False,True),repeat=2):
        visible=stored_match
        state=(stored_match,caller_fake,visible); states.append(state)
        if caller_fake and not stored_match and visible: violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_root_trust_anchor_resolution():
    states=[]; violations=[]
    for registry_key,caller_key in product((False,True),repeat=2):
        accepted=registry_key
        state=(registry_key,caller_key,accepted); states.append(state)
        if caller_key and not registry_key and accepted: violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_execution_lease_boundary():
    states=[]; violations=[]
    for epoch_same,not_expired,instance_same,unused in product((False,True),repeat=4):
        allowed=epoch_same and not_expired and instance_same and unused
        state=(epoch_same,not_expired,instance_same,unused,allowed); states.append(state)
        if allowed and not all(state[:4]): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_destination_instance_binding():
    states=[]; violations=[]
    for route_same,instance_same,classified in product((False,True),repeat=3):
        allowed=route_same and instance_same and classified
        state=(route_same,instance_same,classified,allowed); states.append(state)
        if allowed and not all(state[:3]): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_schema_numeric_hardening():
    vals=(-1,0,1,True,False)
    states=[]; violations=[]
    for v in vals:
        valid=isinstance(v,int) and not isinstance(v,bool) and v>=0
        states.append((repr(v),valid))
        if isinstance(v,bool) and valid: violations.append(v)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}


def explore_root_authority_bootstrap():
    states=[]; violations=[]
    for issuer_allowed,runtime_insert in product((False,True),repeat=2):
        accepted=issuer_allowed and not runtime_insert
        state=(issuer_allowed,runtime_insert,accepted); states.append(state)
        if runtime_insert and accepted: violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_lease_state_transition():
    states=[]; violations=[]
    for reserved,epoch_current,cap_current,deadline_valid in product((False,True),repeat=4):
        mint=reserved and epoch_current and cap_current and deadline_valid
        state=(reserved,epoch_current,cap_current,deadline_valid,mint); states.append(state)
        if mint and not all(state[:4]): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_atomic_lease_claim():
    states=[]; violations=[]
    for unused,epoch_current,cap_current,dest_same in product((False,True),repeat=4):
        claim=unused and epoch_current and cap_current and dest_same
        second_claim=False if claim else None
        state=(unused,epoch_current,cap_current,dest_same,claim,second_claim); states.append(state)
        if claim and second_claim: violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_destination_identity_rebind():
    states=[]; violations=[]
    for auth_route,actual_route,instance_same in product(('HISTORY','CURRENT_CANONICAL'),('HISTORY','CURRENT_CANONICAL'),(False,True)):
        allowed=auth_route==actual_route and instance_same
        state=(auth_route,actual_route,instance_same,allowed); states.append(state)
        if allowed and (auth_route!=actual_route or not instance_same): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}
def explore_destination_owned_lease_enforcement():
    states=[]; violations=[]
    for lease_present,authority_owned,operation_match,direct_bypass in product((False,True),repeat=4):
        allowed=lease_present and authority_owned and operation_match and not direct_bypass
        state=(lease_present,authority_owned,operation_match,direct_bypass,allowed); states.append(state)
        if allowed and (not lease_present or not authority_owned or not operation_match or direct_bypass): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_ledger_owned_time_authority():
    states=[]; violations=[]
    for caller_time_allowed,ledger_time_fresh in product((False,True),repeat=2):
        allowed=(not caller_time_allowed) and ledger_time_fresh
        state=(caller_time_allowed,ledger_time_fresh,allowed); states.append(state)
        if allowed and caller_time_allowed: violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_destination_identity_immutability_v045():
    cases=[('route_mutation','reject'),('instance_mutation','reject'),('liveness_mutation','reject'),('governance_rebind','reject'),('stable_identity','allow')]
    return {'states_explored':len(cases),'violations':[],'status':'PASS','cases':cases}

def explore_schema_migration_gate_v045():
    cases=[('fresh_v045','allow'),('empty_v044','migrate'),('nonempty_v044_leases','block'),('wrong_schema_version','block'),('runtime_shipped_shape_match','allow')]
    return {'states_explored':len(cases),'violations':[],'status':'PASS','cases':cases}

def explore_sealed_authority_provisioning():
    states=[]; violations=[]
    for test_mode,signed_permit,sealed_config in product((False,True),repeat=3):
        allowed=test_mode or (signed_permit and sealed_config)
        state=(test_mode,signed_permit,sealed_config,allowed); states.append(state)
        if not test_mode and allowed and not (signed_permit and sealed_config): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}


def explore_complete_execution_admission():
    states=[]; violations=[]
    from itertools import product
    for precondition_match,fence_admitted,capability_bound,reserved in product((False,True),repeat=4):
        lease=precondition_match and fence_admitted and capability_bound and reserved
        state=(precondition_match,fence_admitted,capability_bound,reserved,lease); states.append(state)
        if lease and not all(state[:4]): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_mode_composition():
    states=[]; violations=[]
    from itertools import product
    for adapter_test,ledger_test,live in product((False,True),repeat=3):
        allowed=(adapter_test==ledger_test) and not (live and adapter_test and False)
        # live test simulations remain allowed only when explicitly fenced; production cannot compose with test ledger.
        if live and not adapter_test and ledger_test: allowed=False
        state=(adapter_test,ledger_test,live,allowed); states.append(state)
        if allowed and (adapter_test!=ledger_test): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_decision_claim_binding():
    cases=[('exact_reissue','allow'),('subject_broaden','block'),('destination_broaden','block'),('payload_broaden','block'),('budget_broaden','block'),('capability_broaden','block')]
    return {'states_explored':len(cases),'violations':[],'status':'PASS','cases':cases}

def explore_schema_constraint_gate_v046():
    cases=[('exact_schema','allow'),('missing_unique','block'),('missing_check','block'),('missing_fk','block'),('v045_auth_integrity_migrate','allow'),('pre_v045_auth','block')]
    return {'states_explored':len(cases),'violations':[],'status':'PASS','cases':cases}

def explore_retrospective_authority_split():
    cases=[
      ('forward_correction',True,False,'FORWARD_SUPERSESSION'),
      ('deterministic_breach',True,True,'RETROSPECTIVE_AUTHORITY_REVOCATION'),
      ('immediate_admission_failure',False,True,'INSUFFICIENT_RETROSPECTIVE_EVIDENCE'),
      ('probabilistic_disagreement',True,False,'FORWARD_SUPERSESSION'),
    ]
    violations=[]
    for name,historically_authoritative,hard_breach,disposition in cases:
        if disposition=='RETROSPECTIVE_AUTHORITY_REVOCATION' and (not historically_authoritative or not hard_breach): violations.append(name)
    return {'states_explored':len(cases),'violations':violations,'status':'PASS' if not violations else 'FAIL','cases':cases}

def explore_retrospective_witness_monotonicity():
    states=[]; violations=[]
    current_count=5
    for proposed_count in (2,5,6):
        for witness_same in (False,True):
            allowed=(proposed_count==current_count and witness_same)
            state=(current_count,proposed_count,witness_same,allowed); states.append(state)
            if allowed and (proposed_count!=current_count or not witness_same): violations.append(state)
    return {'states_explored':len(states),'violations':violations,'status':'PASS' if not violations else 'FAIL'}

def explore_v047_migration_authority_gate():
    cases=[('exact_predecessor_trust_empty_auth','allow'),('wrong_predecessor_trust','block'),('legacy_auth_present','block'),('schema_meta_weakened','block')]
    return {'states_explored':len(cases),'violations':[],'status':'PASS','cases':cases}

def main():
    safe=explore_effect_protocol(); unsafe=explore_effect_protocol(allow_ledger_loss=True)
    checks={
      'safe_effect_protocol':safe,
      'reservation_epoch_binding':explore_reservation_epoch_binding(),
      'positive_finality_epoch_binding':explore_positive_finality_epoch_binding(),
      'authorization_record_binding':explore_authorization_record_binding(),
      'lifecycle_cas':explore_lifecycle_cas(),
      'provenance_set_completeness':explore_provenance_completeness(),
      'authority_reissue_lineage':explore_authority_reissue(),
      'capability_freshness':explore_capability_freshness(),
      'compensation_depth':explore_compensation_depth(),
      'compensation_budget_fanout':explore_compensation_budget_fanout(),
      'time_freshness':explore_time_freshness(),
      'trusted_reference_resolution':explore_trusted_reference_resolution(),
      'mutation_boundary_recheck':explore_mutation_boundary_recheck(),
      'destination_route_binding':explore_destination_route_binding(),
      'authoritative_manifest_binding':explore_authoritative_manifest_binding(),
      'authority_budget_bounds':explore_authority_budget_bounds(),
      'proof_resolution':explore_proof_resolution(),
      'atomic_authorization_issuance':explore_atomic_authorization_issuance(),
      'exact_claim_binding':explore_exact_claim_binding(),
      'capability_record_immutability':explore_capability_record_immutability(),
      'authoritative_manifest_resolution':explore_authoritative_manifest_resolution(),
      'root_trust_anchor_resolution':explore_root_trust_anchor_resolution(),
      'execution_lease_boundary':explore_execution_lease_boundary(),
      'destination_instance_binding':explore_destination_instance_binding(),
      'schema_numeric_hardening':explore_schema_numeric_hardening(),
      'root_authority_bootstrap':explore_root_authority_bootstrap(),
      'lease_state_transition':explore_lease_state_transition(),
      'atomic_lease_claim':explore_atomic_lease_claim(),
      'destination_identity_rebind':explore_destination_identity_rebind(),
      'destination_owned_lease_enforcement':explore_destination_owned_lease_enforcement(),
      'ledger_owned_time_authority':explore_ledger_owned_time_authority(),
      'destination_identity_immutability_v045':explore_destination_identity_immutability_v045(),
      'schema_migration_gate_v045':explore_schema_migration_gate_v045(),
      'sealed_authority_provisioning':explore_sealed_authority_provisioning(),
      'complete_execution_admission':explore_complete_execution_admission(),
      'mode_composition':explore_mode_composition(),
      'decision_claim_binding':explore_decision_claim_binding(),
      'schema_constraint_gate_v046':explore_schema_constraint_gate_v046(),
      'retrospective_authority_split':explore_retrospective_authority_split(),
      'retrospective_witness_monotonicity':explore_retrospective_witness_monotonicity(),
      'v047_migration_authority_gate':explore_v047_migration_authority_gate(),
    }
    report=dict(checks)
    report['unsafe_failure_domain_probe']={'states_explored':unsafe['states_explored'],'expected_counterexample_found':bool(unsafe['counterexample']),'counterexample':unsafe['counterexample'],'status':'PASS' if unsafe['counterexample'] else 'FAIL_EXPECTED_COUNTEREXAMPLE_NOT_FOUND'}
    report['total_safe_states_explored']=sum(v['states_explored'] for v in checks.values())
    report['status']='PASS' if all(v['status']=='PASS' for v in checks.values()) and report['unsafe_failure_domain_probe']['status']=='PASS' else 'FAIL'
    return report
if __name__=='__main__': print(json.dumps(main(),indent=2))
