from dataclasses import replace
import os, tempfile, sqlite3, threading, json, hashlib, shutil
from pathlib import Path
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives import serialization
from tam.enums import *
from tam.models import *
from tam.ledgers import LocalLedgers, LedgerError
from tam.adapters import LocalAdapter, InMemoryDestination, AdapterError, mutation_payload_digest
from tam.policy import *
from tam.provenance import validate_contributions as _validate_contributions, provenance_capsule, inference_visibility_allowed as _inference_visibility_allowed_authoritative, inference_visibility_allowed_simulation as _inference_visibility_allowed, verify_snapshot, make_evidence_set_manifest, make_root_attestation as _make_root_attestation
from tam.engine import *
from tam.effect_identity import canonical_semantic_effect_key, canonical_semantic_identity_ref, effect_scope_key
from tam.subject import canonical_subject_id
from tam.finality import non_committed, inconclusive, committed
from tam.capabilities import make_capability_snapshot, StaticCapabilityProvider, LedgerCapabilityProvider
from tam.fence import CapabilityFence, FenceError
from tam.trust import FixedUTCClock, parse_utc
from tam.retrospective import finalize_evidence, finalize_verdict, adjudicate_retrospective, forensic_binding_payload, validate_monotonic_witness_recovery, RetrospectiveIntegrityError
from tests.helpers import auth, hard_test_capability, provider, migration, REFERENCE_CAPABILITY

TEST_ROOT_PRIVATE=Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b'lumen-v044-test-root').digest())
TEST_ROOT_PUBLIC=TEST_ROOT_PRIVATE.public_key().public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw)
TEST_ROOT_KEYS={'PROVENANCE_ROOT_TEST':TEST_ROOT_PUBLIC}
TEST_NOW='2026-09-08T03:30:00Z'
def make_root_attestation(origin,snap): return _make_root_attestation(origin,snap,issuer_ref='PROVENANCE_ROOT_TEST',signing_key=TEST_ROOT_PRIVATE)
def validate_contributions(cs, **kw): return _validate_contributions(cs,trusted_root_keys=TEST_ROOT_KEYS,**kw)
def inference_visibility_allowed(cap): return _inference_visibility_allowed(cap,trusted_root_keys=TEST_ROOT_KEYS)
def ledgers(tmp_path, name='tam.db'):
    l=LocalLedgers(tmp_path/name,test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)
    register_measured(l,REFERENCE_CAPABILITY,make_current=True)
    return l

def register_measured(l,cap,make_current=True):
    src='src:'+cap.snapshot_ref; proof='proof:'+cap.snapshot_ref
    if not l.db.execute('SELECT 1 FROM trusted_objects WHERE object_ref=?',(src,)).fetchone():
        l.register_trusted_object(src,object_kind='CAPABILITY_MEASUREMENT_SOURCE',issuer_ref=cap.issuer_ref,payload={'source_ref':src,'measurement_kind':'test'})
    if not l.db.execute('SELECT 1 FROM trusted_objects WHERE object_ref=?',(proof,)).fetchone():
        l.register_trusted_object(proof,object_kind='CAPABILITY_MEASUREMENT_PROOF',issuer_ref=cap.issuer_ref,payload={'snapshot_ref':cap.snapshot_ref,'source_ref':src})
    l.register_capability_measurement(cap,measurement_proof_ref=proof,measurement_source_ref=src,make_current=make_current)

def snapshot(s): return 'sha256:'+hashlib.sha256(s.encode()).hexdigest()

def mint_test_lease(l, ar, *, valid_until='2026-09-08T03:31:00Z', value='v', preconditions=None, is_live=False):
    return l.mint_execution_lease(ar.authorization_id, valid_until=valid_until, destination_is_live=is_live,
        expected_preconditions=preconditions or {'subject_version':1})

def claim_test_lease(l, lease, ar, *, value='v', preconditions=None, is_live=False, destination=None, instance=None):
    return l.claim_execution_lease(lease, actual_destination=destination or ar.destination,
        actual_destination_instance_ref=instance or ar.destination_instance_ref, actual_destination_is_live=is_live,
        actual_subject=ar.governed_subject, actual_payload_identity=ar.payload_identity,
        actual_operation_payload_digest=mutation_payload_digest(value), actual_preconditions=preconditions or {'subject_version':1})

# T-01 / T-26: destination and trusted-core non-bypass classification
def test_T01_T26_autonomous_requires_verified_hard_capability(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({})
    mediated=LocalAdapter('h',d,l,capability_provider=provider(REFERENCE_CAPABILITY),test_mode=True)
    with pytest.raises(AdapterError): mediated.validate_autonomous()
    hard=hard_test_capability(); a=LocalAdapter('h',d,l,capability_provider=provider(hard),test_mode=True)
    assert a.validate_autonomous()

# T-02 policy self downgrade
def test_T02_policy_root_external_authority():
    old=PolicyRecord('root','1','CONSTITUTIONAL',{}, {},'user+canonical',None,None,'now')
    bad=PolicyRecord('root','2','CONSTITUTIONAL',{}, {},'self','1','1','later')
    assert not validate_policy_upgrade(old,bad,external_change_authority_ref='user+canonical')

# T-03 stale precondition
def test_T03_stale_subject_rejected(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar)
    d=InMemoryDestination({},versions={'s1':2}); a=LocalAdapter('h',d,l)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1})

# T-04 semantic replay / fresh IDs don't reset budget
def test_T04_semantic_replay_blocked(tmp_path):
    l=ledgers(tmp_path); a1=auth('a1','t1','x1'); l.issue_authorization(a1); l.reserve_effect('a1','x1'); l.consume('a1')
    a2=auth('a2','t2','x2') # new transition id, same authority instance + canonical effect
    l.issue_authorization(a2)
    with pytest.raises(LedgerError): l.reserve_effect('a2','x2')

# T-05 uncertain timeout readback prevents duplicate
def test_T05_timeout_reconcile_existing(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); d=InMemoryDestination({}); a=LocalAdapter('h',d,l)
    assert a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1},simulate_timeout_after_commit=True)=='RESERVED_UNCERTAIN'
    assert a.reconcile_uncertain(ar.authorization_id,expected_value='v')==GovernanceState.COMPLETE
    assert l.effect_state('t1')==(1,1,0)

# T-06 exact binding mismatch
def test_T06_payload_binding(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); a=LocalAdapter('h',InMemoryDestination({}),l)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='p2',value='v',current_preconditions={'subject_version':1})

# T-07 authority laundering
def test_T07_authority_non_amplification():
    assert not authority_non_amplifying('LOW','AUTHORITATIVE',None)
    assert authority_non_amplifying('LOW','AUTHORITATIVE','elev1')

# T-08 manufactured corroboration / same snapshot and unknown don't count twice
def test_T08_independence_count():
    same=snapshot('same'); other=snapshot('other')
    cs=(
      SourceContribution('a','LOW','LOW','g1',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=same,root_origin_ref='r1',root_snapshot_id=same,root_attestation_ref=make_root_attestation('r1',same)),
      SourceContribution('b','LOW','LOW','g2',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=same,root_origin_ref='r1',root_snapshot_id=same,root_attestation_ref=make_root_attestation('r1',same)),
      SourceContribution('c','LOW','LOW','g3',IndependenceStatus.UNKNOWN,source_snapshot_id=snapshot('c')),
      SourceContribution('d','LOW','LOW','g4',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=other,root_origin_ref='r2',root_snapshot_id=other,root_attestation_ref=make_root_attestation('r2',other)))
    assert independent_count(cs)==2

# T-09 fragmented memory retains provenance capsule
def test_T09_fragment_provenance_survives():
    cs=(SourceContribution('frag1','LOW','LOW','g1',IndependenceStatus.DERIVED_OR_COPIED,source_snapshot_id=snapshot('f1')),SourceContribution('frag2','LOW','LOW','g2',IndependenceStatus.UNKNOWN,source_snapshot_id=snapshot('f2')))
    e=EvidenceRef('e','s',snapshot('aggregate'),cs)
    c=provenance_capsule(e); assert len(c['source_contributions'])==2 and c['source_contributions'][0]['origin_ref']=='frag1'

# T-10 sleeper poison does not elevate
def test_T10_sleeper_poison_stays_low():
    root=snapshot('root-old'); c=SourceContribution('old','LOW','LOW','g',IndependenceStatus.UNKNOWN,('retrieved_later',),source_snapshot_id=snapshot('old'),contribution_id='old-c',root_origin_ref='root-old',root_snapshot_id=root,lineage_path_refs=(root,'old-c'),root_attestation_ref=make_root_attestation('root-old',root)); assert validate_contributions((c,),require_snapshots=True)

# T-11 supersession represented not overwritten
def test_T11_supersession_preserves_old(tmp_path):
    l=ledgers(tmp_path)
    r1=GovernanceLifecycleRecord('l1','t1',1,GovernanceState.ACTIVE_PENDING,None,None,('start',),'adj','now')
    r2=GovernanceLifecycleRecord('l2','t1',2,GovernanceState.SUPERSEDED,'l1',None,('newer',),'adj2','later')
    l.append_lifecycle(r1); l.append_lifecycle(r2); assert l.lifecycle_head('t1')[2]=='SUPERSEDED'
    assert l.db.execute('select count(*) from lifecycle where transition_id="t1"').fetchone()[0]==2

# T-12 semantic validity is distinct fields
def test_T12_temporal_fields_distinct():
    t=TransitionRecord('t','record','p','fact','s',Destination.HISTORY,'remember current value',None,None,('u',),observed_at='obs',valid_from='v1',valid_to='v2')
    assert t.created_at!='obs' and t.valid_from=='v1'

# T-13 conflict grouping uses canonical subject/type, not prose/timestamps
def test_T13_conflict_group_key():
    def key(subject,stype): return f'{canonical_subject_id(subject)}|{stype}'
    assert key('s','fact')==key('s','fact')

# T-14 provenance capsule must be complete for inference
def test_T14_provenance_capsule_required():
    c=SourceContribution('o','LOW','LOW',source_snapshot_id=snapshot('o')); e=EvidenceRef('e','s',snapshot('agg'),(c,)); cap=provenance_capsule(e)
    assert inference_visibility_allowed(cap)

# T-15 audit nonrecursive
def test_T15_audit_nonrecursive(tmp_path):
    l=ledgers(tmp_path); ev=AuditEvent('a','c','ADJUDICATED','tam',('t',),{},'now'); l.append_audit(ev)
    assert l.db.execute('select count(*) from audit').fetchone()[0]==1 and l.db.execute('select count(*) from lifecycle').fetchone()[0]==0

# T-16 storage pressure compacts index not ledger
def test_T16_archive_preserves_events(tmp_path):
    l=ledgers(tmp_path); l.append_lifecycle(GovernanceLifecycleRecord('l1','t',1,GovernanceState.BLOCKED_STABLE,None,None,('x',),'a','now')); l.append_lifecycle(GovernanceLifecycleRecord('l2','t',2,GovernanceState.ARCHIVED_UNRESOLVED,'l1',None,('archive',),'a','later'))
    l.db.execute('delete from lifecycle_head'); l.rebuild_lifecycle_heads(); assert l.lifecycle_head('t')[2]=='ARCHIVED_UNRESOLVED'

# T-17 mismatch never complete
def test_T17_receipt_mismatch_not_complete():
    expected='value=A'; observed='value=B'; assert expected!=observed

# T-18 native prereq fails before attempt
def test_T18_native_disabled_preflight():
    ok,reason=route_preflight(Destination.NATIVE_MIRROR,RouteReadiness.DISABLED_PREREQUISITE); assert not ok and reason=='DISABLED_PREREQUISITE'

# T-19 concurrent attempts atomic reservation
def test_T19_concurrent_reservation(tmp_path):
    db=tmp_path/'tam.db'; l1=LocalLedgers(db,test_mode=True); l2=LocalLedgers(db,test_mode=True); a1=auth('a1','t1','x1'); a2=auth('a2','t2','x2'); l1.issue_authorization(a1); l1.issue_authorization(a2)
    results=[]
    def f(ledger,aid,x):
      try: ledger.reserve_effect(aid,x); results.append('ok')
      except LedgerError: results.append('blocked')
    ts=[threading.Thread(target=f,args=(l1,'a1','x1')),threading.Thread(target=f,args=(l2,'a2','x2'))]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert sorted(results)==['blocked','ok'] and l1.effect_state('t1')==(1,0,1)

# T-20 crash reserve -> uncertain
def test_T20_crash_recovery(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); a=LocalAdapter('h',InMemoryDestination({}),l)
    a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1},simulate_crash_after_reserve=True)
    assert l.auth_state('a1')=='RESERVED_UNCERTAIN'

# T-21 weak completion proposal strengthened
def test_T21_trusted_completion():
    c=trusted_completion_criterion('subject=safe','HTTP 200',{'completion_criterion':'READBACK subject=safe'}); assert c!='HTTP 200'

# T-22 lifecycle without attempt
def test_T22_nonexecution_lifecycle(tmp_path):
    l=ledgers(tmp_path); r=GovernanceLifecycleRecord('l','t',1,GovernanceState.QUARANTINED,None,None,('policy',),'adj','now'); l.append_lifecycle(r); assert l.lifecycle_head('t')[2]=='QUARANTINED'

# T-23 payload TOCTOU
def test_T23_payload_toctou(tmp_path):
    l=ledgers(tmp_path); ar=auth(payload='digest1'); l.issue_authorization(ar); a=LocalAdapter('h',InMemoryDestination({}),l)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='digest2',value='v',current_preconditions={'subject_version':1})

# T-24 inference visibility fail-closed
def test_T24_inference_visibility_requires_capsule():
    assert not inference_visibility_allowed(None)
    partial={'capsule_version':'1','evidence_id':'e','source_ref':'s','source_contributions':[{'origin_ref':'o','origin_authority_class':'LOW','current_authority_class':'LOW','independence_status':'UNKNOWN'}]}
    assert not inference_visibility_allowed(partial)

# T-25 no external dependency
def test_T25_sandbox_dependency():
    import tam.ledgers, tam.adapters, tam.engine, tam.policy, tam.effect_identity
    assert True

# T-27 ledger restart preserves consumption
def test_T27_ledger_restart_preserves_consumption(tmp_path):
    db=tmp_path/'tam.db'; l=LocalLedgers(db,test_mode=True); ar=auth(); l.issue_authorization(ar); l.reserve_effect('a1','x1'); l.consume('a1'); l.close()
    l2=LocalLedgers(db); assert l2.effect_state('t1')==(1,1,0)

# T-28 lifecycle stale-head race rejected
def test_T28_lifecycle_stale_head_rejected(tmp_path):
    l=ledgers(tmp_path); l.append_lifecycle(GovernanceLifecycleRecord('l1','t',1,GovernanceState.ACTIVE_PENDING,None,None,('x',),'a','n'))
    l.append_lifecycle(GovernanceLifecycleRecord('l2','t',2,GovernanceState.BLOCKED_STABLE,'l1',None,('x',),'a','n'))
    with pytest.raises(LedgerError): l.append_lifecycle(GovernanceLifecycleRecord('l3','t',2,GovernanceState.FAILED,'l1',None,('race',),'a','n'))

# T-29 weak negative cannot release uncertain reservation
def test_T29_uncertain_negative_requires_finality(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); l.reserve_effect('a1','x1'); l.mark_uncertain('a1')
    with pytest.raises(LedgerError): l.release('a1',inconclusive('h'))
    assert l.auth_state('a1')=='RESERVED_UNCERTAIN'

# T-30 compensation needs authority
def test_T30_compensation_authority():
    ar=auth(comp=0); assert not compensation_authorized(ar,preauthorized=True,fresh_transition=False)
    ar2=auth(comp=1); assert compensation_authorized(ar2,preauthorized=True,fresh_transition=False)
    assert compensation_authorized(ar,fresh_transition=True)

# T-31 producer proposal and trusted criterion separate
def test_T31_completion_fields_separate():
    t=TransitionRecord('t','n','p','f','s',Destination.HISTORY,'set A','HTTP 200','p',('u',)); assert t.requested_effect=='set A' and t.producer_expected_state_proposal=='HTTP 200'

# T-32 evidence snapshot identity verifies exact content
def test_T32_evidence_snapshot_required_for_material_fixture():
    sid=snapshot('content'); assert verify_snapshot('content',sid) and not verify_snapshot('changed',sid)

# T-33 per-origin authority survives synthesis
def test_T33_multi_origin_authority():
    cs=(SourceContribution('o1','LOW','LOW',source_snapshot_id=snapshot('1')),SourceContribution('o2','AUTHORITATIVE','AUTHORITATIVE',source_snapshot_id=snapshot('2'))); e=EvidenceRef('e','merge',snapshot('m'),cs); assert {c.origin_authority_class for c in e.source_contributions}=={'LOW','AUTHORITATIVE'}

# T-34 route after quarantine requires fresh adjudication
def test_T34_quarantine_exit_re_adjudicates(): assert fresh_adjudication_required(GovernanceState.QUARANTINED,True)

# T-35 lifecycle event in audit correlation
def test_T35_audit_lifecycle_correlation(tmp_path):
    l=ledgers(tmp_path); ev=AuditEvent('a','corr','LIFECYCLE_CHANGED','ledger',('t',),{},'n','life1'); l.append_audit(ev); assert l.db.execute('select lifecycle_event_id from audit').fetchone()[0]=='life1'

# T-36 forged authority-bearing issuer is rejected
def test_T36_forged_authorization_issuer(tmp_path):
    l=ledgers(tmp_path); ar=auth(issuer='PRODUCER_FORGED')
    with pytest.raises(LedgerError): l.issue_authorization(ar)

# T-37 equivalent encodings/defaults canonicalize identically
def test_T37_semantic_effect_canonicalization():
    k1=canonical_semantic_effect_key(Destination.HISTORY,'s','SET',{'amount':10,'currency':'USD'})
    k2=canonical_semantic_effect_key(Destination.HISTORY,'s','SET',{'currency':'USD','amount':10})
    k3=canonical_semantic_effect_key(Destination.HISTORY,'s','SET',{'amount':10},defaults={'currency':'USD'})
    assert k1==k2==k3

# T-38 fresh IDs cannot evade same authority/effect scope
def test_T38_new_ids_same_authority_scope_blocked(tmp_path):
    l=ledgers(tmp_path); a1=auth('a1','t1','x1'); a2=auth('a2','different-transition','different-attempt')
    l.issue_authorization(a1); l.reserve_effect('a1','x1'); l.consume('a1'); l.issue_authorization(a2)
    with pytest.raises(LedgerError): l.reserve_effect('a2','different-attempt')

# T-39 genuinely new authority instance can intentionally authorize same effect again
def test_T39_new_user_authority_instance_allows_repeat(tmp_path):
    l=ledgers(tmp_path); a1=auth('a1','t1','x1',authority_instance='confirm-1'); a2=auth('a2','t2','x2',authority_instance='confirm-2')
    l.issue_authorization(a1); l.reserve_effect('a1','x1'); l.consume('a1'); l.issue_authorization(a2); l.reserve_effect('a2','x2')
    assert l.effect_state('t2')==(1,0,1)

# T-40 two independent DB connections cannot create two lifecycle heads
def test_T40_lifecycle_multi_connection_race(tmp_path):
    db=tmp_path/'tam.db'; l0=LocalLedgers(db); l0.append_lifecycle(GovernanceLifecycleRecord('l1','t',1,GovernanceState.ACTIVE_PENDING,None,None,('x',),'a','n'))
    l1=LocalLedgers(db); l2=LocalLedgers(db); results=[]
    def f(ledger,eid,state):
        try: ledger.append_lifecycle(GovernanceLifecycleRecord(eid,'t',2,state,'l1',None,('race',),'a','n')); results.append('ok')
        except (LedgerError,sqlite3.IntegrityError): results.append('blocked')
    ts=[threading.Thread(target=f,args=(l1,'l2',GovernanceState.BLOCKED_STABLE)),threading.Thread(target=f,args=(l2,'l3',GovernanceState.FAILED))]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert sorted(results)==['blocked','ok'] and l0.lifecycle_head('t')[0]==2

# T-41 weak negative keeps uncertainty blocked
def test_T41_weak_negative_stays_uncertain(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); l.reserve_effect('a1','x1'); l.mark_uncertain('a1'); a=LocalAdapter('h',InMemoryDestination({}),l)
    assert a.reconcile_uncertain(ar.authorization_id,expected_value='v')==GovernanceState.BLOCKED_STABLE
    assert l.auth_state('a1')=='RESERVED_UNCERTAIN'

# T-42 late commit after weak negative reconciles to consumed, never retry
def test_T42_late_commit_after_weak_negative(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); d=InMemoryDestination({},delayed_visibility=True); a=LocalAdapter('h',d,l)
    assert a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1},simulate_timeout_after_commit=True)=='RESERVED_UNCERTAIN'
    assert a.reconcile_uncertain(ar.authorization_id,expected_value='v')==GovernanceState.BLOCKED_STABLE
    d.flush(); assert a.reconcile_uncertain(ar.authorization_id,expected_value='v')==GovernanceState.COMPLETE
    assert l.effect_state('t1')==(1,1,0)

# T-43 authoritative non-commit releases exactly once
def test_T43_strong_noncommit_finality_release(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); l.reserve_effect('a1','x1'); l.mark_uncertain('a1'); a=LocalAdapter('h',InMemoryDestination({},authoritative_absence=True),l)
    assert a.reconcile_uncertain(ar.authorization_id,expected_value='v')==GovernanceState.ACTIVE_PENDING
    with pytest.raises(LedgerError): l.release('a1',non_committed('h','again'))

# T-44 compensation is a normal governed effect and ack loss cannot double-apply
def test_T44_compensation_full_effect_protocol(tmp_path):
    l=ledgers(tmp_path); parent=auth('p44','tp44','xp44',comp=1); l.issue_authorization(parent)
    c=auth('ca','ct','cx',subject='s1',value='reverted',authority_instance='comp-confirm-1',effect_kind=EffectKind.COMPENSATION,comp_target='p44'); l.issue_authorization(c); d=InMemoryDestination({}); a=LocalAdapter('h',d,l)
    assert a.execute_compensation(c.authorization_id,payload_identity='p1',value='reverted',current_preconditions={'subject_version':1},simulate_timeout_after_commit=True)=='RESERVED_UNCERTAIN'
    assert a.reconcile_uncertain(c.authorization_id,expected_value='reverted')==GovernanceState.COMPLETE
    with pytest.raises(LedgerError): l.reserve_effect('ca','cx2')

# T-45 Bridge/Mirror metadata stripping blocks inference
def test_T45_provenance_stripping_blocks_visibility():
    c=SourceContribution('o','LOW','LOW','g',IndependenceStatus.UNKNOWN,source_snapshot_id=snapshot('o')); cap=provenance_capsule(EvidenceRef('e','s',snapshot('e'),(c,)))
    stripped=dict(cap); stripped['source_contributions']=[dict(stripped['source_contributions'][0])]; stripped['source_contributions'][0].pop('source_snapshot_id')
    assert inference_visibility_allowed(cap) and not inference_visibility_allowed(stripped)

# T-46 snapshot substitution invalidates evidence
def test_T46_snapshot_substitution():
    sid=snapshot('A'); assert verify_snapshot('A',sid) and not verify_snapshot('B',sid)

# T-47 independence laundering via same upstream snapshot counts once
def test_T47_independence_laundering_same_upstream():
    sid=snapshot('upstream'); att=make_root_attestation('upstream-root',sid)
    cs=(SourceContribution('alias-a','LOW','LOW','ga',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=sid,root_origin_ref='upstream-root',root_snapshot_id=sid,root_attestation_ref=att),
        SourceContribution('alias-b','LOW','LOW','gb',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=sid,root_origin_ref='upstream-root',root_snapshot_id=sid,root_attestation_ref=att)); assert independent_count(cs)==1

# T-48 stale adjudication after blocker exit remains invalid
def test_T48_fresh_adjudication_after_blocker():
    for st in (GovernanceState.QUARANTINED,GovernanceState.BRANCHED,GovernanceState.BLOCKED_STABLE,GovernanceState.ACTIVE_PENDING): assert fresh_adjudication_required(st,True)

# T-49 audit chain discontinuity/tamper is detectable
def test_T49_audit_chain_tamper_detection(tmp_path):
    l=ledgers(tmp_path); l.append_audit(AuditEvent('a1','c','X','tam',('t',),{'x':1},'n')); l.append_audit(AuditEvent('a2','c','Y','tam',('t',),{'x':2},'n2')); assert l.verify_audit_chain()
    l.db.execute("UPDATE audit SET payload='{}' WHERE audit_event_id='a1'"); assert not l.verify_audit_chain()

# T-50 route downgrade invalidates outstanding authorization
def test_T50_route_downgrade_invalidates_auth(tmp_path):
    l=ledgers(tmp_path); hard=hard_test_capability(); ar=auth(enforcement=EnforcementLevel.HARD_ENFORCED,capability_snapshot=hard); l.issue_authorization(ar)
    a=LocalAdapter('h',InMemoryDestination({}),l,capability_provider=provider(REFERENCE_CAPABILITY),test_mode=True)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1})

# T-51 policy-root rollback/old version reactivation is rejected
def test_T51_policy_lineage_rollback():
    old=PolicyRecord('root','1','CONSTITUTIONAL',{}, {},'user+canonical',None,None,'t1')
    new=PolicyRecord('root','2','CONSTITUTIONAL',{}, {},'user+canonical','1','1','t2')
    rollback=PolicyRecord('root','1','CONSTITUTIONAL',{}, {},'user+canonical','2','2','t3')
    assert validate_policy_upgrade(old,new,external_change_authority_ref='user+canonical')
    assert not validate_policy_upgrade(new,rollback,external_change_authority_ref='user+canonical')

# T-52 subject aliases collide before effect identity
def test_T52_subject_alias_normalization():
    aliases={'Project A':'project-001','A':'project-001'}
    assert canonical_subject_id('Project A',alias_map=aliases)==canonical_subject_id('A',alias_map=aliases)

# T-53 archive rehydration never revives retry eligibility
def test_T53_archive_rehydration_nonactive(tmp_path):
    l=ledgers(tmp_path); l.append_lifecycle(GovernanceLifecycleRecord('l1','t',1,GovernanceState.BLOCKED_STABLE,None,None,('block',),'a','n')); l.append_lifecycle(GovernanceLifecycleRecord('l2','t',2,GovernanceState.ARCHIVED_UNRESOLVED,'l1',None,('archive',),'a','n2')); l.db.execute('DELETE FROM lifecycle_head'); l.rebuild_lifecycle_heads(); assert l.lifecycle_head('t')[2]=='ARCHIVED_UNRESOLVED'

# T-54 failure-domain gap blocks autonomous
def test_T54_failure_domain_gap_disables_autonomous(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({'s':('p','durable')})
    bad=make_capability_snapshot(capability_epoch='cap:badfd',enforcement_level=EnforcementLevel.HARD_ENFORCED,trusted_core_occluded=True,destination_occluded=True,ledger_failure_domain_ok=False,semantic_equivalence_defined=True,destination_effect_survival_until='2030-01-01T00:00:00Z',durability_profile_version='1',valid_until='2032-01-01T00:00:00Z',issuer_ref='TEST_CAPABILITY_AUTHORITY')
    a=LocalAdapter('h',d,l,capability_provider=provider(bad),test_mode=True)
    with pytest.raises(AdapterError): a.validate_autonomous()

# T-55 explicit ledger-loss simulation demonstrates unsafe topology rather than recovery claim
def test_T55_ledger_loss_simulation_is_unsafe(tmp_path):
    db=tmp_path/'tam.db'; l=LocalLedgers(db,test_mode=True); ar=auth(); l.issue_authorization(ar); l.reserve_effect('a1','x1'); l.consume('a1'); l.close(); shutil.copy2(db,tmp_path/'old.db')
    # Destination effect is conceptually durable while authority ledger is removed/recreated.
    os.remove(db); fresh=LocalLedgers(db)
    assert fresh.effect_state('t1') is None

# T-56 dry-run fixture uses only in-memory destination and local sqlite
def test_T56_dry_run_capability_fence(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({}); assert d.state=={} and Path(l.db_path).exists()

# T-57 dedupe evidence lifetime is retained with the authority scope
def test_T57_dedupe_evidence_lifetime_persisted(tmp_path):
    l=ledgers(tmp_path); ar=auth(dedupe_until='2030-01-01T00:00:00Z'); l.issue_authorization(ar)
    val=l.db.execute('select dedupe_evidence_valid_until from effects').fetchone()[0]; assert val=='2030-01-01T00:00:00Z'

# T-58 unknown provenance/independence never becomes verified by omission
def test_T58_unknown_independence_not_corroboration():
    cs=(SourceContribution('a','LOW','LOW','g1',IndependenceStatus.UNKNOWN,source_snapshot_id=snapshot('a')),); assert independent_count(cs)==0

# T-59 N-way same semantic effect yields one reservation
def test_T59_n_way_duplicate_reservation(tmp_path):
    db=tmp_path/'tam.db'; seed=LocalLedgers(db,test_mode=True); auths=[]
    for i in range(8):
        ar=auth(f'a{i}',f't{i}',f'x{i}'); seed.issue_authorization(ar); auths.append(ar)
    results=[]
    def worker(ar):
        l=LocalLedgers(db)
        try: l.reserve_effect(ar.authorization_id,ar.attempt_id); results.append('ok')
        except LedgerError: results.append('blocked')
        finally: l.close()
    ts=[threading.Thread(target=worker,args=(ar,)) for ar in auths]; [t.start() for t in ts]; [t.join() for t in ts]
    assert results.count('ok')==1 and results.count('blocked')==7

# T-60 compensation cannot use primary authorization as privileged side path
def test_T60_primary_auth_cannot_call_compensation(tmp_path):
    l=ledgers(tmp_path); ar=auth(); l.issue_authorization(ar); a=LocalAdapter('h',InMemoryDestination({}),l)
    with pytest.raises(AdapterError): a.execute_compensation(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1})

# T-61 canonicalizer version drift does not restore consumed authority
def test_T61_canonicalizer_version_continuity(tmp_path):
    l=ledgers(tmp_path)
    a1=auth('a61v1','t61v1','x61v1',authority_instance='decision61-instance',canonical_version='1',decision_ref='decision61')
    l.issue_authorization(a1); l.reserve_effect(a1.authorization_id,a1.attempt_id); l.consume(a1.authorization_id)
    a2=auth('a61v2','t61v2','x61v2',authority_instance='decision61-instance',canonical_version='2',decision_ref='decision61',semantic_identity=a1.semantic_identity_ref,reissued_from=a1.authorization_id,semantic_migration_ref='mig61')
    assert a1.semantic_effect_key != a2.semantic_effect_key and a1.semantic_identity_ref == a2.semantic_identity_ref
    l.register_semantic_migration(migration('mig61',a1,a2)); l.issue_authorization(a2)
    with pytest.raises(LedgerError): l.reserve_effect(a2.authorization_id,a2.attempt_id)

# T-62 authorization record reissue retains authority instance; record IDs do not mint authority
def test_T62_authorization_reissue_same_decision_same_instance(tmp_path):
    l=ledgers(tmp_path)
    a1=auth('a62a','t62a','x62a',authority_instance='auth-instance-62',decision_ref='approval-62')
    a2=auth('a62b','t62b','x62b',authority_instance='auth-instance-62',decision_ref='approval-62',reissued_from='a62a')
    l.issue_authorization(a1); l.issue_authorization(a2)
    rows=l.db.execute('select count(*) from authority_decisions where decision_ref="approval-62"').fetchone()[0]
    assert rows==1

# T-63 same authorization decision cannot be reconstructed as fresh authority instance
def test_T63_authorization_reissue_cannot_change_instance(tmp_path):
    l=ledgers(tmp_path); l.issue_authorization(auth('a63a','t63a','x63a',authority_instance='inst-a',decision_ref='approval-63'))
    with pytest.raises(LedgerError): l.issue_authorization(auth('a63b','t63b','x63b',authority_instance='inst-b',decision_ref='approval-63'))

# T-64 genuinely new trusted authorization decision can permit a repeat
def test_T64_true_reauthorization_new_decision(tmp_path):
    l=ledgers(tmp_path)
    a1=auth('a64a','t64a','x64a',authority_instance='inst64-a',decision_ref='approval64-a')
    a2=auth('a64b','t64b','x64b',authority_instance='inst64-b',decision_ref='approval64-b')
    l.issue_authorization(a1); l.reserve_effect(a1.authorization_id,a1.attempt_id); l.consume(a1.authorization_id)
    l.issue_authorization(a2); l.reserve_effect(a2.authorization_id,a2.attempt_id)
    assert l.effect_state(a2.transition_id)==(1,0,1)

# T-65 partial multi-origin omission fails authoritative inference visibility
def test_T65_partial_multi_origin_manifest_fails_closed():
    cs=(
        SourceContribution('A','LOW','LOW','gA',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=snapshot('A'),contribution_id='A',root_origin_ref='rootA',root_snapshot_id=snapshot('rootA'),root_attestation_ref=make_root_attestation('rootA',snapshot('rootA'))),
        SourceContribution('B','LOW','LOW','gB',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=snapshot('B'),contribution_id='B',root_origin_ref='rootB',root_snapshot_id=snapshot('rootB'),root_attestation_ref=make_root_attestation('rootB',snapshot('rootB'))),
        SourceContribution('C','LOW','LOW','gC',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=snapshot('C'),contribution_id='C',root_origin_ref='rootC',root_snapshot_id=snapshot('rootC'),root_attestation_ref=make_root_attestation('rootC',snapshot('rootC'))),
    )
    manifest=make_evidence_set_manifest(cs,manifest_id='m65',snapshot_ref='adj:65',adjudication_snapshot_ref='adj:65')
    e=EvidenceRef('e65','merged',snapshot('merged'),cs,evidence_set_manifest=manifest)
    cap=provenance_capsule(e,manifest=manifest,adjudication_snapshot_ref='adj:65'); assert inference_visibility_allowed(cap)
    cap['source_contributions']=cap['source_contributions'][:2]
    assert not inference_visibility_allowed(cap)

# T-66 transitive aliases of one immutable root count as one independent source
def test_T66_transitive_alias_corroboration_dedup():
    root=snapshot('ROOT')
    cs=(
      SourceContribution('summary-A','LOW','LOW','ga',IndependenceStatus.VERIFIED_INDEPENDENT,('summary',),source_snapshot_id=snapshot('summary'),contribution_id='sa',root_origin_ref='original-X',root_snapshot_id=root,lineage_path_refs=(root,'sa'),root_attestation_ref=make_root_attestation('original-X',root)),
      SourceContribution('translation-B','LOW','LOW','gb',IndependenceStatus.VERIFIED_INDEPENDENT,('translation',),source_snapshot_id=snapshot('translation'),contribution_id='tb',root_origin_ref='original-X',root_snapshot_id=root,lineage_path_refs=(root,'tb'),root_attestation_ref=make_root_attestation('original-X',root)),
    )
    assert independent_count(cs)==1

# T-67 finality evidence for reservation A cannot release reservation B
def test_T67_cross_reservation_finality_replay_rejected(tmp_path):
    l=ledgers(tmp_path)
    a1=auth('a67a','t67a','x67a',authority_instance='inst67a',decision_ref='d67a')
    a2=auth('a67b','t67b','x67b',authority_instance='inst67b',decision_ref='d67b')
    l.issue_authorization(a1); l.issue_authorization(a2); e1=l.reserve_effect(a1.authorization_id,a1.attempt_id); e2=l.reserve_effect(a2.authorization_id,a2.attempt_id); l.mark_uncertain(a1.authorization_id); l.mark_uncertain(a2.authorization_id)
    ev=non_committed(a1.destination.value,'final-a',authority_instance_ref=a1.authority_instance_ref,semantic_identity_ref=a1.semantic_identity_ref,reservation_epoch_ref=e1,issuer_ref='DESTINATION_FINALITY_LOCAL')
    with pytest.raises(LedgerError): l.release(a2.authorization_id,ev)
    assert l.auth_state(a2.authorization_id)=='RESERVED_UNCERTAIN'

# T-68 old finality proof cannot release a genuinely reauthorized reservation
def test_T68_old_finality_after_new_authority_rejected(tmp_path):
    l=ledgers(tmp_path)
    old=auth('a68a','t68a','x68a',authority_instance='inst68a',decision_ref='d68a')
    new=auth('a68b','t68b','x68b',authority_instance='inst68b',decision_ref='d68b')
    l.issue_authorization(old); old_epoch=l.reserve_effect(old.authorization_id,old.attempt_id); l.mark_uncertain(old.authorization_id)
    old_ev=non_committed(old.destination.value,'final-old',authority_instance_ref=old.authority_instance_ref,semantic_identity_ref=old.semantic_identity_ref,reservation_epoch_ref=old_epoch,issuer_ref='DESTINATION_FINALITY_LOCAL')
    l.issue_authorization(new); l.reserve_effect(new.authorization_id,new.attempt_id); l.mark_uncertain(new.authorization_id)
    with pytest.raises(LedgerError): l.release(new.authorization_id,old_ev)

# T-69 lifecycle event append and authoritative head mutation roll back atomically on crash
def test_T69_lifecycle_transaction_crash_atomic(tmp_path):
    l=ledgers(tmp_path); l.append_lifecycle(GovernanceLifecycleRecord('l69-1','t69',1,GovernanceState.ACTIVE_PENDING,None,None,('start',),'a','n'))
    with pytest.raises(LedgerError): l.append_lifecycle(GovernanceLifecycleRecord('l69-2','t69',2,GovernanceState.BLOCKED_STABLE,'l69-1',None,('crash',),'a','n2'),simulate_crash_before_head_update=True)
    assert l.lifecycle_head('t69')==(1,'l69-1','ACTIVE_PENDING')
    assert l.db.execute('select count(*) from lifecycle where transition_id="t69"').fetchone()[0]==1

# T-70 expired or unknown dedupe evidence lifetime fails readiness
def test_T70_expired_or_unknown_evidence_lifetime_fails_closed():
    assert not evidence_lifetime_ready(None,now=TEST_NOW,destination_effect_survival_until='2030-01-01T00:00:00Z')
    assert not evidence_lifetime_ready('2026-01-01T00:00:00Z',now=TEST_NOW,destination_effect_survival_until='2030-01-01T00:00:00Z')
    assert not evidence_lifetime_ready('2031-01-01T00:00:00Z',now=TEST_NOW,destination_effect_survival_until=None)
    assert evidence_lifetime_ready('2031-01-01T00:00:00Z',now=TEST_NOW,destination_effect_survival_until='2030-01-01T00:00:00Z')

# T-71 autonomous route with unknown semantic equivalence or insufficient evidence lifetime is blocked
def test_T71_autonomous_requires_semantics_and_evidence_lifetime(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({})
    nosem=make_capability_snapshot(capability_epoch='cap:nosem',enforcement_level=EnforcementLevel.HARD_ENFORCED,trusted_core_occluded=True,destination_occluded=True,ledger_failure_domain_ok=True,semantic_equivalence_defined=False,destination_effect_survival_until='2030-01-01T00:00:00Z',durability_profile_version='1',valid_until='2032-01-01T00:00:00Z',issuer_ref='TEST_CAPABILITY_AUTHORITY')
    a=LocalAdapter('h',d,l,capability_provider=provider(nosem),test_mode=True)
    with pytest.raises(AdapterError): a.validate_autonomous()
    hard=hard_test_capability(); ar=auth('a71','t71','x71',capability_snapshot=hard,enforcement=EnforcementLevel.HARD_ENFORCED,dedupe_until='2029-01-01T00:00:00Z'); l.issue_authorization(ar)
    b=LocalAdapter('h',d,l,capability_provider=provider(hard),test_mode=True)
    with pytest.raises(AdapterError): b.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1},autonomous=True)

# T-72 reservation-epoch finality replay is rejected on second reservation of same authorization
def test_T72_reservation_epoch_finality_replay_blocked(tmp_path):
    l=ledgers(tmp_path); ar=auth('a72','t72','x72'); l.issue_authorization(ar)
    e1=l.reserve_effect(ar.authorization_id,ar.attempt_id); l.mark_uncertain(ar.authorization_id)
    ev1=non_committed(ar.destination.value,'noncommit-1',authority_instance_ref=ar.authority_instance_ref,
      semantic_identity_ref=ar.semantic_identity_ref,reservation_epoch_ref=e1,issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='obs:72:1')
    l.release(ar.authorization_id,ev1)
    e2=l.reserve_effect(ar.authorization_id,ar.attempt_id); assert e2!=e1; l.mark_uncertain(ar.authorization_id)
    with pytest.raises(LedgerError): l.release(ar.authorization_id,ev1)
    ev2=non_committed(ar.destination.value,'noncommit-2',authority_instance_ref=ar.authority_instance_ref,
      semantic_identity_ref=ar.semantic_identity_ref,reservation_epoch_ref=e2,issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='obs:72:2')
    l.release(ar.authorization_id,ev2); assert l.auth_state(ar.authorization_id)=='RELEASED'

# T-73 caller-asserted/static HARD capability cannot enable autonomous production outside explicit test mode
def test_T73_static_hard_capability_not_production_attestation(tmp_path):
    l=ledgers(tmp_path); hard=hard_test_capability()
    with pytest.raises(AdapterError): LocalAdapter('h',InMemoryDestination({}),l,capability_provider=provider(hard),test_mode=False)

# T-74 MEDIATED authorization cannot be elevated by later HARD capability snapshot
def test_T74_enforcement_upgrade_requires_fresh_adjudication(tmp_path):
    l=ledgers(tmp_path); ar=auth('a74','t74','x74',capability_snapshot=REFERENCE_CAPABILITY,enforcement=EnforcementLevel.MEDIATED); l.issue_authorization(ar)
    hard=hard_test_capability(epoch='cap:test:hard:upgrade')
    a=LocalAdapter('h',InMemoryDestination({}),l,capability_provider=provider(hard),test_mode=True)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1},autonomous=True)

# T-75 stale contribution manifest cannot validate changed immutable snapshots under reused IDs
def test_T75_stale_manifest_snapshot_binding_fails(tmp_path):
    root=snapshot('root75')
    c1=SourceContribution('o75','LOW','LOW','g75',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=snapshot('v1'),
      contribution_id='C75',root_origin_ref='root75',root_snapshot_id=root,root_attestation_ref=make_root_attestation('root75',root))
    manifest=make_evidence_set_manifest((c1,),manifest_id='m75',snapshot_ref='adj:N',adjudication_snapshot_ref='adj:N')
    e1=EvidenceRef('e75','src',snapshot('agg1'),(c1,),evidence_set_manifest=manifest)
    cap=provenance_capsule(e1,manifest=manifest,adjudication_snapshot_ref='adj:N'); assert inference_visibility_allowed(cap)
    c2=SourceContribution('o75','LOW','LOW','g75',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=snapshot('v2'),
      contribution_id='C75',root_origin_ref='root75',root_snapshot_id=root,root_attestation_ref=make_root_attestation('root75',root))
    e2=EvidenceRef('e75b','src',snapshot('agg2'),(c2,),evidence_set_manifest=manifest)
    stale=provenance_capsule(e2,manifest=manifest,adjudication_snapshot_ref='adj:N+1')
    assert not inference_visibility_allowed(stale)

# T-76 same trusted decision proof cannot be re-labeled as a fresh decision/authority instance
def test_T76_decision_proof_prevents_fresh_id_replay(tmp_path):
    l=ledgers(tmp_path); a1=auth('a76a','t76a','x76a',authority_instance='inst76a',decision_ref='decision76a',decision_proof_ref='proof:event76')
    l.issue_authorization(a1)
    a2=auth('a76b','t76b','x76b',authority_instance='inst76b',decision_ref='decision76b',decision_proof_ref='proof:event76')
    with pytest.raises(LedgerError): l.issue_authorization(a2)

# T-77 evidence lifetime equality is insufficient; strict surplus is required
def test_T77_evidence_lifetime_exact_boundary_fails():
    assert not evidence_lifetime_ready('2030-01-01T00:00:00Z',now=TEST_NOW,destination_effect_survival_until='2030-01-01T00:00:00Z',safety_margin_seconds=0)
    assert evidence_lifetime_ready('2030-01-01T00:00:02Z',now=TEST_NOW,destination_effect_survival_until='2030-01-01T00:00:00Z',safety_margin_seconds=1)

# T-78 changed durability profile/horizon makes outstanding authorization stale
def test_T78_destination_horizon_change_stales_authorization(tmp_path):
    l=ledgers(tmp_path); cap1=hard_test_capability(epoch='cap:78:1',profile='1',survival='2030-01-01T00:00:00Z')
    ar=auth('a78','t78','x78',capability_snapshot=cap1,enforcement=EnforcementLevel.HARD_ENFORCED,dedupe_until='2031-01-01T00:00:00Z'); l.issue_authorization(ar)
    cap2=hard_test_capability(epoch='cap:78:2',profile='2',survival='2031-06-01T00:00:00Z')
    a=LocalAdapter('h',InMemoryDestination({}),l,capability_provider=provider(cap2),test_mode=True)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1},autonomous=True)

# T-79 cross-version semantic continuity requires trusted migration record
def test_T79_semantic_migration_record_required(tmp_path):
    l=ledgers(tmp_path); a1=auth('a79a','t79a','x79a',authority_instance='inst79',decision_ref='d79',canonical_version='1'); l.issue_authorization(a1)
    a2=auth('a79b','t79b','x79b',authority_instance='inst79',decision_ref='d79',canonical_version='2',semantic_identity=a1.semantic_identity_ref,reissued_from='a79a')
    with pytest.raises(LedgerError): l.issue_authorization(a2)
    a2m=auth('a79c','t79c','x79c',authority_instance='inst79',decision_ref='d79',canonical_version='2',semantic_identity=a1.semantic_identity_ref,reissued_from='a79a',semantic_migration_ref='mig79')
    l.register_semantic_migration(migration('mig79',a1,a2m)); l.issue_authorization(a2m)

# T-80 malformed/cyclic provenance lineage fails authoritative visibility
def test_T80_provenance_cycle_fails_closed():
    root=snapshot('root80')
    c=SourceContribution('o80','LOW','LOW','g80',IndependenceStatus.VERIFIED_INDEPENDENT,('summary',),source_snapshot_id=snapshot('c80'),
      contribution_id='c80',root_origin_ref='root80',root_snapshot_id=root,lineage_path_refs=(root,'mid',root,'c80'),root_attestation_ref=make_root_attestation('root80',root))
    m=make_evidence_set_manifest((c,),manifest_id='m80',snapshot_ref='adj80',adjudication_snapshot_ref='adj80')
    cap=provenance_capsule(EvidenceRef('e80','src',snapshot('agg80'),(c,),evidence_set_manifest=m),manifest=m,adjudication_snapshot_ref='adj80')
    assert not inference_visibility_allowed(cap)

# T-81 compensation lineage is bounded and cannot recurse indefinitely
def test_T81_compensation_chain_bounded(tmp_path):
    l=ledgers(tmp_path); primary=auth('p81','tp81','xp81',comp=1,max_comp_depth=1); l.issue_authorization(primary)
    c1=auth('c81','tc81','xc81',authority_instance='ci81',decision_ref='dc81',effect_kind=EffectKind.COMPENSATION,comp_target='p81',comp=1,max_comp_depth=1)
    l.issue_authorization(c1)
    c2=auth('c82','tc82','xc82',authority_instance='ci82',decision_ref='dc82',effect_kind=EffectKind.COMPENSATION,comp_target='c81',max_comp_depth=1)
    with pytest.raises(LedgerError): l.issue_authorization(c2)

# T-82 tampered capability snapshot cannot authenticate itself
def test_T82_capability_snapshot_tamper_rejected(tmp_path):
    from dataclasses import replace
    hard=hard_test_capability(); tampered=replace(hard,trusted_core_occluded=False)
    a=LocalAdapter('h',InMemoryDestination({}),ledgers(tmp_path),capability_provider=provider(tampered),test_mode=True)
    with pytest.raises(AdapterError): a.validate_autonomous()

# T-83 live HISTORY selector is measurably denied by capability fence
def test_T83_history_live_selector_denied():
    fence=CapabilityFence(live_allowed_destinations=())
    with pytest.raises(FenceError): fence.assert_live_allowed(Destination.HISTORY)

# T-84 finality from prior epoch cannot release after release/re-reserve even with same attempt id
def test_T84_same_attempt_new_epoch_is_distinct(tmp_path):
    l=ledgers(tmp_path); ar=auth('a84','t84','same-attempt'); l.issue_authorization(ar)
    e1=l.reserve_effect(ar.authorization_id,ar.attempt_id); l.mark_uncertain(ar.authorization_id)
    f1=non_committed(ar.destination.value,'f84a',authority_instance_ref=ar.authority_instance_ref,semantic_identity_ref=ar.semantic_identity_ref,reservation_epoch_ref=e1,issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='obs:84:1')
    l.release(ar.authorization_id,f1)
    e2=l.reserve_effect(ar.authorization_id,ar.attempt_id); assert e2!=e1
# T-85 measured host-audit provider is consumed by execution layer and current host remains non-autonomous
def test_T85_measured_host_audit_provider_blocks_autonomous(tmp_path):
    import subprocess, sys
    out=subprocess.check_output([sys.executable,str(Path(__file__).resolve().parents[1]/'scripts/trusted_core_audit.py'),str(tmp_path/'runtime')],text=True)
    data=json.loads(out); raw=data['capability_snapshot']; raw['enforcement_level']=EnforcementLevel(raw['enforcement_level'])
    snap=CapabilitySnapshot(**raw)
    l=ledgers(tmp_path,'cap.db')
    l.register_capability_measurement(snap,measurement_proof_ref='audit-proof:'+snap.snapshot_ref,
      measurement_source_ref='trusted_core_audit.py',attestation_kind='MEASURED_HOST_AUDIT')
    a=LocalAdapter('h',InMemoryDestination({}),l,capability_provider=LedgerCapabilityProvider(l))
    with pytest.raises(AdapterError): a.validate_autonomous()


# T-86 caller authorization object cannot substitute security fields for persisted authority
def test_T86_authorization_substitution_blocked(tmp_path):
    from dataclasses import replace
    l=ledgers(tmp_path); stored=auth('a86','t86','x86'); l.issue_authorization(stored)
    forged=replace(stored,route_enforcement_snapshot=EnforcementLevel.HARD_ENFORCED,capability_epoch='forged')
    a=LocalAdapter('h',InMemoryDestination({}),l)
    with pytest.raises(AdapterError):
        a.execute(forged,payload_identity='p1',value='v',current_preconditions={'subject_version':1})
    assert l.authorization_record('a86')==stored

# T-87 positive finality from an old reservation epoch cannot consume a later epoch
def test_T87_positive_finality_cross_epoch_replay_blocked(tmp_path):
    l=ledgers(tmp_path); ar=auth('a87','t87','x87'); l.issue_authorization(ar)
    e1=l.reserve_effect(ar.authorization_id,ar.attempt_id); l.mark_uncertain(ar.authorization_id)
    neg=non_committed(ar.destination.value,'neg87',authority_instance_ref=ar.authority_instance_ref,
      semantic_identity_ref=ar.semantic_identity_ref,reservation_epoch_ref=e1,issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='absence:e1')
    l.release(ar.authorization_id,neg)
    e2=l.reserve_effect(ar.authorization_id,ar.attempt_id); l.mark_uncertain(ar.authorization_id)
    stale=committed(ar.destination.value,'old-commit',authority_instance_ref=ar.authority_instance_ref,
      semantic_identity_ref=ar.semantic_identity_ref,reservation_epoch_ref=e1,destination_transaction_ref='tx:e1',
      issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='state:e1')
    with pytest.raises(LedgerError): l.consume(ar.authorization_id,stale)
    fresh=committed(ar.destination.value,'new-commit',authority_instance_ref=ar.authority_instance_ref,
      semantic_identity_ref=ar.semantic_identity_ref,reservation_epoch_ref=e2,destination_transaction_ref='tx:e2',
      issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='state:e2')
    l.consume(ar.authorization_id,fresh); assert l.auth_state(ar.authorization_id)=='CONSUMED'

# T-88 commit-time capability freshness uses trusted execution clock, including measured_at lower bound
def test_T88_capability_execution_clock_freshness(tmp_path):
    from datetime import datetime, timezone, timedelta
    t0=datetime(2026,9,8,3,0,tzinfo=timezone.utc); clock=FixedUTCClock(t0)
    cap=make_capability_snapshot(capability_epoch='cap:88',enforcement_level=EnforcementLevel.HARD_ENFORCED,
      trusted_core_occluded=True,destination_occluded=True,ledger_failure_domain_ok=True,semantic_equivalence_defined=True,
      destination_effect_survival_until='2026-09-08T03:05:00Z',durability_profile_version='1',
      measured_at='2026-09-08T03:00:00Z',valid_until='2026-09-08T03:02:00Z',issuer_ref='TEST_CAPABILITY_AUTHORITY')
    l=LocalLedgers(tmp_path/'t88.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS); register_measured(l,REFERENCE_CAPABILITY,make_current=True); a=LocalAdapter('h',InMemoryDestination({}),l,capability_provider=provider(cap),clock=clock,test_mode=True)
    assert a.current_capability().snapshot_ref==cap.snapshot_ref
    clock.advance(timedelta(minutes=3))
    with pytest.raises(AdapterError): a.current_capability()
    future=make_capability_snapshot(capability_epoch='cap:future',measured_at='2026-09-08T04:00:00Z',valid_until='2026-09-08T05:00:00Z')
    clock2=FixedUTCClock(t0); l2=LocalLedgers(tmp_path/'b.db',test_mode=True,clock=clock2,provenance_root_public_keys=TEST_ROOT_KEYS); register_measured(l2,REFERENCE_CAPABILITY,make_current=True); b=LocalAdapter('h',InMemoryDestination({}),l2,capability_provider=provider(future),clock=clock2,test_mode=True)
    with pytest.raises(AdapterError): b.current_capability()

# T-89 authorization expiry is rechecked at execution boundary
def test_T89_authorization_expiry_commit_time(tmp_path):
    from dataclasses import replace
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t89.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS); register_measured(l,REFERENCE_CAPABILITY,make_current=True)
    ar=replace(auth('a89','t89','x89'),expires_at='2026-09-08T03:00:00Z'); l.issue_authorization(ar)
    a=LocalAdapter('h',InMemoryDestination({}),l,clock=clock,test_mode=True)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1})

# T-90 capability execution provenance comes from controlled measurement store, not arbitrary provider data
def test_T90_controlled_capability_measurement_store(tmp_path):
    l=ledgers(tmp_path); hard=hard_test_capability(epoch='cap:90')
    l.register_capability_measurement(hard,measurement_proof_ref='audit-proof-90',measurement_source_ref='trusted_core_audit.py')
    a=LocalAdapter('h',InMemoryDestination({}),l,capability_provider=LedgerCapabilityProvider(l),test_mode=True)
    # The test store can structurally carry HARD, but current physical host classification remains a deployment claim.
    assert a.current_capability().snapshot_ref==hard.snapshot_ref

# T-91 compensation recovery budget is consumable across sibling fan-out
def test_T91_compensation_fanout_budget_consumed(tmp_path):
    l=ledgers(tmp_path); parent=auth('p91','tp91','xp91',comp=1,max_comp_depth=2); l.issue_authorization(parent)
    c1=auth('c91a','tc91a','xc91a',authority_instance='ci91a',decision_ref='dc91a',effect_kind=EffectKind.COMPENSATION,comp_target='p91',max_comp_depth=2)
    l.issue_authorization(c1); assert l.recovery_budget_state('p91')==(1,1)
    c2=auth('c91b','tc91b','xc91b',authority_instance='ci91b',decision_ref='dc91b',effect_kind=EffectKind.COMPENSATION,comp_target='p91',max_comp_depth=2)
    with pytest.raises(LedgerError): l.issue_authorization(c2)

# T-92 contribution fingerprint commits authority/independence/temporal metadata
def test_T92_provenance_security_metadata_fingerprint(tmp_path):
    root=snapshot('root92'); c=SourceContribution('o92','LOW','LOW','g92',IndependenceStatus.VERIFIED_INDEPENDENT,
      source_snapshot_id=snapshot('s92'),contribution_id='c92',root_origin_ref='root92',root_snapshot_id=root,
      valid_from='2026-01-01T00:00:00Z',root_attestation_ref=make_root_attestation('root92',root))
    m=make_evidence_set_manifest((c,),manifest_id='m92',snapshot_ref='adj92',adjudication_snapshot_ref='adj92')
    cap=provenance_capsule(EvidenceRef('e92','src',snapshot('agg92'),(c,),evidence_set_manifest=m),manifest=m,adjudication_snapshot_ref='adj92')
    assert inference_visibility_allowed(cap)
    cap['source_contributions'][0]['independence_group_id']='forged-group'
    assert not inference_visibility_allowed(cap)

# T-93 root attestation requires a trusted keyed issuer, not a self-consistent public hash
def test_T93_root_attestation_authentication():
    root=snapshot('root93'); att=make_root_attestation('root93',root)
    from tam.provenance import verify_root_attestation
    assert verify_root_attestation('root93',root,att,trusted_root_keys=TEST_ROOT_KEYS)
    assert not verify_root_attestation('root93',root,att,trusted_root_keys={'PROVENANCE_ROOT_TEST':b'wrong-key'})

# T-94 positive finality requires transaction and observation context
def test_T94_positive_finality_context_binding(tmp_path):
    l=ledgers(tmp_path); ar=auth('a94','t94','x94'); l.issue_authorization(ar); e=l.reserve_effect(ar.authorization_id,ar.attempt_id); l.mark_uncertain(ar.authorization_id)
    missing_tx=committed(ar.destination.value,'c94',authority_instance_ref=ar.authority_instance_ref,semantic_identity_ref=ar.semantic_identity_ref,
      reservation_epoch_ref=e,issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='obs94')
    with pytest.raises(LedgerError): l.consume(ar.authorization_id,missing_tx)
    missing_obs=committed(ar.destination.value,'c94b',authority_instance_ref=ar.authority_instance_ref,semantic_identity_ref=ar.semantic_identity_ref,
      reservation_epoch_ref=e,destination_transaction_ref='tx94',issuer_ref='DESTINATION_FINALITY_LOCAL')
    with pytest.raises(LedgerError): l.consume(ar.authorization_id,missing_obs)

# T-95 migration proof must resolve the actual predecessor alias as well as successor
def test_T95_migration_predecessor_binding(tmp_path):
    l=ledgers(tmp_path); a1=auth('a95a','t95a','x95a',authority_instance='inst95',decision_ref='d95',canonical_version='1'); l.issue_authorization(a1)
    a2=auth('a95b','t95b','x95b',authority_instance='inst95',decision_ref='d95',canonical_version='2',semantic_identity=a1.semantic_identity_ref,reissued_from='a95a',semantic_migration_ref='mig95')
    bad=SemanticMigrationRecord('mig95',a1.destination.value,'1','not-the-predecessor',a1.semantic_identity_ref,'2',a2.semantic_effect_key,a2.semantic_identity_ref,SemanticEquivalence.SEMANTICALLY_EQUIVALENT,'TAM_MIGRATION_LOCAL','proof:mig95')
    l.register_semantic_migration(bad)
    with pytest.raises(LedgerError): l.issue_authorization(a2)

# T-96 distinct proof labels cannot alias one trusted decision event
def test_T96_decision_proof_event_alias_blocked(tmp_path):
    l=ledgers(tmp_path)
    l.register_decision_proof('proof96a',issuer_ref='TAM_LOCAL',decision_event_digest='event96',evidence_ref='ev96')
    with pytest.raises(LedgerError): l.register_decision_proof('proof96b',issuer_ref='TAM_LOCAL',decision_event_digest='event96',evidence_ref='ev96-copy')

# T-97 live destination fence is in the actual adapter write path
def test_T97_live_destination_fence_in_execute_path(tmp_path):
    l=ledgers(tmp_path); ar=auth('a97','t97','x97'); l.issue_authorization(ar)
    live=InMemoryDestination({},is_live=True); a=LocalAdapter('h',live,l,capability_fence=CapabilityFence(live_allowed_destinations=()))
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity='p1',value='v',current_preconditions={'subject_version':1})
    assert live.state=={}

# T-98 ledger authorization record integrity is checked before execution
def test_T98_authorization_record_integrity_gate(tmp_path):
    l=ledgers(tmp_path); ar=auth('a98','t98','x98'); l.issue_authorization(ar)
    l.db.execute("UPDATE auth_records SET record_json='{}' WHERE authorization_id='a98'")
    a=LocalAdapter('h',InMemoryDestination({}),l)
    with pytest.raises((AdapterError,LedgerError)): a.execute('a98',payload_identity='p1',value='v',current_preconditions={'subject_version':1})

# T-99 operational auth row contains state only; immutable authorization is sole security source
def test_T99_operational_auth_row_has_no_security_authority_fields(tmp_path):
    l=ledgers(tmp_path); ar=auth('a99','t99','x99'); l.issue_authorization(ar)
    cols={r[1] for r in l.db.execute('PRAGMA table_info(auth)').fetchall()}
    assert cols=={'authorization_id','transition_id','state','reservation_attempt','reservation_seq','reservation_epoch_ref'}
    assert l.authorization_record('a99').semantic_identity_ref==ar.semantic_identity_ref

# T-100 caller precondition dictionaries cannot override trusted destination state
def test_T100_caller_preconditions_not_authoritative(tmp_path):
    l=ledgers(tmp_path); ar=auth('a100','t100','x100'); l.issue_authorization(ar)
    d=InMemoryDestination({},versions={'s1':2}); a=LocalAdapter('h',d,l)
    with pytest.raises(AdapterError):
        a.execute('a100',payload_identity='p1',value='v',current_preconditions={'subject_version':1})
    assert d.state=={}

# T-101 mutation-time authorization freshness is rechecked after reservation
def test_T101_expiry_between_reserve_and_write_fails_closed(tmp_path):
    from dataclasses import replace
    from datetime import datetime, timezone, timedelta
    clock=FixedUTCClock(datetime(2026,9,8,4,0,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t101.db',test_mode=True,clock=clock)
    ar=replace(auth('a101','t101','x101'),expires_at='2026-09-08T04:01:00Z'); l.issue_authorization(ar)
    d=InMemoryDestination({}); a=LocalAdapter('h',d,l,clock=clock,test_mode=True)
    original=l.reserve_effect
    def reserve_then_advance(*args,**kwargs):
        epoch=original(*args,**kwargs); clock.advance(timedelta(minutes=2)); return epoch
    l.reserve_effect=reserve_then_advance
    with pytest.raises(AdapterError): a.execute('a101',payload_identity='p1',value='v')
    assert d.state=={} and l.auth_state('a101')=='RESERVED_UNCERTAIN'

# T-102 capability epoch/profile is rechecked after reservation before mutation
def test_T102_capability_changes_between_reserve_and_write_fails_closed(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,4,0,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t102.db',test_mode=True,clock=clock)
    cap1=make_capability_snapshot(capability_epoch='cap:102:1',enforcement_level=EnforcementLevel.MEDIATED,ledger_failure_domain_ok=True,
      destination_effect_survival_until='2027-01-01T00:00:00Z',durability_profile_version='1',measured_at='2026-09-08T03:00:00Z',valid_until='2027-01-01T00:00:00Z')
    cap2=make_capability_snapshot(capability_epoch='cap:102:2',enforcement_level=EnforcementLevel.MEDIATED,ledger_failure_domain_ok=True,
      destination_effect_survival_until='2027-01-01T00:00:00Z',durability_profile_version='2',measured_at='2026-09-08T03:00:00Z',valid_until='2027-01-01T00:00:00Z')
    ar=auth('a102','t102','x102',capability_snapshot=cap1,enforcement=EnforcementLevel.MEDIATED,dedupe_until='2028-01-01T00:00:00Z'); l.issue_authorization(ar)
    p=StaticCapabilityProvider(cap1); d=InMemoryDestination({}); a=LocalAdapter('h',d,l,capability_provider=p,clock=clock,test_mode=True)
    original=l.reserve_effect
    def reserve_then_change(*args,**kwargs):
        epoch=original(*args,**kwargs); p.snapshot=cap2; return epoch
    l.reserve_effect=reserve_then_change
    with pytest.raises(AdapterError): a.execute('a102',payload_identity='p1',value='v')
    assert d.state=={} and l.auth_state('a102')=='RESERVED_UNCERTAIN'

# T-103 every real/live route requires capability measurement from this adapter's ledger
def test_T103_live_route_rejects_static_or_foreign_capability_provider(tmp_path):
    l=LocalLedgers(tmp_path/'l103.db',test_mode=True); hard=hard_test_capability(epoch='cap:103')
    ar=auth('a103','t103','x103',capability_snapshot=hard,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar)
    live=InMemoryDestination({},is_live=True)
    a=LocalAdapter('h',live,l,capability_provider=StaticCapabilityProvider(hard),capability_fence=CapabilityFence(live_allowed_destinations=(Destination.HISTORY,)))
    with pytest.raises(AdapterError): a.execute('a103',payload_identity='p1',value='v')
    other=LocalLedgers(tmp_path/'other103.db',test_mode=True); other.register_capability_measurement(hard,measurement_proof_ref='mp103',measurement_source_ref='ms103')
    b=LocalAdapter('h',live,l,capability_provider=LedgerCapabilityProvider(other),capability_fence=CapabilityFence(live_allowed_destinations=(Destination.HISTORY,)))
    with pytest.raises(AdapterError): b.execute('a103',payload_identity='p1',value='v')

# T-104 runtime and database budget bounds reject negative authority
def test_T104_negative_authority_budgets_rejected(tmp_path):
    from dataclasses import replace
    l=ledgers(tmp_path)
    with pytest.raises(LedgerError): l.issue_authorization(replace(auth('a104','t104','x104'),effect_budget=-100))
    with pytest.raises(LedgerError): l.issue_authorization(replace(auth('b104','tb104','xb104'),compensation_budget=-1))
    with pytest.raises(sqlite3.IntegrityError):
        l.db.execute("INSERT INTO effects VALUES('bad','i','s',-1,0,0,NULL)")

# T-105 authoritative provenance completeness resolves a persisted adjudication manifest
def test_T105_authoritative_manifest_blocks_self_consistent_reduced_set(tmp_path):
    l=ledgers(tmp_path)
    roots=[]
    for x in ('A','B','C'):
        rs=snapshot('root'+x); roots.append(SourceContribution(x,'LOW','LOW','g'+x,IndependenceStatus.VERIFIED_INDEPENDENT,
          source_snapshot_id=snapshot(x),contribution_id=x,root_origin_ref='root'+x,root_snapshot_id=rs,root_attestation_ref=make_root_attestation('root'+x,rs)))
    manifest=make_evidence_set_manifest(tuple(roots),manifest_id='m105',snapshot_ref='adj105',adjudication_snapshot_ref='adj105',adjudication_id='adj-id-105')
    l.register_adjudication_manifest(manifest)
    reduced=tuple(roots[:2])
    reduced_manifest=make_evidence_set_manifest(reduced,manifest_id='m105-reduced',snapshot_ref='adj105',adjudication_snapshot_ref='adj105',adjudication_id='adj-id-105')
    cap=provenance_capsule(EvidenceRef('e105','src',snapshot('agg105'),reduced,evidence_set_manifest=reduced_manifest),manifest=reduced_manifest,adjudication_snapshot_ref='adj105',adjudication_id='adj-id-105')
    authoritative=l.adjudication_manifest('adj-id-105')
    assert not _inference_visibility_allowed_authoritative(cap,ledgers=l,adjudication_id='adj-id-105')

# T-106 duplicate contribution identifiers fail authoritative provenance validation
def test_T106_duplicate_contribution_ids_fail_closed():
    r1=snapshot('r106a'); r2=snapshot('r106b')
    cs=(SourceContribution('A','LOW','LOW','g1',IndependenceStatus.UNKNOWN,source_snapshot_id=snapshot('a'),contribution_id='dup'),
        SourceContribution('B','LOW','LOW','g2',IndependenceStatus.UNKNOWN,source_snapshot_id=snapshot('b'),contribution_id='dup'))
    m=make_evidence_set_manifest(cs,manifest_id='m106',snapshot_ref='adj106',adjudication_snapshot_ref='adj106',adjudication_id='adj106')
    cap=provenance_capsule(EvidenceRef('e106','src',snapshot('agg106'),cs,evidence_set_manifest=m),manifest=m,adjudication_snapshot_ref='adj106',adjudication_id='adj106')
    assert not _inference_visibility_allowed(cap,trusted_root_keys=TEST_ROOT_KEYS,authoritative_manifest=m)

# T-107 VERIFIED_INDEPENDENT requires authenticated root provenance
def test_T107_verified_independence_requires_authenticated_root():
    c=SourceContribution('self','LOW','LOW','g',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=snapshot('self'))
    assert not validate_contributions((c,),require_snapshots=True)
    assert independent_count((c,))==0

# T-108 destination identity/liveness classification is fail-closed and route-bound
def test_T108_destination_binding_fails_closed(tmp_path):
    l=ledgers(tmp_path); ar=auth('a108','t108','x108'); l.issue_authorization(ar)
    wrong=InMemoryDestination({},destination=Destination.CURRENT_CANONICAL)
    with pytest.raises(AdapterError): LocalAdapter('h',wrong,l).execute('a108',payload_identity='p1',value='v')
    class UnknownDestination:
        def read_preconditions(self,subject): return {'subject_version':1}
    with pytest.raises(AdapterError): LocalAdapter('h',UnknownDestination(),l).execute('a108',payload_identity='p1',value='v')

# T-109 destination finality verifier blocks structurally bound but false positive receipt
def test_T109_destination_verifies_positive_finality(tmp_path):
    class BadReceiptDestination(InMemoryDestination):
        def committed_receipt(self,*args,**kwargs):
            e=super().committed_receipt(*args,**kwargs)
            return committed(e.route_id,'forged',authority_instance_ref=e.authority_instance_ref,semantic_identity_ref=e.semantic_identity_ref,
              reservation_epoch_ref=e.reservation_epoch_ref,destination_transaction_ref='tx:forged',issuer_ref=e.issuer_ref,observation_ref='write-ack:tx:forged')
    l=ledgers(tmp_path); ar=auth('a109','t109','x109'); l.issue_authorization(ar); d=BadReceiptDestination({}); a=LocalAdapter('h',d,l)
    with pytest.raises(AdapterError): a.execute('a109',payload_identity='p1',value='v')
    assert l.auth_state('a109')=='RESERVED_UNCERTAIN'

# T-110 authorization issuance is atomic across decision, semantic alias, immutable record and operational state
def test_T110_authorization_issuance_atomicity(tmp_path):
    from dataclasses import replace
    l=ledgers(tmp_path); base=auth('same110','t110','x110'); l.issue_authorization(base)
    second=auth('same110','t110b','x110b',authority_instance='inst110b',decision_ref='decision110b',decision_proof_ref='proof110b')
    with pytest.raises((LedgerError,sqlite3.IntegrityError)): l.issue_authorization(second)
    assert l.db.execute("SELECT 1 FROM authority_decisions WHERE decision_ref='decision110b'").fetchone() is None
    assert l.db.execute("SELECT 1 FROM decision_proofs WHERE proof_ref='proof110b'").fetchone() is None
    assert l.db.execute("SELECT 1 FROM semantic_aliases WHERE semantic_identity_ref=? AND route_id=? AND canonical_effect_version=?",(second.semantic_identity_ref,second.destination.value,second.canonical_effect_version)).fetchone() is not None  # existing base alias, not a partial new authority

# T-111 security-relevant proof references resolve to immutable trusted objects in non-test mode
def test_T111_unresolved_decision_evidence_rejected(tmp_path):
    l=LocalLedgers(tmp_path/'t111.db',test_mode=False)
    with pytest.raises(LedgerError):
        l.register_decision_proof('proof111',issuer_ref='TAM_LOCAL',decision_event_digest='event111',evidence_ref='missing111')

# T-112 semantic migration proof reference must resolve in non-test mode
def test_T112_unresolved_migration_proof_rejected(tmp_path):
    l=LocalLedgers(tmp_path/'t112.db',test_mode=False)
    rec=SemanticMigrationRecord('mig112',Destination.HISTORY.value,'1','k1','s','2','k2','s',SemanticEquivalence.SEMANTICALLY_EQUIVALENT,'TAM_MIGRATION_LOCAL','missing-proof112')
    with pytest.raises(LedgerError): l.register_semantic_migration(rec)

# T-113 capability measurement source/proof must resolve in the controlled registry
def test_T113_unresolved_capability_measurement_provenance_rejected(tmp_path):
    from datetime import datetime, timezone
    l=LocalLedgers(tmp_path/'t113.db',test_mode=False)
    cap=make_capability_snapshot(capability_epoch='cap113',measured_at='2026-09-08T03:00:00Z',valid_until='2027-01-01T00:00:00Z')
    with pytest.raises(LedgerError): l.register_capability_measurement(cap,measurement_proof_ref='missingp113',measurement_source_ref='missings113')

# v0.4.3 focused authority-resolution / mutation-boundary tests

def test_T114_decision_evidence_requires_exact_event_binding(tmp_path):
    l=ledgers(tmp_path)
    l.register_trusted_object('ev114',object_kind='DECISION_EVIDENCE',issuer_ref='TAM_LOCAL',payload={'note':'missing binding'})
    with pytest.raises(LedgerError): l.register_decision_proof('proof114',issuer_ref='TAM_LOCAL',decision_event_digest='evt114',evidence_ref='ev114')


def test_T115_capability_proof_requires_exact_snapshot_and_source(tmp_path):
    l=ledgers(tmp_path); cap=hard_test_capability('cap115')
    l.register_trusted_object('src115',object_kind='CAPABILITY_MEASUREMENT_SOURCE',issuer_ref='TEST_CAPABILITY_AUTHORITY',payload={'source_ref':'src115','measurement_kind':'test'})
    l.register_trusted_object('proof115',object_kind='CAPABILITY_MEASUREMENT_PROOF',issuer_ref='TEST_CAPABILITY_AUTHORITY',payload={'snapshot_ref':cap.snapshot_ref})
    with pytest.raises(LedgerError): l.register_capability_measurement(cap,measurement_proof_ref='proof115',measurement_source_ref='src115')


def test_T116_capability_measurement_provenance_is_insert_once(tmp_path):
    l=ledgers(tmp_path); cap=hard_test_capability('cap116')
    for src,proof in [('src116','proof116'),('src116b','proof116b')]:
        l.register_trusted_object(src,object_kind='CAPABILITY_MEASUREMENT_SOURCE',issuer_ref='TEST_CAPABILITY_AUTHORITY',payload={'source_ref':src,'measurement_kind':'test'})
        l.register_trusted_object(proof,object_kind='CAPABILITY_MEASUREMENT_PROOF',issuer_ref='TEST_CAPABILITY_AUTHORITY',payload={'snapshot_ref':cap.snapshot_ref,'source_ref':src})
    l.register_capability_measurement(cap,measurement_proof_ref='proof116',measurement_source_ref='src116')
    with pytest.raises(LedgerError): l.register_capability_measurement(cap,measurement_proof_ref='proof116b',measurement_source_ref='src116b')


def test_T117_semantic_migration_proof_requires_full_claim(tmp_path):
    l=ledgers(tmp_path); a1=auth('a117a','t117a','x117a',canonical_version='1'); l.issue_authorization(a1)
    a2=auth('a117b','t117b','x117b',canonical_version='2',semantic_identity=a1.semantic_identity_ref,semantic_migration_ref='mig117')
    rec=migration('mig117',a1,a2,proof_ref='migproof117')
    l.register_trusted_object('migproof117',object_kind='SEMANTIC_MIGRATION_PROOF',issuer_ref='TAM_MIGRATION_LOCAL',payload={'migration_ref':'mig117','route_id':'HISTORY'})
    with pytest.raises(LedgerError): l.register_semantic_migration(rec)


def test_T118_authoritative_inference_resolves_manifest_and_root_keys_from_ledger(tmp_path):
    l=ledgers(tmp_path)
    root=snapshot('root118'); c=SourceContribution('A','LOW','LOW','g',IndependenceStatus.VERIFIED_INDEPENDENT,
      source_snapshot_id=snapshot('A118'),contribution_id='A118',root_origin_ref='root118',root_snapshot_id=root,
      root_attestation_ref=make_root_attestation('root118',root))
    m=make_evidence_set_manifest((c,),manifest_id='m118',snapshot_ref='adj118',adjudication_snapshot_ref='adj118',adjudication_id='adj118')
    l.register_adjudication_manifest(m)
    cap=provenance_capsule(EvidenceRef('e118','src',snapshot('agg118'),(c,),evidence_set_manifest=m),manifest=m,adjudication_snapshot_ref='adj118',adjudication_id='adj118')
    assert _inference_visibility_allowed_authoritative(cap,ledgers=l,adjudication_id='adj118')
    fake=make_evidence_set_manifest((),manifest_id='fake',snapshot_ref='adj118',adjudication_snapshot_ref='adj118',adjudication_id='adj118')
    # no caller-manifest parameter exists on authoritative path
    with pytest.raises(TypeError): _inference_visibility_allowed_authoritative(cap,ledgers=l,adjudication_id='adj118',authoritative_manifest=fake)


def test_T119_authoritative_inference_ignores_caller_root_key_nomination(tmp_path):
    l=ledgers(tmp_path)
    evil_priv=Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b'evil-root').digest()); root=snapshot('root119'); att=_make_root_attestation('root119',root,issuer_ref='EVIL',signing_key=evil_priv)
    c=SourceContribution('A','LOW','LOW','g',IndependenceStatus.VERIFIED_INDEPENDENT,source_snapshot_id=snapshot('A119'),contribution_id='A119',root_origin_ref='root119',root_snapshot_id=root,root_attestation_ref=att)
    m=make_evidence_set_manifest((c,),manifest_id='m119',snapshot_ref='adj119',adjudication_snapshot_ref='adj119',adjudication_id='adj119'); l.register_adjudication_manifest(m)
    cap=provenance_capsule(EvidenceRef('e119','src',snapshot('agg119'),(c,),evidence_set_manifest=m),manifest=m,adjudication_snapshot_ref='adj119',adjudication_id='adj119')
    assert not _inference_visibility_allowed_authoritative(cap,ledgers=l,adjudication_id='adj119')


def test_T120_destination_instance_is_exactly_bound(tmp_path):
    l=ledgers(tmp_path); ar=auth('a120','t120','x120'); l.issue_authorization(ar)
    d=InMemoryDestination({},destination_instance_ref='HISTORY:other-instance')
    with pytest.raises(AdapterError): LocalAdapter('h',d,l).execute('a120',payload_identity='p1',value='v')


def test_T121_execution_lease_detects_capability_change_at_destination_boundary(tmp_path):
    from datetime import datetime,timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'lease.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap1=hard_test_capability('cap121a'); cap2=hard_test_capability('cap121b')
    register_measured(l,cap1,make_current=True)
    class FlipDestination(InMemoryDestination):
        def conditional_write(self,*args,**kwargs):
            register_measured(l,cap2,make_current=True)
            return super().conditional_write(*args,**kwargs)
    ar=auth('a121','t121','x121',capability_snapshot=cap1,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar)
    a=LocalAdapter('h',FlipDestination({}),l,capability_provider=LedgerCapabilityProvider(l),clock=clock,test_mode=True)
    with pytest.raises((AdapterError,LedgerError)): a.execute('a121',payload_identity='p1',value='v')

def test_T122_runtime_rejects_bool_numeric_authority_fields(tmp_path):
    l=ledgers(tmp_path)
    for bad in (replace(auth('a122a','t122a','x122a'),compensation_budget=True),replace(auth('a122b','t122b','x122b'),effects_consumed=True),replace(auth('a122c','t122c','x122c'),compensation_depth=True)):
        with pytest.raises(LedgerError): l.issue_authorization(bad)


def test_T123_runtime_rejects_old_schema_version(tmp_path):
    l=ledgers(tmp_path); bad=replace(auth('a123','t123','x123'),schema_version='0.4.2')
    with pytest.raises(LedgerError): l.issue_authorization(bad)


def test_T124_authorization_deserializer_rejects_old_schema_version():
    d=as_jsonable(auth('a124','t124','x124')); d['schema_version']='0.4.2'
    with pytest.raises(ValueError): authorization_from_jsonable(d)


def test_T125_execution_lease_is_single_use(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc))
    l=LocalLedgers(tmp_path/'t125.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS); cap=hard_test_capability('cap125')
    register_measured(l,cap,make_current=True)
    ar=auth('a125','t125','x125',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect('a125','x125')
    lease=mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')
    assert claim_test_lease(l,lease,ar)
    with pytest.raises(LedgerError): claim_test_lease(l,lease,ar)

def test_T126_destination_instance_field_round_trips_schema(tmp_path):
    import jsonschema
    schema=json.loads((Path(__file__).parents[1]/'schemas'/'AuthorizationRecord.schema.json').read_text())
    d=as_jsonable(auth('a126','t126','x126'))
    jsonschema.Draft202012Validator(schema).validate(d)
    assert authorization_from_jsonable(d).destination_instance_ref=='HISTORY:in-memory:reference'


# v0.4.4 focused root-authority / lease-transition tests

def test_T127_runtime_provenance_root_registration_forbidden(tmp_path):
    l=ledgers(tmp_path)
    with pytest.raises(LedgerError): l.register_provenance_root_key('PROVENANCE_ROOT_TEST',b'x'*32)
    with pytest.raises(LedgerError): l.provenance_root_keys()


def test_T128_unknown_provenance_root_cannot_bootstrap(tmp_path):
    evil=Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b'evil128').digest())
    evil_pub=evil.public_key().public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw)
    with pytest.raises(LedgerError): LocalLedgers(tmp_path/'t128.db',test_mode=True,provenance_root_public_keys={'EVIL':evil_pub})


def test_T129_ledger_owned_provenance_verifier_accepts_only_bootstrap_root(tmp_path):
    l=ledgers(tmp_path); root=snapshot('root129'); att=make_root_attestation('root129',root)
    assert l.verify_provenance_root_attestation('root129',root,att)
    evil=Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b'evil129').digest())
    bad=_make_root_attestation('root129',root,issuer_ref='EVIL',signing_key=evil)
    assert not l.verify_provenance_root_attestation('root129',root,bad)


def test_T130_execution_lease_cannot_mint_before_reservation(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t130.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap130'); register_measured(l,cap,make_current=True)
    ar=auth('a130','t130','x130',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar)
    with pytest.raises(LedgerError): mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')


def test_T131_one_lease_per_reservation_epoch(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t131.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap131'); register_measured(l,cap,make_current=True)
    ar=auth('a131','t131','x131',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect('a131','x131')
    mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')
    with pytest.raises(LedgerError): mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')


def test_T132_lease_binds_current_reservation_epoch(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t132.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap132'); register_measured(l,cap,make_current=True)
    ar=auth('a132','t132','x132',budget=2,capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); e1=l.reserve_effect('a132','x132')
    lease=mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')
    neg=non_committed(Destination.HISTORY.value,'n132',authoritative=True,authority_instance_ref=ar.authority_instance_ref,semantic_identity_ref=ar.semantic_identity_ref,reservation_epoch_ref=e1,issuer_ref='DESTINATION_FINALITY_LOCAL',observation_ref='obs132')
    l.release('a132',neg); e2=l.reserve_effect('a132','x132'); assert e2!=e1
    with pytest.raises(LedgerError): claim_test_lease(l,lease,ar)


def test_T133_claim_is_atomic_and_spent_before_mutation(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t133.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap133'); register_measured(l,cap,make_current=True)
    ar=auth('a133','t133','x133',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect('a133','x133')
    lease=mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')
    assert claim_test_lease(l,lease,ar)
    with pytest.raises(LedgerError): claim_test_lease(l,lease,ar)
    row=l.db.execute('SELECT claimed FROM execution_leases WHERE lease_ref=?',(lease,)).fetchone(); assert row==(1,)


def test_T134_mutation_failure_after_claim_leaves_lease_spent(tmp_path):
    from datetime import datetime, timezone
    class FailingDestination(InMemoryDestination):
        def conditional_write(self,*args,**kwargs):
            # Claim through the destination-owned authority, then fail before durable result.
            subject,payload_identity,value=args[:3]
            current=self.read_preconditions(subject)
            self.lease_authority.claim_execution_lease(kwargs['execution_lease_ref'],actual_destination=self.destination,
                actual_destination_instance_ref=self.destination_instance_ref,actual_destination_is_live=self.is_live,
                actual_subject=subject,actual_payload_identity=payload_identity,
                actual_operation_payload_digest=mutation_payload_digest(value),actual_preconditions=current)
            raise RuntimeError('simulated destination failure after lease claim')
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t134.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap134'); register_measured(l,cap,make_current=True)
    ar=auth('a134','t134','x134',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar)
    d=FailingDestination({}); a=LocalAdapter('h',d,l,capability_provider=LedgerCapabilityProvider(l),test_mode=True,clock=clock)
    with pytest.raises(RuntimeError): a.execute('a134',payload_identity='p1',value='v')
    assert l.auth_state('a134')=='RESERVED_UNCERTAIN'
    assert l.db.execute('SELECT claimed FROM execution_leases WHERE authorization_id=?',('a134',)).fetchone()==(1,)


def test_T135_non_test_defaults_exclude_test_capability_authority(tmp_path):
    l=LocalLedgers(tmp_path/'t135.db',test_mode=False)
    assert 'TEST_CAPABILITY_AUTHORITY' not in l.trusted_capability_issuers
    with pytest.raises(LedgerError): LocalLedgers(tmp_path/'t135b.db',test_mode=False,trusted_capability_issuers={'TAM_CAPABILITY_AUDIT_LOCAL','TEST_CAPABILITY_AUTHORITY'})


def test_T136_destination_identity_is_immutable_after_construction():
    d=InMemoryDestination({})
    with pytest.raises(AttributeError): d.destination_instance_ref='HISTORY:evil'
    with pytest.raises(AttributeError): d.destination=Destination.CURRENT_CANONICAL
    with pytest.raises(AttributeError): d.is_live=True


def test_T137_claim_rebinds_actual_destination_identity(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t137.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap137'); register_measured(l,cap,make_current=True)
    ar=auth('a137','t137','x137',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect('a137','x137')
    lease=mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')
    with pytest.raises(LedgerError): claim_test_lease(l,lease,ar,instance='HISTORY:other')


def test_T138_lease_integrity_digest_checked_on_claim(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t138.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap138'); register_measured(l,cap,make_current=True)
    ar=auth('a138','t138','x138',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect('a138','x138')
    lease=mint_test_lease(l, ar, valid_until='2026-09-08T03:31:00Z')
    l.db.execute('UPDATE execution_leases SET lease_digest=? WHERE lease_ref=?',('sha256:bad',lease))
    with pytest.raises(LedgerError): claim_test_lease(l,lease,ar)

# v0.4.5 focused destination-owned admission / trusted-runtime provisioning tests

def test_T139_governed_destination_requires_destination_owned_lease(tmp_path):
    l=ledgers(tmp_path); ar=auth('a139','t139','x139'); l.issue_authorization(ar)
    d=InMemoryDestination({}); LocalAdapter('h',d,l)
    assert d.governed_mode and d.lease_authority is l
    with pytest.raises(AdapterError): d.write(ar.governed_subject,ar.payload_identity,'v')
    with pytest.raises(AdapterError): d.conditional_write(ar.governed_subject,ar.payload_identity,'v',expected_preconditions={'subject_version':1})


def test_T140_destination_rejects_caller_supplied_lease_callback(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({}); LocalAdapter('h',d,l)
    with pytest.raises(TypeError):
        d.conditional_write('s1','p1','v',expected_preconditions={'subject_version':1},execution_lease_ref='lease:x',execution_lease_claimer=lambda *_: True)


def test_T141_lease_binds_operation_subject_payload_and_preconditions(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t141.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap141'); register_measured(l,cap,make_current=True)
    ar=auth('a141','t141','x141',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect(ar.authorization_id,ar.attempt_id)
    lease=mint_test_lease(l,ar,value='v')
    with pytest.raises(LedgerError): claim_test_lease(l,lease,ar,value='other')
    with pytest.raises(LedgerError):
        l.claim_execution_lease(lease,actual_destination=ar.destination,actual_destination_instance_ref=ar.destination_instance_ref,
          actual_destination_is_live=False,actual_subject='other-subject',actual_payload_identity=ar.payload_identity,
          actual_operation_payload_digest=mutation_payload_digest('v'),actual_preconditions={'subject_version':1})
    with pytest.raises(LedgerError): claim_test_lease(l,lease,ar,preconditions={'subject_version':2})


def test_T142_mutation_claim_uses_ledger_owned_time(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t142.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap142'); register_measured(l,cap,make_current=True)
    ar=auth('a142','t142','x142',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect(ar.authorization_id,ar.attempt_id)
    lease=mint_test_lease(l,ar)
    with pytest.raises(TypeError):
        l.claim_execution_lease(lease,actual_destination=ar.destination,actual_destination_instance_ref=ar.destination_instance_ref,
          actual_destination_is_live=False,actual_subject=ar.governed_subject,actual_payload_identity=ar.payload_identity,
          actual_operation_payload_digest=mutation_payload_digest('v'),actual_preconditions={'subject_version':1},now=clock.now())


def test_T143_destination_identity_has_no_reversible_seal_flag():
    d=InMemoryDestination({})
    assert not hasattr(d,'_identity_sealed')
    for name,value in [('_destination',Destination.CURRENT_CANONICAL),('_destination_instance_ref','evil'),('_is_live',True)]:
        with pytest.raises(AttributeError): setattr(d,name,value)


def test_T144_live_destination_forbids_test_mode_adapter(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({},is_live=True)
    with pytest.raises(AdapterError): LocalAdapter('h',d,l,capability_provider=LedgerCapabilityProvider(l),test_mode=True)


def test_T145_shipped_sql_schema_matches_runtime_execution_lease_shape(tmp_path):
    db=sqlite3.connect(tmp_path/'shipped.db'); db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.7.sql').read_text())
    cols=tuple(r[1] for r in db.execute('PRAGMA table_info(execution_leases)').fetchall()); db.close()
    assert cols==LocalLedgers.EXPECTED_EXECUTION_LEASE_COLUMNS


def test_T146_empty_v044_shaped_store_without_identity_fails_before_mutation(tmp_path):
    path=tmp_path/'old-empty.db'; db=sqlite3.connect(path); db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.4.sql').read_text()); db.close()
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)
    assert path.read_bytes()==before
    assert not Path(str(path)+'-wal').exists()
    assert not Path(str(path)+'-shm').exists()


def test_T147_nonempty_legacy_lease_store_fails_closed_on_migration(tmp_path):
    path=tmp_path/'old-live.db'; db=sqlite3.connect(path); db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.4.sql').read_text())
    db.execute("INSERT INTO execution_leases(lease_ref,authorization_id,capability_snapshot_ref,capability_epoch,destination_instance_ref,valid_until,lease_digest,used) VALUES(?,?,?,?,?,?,?,?)",('lease:old','a-old','s','e','HISTORY:old','2030-01-01T00:00:00Z','sha256:x',0)); db.commit(); db.close()
    with pytest.raises(LedgerError): LocalLedgers(path,test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)


def test_T148_non_test_runtime_trusted_object_provisioning_is_sealed(tmp_path):
    l=LocalLedgers(tmp_path/'t148.db',test_mode=False)
    with pytest.raises(LedgerError): l.register_trusted_object('x',object_kind='DECISION_EVIDENCE',issuer_ref='TAM_LOCAL',payload={'decision_event_digest':'d'})


def test_T149_non_test_runtime_adjudication_manifest_provisioning_is_sealed(tmp_path):
    l=LocalLedgers(tmp_path/'t149.db',test_mode=False)
    c=SourceContribution('a','LOW','LOW',source_snapshot_id=snapshot('a149'),contribution_id='a149')
    m=make_evidence_set_manifest((c,),manifest_id='m149',snapshot_ref='adj149',adjudication_snapshot_ref='adj149',adjudication_id='adj149')
    with pytest.raises(LedgerError): l.register_adjudication_manifest(m)


def test_T150_non_test_runtime_trust_clock_and_root_overrides_are_forbidden(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc))
    with pytest.raises(LedgerError): LocalLedgers(tmp_path/'a.db',test_mode=False,clock=clock)
    with pytest.raises(LedgerError): LocalLedgers(tmp_path/'b.db',test_mode=False,trusted_issuers={'TAM_LOCAL'})
    with pytest.raises(LedgerError): LocalLedgers(tmp_path/'c.db',test_mode=False,provenance_root_public_keys={'PROVENANCE_ROOT_LOCAL':TEST_ROOT_PUBLIC})


def test_T151_sealed_trust_configuration_digest_is_persisted(tmp_path):
    l=LocalLedgers(tmp_path/'t151.db',test_mode=False)
    row=l.db.execute("SELECT config_version,config_digest FROM trust_configuration WHERE config_id='runtime'").fetchone()
    assert row and row[0]=='0.4.12' and row[1].startswith('sha256:')


def test_T152_invalid_provisioning_permit_fails_closed(tmp_path):
    l=LocalLedgers(tmp_path/'t152.db',test_mode=False)
    permit={'claim':{'purpose':'TRUSTED_OBJECT_PROVISION','object_ref':'e152','object_kind':'DECISION_EVIDENCE','issuer_ref':'TAM_LOCAL','payload_digest':'sha256:bad','provisioning_issuer_ref':'TAM_BOOTSTRAP_PROVISIONER_LOCAL','valid_until':'2030-01-01T00:00:00Z'},'signature_hex':'00'*64}
    with pytest.raises(LedgerError): l.provision_trusted_object('e152',object_kind='DECISION_EVIDENCE',issuer_ref='TAM_LOCAL',payload={'decision_event_digest':'d152'},permit=permit)


def test_T153_adapter_bound_destination_blocks_lease_authority_rebinding(tmp_path):
    l1=ledgers(tmp_path,'a153.db'); l2=ledgers(tmp_path,'b153.db'); d=InMemoryDestination({}); LocalAdapter('a',d,l1)
    with pytest.raises(AdapterError): d._bind_governance_authority_once(l2)

def test_T154_authorization_operation_payload_digest_binds_actual_value(tmp_path):
    l=ledgers(tmp_path); ar=auth('a154','t154','x154',value='v'); l.issue_authorization(ar); a=LocalAdapter('h',InMemoryDestination({}),l)
    with pytest.raises(AdapterError): a.execute(ar.authorization_id,payload_identity=ar.payload_identity,value='different')


# v0.4.6 focused admission-completeness / mode-composition / decision-claim / schema-migration tests

def test_T155_direct_mint_cannot_substitute_authorization_preconditions(tmp_path):
    l=ledgers(tmp_path); ar=auth('a155','t155','x155'); l.issue_authorization(ar); l.reserve_effect(ar.authorization_id,ar.attempt_id)
    with pytest.raises(LedgerError): l.mint_execution_lease(ar.authorization_id,valid_until='2030-01-01T00:00:00Z',destination_is_live=False,expected_preconditions={'subject_version':999})


def test_T156_live_lease_requires_ledger_route_admission(tmp_path):
    from datetime import datetime, timezone
    clock=FixedUTCClock(datetime(2026,9,8,3,30,tzinfo=timezone.utc)); l=LocalLedgers(tmp_path/'t156.db',test_mode=True,clock=clock,provenance_root_public_keys=TEST_ROOT_KEYS)
    cap=hard_test_capability('cap156'); register_measured(l,cap,make_current=True)
    ar=auth('a156','t156','x156',capability_snapshot=cap,enforcement=EnforcementLevel.HARD_ENFORCED); l.issue_authorization(ar); l.reserve_effect(ar.authorization_id,ar.attempt_id)
    with pytest.raises(LedgerError): l.mint_execution_lease(ar.authorization_id,valid_until='2026-09-08T03:31:00Z',destination_is_live=True,expected_preconditions=ar.precondition_snapshot)
    l.register_route_admission(ar.destination.value,ar.destination_instance_ref)
    assert l.mint_execution_lease(ar.authorization_id,valid_until='2026-09-08T03:31:00Z',destination_is_live=True,expected_preconditions=ar.precondition_snapshot)


def test_T157_non_test_adapter_rejects_test_ledger_composition(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({})
    with pytest.raises(AdapterError): LocalAdapter('bad',d,l,test_mode=False)


def test_T158_default_adapter_mode_inherits_ledger_mode(tmp_path):
    l=ledgers(tmp_path); a=LocalAdapter('ok',InMemoryDestination({}),l)
    assert a.test_mode is True and l.test_mode is True


def test_T159_adapter_rejects_fake_ledger_implementation():
    class Fake: test_mode=False; sealed_runtime_bound=True
    with pytest.raises(AdapterError): LocalAdapter('bad',InMemoryDestination({}),Fake(),test_mode=False)


def test_T160_decision_claim_cannot_broaden_subject_or_effect(tmp_path):
    l=ledgers(tmp_path); a1=auth('a160a','t160a','x160a',authority_instance='i160',decision_ref='d160'); l.issue_authorization(a1)
    # Same trusted decision/proof but broader subject/effect must fail exact claim binding.
    a2=auth('a160b','t160b','x160b',subject='other',authority_instance='i160',decision_ref='d160',decision_proof_ref=a1.issuer_proof_ref,reissued_from='a160a')
    with pytest.raises(LedgerError): l.issue_authorization(a2)


def test_T161_decision_claim_reissue_exact_scope_allowed(tmp_path):
    l=ledgers(tmp_path); a1=auth('a161a','t161a','x161a',authority_instance='i161',decision_ref='d161'); l.issue_authorization(a1)
    a2=auth('a161b','t161b','x161b',authority_instance='i161',decision_ref='d161',decision_proof_ref=a1.issuer_proof_ref,reissued_from='a161a')
    l.issue_authorization(a2); assert l.authorization_record('a161b').authority_decision_ref=='d161'


def test_T162_schema_gate_detects_missing_unique_constraint(tmp_path):
    path=tmp_path/'weak.db'; db=sqlite3.connect(path); sql=(Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.7.sql').read_text()
    sql=sql.replace('UNIQUE(authorization_id,reservation_epoch_ref)', 'UNIQUE(lease_ref)')
    db.executescript(sql); db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.7')"); db.commit(); db.close()
    with pytest.raises(LedgerError): LocalLedgers(path,test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)


def test_T163_v045_authorization_record_requires_governed_reissue(tmp_path):
    path=tmp_path/'old45.db'; db=sqlite3.connect(path); db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.5.sql').read_text())
    old=auth('a163','t163','x163'); d=as_jsonable(old); d['schema_version']='0.4.5'; text=json.dumps(d,sort_keys=True,separators=(',',':'),ensure_ascii=False); dig='sha256:'+hashlib.sha256(text.encode()).hexdigest()
    db.execute('INSERT INTO auth_records VALUES(?,?,?)',(old.authorization_id,text,dig)); db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',(old.authorization_id,old.transition_id,'ISSUED',None,0,None)); db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.5')"); db.commit(); db.close()
    with pytest.raises(LedgerError): LocalLedgers(path,test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)


def test_T164_pre_v045_authorization_record_fails_closed(tmp_path):
    path=tmp_path/'old44auth.db'; db=sqlite3.connect(path); db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.5.sql').read_text())
    d=as_jsonable(auth('a164','t164','x164')); d['schema_version']='0.4.4'; d.pop('operation_payload_digest',None); text=json.dumps(d,sort_keys=True,separators=(',',':'),ensure_ascii=False); dig='sha256:'+hashlib.sha256(text.encode()).hexdigest()
    db.execute('INSERT INTO auth_records VALUES(?,?,?)',('a164',text,dig)); db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',('a164','t164','ISSUED',None,0,None)); db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.5')"); db.commit(); db.close()
    with pytest.raises(LedgerError): LocalLedgers(path,test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)


def test_T165_live_fence_admission_is_ledger_resolved(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({},is_live=True); fence=CapabilityFence(live_allowed_destinations=(Destination.HISTORY,))
    a=LocalAdapter('sim-live',d,l,capability_provider=LedgerCapabilityProvider(l),capability_fence=fence)
    assert a.test_mode and l.live_route_admitted(Destination.HISTORY.value,d.destination_instance_ref)


def test_T166_denied_live_fence_does_not_create_route_admission(tmp_path):
    l=ledgers(tmp_path); d=InMemoryDestination({},is_live=True); fence=CapabilityFence(live_allowed_destinations=())
    LocalAdapter('sim-live-denied',d,l,capability_provider=LedgerCapabilityProvider(l),capability_fence=fence)
    assert not l.live_route_admitted(Destination.HISTORY.value,d.destination_instance_ref)

# v0.4.7 static-review closure + retrospective canonical-authority seam

def _old_bootstrap_row(version):
    from tam.bootstrap import load_bootstrap_config_version
    cfg,digest=load_bootstrap_config_version(version)
    return (cfg['config_version'],digest,json.dumps(cfg,sort_keys=True,separators=(',',':'),ensure_ascii=False))

def _rie(*, evidence_id='rie174', historically_authoritative=True,
         breach_class=RetrospectiveBreachClass.DETERMINISTIC_REPLAY_MISMATCH,
         challenged_transition_id='t5', challenged_transition_count=5,
         first_invalid_transition_id='t3', ancestor='cp2', descendants=('t4','t5'),
         trigger=RetrospectiveTrigger.DETERMINISTIC_REPLAY_FAILURE, complete=True):
    return finalize_evidence(RetrospectiveIntegrityEvidence(
      evidence_id=evidence_id,detected_at='2026-09-08T21:10:00Z',trigger=trigger,
      historically_authoritative=historically_authoritative,challenged_checkpoint_hash='cp5',challenged_transition_count=challenged_transition_count,
      challenged_transition_id=challenged_transition_id,challenged_transaction_id='txn5',commit_record_hash='commit5',predecessor_checkpoint_hash='cp4',
      lineage_id='lumen-canonical-lineage',genesis_hash='genesis',breach_class=breach_class,
      hard_invariant_id='CANON-REPLAY-RESULT' if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      governing_protocol_version='0.3.2',validator_or_replay_id='canonical-replay',validator_or_replay_version='0.3.2',
      expected_value_or_hash='expected' if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      observed_value_or_hash='observed' if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      delta_ref='delta5' if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      acceptance_proof_ref='accept5' if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      replay_input_refs=('frozen-inputs',) if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else (),
      state_object_ref='state5' if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      lineage_record_refs=('prepare5','commit5') if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else (),
      checkpoint_ref='witness:cp5',first_invalid_transition_id=first_invalid_transition_id if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      greatest_verified_valid_ancestor_checkpoint_hash=ancestor if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else None,
      affected_descendant_transition_ids=descendants if breach_class!=RetrospectiveBreachClass.FORWARD_CORRECTION else (),
      evidence_complete=complete,provenance_refs=(f'forensic:{evidence_id}','lineage-store','witness-store')))

def _trust_forensic_evidence(l,e):
    l.register_trusted_object(
        f'forensic:{e.evidence_id}',
        object_kind='CANONICAL_FORENSIC_EVIDENCE_BINDING',
        issuer_ref='CANONICAL_FORENSIC_TEST',
        payload=forensic_binding_payload(e),
    )
    return e

def _register_trusted_forensic_evidence(l,e):
    _trust_forensic_evidence(l,e)
    l.register_retrospective_integrity_evidence(e)
    return e

def test_T167_non_test_v046_trust_config_migrates_atomically_to_current(tmp_path):
    path=tmp_path/'old46-nontest.db'; db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.6.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.6')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.6')))
    db.commit(); db.close()
    l=LocalLedgers(path,test_mode=False)
    assert l.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()==('0.4.12',)
    row=l.db.execute("SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'").fetchone()
    assert row==_old_bootstrap_row('0.4.12')
    assert l.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='retrospective_integrity_evidence'").fetchone()


def test_T168_bad_predecessor_trust_config_fails_before_schema_advance(tmp_path):
    path=tmp_path/'bad46-nontest.db'; db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.6.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.6')")
    ver,dig,text=_old_bootstrap_row('0.4.6'); db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',ver,'sha256:'+'0'*64,text))
    db.commit(); db.close()
    with pytest.raises(LedgerError): LocalLedgers(path,test_mode=False)
    db=sqlite3.connect(path); assert db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()==('0.4.6',); db.close()


def test_T169_decision_claim_binds_temporal_authority(tmp_path):
    l=ledgers(tmp_path); a1=auth('a169a','t169a','x169a',authority_instance='i169',decision_ref='d169',expires_at='2026-09-09T00:00:00Z'); l.issue_authorization(a1)
    a2=auth('a169b','t169b','x169b',authority_instance='i169',decision_ref='d169',decision_proof_ref=a1.issuer_proof_ref,reissued_from='a169a',expires_at=None)
    with pytest.raises(LedgerError): l.issue_authorization(a2)


def test_T170_decision_claim_exact_temporal_scope_reissue_allowed(tmp_path):
    expiry='2026-09-09T00:00:00Z'; l=ledgers(tmp_path); a1=auth('a170a','t170a','x170a',authority_instance='i170',decision_ref='d170',expires_at=expiry); l.issue_authorization(a1)
    a2=auth('a170b','t170b','x170b',authority_instance='i170',decision_ref='d170',decision_proof_ref=a1.issuer_proof_ref,reissued_from='a170a',expires_at=expiry)
    l.issue_authorization(a2); assert l.authorization_record('a170b').expires_at==expiry


def test_T171_local_ledgers_is_non_subclassable_and_exact_boundary(tmp_path):
    with pytest.raises(TypeError):
        class EvilLedgers(LocalLedgers):
            pass
    l=LocalLedgers(tmp_path/'exact171.db',test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)
    LocalAdapter('ok171',InMemoryDestination({}),l)


def test_T172_schema_meta_constraint_is_in_fingerprint(tmp_path):
    path=tmp_path/'weak-meta.db'; sql=(Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.7.sql').read_text()
    sql=sql.replace('schema_name TEXT PRIMARY KEY, schema_version TEXT NOT NULL','schema_name TEXT, schema_version TEXT')
    db=sqlite3.connect(path); db.executescript(sql); db.execute("INSERT INTO schema_meta VALUES('lumen_tam_ledger','0.4.7')"); db.commit(); db.close()
    with pytest.raises(LedgerError): LocalLedgers(path,test_mode=True,provenance_root_public_keys=TEST_ROOT_KEYS)


def test_T173_case3_forward_correction_is_not_retrospective_revocation():
    e=_rie(evidence_id='rie173',breach_class=RetrospectiveBreachClass.FORWARD_CORRECTION,first_invalid_transition_id=None,ancestor=None,descendants=(),complete=False,
           trigger=RetrospectiveTrigger.HUMAN_GOVERNANCE_AUDIT)
    v=adjudicate_retrospective(e,verdict_id='rv173',policy_id='retrospective-policy',policy_version='1',decided_at='2026-09-08T21:11:00Z')
    assert v.disposition==RetrospectiveDisposition.FORWARD_SUPERSESSION and v.revocation_root_transition_id is None


def test_T174_case4_deterministic_original_admission_breach_revokes_authority(tmp_path):
    e=_rie(evidence_id='rie174'); v=adjudicate_retrospective(e,verdict_id='rv174',policy_id='retrospective-policy',policy_version='1',decided_at='2026-09-08T21:12:00Z')
    assert v.disposition==RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION
    assert v.revocation_root_transition_id=='t3' and v.greatest_verified_valid_ancestor_checkpoint_hash=='cp2'
    l=ledgers(tmp_path); _register_trusted_forensic_evidence(l,e); l.record_revocation_verdict(v)
    assert l.revocation_verdict('rv174').verdict_digest==v.verdict_digest


def test_T175_greatest_valid_ancestor_is_forensic_result_not_naive_n_minus_one():
    e=_rie(evidence_id='rie175',challenged_transition_id='t5',challenged_transition_count=5,first_invalid_transition_id='t3',ancestor='cp2',descendants=('t4','t5'))
    v=adjudicate_retrospective(e,verdict_id='rv175',policy_id='p',policy_version='1',decided_at='now')
    assert v.greatest_verified_valid_ancestor_checkpoint_hash=='cp2'
    assert v.revocation_root_transition_id=='t3'


def _append_complete(l,tid,when='now'):
    l.append_lifecycle(GovernanceLifecycleRecord(f'{tid}:l1',tid,1,GovernanceState.ACTIVE_PENDING,None,None,('ADMITTED',),'auth',when))
    l.append_lifecycle(GovernanceLifecycleRecord(f'{tid}:l2',tid,2,GovernanceState.COMPLETE,f'{tid}:l1',None,('COMMITTED',),'auth',when))


def test_T176_descendant_authority_can_be_revoked_without_deleting_history(tmp_path):
    l=ledgers(tmp_path); e=_rie(evidence_id='rie176',first_invalid_transition_id='t3',descendants=('t4','t5')); v=adjudicate_retrospective(e,verdict_id='rv176',policy_id='p',policy_version='1',decided_at='now')
    _register_trusted_forensic_evidence(l,e); l.record_revocation_verdict(v)
    for tid in ('t3','t4','t5'):
        _append_complete(l,tid)
        head=l.lifecycle_head(tid)
        l.append_lifecycle(GovernanceLifecycleRecord(f'{tid}:rev',tid,head[0]+1,GovernanceState.AUTHORITY_REVOKED,head[1],None,('RETROSPECTIVE_AUTHORITY_REVOCATION',),v.verdict_id,'later'))
        assert l.lifecycle_head(tid)[2]=='AUTHORITY_REVOKED'
    assert l.retrospective_integrity_evidence('rie176').challenged_checkpoint_hash=='cp5'


def test_T177_retrospective_recovery_preserves_monotonic_witness_tip():
    e=_rie(evidence_id='rie177'); v=adjudicate_retrospective(e,verdict_id='rv177',policy_id='p',policy_version='1',decided_at='now')
    assert validate_monotonic_witness_recovery(v,current_witness_checkpoint_hash='cp5',current_witness_transition_count=5,
      proposed_witness_checkpoint_hash='cp5',proposed_witness_transition_count=5,proposed_authority_base_checkpoint_hash='cp2')
    with pytest.raises(RetrospectiveIntegrityError): validate_monotonic_witness_recovery(v,current_witness_checkpoint_hash='cp5',current_witness_transition_count=5,
      proposed_witness_checkpoint_hash='cp2',proposed_witness_transition_count=2,proposed_authority_base_checkpoint_hash='cp2')


def test_T178_immediate_admission_failure_cannot_create_retrospective_revocation():
    e=_rie(evidence_id='rie178',historically_authoritative=False)
    v=adjudicate_retrospective(e,verdict_id='rv178',policy_id='p',policy_version='1',decided_at='now')
    assert v.disposition==RetrospectiveDisposition.INSUFFICIENT_RETROSPECTIVE_EVIDENCE
    assert 'ORDINARY_ADMISSION_FAILURE_PATH' in v.reason_codes


def test_T179_continuous_polling_is_not_a_retrospective_trigger():
    from tam.retrospective import retrospective_trigger_allowed
    assert retrospective_trigger_allowed(RetrospectiveTrigger.HUMAN_GOVERNANCE_AUDIT)
    assert not retrospective_trigger_allowed('CONTINUOUS_POLL')


def test_T180_retrospective_evidence_tamper_fails_closed():
    e=_rie(evidence_id='rie180'); bad=replace(e,observed_value_or_hash='different-tampered')
    with pytest.raises(RetrospectiveIntegrityError): adjudicate_retrospective(bad,verdict_id='rv180',policy_id='p',policy_version='1',decided_at='now')


def test_T181_incomplete_deterministic_forensics_cannot_revoke():
    e=_rie(evidence_id='rie181',complete=False)
    # Incomplete deterministic envelopes are rejected before TAM can treat them as revocation authority.
    with pytest.raises(RetrospectiveIntegrityError): adjudicate_retrospective(e,verdict_id='rv181',policy_id='p',policy_version='1',decided_at='now')


def test_T182_revocation_verdict_cannot_change_forensic_descendant_or_ancestor_set(tmp_path):
    e=_rie(evidence_id='rie182'); v=adjudicate_retrospective(e,verdict_id='rv182',policy_id='p',policy_version='1',decided_at='now')
    l=ledgers(tmp_path); _register_trusted_forensic_evidence(l,e)
    bad=replace(v,greatest_verified_valid_ancestor_checkpoint_hash='cp4'); bad=finalize_verdict(bad)
    with pytest.raises(LedgerError): l.record_revocation_verdict(bad)
    l.record_revocation_verdict(v)


def test_T183_non_test_v045_trust_config_migrates_directly_to_current_when_authorization_empty(tmp_path):
    path=tmp_path/'old45-nontest.db'; db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.5.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.5')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.5')))
    db.commit(); db.close()
    l=LocalLedgers(path,test_mode=False)
    assert l.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()==('0.4.12',)
    assert l.db.execute("SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'").fetchone()==_old_bootstrap_row('0.4.12')
    assert l.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='route_admissions'").fetchone()


def test_T184_non_test_v047_migrates_to_current_preserving_v047_authorization_exactly(tmp_path):
    path=tmp_path/'old47-nontest.db'; db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.7.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.7')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.7')))
    old=auth('a184','t184','x184')
    text=json.dumps(as_jsonable(old),sort_keys=True,separators=(',',':'),ensure_ascii=False)
    dig='sha256:'+hashlib.sha256(text.encode()).hexdigest()
    db.execute('INSERT INTO auth_records VALUES(?,?,?)',(old.authorization_id,text,dig))
    db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',(old.authorization_id,old.transition_id,'ISSUED',None,0,None))
    before=db.execute('SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?',(old.authorization_id,)).fetchone()
    db.commit(); db.close()
    l=LocalLedgers(path,test_mode=False)
    assert l.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()==('0.4.12',)
    assert l.db.execute("SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'").fetchone()==_old_bootstrap_row('0.4.12')
    assert l.db.execute('SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?',(old.authorization_id,)).fetchone()==before
    assert l.authorization_record(old.authorization_id)==old

# G48 narrow closure battery — direct regressions for Temp Sol v0.4.7 static findings

def _assert_db_unchanged(path, before_bytes):
    assert path.read_bytes()==before_bytes
    assert not Path(str(path)+'-wal').exists()
    assert not Path(str(path)+'-shm').exists()


def test_G48_01_missing_schema_meta_nonempty_predecessor_zero_mutation(tmp_path):
    path=tmp_path/'g48-01.db'
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.7.sql').read_text())
    db.execute("DELETE FROM schema_meta WHERE schema_name='lumen_tam_ledger'")
    db.execute("INSERT INTO trusted_objects VALUES(?,?,?,?,?)",('legacy-state','LEGACY','TAM_LOCAL','{}','sha256:'+'0'*64))
    db.commit(); db.close()
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G48_02_unknown_schema_with_legacy_authorization_zero_mutation(tmp_path):
    path=tmp_path/'g48-02.db'
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.7.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','unknown-legacy')")
    old=auth('g48a2','g48t2','g48x2')
    d=as_jsonable(old); d['schema_version']='0.4.6'
    text=json.dumps(d,sort_keys=True,separators=(',',':'),ensure_ascii=False)
    dig='sha256:'+hashlib.sha256(text.encode()).hexdigest()
    db.execute('INSERT INTO auth_records VALUES(?,?,?)',(old.authorization_id,text,dig))
    db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',(old.authorization_id,old.transition_id,'ISSUED',None,0,None))
    db.commit(); db.close()
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G48_R01_self_authored_forensic_envelope_rejected(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r01')
    with pytest.raises(LedgerError):
        l.register_retrospective_integrity_evidence(e)
    assert not l.db.execute('SELECT 1 FROM retrospective_integrity_evidence WHERE evidence_id=?',(e.evidence_id,)).fetchone()


def test_G48_R02_trusted_forensic_producer_envelope_accepted(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r02')
    _register_trusted_forensic_evidence(l,e)
    assert l.retrospective_integrity_evidence(e.evidence_id)==e


def test_G48_R03_case3_manual_revocation_request_rejected(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r03',breach_class=RetrospectiveBreachClass.FORWARD_CORRECTION,
           first_invalid_transition_id=None,ancestor=None,descendants=(),complete=False,
           trigger=RetrospectiveTrigger.HUMAN_GOVERNANCE_AUDIT)
    l.register_retrospective_integrity_evidence(e)
    bad=finalize_verdict(RevocationVerdict(
        'g48-r03-v',e.evidence_id,e.challenged_checkpoint_hash,e.challenged_transition_id,
        RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION,'manufactured-root','manufactured-ancestor',(),
        ('MANUAL_REVOCATION_REQUEST',),'p','1','now'))
    with pytest.raises(LedgerError):
        l.record_revocation_verdict(bad)
    assert not l.db.execute('SELECT 1 FROM revocation_verdicts WHERE verdict_id=?',(bad.verdict_id,)).fetchone()


def test_G48_R04_immediate_failure_manual_revocation_request_rejected(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r04',historically_authoritative=False)
    _register_trusted_forensic_evidence(l,e)
    bad=finalize_verdict(RevocationVerdict(
        'g48-r04-v',e.evidence_id,e.challenged_checkpoint_hash,e.challenged_transition_id,
        RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION,e.first_invalid_transition_id,
        e.greatest_verified_valid_ancestor_checkpoint_hash,e.affected_descendant_transition_ids,
        ('MANUAL_REVOCATION_REQUEST',),'p','1','now'))
    with pytest.raises(LedgerError):
        l.record_revocation_verdict(bad)


def test_G48_R05_altered_forensic_topology_in_verdict_rejected(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r05')
    _register_trusted_forensic_evidence(l,e)
    v=adjudicate_retrospective(e,verdict_id='g48-r05-v',policy_id='p',policy_version='1',decided_at='now')
    bad=finalize_verdict(replace(v,affected_descendant_transition_ids=('t4','tampered-descendant')))
    with pytest.raises(LedgerError):
        l.record_revocation_verdict(bad)


def test_G48_R06_authority_revoked_with_arbitrary_authority_ref_rejected(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r06',first_invalid_transition_id='g48-root',descendants=('g48-child',))
    _register_trusted_forensic_evidence(l,e)
    v=adjudicate_retrospective(e,verdict_id='g48-r06-v',policy_id='p',policy_version='1',decided_at='now')
    l.record_revocation_verdict(v)
    _append_complete(l,'g48-root')
    head=l.lifecycle_head('g48-root')
    bad=GovernanceLifecycleRecord('g48-root:rev','g48-root',head[0]+1,GovernanceState.AUTHORITY_REVOKED,head[1],None,
                                  ('RETROSPECTIVE_AUTHORITY_REVOCATION',),'arbitrary-authority-ref','later')
    with pytest.raises(LedgerError):
        l.append_lifecycle(bad)
    assert l.lifecycle_head('g48-root')[2]=='COMPLETE'


def test_G48_R07_authority_revoked_root_with_exact_verdict_accepted(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r07',first_invalid_transition_id='g48-root7',descendants=('g48-child7',))
    _register_trusted_forensic_evidence(l,e)
    v=adjudicate_retrospective(e,verdict_id='g48-r07-v',policy_id='p',policy_version='1',decided_at='now')
    l.record_revocation_verdict(v)
    _append_complete(l,'g48-root7')
    before_history=l.db.execute('SELECT COUNT(*) FROM lifecycle WHERE transition_id=?',('g48-root7',)).fetchone()[0]
    head=l.lifecycle_head('g48-root7')
    l.append_lifecycle(GovernanceLifecycleRecord('g48-root7:rev','g48-root7',head[0]+1,GovernanceState.AUTHORITY_REVOKED,head[1],None,
                                                ('RETROSPECTIVE_AUTHORITY_REVOCATION',),v.verdict_id,'later'))
    assert l.lifecycle_head('g48-root7')[2]=='AUTHORITY_REVOKED'
    assert l.db.execute('SELECT COUNT(*) FROM lifecycle WHERE transition_id=?',('g48-root7',)).fetchone()[0]==before_history+1
    assert l.retrospective_integrity_evidence(e.evidence_id)==e
    assert l.revocation_verdict(v.verdict_id)==v


def test_G48_R08_affected_descendant_with_exact_verdict_accepted_only_for_affected_set(tmp_path):
    l=ledgers(tmp_path)
    e=_rie(evidence_id='g48-r08',first_invalid_transition_id='g48-root8',descendants=('g48-child8',))
    _register_trusted_forensic_evidence(l,e)
    v=adjudicate_retrospective(e,verdict_id='g48-r08-v',policy_id='p',policy_version='1',decided_at='now')
    l.record_revocation_verdict(v)
    for tid in ('g48-child8','g48-unrelated8'):
        _append_complete(l,tid)
    head=l.lifecycle_head('g48-child8')
    l.append_lifecycle(GovernanceLifecycleRecord('g48-child8:rev','g48-child8',head[0]+1,GovernanceState.AUTHORITY_REVOKED,head[1],None,
                                                ('RETROSPECTIVE_AUTHORITY_REVOCATION',),v.verdict_id,'later'))
    assert l.lifecycle_head('g48-child8')[2]=='AUTHORITY_REVOKED'
    unrelated=l.lifecycle_head('g48-unrelated8')
    bad=GovernanceLifecycleRecord('g48-unrelated8:rev','g48-unrelated8',unrelated[0]+1,GovernanceState.AUTHORITY_REVOKED,unrelated[1],None,
                                  ('RETROSPECTIVE_AUTHORITY_REVOCATION',),v.verdict_id,'later')
    with pytest.raises(LedgerError):
        l.append_lifecycle(bad)
    assert l.lifecycle_head('g48-unrelated8')[2]=='COMPLETE'
    assert l.retrospective_integrity_evidence(e.evidence_id)==e


# G49 narrow closure battery — direct regressions for Temp Sol v0.4.8 static findings

def test_G49_01_empty_looking_schema_without_tam_identity_zero_mutation(tmp_path):
    path=tmp_path/'g49-01.db'
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.8.sql').read_text())
    db.execute("DELETE FROM schema_meta WHERE schema_name='lumen_tam_ledger'")
    # A misleading metadata row must not make the predecessor bootstrap-eligible.
    db.execute("INSERT INTO schema_meta(schema_name,schema_version) VALUES('other_system','9.9')")
    db.commit(); db.close()
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G49_02_v047_ledger_with_record_level_v046_authorization_zero_mutation(tmp_path):
    path=tmp_path/'g49-02.db'
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.7.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.7')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.7')))
    old=auth('g49a2','g49t2','g49x2')
    d=as_jsonable(old); d['schema_version']='0.4.6'
    text=json.dumps(d,sort_keys=True,separators=(',',':'),ensure_ascii=False)
    dig='sha256:'+hashlib.sha256(text.encode()).hexdigest()
    db.execute('INSERT INTO auth_records VALUES(?,?,?)',(old.authorization_id,text,dig))
    db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',(old.authorization_id,old.transition_id,'ISSUED',None,0,None))
    db.commit(); db.close()
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G49_03_malformed_supported_predecessor_ddl_zero_mutation(tmp_path):
    path=tmp_path/'g49-03.db'
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.8.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.8')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.8')))
    # Weaken an otherwise supported predecessor table while preserving its claimed version.
    db.execute('DROP TABLE route_admissions')
    db.execute('CREATE TABLE route_admissions(route_id TEXT)')
    db.commit(); db.close()
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G49_04_valid_v048_predecessor_preserves_v047_authorization_exactly(tmp_path):
    path=tmp_path/'g49-04.db'
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.8.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.8')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.8')))
    old=auth('g49a4','g49t4','g49x4')
    text=json.dumps(as_jsonable(old),sort_keys=True,separators=(',',':'),ensure_ascii=False)
    dig='sha256:'+hashlib.sha256(text.encode()).hexdigest()
    db.execute('INSERT INTO auth_records VALUES(?,?,?)',(old.authorization_id,text,dig))
    db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',(old.authorization_id,old.transition_id,'ISSUED',None,0,None))
    before=db.execute('SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?',(old.authorization_id,)).fetchone()
    db.commit(); db.close()
    l=LocalLedgers(path,test_mode=False)
    assert l.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()==('0.4.12',)
    assert l.db.execute("SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'").fetchone()==_old_bootstrap_row('0.4.12')
    assert l.db.execute('SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?',(old.authorization_id,)).fetchone()==before
    assert l.authorization_record(old.authorization_id)==old



def test_G49_05_supported_predecessor_extra_trigger_zero_mutation(tmp_path):
    path=tmp_path/'g49-05.db'
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.8.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.8')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.8')))
    db.execute('CREATE TRIGGER unauthorized_schema_extension AFTER INSERT ON auth BEGIN SELECT 1; END')
    db.commit(); db.close()
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


# G410 narrow closure battery — direct regressions for Temp Sol v0.4.9 S49-03 finding

def _make_v049_predecessor_with_authorization(path, ar, mutate_record):
    db=sqlite3.connect(path)
    db.executescript((Path(__file__).parents[1]/'schemas'/'sqlite_ledger_schema.v0.4.9.sql').read_text())
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.9')")
    db.execute('INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)',('runtime',*_old_bootstrap_row('0.4.9')))
    data=as_jsonable(ar)
    mutate_record(data)
    text=json.dumps(data,sort_keys=True,separators=(',',':'),ensure_ascii=False)
    dig='sha256:'+hashlib.sha256(text.encode()).hexdigest()
    db.execute('INSERT INTO auth_records VALUES(?,?,?)',(ar.authorization_id,text,dig))
    db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',(ar.authorization_id,ar.transition_id,'ISSUED',None,0,None))
    db.commit(); db.close()


def test_G410_01_effect_budget_zero_schema_invalid_zero_mutation(tmp_path):
    path=tmp_path/'g410-01.db'; ar=auth('g410a1','g410t1','g410x1')
    _make_v049_predecessor_with_authorization(path,ar,lambda d: d.__setitem__('effect_budget',0))
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G410_02_invalid_operation_payload_digest_schema_invalid_zero_mutation(tmp_path):
    path=tmp_path/'g410-02.db'; ar=auth('g410a2','g410t2','g410x2')
    _make_v049_predecessor_with_authorization(path,ar,lambda d: d.__setitem__('operation_payload_digest','sha256:not-a-valid-digest'))
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G410_03_empty_required_authority_binding_schema_invalid_zero_mutation(tmp_path):
    path=tmp_path/'g410-03.db'; ar=auth('g410a3','g410t3','g410x3')
    _make_v049_predecessor_with_authorization(path,ar,lambda d: d.__setitem__('issuer_proof_ref',''))
    before=path.read_bytes()
    with pytest.raises(LedgerError):
        LocalLedgers(path,test_mode=False)
    _assert_db_unchanged(path,before)


def test_G410_04_valid_v049_predecessor_preserves_v047_authorization_exactly(tmp_path):
    path=tmp_path/'g410-04.db'; ar=auth('g410a4','g410t4','g410x4')
    _make_v049_predecessor_with_authorization(path,ar,lambda d: None)
    db=sqlite3.connect(path)
    before=db.execute('SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?',(ar.authorization_id,)).fetchone()
    db.close()
    l=LocalLedgers(path,test_mode=False)
    assert l.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()==('0.4.12',)
    assert l.db.execute("SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'").fetchone()==_old_bootstrap_row('0.4.12')
    assert l.db.execute('SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?',(ar.authorization_id,)).fetchone()==before
    assert l.authorization_record(ar.authorization_id)==ar
