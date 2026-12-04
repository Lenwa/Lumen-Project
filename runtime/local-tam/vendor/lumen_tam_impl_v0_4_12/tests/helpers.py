from tam.models import AuthorizationRecord, SemanticMigrationRecord
from tam.enums import Destination,AuthState,EnforcementLevel,EffectKind,SemanticEquivalence
from tam.effect_identity import canonical_semantic_effect_key, canonical_semantic_identity_ref
from tam.capabilities import make_capability_snapshot, StaticCapabilityProvider
from tam.adapters import mutation_payload_digest

REFERENCE_CAPABILITY = make_capability_snapshot(
    capability_epoch='cap:reference:mediated:1', enforcement_level=EnforcementLevel.MEDIATED,
    trusted_core_occluded=False, destination_occluded=False, ledger_failure_domain_ok=True,
    semantic_equivalence_defined=True, destination_effect_survival_until='2030-01-01T00:00:00Z',
    durability_profile_version='1', valid_until='2032-01-01T00:00:00Z')

def hard_test_capability(epoch='cap:test:hard:1', profile='1', survival='2030-01-01T00:00:00Z'):
    return make_capability_snapshot(capability_epoch=epoch,enforcement_level=EnforcementLevel.HARD_ENFORCED,
      trusted_core_occluded=True,destination_occluded=True,ledger_failure_domain_ok=True,
      semantic_equivalence_defined=True,destination_effect_survival_until=survival,durability_profile_version=profile,
      valid_until='2032-01-01T00:00:00Z',issuer_ref='TEST_CAPABILITY_AUTHORITY')

def provider(snapshot=REFERENCE_CAPABILITY): return StaticCapabilityProvider(snapshot)

def auth(aid='a1',tid='t1',attempt='x1',payload='p1',subject='s1',budget=1,comp=0,
         authority_instance='user-confirmation-1',value='v',destination=Destination.HISTORY,
         enforcement=None,issuer='TAM_LOCAL',effect_kind=EffectKind.PRIMARY,comp_target=None,
         defaults=None,dedupe_until='2031-01-01T00:00:00Z',canonical_version='1',semantic_identity=None,
         decision_ref=None,reissued_from=None,decision_proof_ref=None,capability_snapshot=None,expires_at=None,
         semantic_migration_ref=None,comp_root=None,comp_parent=None,comp_depth=0,max_comp_depth=1):
    operation='COMPENSATE' if effect_kind==EffectKind.COMPENSATION else 'SET'
    params={'value':value}
    key=canonical_semantic_effect_key(destination,subject,operation,params,defaults=defaults or {},version=canonical_version)
    semid=semantic_identity or canonical_semantic_identity_ref(destination,subject,operation,params,defaults=defaults or {})
    decision=decision_ref or f'decision:{authority_instance}'
    proof=decision_proof_ref or f'proof:{decision}'
    cap=capability_snapshot or REFERENCE_CAPABILITY
    route_enforcement=enforcement or cap.enforcement_level
    return AuthorizationRecord(
      authorization_id=aid, transition_id=tid, attempt_id=attempt, adjudication_id='adj1', destination=destination,
      destination_instance_ref=f'{destination.value}:in-memory:reference', governed_subject=subject, payload_identity=payload,
      operation_payload_digest=mutation_payload_digest(value), policy_id='pol', policy_version='1', authority_basis_refs=('user',), precondition_snapshot={'subject_version':1},
      authorized_completion_criterion='subject equals expected', effect_budget=budget, effects_consumed=0,
      auth_state=AuthState.ISSUED, issued_at='now', expires_at=expires_at, compensation_budget=comp, semantic_effect_key=key,
      canonical_effect_version=canonical_version, authority_instance_ref=authority_instance, issuer_ref=issuer,
      issuer_proof_ref=proof, route_enforcement_snapshot=route_enforcement, effect_kind=effect_kind,
      compensation_target_ref=comp_target, dedupe_evidence_valid_until=dedupe_until, semantic_identity_ref=semid,
      authority_decision_ref=decision, reissued_from_authorization_ref=reissued_from, capability_snapshot_ref=cap.snapshot_ref,
      capability_epoch=cap.capability_epoch, durability_profile_version=cap.durability_profile_version,
      semantic_migration_ref=semantic_migration_ref, compensation_root_effect_ref=comp_root,
      compensation_parent_effect_ref=comp_parent, compensation_depth=comp_depth, max_compensation_depth=max_comp_depth,
      schema_version='0.4.7')

def migration(ref, predecessor_auth, successor_auth, *, issuer='TAM_MIGRATION_LOCAL', proof_ref=None, relation=SemanticEquivalence.SEMANTICALLY_EQUIVALENT):
    return SemanticMigrationRecord(ref,predecessor_auth.destination.value,predecessor_auth.canonical_effect_version,
      predecessor_auth.semantic_effect_key,predecessor_auth.semantic_identity_ref,successor_auth.canonical_effect_version,
      successor_auth.semantic_effect_key,successor_auth.semantic_identity_ref,relation,issuer,proof_ref or f'proof:{ref}')
