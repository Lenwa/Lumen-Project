from dataclasses import dataclass, field, asdict
from typing import Optional, Any
from .enums import *

@dataclass(frozen=True)
class SourceContribution:
    origin_ref: str
    origin_authority_class: str
    current_authority_class: str
    independence_group_id: Optional[str]=None
    independence_status: IndependenceStatus=IndependenceStatus.UNKNOWN
    transformation_refs: tuple[str,...]=()
    elevation_event_ref: Optional[str]=None
    recorded_at: Optional[str]=None
    observed_at: Optional[str]=None
    valid_from: Optional[str]=None
    valid_to: Optional[str]=None
    source_snapshot_id: Optional[str]=None
    contribution_id: Optional[str]=None
    root_origin_ref: Optional[str]=None
    root_snapshot_id: Optional[str]=None
    lineage_path_refs: tuple[str,...]=()
    root_attestation_ref: Optional[str]=None

@dataclass(frozen=True)
class EvidenceSetManifest:
    manifest_id: str
    expected_contribution_ids: tuple[str,...]
    expected_set_digest: str
    expected_count: int
    completeness_required: bool=True
    snapshot_ref: Optional[str]=None
    expected_contribution_fingerprints: tuple[str,...]=()
    adjudication_snapshot_ref: Optional[str]=None
    adjudication_id: Optional[str]=None

@dataclass(frozen=True)
class EvidenceRef:
    evidence_id: str
    source_ref: str
    source_snapshot_id: Optional[str]
    source_contributions: tuple[SourceContribution,...]
    aggregate_authority_class: Optional[str]=None
    contamination_refs: tuple[str,...]=()
    evidence_set_manifest: Optional[EvidenceSetManifest]=None

@dataclass(frozen=True)
class TransitionRecord:
    transition_id: str
    created_at: str
    producer_ref: str
    semantic_type: str
    governed_subject: str
    requested_destination: Destination
    requested_effect: str
    producer_expected_state_proposal: Optional[str]
    payload_identity: Optional[str]
    authority_basis_refs: tuple[str,...]
    evidence_refs: tuple[str,...]=()
    observed_at: Optional[str]=None
    valid_from: Optional[str]=None
    valid_to: Optional[str]=None
    conflict_set_id: Optional[str]=None
    lineage_refs: tuple[str,...]=()
    semantic_effect_key: Optional[str]=None
    canonical_effect_version: Optional[str]=None
    authority_instance_ref: Optional[str]=None
    semantic_identity_ref: Optional[str]=None

@dataclass(frozen=True)
class AdjudicationRecord:
    adjudication_id: str
    transition_id: str
    policy_id: str
    policy_version: str
    precondition_snapshot: dict[str,Any]
    adjudication_disposition: Disposition
    reason_codes: tuple[str,...]
    missing_requirements: tuple[str,...]
    authorized_completion_criterion: Optional[str]
    evidence_snapshot_refs: tuple[str,...]
    decided_at: str
    evidence_set_manifest_refs: tuple[str,...]=()

@dataclass(frozen=True)
class GovernanceLifecycleRecord:
    lifecycle_event_id: str
    transition_id: str
    lifecycle_seq: int
    governance_state: GovernanceState
    prior_state_ref: Optional[str]
    attempt_id: Optional[str]
    reason_codes: tuple[str,...]
    authority_ref: str
    effective_at: str

@dataclass(frozen=True)
class AttemptRecord:
    attempt_id: str
    transition_id: str
    adjudication_id: str
    authorization_id: str
    attempt_number: int
    adapter_id: str
    destination: Destination
    started_at: str
    ended_at: Optional[str]=None
    transport_result: Optional[str]=None
    receipt_refs: tuple[str,...]=()

@dataclass(frozen=True)
class CapabilitySnapshot:
    snapshot_ref: str
    capability_epoch: str
    enforcement_level: EnforcementLevel
    trusted_core_occluded: bool
    destination_occluded: bool
    ledger_failure_domain_ok: bool
    semantic_equivalence_defined: bool
    destination_effect_survival_until: Optional[str]
    durability_profile_version: str
    measured_at: str
    valid_until: str
    issuer_ref: str
    snapshot_digest: str
    safety_margin_seconds: int=1

@dataclass(frozen=True)
class SemanticMigrationRecord:
    migration_ref: str
    route_id: str
    predecessor_version: str
    predecessor_effect_key: str
    predecessor_semantic_identity_ref: str
    successor_version: str
    successor_effect_key: str
    successor_semantic_identity_ref: str
    relation: SemanticEquivalence
    issuer_ref: str
    proof_ref: str

@dataclass(frozen=True)
class AuthorizationRecord:
    authorization_id: str
    transition_id: str
    attempt_id: str
    adjudication_id: str
    destination: Destination
    destination_instance_ref: str
    governed_subject: str
    payload_identity: Optional[str]
    operation_payload_digest: str
    policy_id: str
    policy_version: str
    authority_basis_refs: tuple[str,...]
    precondition_snapshot: dict[str,Any]
    authorized_completion_criterion: str
    effect_budget: int=1
    effects_consumed: int=0
    auth_state: AuthState=AuthState.ISSUED
    issued_at: str=''
    expires_at: Optional[str]=None
    compensation_budget: int=0
    semantic_effect_key: Optional[str]=None
    canonical_effect_version: str='1'
    authority_instance_ref: Optional[str]=None
    issuer_ref: str='TAM_LOCAL'
    issuer_proof_ref: Optional[str]=None
    route_enforcement_snapshot: EnforcementLevel=EnforcementLevel.MEDIATED
    effect_kind: EffectKind=EffectKind.PRIMARY
    compensation_target_ref: Optional[str]=None
    dedupe_evidence_valid_until: Optional[str]=None
    semantic_identity_ref: Optional[str]=None
    authority_decision_ref: Optional[str]=None
    reissued_from_authorization_ref: Optional[str]=None
    capability_snapshot_ref: Optional[str]=None
    capability_epoch: Optional[str]=None
    durability_profile_version: Optional[str]=None
    semantic_migration_ref: Optional[str]=None
    compensation_root_effect_ref: Optional[str]=None
    compensation_parent_effect_ref: Optional[str]=None
    compensation_depth: int=0
    max_compensation_depth: int=1
    schema_version: str='0.4.7'

@dataclass(frozen=True)
class ReconciliationRecord:
    reconciliation_id: str
    transition_id: str
    attempt_id: str
    authorized_completion_criterion: str
    observed_evidence_refs: tuple[str,...]
    governance_state: GovernanceState
    reconcile_reason_codes: tuple[str,...]
    next_action: Optional[str]
    reconciled_at: str

@dataclass(frozen=True)
class PolicyRecord:
    policy_id: str
    version: str
    policy_kind: str
    scope: dict[str,Any]
    requirements: dict[str,Any]
    change_authority_ref: str
    parent_version: Optional[str]
    supersedes: Optional[str]
    effective_from: str
    retired_at: Optional[str]=None
    policy_digest: Optional[str]=None

@dataclass(frozen=True)
class AuditEvent:
    audit_event_id: str
    correlation_id: str
    event_type: str
    actor_component_ref: str
    subject_refs: tuple[str,...]
    event_payload: dict[str,Any]
    recorded_at: str
    lifecycle_event_id: Optional[str]=None

@dataclass(frozen=True)
class FinalityEvidence:
    finality_status: FinalityStatus
    route_id: str
    evidence_ref: str
    authoritative: bool
    checked_at: str
    finality_policy_version: str='1'
    authority_instance_ref: Optional[str]=None
    semantic_identity_ref: Optional[str]=None
    reservation_ref: Optional[str]=None
    reservation_epoch_ref: Optional[str]=None
    destination_transaction_ref: Optional[str]=None
    issuer_ref: Optional[str]=None
    observation_ref: Optional[str]=None

@dataclass(frozen=True)
class RetrospectiveIntegrityEvidence:
    evidence_id: str
    detected_at: str
    trigger: RetrospectiveTrigger
    historically_authoritative: bool
    challenged_checkpoint_hash: str
    challenged_transition_count: int
    challenged_transition_id: str
    challenged_transaction_id: str
    commit_record_hash: str
    predecessor_checkpoint_hash: Optional[str]
    lineage_id: str
    genesis_hash: str
    breach_class: RetrospectiveBreachClass
    hard_invariant_id: Optional[str]
    governing_protocol_version: str
    validator_or_replay_id: str
    validator_or_replay_version: str
    expected_value_or_hash: Optional[str]
    observed_value_or_hash: Optional[str]
    delta_ref: Optional[str]
    acceptance_proof_ref: Optional[str]
    replay_input_refs: tuple[str,...]=()
    state_object_ref: Optional[str]=None
    lineage_record_refs: tuple[str,...]=()
    checkpoint_ref: Optional[str]=None
    first_invalid_transition_id: Optional[str]=None
    greatest_verified_valid_ancestor_checkpoint_hash: Optional[str]=None
    affected_descendant_transition_ids: tuple[str,...]=()
    evidence_complete: bool=False
    provenance_refs: tuple[str,...]=()
    evidence_digest: str=''

@dataclass(frozen=True)
class RevocationVerdict:
    verdict_id: str
    evidence_id: str
    challenged_checkpoint_hash: str
    challenged_transition_id: str
    disposition: RetrospectiveDisposition
    revocation_root_transition_id: Optional[str]
    greatest_verified_valid_ancestor_checkpoint_hash: Optional[str]
    affected_descendant_transition_ids: tuple[str,...]
    reason_codes: tuple[str,...]
    policy_id: str
    policy_version: str
    decided_at: str
    verdict_digest: str=''



def as_jsonable(obj):
    d=asdict(obj)
    def conv(v):
        if isinstance(v, StrEnum): return v.value
        if isinstance(v, tuple): return [conv(x) for x in v]
        if isinstance(v, list): return [conv(x) for x in v]
        if isinstance(v, dict): return {k:conv(x) for k,x in v.items()}
        return v
    return conv(d)


def authorization_from_jsonable(d:dict):
    x=dict(d)
    if x.get('schema_version')!='0.4.7': raise ValueError('AuthorizationRecord schema_version must be 0.4.7')
    x['destination']=Destination(x['destination'])
    x['auth_state']=AuthState(x.get('auth_state',AuthState.ISSUED.value))
    x['route_enforcement_snapshot']=EnforcementLevel(x.get('route_enforcement_snapshot',EnforcementLevel.MEDIATED.value))
    x['effect_kind']=EffectKind(x.get('effect_kind',EffectKind.PRIMARY.value))
    x['authority_basis_refs']=tuple(x.get('authority_basis_refs') or ())
    x['precondition_snapshot']=dict(x.get('precondition_snapshot') or {})
    return AuthorizationRecord(**x)


def retrospective_evidence_from_jsonable(d:dict):
    x=dict(d)
    x['trigger']=RetrospectiveTrigger(x['trigger'])
    x['breach_class']=RetrospectiveBreachClass(x['breach_class'])
    for k in ('replay_input_refs','lineage_record_refs','affected_descendant_transition_ids','provenance_refs'):
        x[k]=tuple(x.get(k) or ())
    return RetrospectiveIntegrityEvidence(**x)

def revocation_verdict_from_jsonable(d:dict):
    x=dict(d)
    x['disposition']=RetrospectiveDisposition(x['disposition'])
    x['affected_descendant_transition_ids']=tuple(x.get('affected_descendant_transition_ids') or ())
    x['reason_codes']=tuple(x.get('reason_codes') or ())
    return RevocationVerdict(**x)
