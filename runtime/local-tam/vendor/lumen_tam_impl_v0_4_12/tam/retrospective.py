import hashlib, json
from dataclasses import replace
from .models import RetrospectiveIntegrityEvidence, RevocationVerdict, as_jsonable
from .enums import RetrospectiveDisposition, RetrospectiveBreachClass, RetrospectiveTrigger

class RetrospectiveIntegrityError(ValueError):
    pass

def _canon(obj):
    return json.dumps(obj,sort_keys=True,separators=(',',':'),ensure_ascii=False)

def _digest(obj):
    return 'sha256:'+hashlib.sha256(_canon(obj).encode()).hexdigest()

DETERMINISTIC_REVOCATION_CLASSES=frozenset({
    RetrospectiveBreachClass.LINEAGE_IMPOSSIBLE,
    RetrospectiveBreachClass.COMMIT_HASH_MISMATCH,
    RetrospectiveBreachClass.DETERMINISTIC_REPLAY_MISMATCH,
    RetrospectiveBreachClass.INVALID_ACCEPTANCE_PROOF,
    RetrospectiveBreachClass.ADMISSION_SCHEMA_INVARIANT_FALSE,
    RetrospectiveBreachClass.OTHER_DETERMINISTIC_ADMISSION_BREACH,
})
ALLOWED_TRIGGERS=frozenset({
    RetrospectiveTrigger.LINEAGE_CHECKPOINT_CONTRADICTION,
    RetrospectiveTrigger.DETERMINISTIC_REPLAY_FAILURE,
    RetrospectiveTrigger.ADMISSION_INVARIANT_EVIDENCE,
    RetrospectiveTrigger.HUMAN_GOVERNANCE_AUDIT,
})

def retrospective_trigger_allowed(trigger):
    try: trigger=trigger if isinstance(trigger,RetrospectiveTrigger) else RetrospectiveTrigger(trigger)
    except Exception: return False
    return trigger in ALLOWED_TRIGGERS

def evidence_material(evidence:RetrospectiveIntegrityEvidence):
    d=as_jsonable(evidence); d.pop('evidence_digest',None); return d

def evidence_digest(evidence:RetrospectiveIntegrityEvidence):
    return _digest(evidence_material(evidence))

def finalize_evidence(evidence:RetrospectiveIntegrityEvidence):
    return replace(evidence,evidence_digest=evidence_digest(evidence))

def forensic_binding_payload(evidence:RetrospectiveIntegrityEvidence):
    """Minimal trusted-object payload that exact-binds the complete envelope.

    The evidence digest commits every evidence field, including the canonical
    forensic topology and provenance refs. Producer identity/version are also
    carried explicitly so the trusted-object registry can enforce producer
    class separately from caller-supplied envelope fields.
    """
    return {
        'evidence_id': evidence.evidence_id,
        'evidence_digest': evidence.evidence_digest,
        'validator_or_replay_id': evidence.validator_or_replay_id,
        'validator_or_replay_version': evidence.validator_or_replay_version,
        'challenged_checkpoint_hash': evidence.challenged_checkpoint_hash,
        'challenged_transition_id': evidence.challenged_transition_id,
    }

def validate_evidence(evidence:RetrospectiveIntegrityEvidence):
    if not isinstance(evidence,RetrospectiveIntegrityEvidence): raise RetrospectiveIntegrityError('retrospective evidence object required')
    if evidence.evidence_digest != evidence_digest(evidence): raise RetrospectiveIntegrityError('retrospective evidence digest mismatch')
    if not retrospective_trigger_allowed(evidence.trigger): raise RetrospectiveIntegrityError('retrospective trigger is not allowed')
    if not evidence.evidence_id or not evidence.challenged_checkpoint_hash or not evidence.challenged_transition_id:
        raise RetrospectiveIntegrityError('challenged authority identity is incomplete')
    if isinstance(evidence.challenged_transition_count,bool) or not isinstance(evidence.challenged_transition_count,int) or evidence.challenged_transition_count < 0:
        raise RetrospectiveIntegrityError('challenged transition count must be a non-negative integer')
    if evidence.breach_class == RetrospectiveBreachClass.FORWARD_CORRECTION:
        return True
    if evidence.breach_class in DETERMINISTIC_REVOCATION_CLASSES:
        required=(evidence.hard_invariant_id,evidence.governing_protocol_version,evidence.validator_or_replay_id,
                  evidence.validator_or_replay_version,evidence.delta_ref,evidence.acceptance_proof_ref,evidence.state_object_ref,
                  evidence.checkpoint_ref,evidence.first_invalid_transition_id,evidence.greatest_verified_valid_ancestor_checkpoint_hash)
        if not all(required) or not evidence.replay_input_refs or not evidence.lineage_record_refs:
            raise RetrospectiveIntegrityError('deterministic retrospective evidence is structurally incomplete')
        if evidence.expected_value_or_hash is None or evidence.observed_value_or_hash is None:
            raise RetrospectiveIntegrityError('deterministic retrospective evidence requires expected and observed values')
        if evidence.expected_value_or_hash == evidence.observed_value_or_hash:
            raise RetrospectiveIntegrityError('deterministic breach evidence does not demonstrate a mismatch')
        if not evidence.evidence_complete:
            raise RetrospectiveIntegrityError('deterministic retrospective evidence is not marked complete by the forensic producer')
        if not evidence.provenance_refs:
            raise RetrospectiveIntegrityError('deterministic retrospective evidence requires governed forensic provenance')
    return True

def verdict_material(verdict:RevocationVerdict):
    d=as_jsonable(verdict); d.pop('verdict_digest',None); return d

def verdict_digest(verdict:RevocationVerdict):
    return _digest(verdict_material(verdict))

def finalize_verdict(verdict:RevocationVerdict):
    return replace(verdict,verdict_digest=verdict_digest(verdict))

def validate_verdict(verdict:RevocationVerdict):
    if not isinstance(verdict,RevocationVerdict): raise RetrospectiveIntegrityError('revocation verdict object required')
    if verdict.verdict_digest != verdict_digest(verdict): raise RetrospectiveIntegrityError('revocation verdict digest mismatch')
    if verdict.disposition==RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION:
        if not verdict.revocation_root_transition_id: raise RetrospectiveIntegrityError('revocation verdict requires first invalid transition identity')
        if not verdict.greatest_verified_valid_ancestor_checkpoint_hash: raise RetrospectiveIntegrityError('revocation verdict requires greatest verified valid ancestor')
    else:
        if verdict.revocation_root_transition_id is not None or verdict.greatest_verified_valid_ancestor_checkpoint_hash is not None or tuple(verdict.affected_descendant_transition_ids):
            raise RetrospectiveIntegrityError('non-revocation verdict must not carry recovery/revocation topology')
    return True

def adjudicate_retrospective(evidence:RetrospectiveIntegrityEvidence, *, verdict_id, policy_id, policy_version, decided_at):
    validate_evidence(evidence)
    if not evidence.historically_authoritative:
        disposition=RetrospectiveDisposition.INSUFFICIENT_RETROSPECTIVE_EVIDENCE
        reasons=('AUTHORITY_WAS_NEVER_GRANTED','ORDINARY_ADMISSION_FAILURE_PATH')
        root=None; ancestor=None; descendants=()
    elif evidence.breach_class==RetrospectiveBreachClass.FORWARD_CORRECTION:
        disposition=RetrospectiveDisposition.FORWARD_SUPERSESSION
        reasons=('ORIGINAL_ADMISSION_REMAINS_VALID','FORWARD_GOVERNED_CORRECTION_REQUIRED')
        root=None; ancestor=None; descendants=()
    elif evidence.breach_class in DETERMINISTIC_REVOCATION_CLASSES and evidence.evidence_complete:
        disposition=RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION
        reasons=('HARD_ADMISSION_INVARIANT_FALSE_AT_ORIGINAL_CROSSING','CANONICAL_AUTHORITY_REVOKED','DESCENDANT_AUTHORITY_INHERITANCE_INVALID')
        root=evidence.first_invalid_transition_id
        ancestor=evidence.greatest_verified_valid_ancestor_checkpoint_hash
        descendants=tuple(evidence.affected_descendant_transition_ids)
    else:
        disposition=RetrospectiveDisposition.INSUFFICIENT_RETROSPECTIVE_EVIDENCE
        reasons=('RETROSPECTIVE_THRESHOLD_NOT_MET',)
        root=None; ancestor=None; descendants=()
    return finalize_verdict(RevocationVerdict(
        verdict_id=verdict_id,evidence_id=evidence.evidence_id,challenged_checkpoint_hash=evidence.challenged_checkpoint_hash,
        challenged_transition_id=evidence.challenged_transition_id,disposition=disposition,revocation_root_transition_id=root,
        greatest_verified_valid_ancestor_checkpoint_hash=ancestor,affected_descendant_transition_ids=descendants,
        reason_codes=reasons,policy_id=policy_id,policy_version=policy_version,decided_at=decided_at))

def validate_monotonic_witness_recovery(verdict:RevocationVerdict, *, current_witness_checkpoint_hash, current_witness_transition_count,
                                        proposed_witness_checkpoint_hash, proposed_witness_transition_count,
                                        proposed_authority_base_checkpoint_hash):
    """Boundary check: retrospective revocation changes current authority status, not historical latest-commit freshness."""
    validate_verdict(verdict)
    if verdict.disposition != RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION:
        raise RetrospectiveIntegrityError('witness-recovery validation applies only to retrospective revocation')
    if proposed_witness_checkpoint_hash != current_witness_checkpoint_hash or proposed_witness_transition_count != current_witness_transition_count:
        raise RetrospectiveIntegrityError('retrospective revocation must not decrement or rewrite the monotonic witness tip')
    if proposed_authority_base_checkpoint_hash != verdict.greatest_verified_valid_ancestor_checkpoint_hash:
        raise RetrospectiveIntegrityError('authority recovery base must equal the greatest verified valid ancestor from the verdict')
    return True
