import json
from pathlib import Path
import jsonschema

ROOT=Path(__file__).resolve().parents[1]
SCHEMAS=ROOT/'schemas'

def test_schema_gate_all_schemas_are_valid_jsonschema():
    for p in SCHEMAS.glob('*.schema.json'):
        schema=json.loads(p.read_text())
        cls=jsonschema.validators.validator_for(schema)
        cls.check_schema(schema)

def test_transition_schema_rejects_missing_identity():
    schema=json.loads((SCHEMAS/'TransitionRecord.schema.json').read_text())
    instance={'schema_version':'0.4','created_at':'now','producer_ref':'sol','semantic_type':'fact','governed_subject':'s','requested_destination':'HISTORY','requested_effect':'x','authority_basis_refs':['user']}
    errors=list(jsonschema.Draft202012Validator(schema).iter_errors(instance))
    assert any('transition_id' in e.message for e in errors)

def test_authorization_schema_requires_exact_core_binding():
    schema=json.loads((SCHEMAS/'AuthorizationRecord.schema.json').read_text())
    valid={'schema_version':'0.4.7','authorization_id':'a','transition_id':'t','attempt_id':'x','adjudication_id':'j','destination':'HISTORY','destination_instance_ref':'HISTORY:in-memory:reference','governed_subject':'s','payload_identity':'d','operation_payload_digest':'sha256:'+'0'*64,'policy_id':'p','policy_version':'1','authority_basis_refs':['user'],'precondition_snapshot':{'subject_version':1},'authorized_completion_criterion':'readback','effect_budget':1,'effects_consumed':0,'auth_state':'ISSUED','issued_at':'now','expires_at':None,'compensation_budget':0,'semantic_effect_key':'sha256:x','canonical_effect_version':'1','authority_instance_ref':'confirm-1','semantic_identity_ref':'semid:x','authority_decision_ref':'decision:confirm-1','issuer_ref':'TAM_LOCAL','issuer_proof_ref':'proof:decision:confirm-1','route_enforcement_snapshot':'MEDIATED','effect_kind':'PRIMARY','compensation_target_ref':None,'dedupe_evidence_valid_until':None,'reissued_from_authorization_ref':None,'semantic_migration_ref':None,'compensation_root_effect_ref':None,'compensation_parent_effect_ref':None,'capability_snapshot_ref':'capsnap:x','capability_epoch':'cap:1','durability_profile_version':'1','compensation_depth':0,'max_compensation_depth':1}
    jsonschema.Draft202012Validator(schema).validate(valid)

def test_authorization_runtime_roundtrip_matches_shipped_schema():
    from tests.helpers import auth
    from tam.models import as_jsonable, authorization_from_jsonable
    schema=json.loads((SCHEMAS/'AuthorizationRecord.schema.json').read_text())
    instance=as_jsonable(auth('schema114','ts114','xs114'))
    jsonschema.Draft202012Validator(schema).validate(instance)
    rebuilt=authorization_from_jsonable(instance)
    assert as_jsonable(rebuilt)==instance


def test_retrospective_schemas_accept_integrity_bound_records():
    from tam.models import RetrospectiveIntegrityEvidence, RevocationVerdict, as_jsonable
    from tam.enums import RetrospectiveTrigger, RetrospectiveBreachClass, RetrospectiveDisposition
    from tam.retrospective import finalize_evidence, finalize_verdict
    e=finalize_evidence(RetrospectiveIntegrityEvidence(
      evidence_id='rie:schema',detected_at='2026-09-08T21:00:00Z',trigger=RetrospectiveTrigger.DETERMINISTIC_REPLAY_FAILURE,
      historically_authoritative=True,challenged_checkpoint_hash='cp:n',challenged_transition_count=4,challenged_transition_id='t4',challenged_transaction_id='txn4',
      commit_record_hash='commit4',predecessor_checkpoint_hash='cp:3',lineage_id='lineage',genesis_hash='genesis',breach_class=RetrospectiveBreachClass.DETERMINISTIC_REPLAY_MISMATCH,
      hard_invariant_id='CANON-REPLAY-RESULT',governing_protocol_version='0.3.2',validator_or_replay_id='canonical-replay',validator_or_replay_version='0.3.2',
      expected_value_or_hash='expected',observed_value_or_hash='observed',delta_ref='delta4',acceptance_proof_ref='accept4',replay_input_refs=('input4',),state_object_ref='state4',
      lineage_record_refs=('prepare4','commit4'),checkpoint_ref='cpref4',first_invalid_transition_id='t4',greatest_verified_valid_ancestor_checkpoint_hash='cp:3',
      affected_descendant_transition_ids=('t5',),evidence_complete=True,provenance_refs=('witness4',)))
    v=finalize_verdict(RevocationVerdict('rv:schema',e.evidence_id,e.challenged_checkpoint_hash,e.challenged_transition_id,RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION,e.first_invalid_transition_id,
      e.greatest_verified_valid_ancestor_checkpoint_hash,e.affected_descendant_transition_ids,('HARD_ADMISSION_INVARIANT_FALSE_AT_ORIGINAL_CROSSING',),'retrospective-policy','1','2026-09-08T21:01:00Z'))
    for name,obj in [('RetrospectiveIntegrityEvidence.schema.json',e),('RevocationVerdict.schema.json',v)]:
        schema=json.loads((SCHEMAS/name).read_text()); jsonschema.Draft202012Validator(schema).validate(as_jsonable(obj))
