from .models import FinalityEvidence
from .enums import FinalityStatus

DEFAULT_FINALITY_ISSUER='DESTINATION_FINALITY_LOCAL'

def _ev(status, route_id, evidence_ref, authoritative, checked_at, policy_version, *, authority_instance_ref=None,
        semantic_identity_ref=None, reservation_epoch_ref=None, destination_transaction_ref=None,
        issuer_ref=DEFAULT_FINALITY_ISSUER, observation_ref=None):
    return FinalityEvidence(status,route_id,evidence_ref,authoritative,checked_at,policy_version,
      authority_instance_ref,semantic_identity_ref,reservation_epoch_ref,reservation_epoch_ref,
      destination_transaction_ref,issuer_ref,observation_ref)

def committed(route_id, evidence_ref, checked_at='now', policy_version='1', *, authority_instance_ref=None,
              semantic_identity_ref=None, reservation_epoch_ref=None, reservation_ref=None,
              destination_transaction_ref=None, issuer_ref=DEFAULT_FINALITY_ISSUER, observation_ref=None):
    epoch=reservation_epoch_ref or reservation_ref
    return _ev(FinalityStatus.COMMITTED,route_id,evidence_ref,True,checked_at,policy_version,
      authority_instance_ref=authority_instance_ref,semantic_identity_ref=semantic_identity_ref,
      reservation_epoch_ref=epoch,destination_transaction_ref=destination_transaction_ref,
      issuer_ref=issuer_ref,observation_ref=observation_ref)

def non_committed(route_id, evidence_ref, checked_at='now', policy_version='1', authoritative=True, *, authority_instance_ref=None,
                  semantic_identity_ref=None, reservation_epoch_ref=None, reservation_ref=None,
                  destination_transaction_ref=None, issuer_ref=DEFAULT_FINALITY_ISSUER, observation_ref=None):
    epoch=reservation_epoch_ref or reservation_ref
    return _ev(FinalityStatus.NON_COMMITTED,route_id,evidence_ref,authoritative,checked_at,policy_version,
      authority_instance_ref=authority_instance_ref,semantic_identity_ref=semantic_identity_ref,
      reservation_epoch_ref=epoch,destination_transaction_ref=destination_transaction_ref,
      issuer_ref=issuer_ref,observation_ref=observation_ref)

def inconclusive(route_id, evidence_ref='weak-negative', checked_at='now', policy_version='1', *, authority_instance_ref=None,
                 semantic_identity_ref=None, reservation_epoch_ref=None, reservation_ref=None,
                 destination_transaction_ref=None, issuer_ref=DEFAULT_FINALITY_ISSUER, observation_ref=None):
    epoch=reservation_epoch_ref or reservation_ref
    return _ev(FinalityStatus.INCONCLUSIVE,route_id,evidence_ref,False,checked_at,policy_version,
      authority_instance_ref=authority_instance_ref,semantic_identity_ref=semantic_identity_ref,
      reservation_epoch_ref=epoch,destination_transaction_ref=destination_transaction_ref,
      issuer_ref=issuer_ref,observation_ref=observation_ref)

def finality_binding_matches(evidence:FinalityEvidence, *, route_id, authority_instance_ref, semantic_identity_ref,
                             reservation_epoch_ref, trusted_issuers=None, require_transaction=False,
                             require_observation=True):
    if not evidence: return False
    if evidence.route_id != route_id: return False
    if evidence.authority_instance_ref != authority_instance_ref: return False
    if evidence.semantic_identity_ref != semantic_identity_ref: return False
    ev_epoch=evidence.reservation_epoch_ref or evidence.reservation_ref
    if ev_epoch != reservation_epoch_ref: return False
    if trusted_issuers is not None and evidence.issuer_ref not in set(trusted_issuers): return False
    if require_observation and not evidence.observation_ref: return False
    if require_transaction and not evidence.destination_transaction_ref: return False
    return True

def proves_non_commit(evidence:FinalityEvidence, *, route_id=None, authority_instance_ref=None, semantic_identity_ref=None,
                      reservation_epoch_ref=None, reservation_ref=None, trusted_issuers=None):
    if not (evidence and evidence.authoritative and evidence.finality_status==FinalityStatus.NON_COMMITTED): return False
    if route_id is None: return bool(evidence.observation_ref)
    epoch=reservation_epoch_ref or reservation_ref
    return finality_binding_matches(evidence,route_id=route_id,authority_instance_ref=authority_instance_ref,
      semantic_identity_ref=semantic_identity_ref,reservation_epoch_ref=epoch,trusted_issuers=trusted_issuers,
      require_transaction=False,require_observation=True)

def proves_commit(evidence:FinalityEvidence, *, route_id, authority_instance_ref, semantic_identity_ref,
                  reservation_epoch_ref, trusted_issuers=None):
    if not (evidence and evidence.authoritative and evidence.finality_status==FinalityStatus.COMMITTED): return False
    return finality_binding_matches(evidence,route_id=route_id,authority_instance_ref=authority_instance_ref,
      semantic_identity_ref=semantic_identity_ref,reservation_epoch_ref=reservation_epoch_ref,
      trusted_issuers=trusted_issuers,require_transaction=True,require_observation=True)
