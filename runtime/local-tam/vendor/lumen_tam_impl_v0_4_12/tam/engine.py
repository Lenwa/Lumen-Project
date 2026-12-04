from .enums import *
from .policy import defer_state

def classify_route(destination):
    return {Destination.HISTORY:Disposition.ROUTE_HISTORY,Destination.CURRENT_CANONICAL:Disposition.ROUTE_CANONICAL,Destination.NATIVE_MIRROR:Disposition.ROUTE_NATIVE_MIRROR}.get(destination,Disposition.NO_CHANGE)

def route_preflight(destination, readiness):
    if readiness!=RouteReadiness.READY:
        return False, readiness.value
    return True,'READY'

def trusted_completion_criterion(requested_effect, producer_proposal, route_policy):
    # Producer proposal is never authoritative by itself.
    return route_policy.get('completion_criterion') or f'EFFECT:{requested_effect}'

def fresh_adjudication_required(prior_state, route_requested):
    return route_requested and prior_state in {GovernanceState.BRANCHED,GovernanceState.QUARANTINED,GovernanceState.ACTIVE_PENDING,GovernanceState.BLOCKED_STABLE}

def route_enforcement_change_invalidates_authorization(old_level, current_level):
    # Both upgrades and downgrades change the adjudicated capability basis.
    return current_level != old_level

def route_downgrade_invalidates_authorization(old_level, current_level):
    # Compatibility alias retained for callers; v0.4 semantics invalidate any enforcement change.
    return route_enforcement_change_invalidates_authorization(old_level,current_level)
