from dataclasses import dataclass
from .destination import SupervisedLibraryHistoryDestination
from coupling.identity import stable_id
from coupling.wire import RouteDecision
from coupling.routing import RouteRejected

@dataclass(frozen=True)
class SealedLiveHistoryRoute:
    library_file_id: str
    library_path: str
    destination_instance_ref: str
    allowed_route: str = "HISTORY_LIVE_SUPERVISED"

    @classmethod
    def from_destination(cls, destination):
        if type(destination) is not SupervisedLibraryHistoryDestination:
            raise TypeError("live route requires exact supervised Library HISTORY destination")
        att = destination.binding_attestation()
        return cls(att["library_file_id"], att["library_path"], att["destination_instance_ref"])

class SupervisedLiveRouteClassifier:
    POLICY_ID = "LUMEN_COUPLING_HISTORY_LIVE_SUPERVISED_ROUTE_v0.3"
    def __init__(self, sealed_route):
        if type(sealed_route) is not SealedLiveHistoryRoute:
            raise TypeError("classifier requires exact sealed live HISTORY route")
        self.sealed_route = sealed_route

    def assert_destination(self, destination):
        att = destination.binding_attestation(); exp = self.sealed_route
        if (att.get("library_file_id") != exp.library_file_id or
            att.get("library_path") != exp.library_path or
            att.get("destination_instance_ref") != exp.destination_instance_ref or
            att.get("route_kind") != "SUPERVISED_LIBRARY_HISTORY" or
            att.get("mutation_mode") != "EXTERNAL_SUPERVISED_CAS_ONLY" or
            att.get("live") is not True):
            raise RouteRejected(RouteDecision(
                route_decision_id="route:live-binding-mismatch", transition_id="BOOTSTRAP",
                requested_hint="", classified_route="BLOCKED",
                destination_instance_ref=exp.destination_instance_ref,
                policy_id=self.POLICY_ID, disposition="REJECT",
                reason_codes=["SEALED_LIVE_HISTORY_BINDING_MISMATCH"],
            ))
        return True

    def classify(self, handoff):
        requested = handoff.payload.get("coupling_route")
        allowed = (
            requested == self.sealed_route.allowed_route and
            handoff.payload.get("requested_action") == "INERT_LIVE_HISTORY_ACCEPTANCE_CHECK" and
            handoff.payload.get("admission_basis") == "SUPERVISED_LIVE_HISTORY_ACCEPTANCE" and
            handoff.payload.get("user_authorization") == "EXPLICIT_THIS_TURN" and
            handoff.transition_kind == "CONTINUITY_ADMIT"
        )
        decision = RouteDecision(
            route_decision_id=stable_id("route", handoff.transition_id),
            transition_id=handoff.transition_id,
            requested_hint=str(requested or ""),
            classified_route="HISTORY_LIVE_SUPERVISED" if allowed else "BLOCKED",
            destination_instance_ref=self.sealed_route.destination_instance_ref,
            policy_id=self.POLICY_ID,
            disposition="ROUTE_HISTORY" if allowed else "REJECT",
            reason_codes=["SUPERVISED_LIVE_HISTORY_ROUTE_REDERIVED", "SEALED_LIVE_DESTINATION_BINDING_VERIFIED"] if allowed else ["ROUTE_NOT_ALLOWED"],
        )
        if not allowed:
            raise RouteRejected(decision)
        return decision
