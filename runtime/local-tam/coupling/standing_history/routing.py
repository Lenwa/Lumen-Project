from dataclasses import dataclass

from coupling.identity import stable_id
from coupling.routing import RouteRejected
from coupling.wire import RouteDecision

from .journal import AppendOnlyHistoryJournalDestination


@dataclass(frozen=True)
class SealedStandingHistoryRoute:
    journal_folder_path: str
    journal_store: dict
    baseline_library_file_id: str
    baseline_library_path: str
    baseline_library_version: int
    baseline_sha256: str
    destination_instance_ref: str
    allowed_route: str = "HISTORY_STANDING"

    @classmethod
    def from_destination(cls, destination, grant):
        if type(destination) is not AppendOnlyHistoryJournalDestination:
            raise TypeError("standing HISTORY route requires exact append-only journal destination")
        att = destination.binding_attestation()
        expected = grant["destination"]
        if att.get("journal_store") != expected.get("journal_store"):
            raise TypeError("standing HISTORY durable store differs from delegation grant")
        keys = (
            "journal_folder_path", "baseline_library_file_id", "baseline_library_path",
            "baseline_library_version", "baseline_sha256",
        )
        if any(att.get(k) != expected.get(k) for k in keys[1:]):
            raise TypeError("standing HISTORY journal destination differs from delegation grant")
        return cls(
            att["journal_folder_path"], att["journal_store"],
            att["baseline_library_file_id"], att["baseline_library_path"],
            att["baseline_library_version"], att["baseline_sha256"],
            att["destination_instance_ref"],
        )


class StandingHistoryRouteClassifier:
    POLICY_ID = "LUMEN_COUPLING_HISTORY_STANDING_JOURNAL_ROUTE_v0.2"

    def __init__(self, sealed_route, grant):
        if type(sealed_route) is not SealedStandingHistoryRoute:
            raise TypeError("classifier requires exact sealed standing HISTORY journal route")
        self.sealed_route = sealed_route
        self.grant = grant

    def assert_destination(self, destination):
        att = destination.binding_attestation()
        exp = self.sealed_route
        if (
            att.get("journal_folder_path") != exp.journal_folder_path
            or att.get("journal_store") != exp.journal_store
            or att.get("baseline_library_file_id") != exp.baseline_library_file_id
            or att.get("baseline_library_path") != exp.baseline_library_path
            or att.get("baseline_library_version") != exp.baseline_library_version
            or att.get("baseline_sha256") != exp.baseline_sha256
            or att.get("destination_instance_ref") != exp.destination_instance_ref
            or att.get("route_kind") != "APPEND_ONLY_HISTORY_JOURNAL"
            or att.get("mutation_mode") != "EXTERNAL_DURABLE_CREATE_ONLY_APPEND"
            or att.get("live") is not True
        ):
            raise RouteRejected(RouteDecision(
                route_decision_id="route:standing-history-journal-binding-mismatch",
                transition_id="BOOTSTRAP",
                requested_hint="",
                classified_route="BLOCKED",
                destination_instance_ref=exp.destination_instance_ref,
                policy_id=self.POLICY_ID,
                disposition="REJECT",
                reason_codes=["SEALED_STANDING_HISTORY_JOURNAL_BINDING_MISMATCH"],
            ))
        return True

    def classify(self, handoff):
        payload = handoff.payload
        requested = payload.get("coupling_route")
        allowed = (
            requested == self.sealed_route.allowed_route
            and payload.get("requested_action") == self.grant["allowed_requested_action"]
            and payload.get("admission_basis") == self.grant["allowed_admission_basis"]
            and payload.get("authority_mode") == "STANDING_HISTORY_JOURNAL_DELEGATION"
            and handoff.transition_kind == self.grant["allowed_transition_kind"]
            and handoff.trigger_class in set(self.grant["allowed_trigger_classes"])
        )
        decision = RouteDecision(
            route_decision_id=stable_id("route", handoff.transition_id),
            transition_id=handoff.transition_id,
            requested_hint=str(requested or ""),
            classified_route="HISTORY_STANDING" if allowed else "BLOCKED",
            destination_instance_ref=self.sealed_route.destination_instance_ref,
            policy_id=self.POLICY_ID,
            disposition="ROUTE_HISTORY" if allowed else "REJECT",
            reason_codes=(
                ["STANDING_HISTORY_JOURNAL_ROUTE_REDERIVED", "IMMUTABLE_BASELINE_BINDING_VERIFIED"]
                if allowed else ["ROUTE_NOT_ALLOWED"]
            ),
        )
        if not allowed:
            raise RouteRejected(decision)
        return decision
