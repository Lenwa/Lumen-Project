from tam.enums import Disposition
from tam.models import AdjudicationRecord
from coupling.identity import digest, stable_id

class SupervisedLiveHistoryPolicy:
    policy_id = "LUMEN_TAM_HISTORY_LIVE_SUPERVISED_INERT_v0.3"
    policy_version = "0.2"
    def adjudicate(self, handoff, evidence, route):
        requirements = (
            route.classified_route == "HISTORY_LIVE_SUPERVISED",
            handoff.payload.get("requested_action") == "INERT_LIVE_HISTORY_ACCEPTANCE_CHECK",
            handoff.payload.get("admission_basis") == "SUPERVISED_LIVE_HISTORY_ACCEPTANCE",
            handoff.payload.get("user_authorization") == "EXPLICIT_THIS_TURN",
            isinstance(handoff.payload.get("evidence"), list),
            bool(handoff.payload.get("evidence")),
        )
        allowed = all(requirements)
        missing = [] if allowed else ["TAM_SUPERVISED_LIVE_HISTORY_REQUIREMENTS_UNMET"]
        return AdjudicationRecord(
            adjudication_id=stable_id("adj", handoff.transition_id),
            transition_id=handoff.transition_id,
            policy_id=self.policy_id,
            policy_version=self.policy_version,
            precondition_snapshot={"route_decision": route.route_decision_id,
                                   "evidence_digest": digest(evidence.to_dict())},
            adjudication_disposition=Disposition.ROUTE_HISTORY if allowed else Disposition.REJECT,
            reason_codes=("TAM_SUPERVISED_LIVE_HISTORY_ADMISSION_GRANTED",) if allowed else tuple(missing),
            missing_requirements=tuple(missing),
            authorized_completion_criterion=("exact inert live-HISTORY acceptance row is independently Library-readable" if allowed else None),
            evidence_snapshot_refs=(evidence.evidence_id,),
            decided_at=handoff.created_at,
        )
