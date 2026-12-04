"""Narrow TAM-owned admission policy for the v0.1 sandbox frontier."""

from tam.enums import Disposition
from tam.models import AdjudicationRecord

from .identity import digest, stable_id


class TamAdmissionPolicy:
    policy_id = "LUMEN_TAM_HISTORY_SANDBOX_INERT_v0.1"
    policy_version = "0.1"

    def adjudicate(self, handoff, evidence, route):
        requirements = (
            route.classified_route == "HISTORY_SANDBOX",
            handoff.payload.get("requested_action") == "INERT_ACCEPTANCE_CHECK",
            isinstance(handoff.payload.get("evidence"), list),
            bool(handoff.payload.get("evidence")),
            handoff.payload.get("admission_basis") == "SUPERVISED_IMPLEMENTATION_TEST",
        )
        allowed = all(requirements)
        missing = [] if allowed else ["TAM_SANDBOX_ADMISSION_REQUIREMENTS_UNMET"]
        return AdjudicationRecord(
            adjudication_id=stable_id("adj", handoff.transition_id),
            transition_id=handoff.transition_id,
            policy_id=self.policy_id,
            policy_version=self.policy_version,
            precondition_snapshot={"route_decision": route.route_decision_id,
                                   "evidence_digest": digest(evidence.to_dict())},
            adjudication_disposition=Disposition.ROUTE_HISTORY if allowed else Disposition.REJECT,
            reason_codes=("TAM_SANDBOX_ADMISSION_GRANTED",) if allowed else tuple(missing),
            missing_requirements=tuple(missing),
            authorized_completion_criterion=("exact inert acceptance-check row is authoritatively readable"
                                             if allowed else None),
            evidence_snapshot_refs=(evidence.evidence_id,),
            decided_at=handoff.created_at,
        )

