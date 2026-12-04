from tam.enums import Disposition
from tam.models import AdjudicationRecord

from coupling.identity import digest, stable_id

from .workbook_plan import HistoryRecordSchemaError, build_history_write_plan
from .evidence import EvidenceCoverageError, validate_evidence_coverage


class StandingHistoryPolicy:
    policy_id = "LUMEN_TAM_HISTORY_STANDING_APPEND_ONLY_v0.2"
    policy_version = "0.2"

    def __init__(self, grant):
        self.grant = grant

    def adjudicate(self, handoff, evidence, route):
        payload = handoff.payload
        record = payload.get("history_record")
        evidence_list = payload.get("evidence")
        evidence_coverage = payload.get("evidence_coverage")
        try:
            write_plan = build_history_write_plan(record) if isinstance(record, dict) else None
        except HistoryRecordSchemaError:
            write_plan = None
        try:
            coverage = validate_evidence_coverage(
                record, evidence_coverage,
                handoff_source_ref=handoff.source_ref, handoff_source_hash=handoff.source_hash,
            ) if isinstance(record, dict) else None
        except EvidenceCoverageError:
            coverage = None
        requirements = (
            route.classified_route == "HISTORY_STANDING",
            handoff.transition_kind == self.grant["allowed_transition_kind"],
            handoff.trigger_class in set(self.grant["allowed_trigger_classes"]),
            payload.get("requested_action") == self.grant["allowed_requested_action"],
            payload.get("admission_basis") == self.grant["allowed_admission_basis"],
            payload.get("authority_mode") == "STANDING_HISTORY_JOURNAL_DELEGATION",
            isinstance(record, dict),
            isinstance(record, dict) and record.get("schema") == self.grant["history_record_schema"],
            isinstance(record, dict) and isinstance(record.get("summary"), str) and bool(record.get("summary", "").strip()),
            isinstance(record, dict) and isinstance(record.get("record_type"), str) and bool(record.get("record_type", "").strip()),
            write_plan is not None,
            coverage is not None,
            isinstance(evidence_list, list),
            bool(evidence_list),
        )
        allowed = all(requirements)
        missing = [] if allowed else ["TAM_STANDING_HISTORY_REQUIREMENTS_UNMET"]
        return AdjudicationRecord(
            adjudication_id=stable_id("adj", handoff.transition_id),
            transition_id=handoff.transition_id,
            policy_id=self.policy_id,
            policy_version=self.policy_version,
            precondition_snapshot={
                "route_decision": route.route_decision_id,
                "evidence_digest": digest(evidence.to_dict()),
                "history_record_digest": digest(record) if isinstance(record, dict) else None,
                "evidence_coverage_digest": digest(coverage) if isinstance(coverage, dict) else None,
            },
            adjudication_disposition=Disposition.ROUTE_HISTORY if allowed else Disposition.REJECT,
            reason_codes=("TAM_STANDING_HISTORY_ADMISSION_GRANTED",) if allowed else tuple(missing),
            missing_requirements=tuple(missing),
            authorized_completion_criterion=(
                "exact admitted HISTORY journal event is independently Library-readable and hash-bound under the same effect identity"
                if allowed else None
            ),
            evidence_snapshot_refs=(evidence.evidence_id,),
            decided_at=handoff.created_at,
        )
