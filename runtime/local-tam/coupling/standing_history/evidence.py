from __future__ import annotations

import re
from typing import Any


EVIDENCE_COVERAGE_SCHEMA = "LUMEN-HISTORY-EVIDENCE-COVERAGE-1"

# Fields whose factual/semantic content must be explicitly covered by source evidence.
# Administrative IDs/dates/status fields are intentionally excluded.
EVIDENCE_FIELDS = {
    "OBSERVATION": (
        "Context", "Observation", "Provenance",
        "Interpretation_or_Hypothesis", "Competing_Explanations_or_Confounds",
    ),
    "DECISION_REVISION": (
        "Prior_State", "New_State", "Reason_or_Evidence", "Provenance",
    ),
    "PROJECT_CHANGE": (
        "Component", "Change", "Reason", "Actor_or_Provenance", "Verification",
    ),
    "PROVENANCE": (
        "Topic", "User_Contribution", "Assistant_Contribution",
        "Joint_Development_or_Endorsement", "Current_Attribution",
    ),
    "GOAL_INTEREST": (
        "Topic", "Origin", "Evidence_Basis", "Current_Rationale", "Status_Notes",
    ),
    "SOURCE": (
        "File_Name", "Library_Path", "Library_File_ID", "Version_ID", "Role", "Evidence_Class",
    ),
}


class EvidenceCoverageError(ValueError):
    pass


def source_ids_from_record(record: dict[str, Any]) -> tuple[str, ...]:
    fields = record.get("fields") if isinstance(record, dict) else None
    raw = fields.get("Source_ID") if isinstance(fields, dict) else None
    if not isinstance(raw, str) or not raw.strip():
        raise EvidenceCoverageError("history record Source_ID is missing")
    ids = tuple(dict.fromkeys(re.findall(r"(?<![A-Za-z0-9_])SRC-\d{3,}(?![A-Za-z0-9_])", raw)))
    if not ids:
        raise EvidenceCoverageError("history record Source_ID contains no canonical SRC identifier")
    return ids


def _is_sha256(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", value) is not None


def validate_evidence_coverage(record: dict[str, Any], coverage: dict[str, Any], *,
                               handoff_source_ref: str, handoff_source_hash: str) -> dict[str, Any]:
    if not isinstance(coverage, dict) or coverage.get("schema") != EVIDENCE_COVERAGE_SCHEMA:
        raise EvidenceCoverageError("HISTORY evidence coverage attestation missing or wrong schema")

    required = {
        "schema", "coverage_status", "promotion_evidence_status", "primary_source_id",
        "primary_source_ref", "primary_source_hash", "source_bindings", "field_coverage",
        "assessment_summary",
    }
    if set(coverage) != required:
        raise EvidenceCoverageError("HISTORY evidence coverage attestation shape mismatch")

    record_type = record.get("record_type") if isinstance(record, dict) else None
    fields = record.get("fields") if isinstance(record, dict) else None
    if record_type not in EVIDENCE_FIELDS or not isinstance(fields, dict):
        raise EvidenceCoverageError("unsupported HISTORY record type for evidence coverage")

    record_source_ids = source_ids_from_record(record)
    bindings = coverage.get("source_bindings")
    if not isinstance(bindings, list) or not bindings:
        raise EvidenceCoverageError("HISTORY evidence source bindings missing")

    normalized_bindings: dict[str, dict[str, str]] = {}
    for item in bindings:
        if not isinstance(item, dict) or set(item) != {"source_id", "source_ref", "source_hash", "role"}:
            raise EvidenceCoverageError("HISTORY evidence source binding malformed")
        sid = item.get("source_id")
        if not isinstance(sid, str) or not re.fullmatch(r"SRC-\d{3,}", sid):
            raise EvidenceCoverageError("HISTORY evidence source_id malformed")
        if sid in normalized_bindings:
            raise EvidenceCoverageError("HISTORY evidence source_id duplicated")
        if not isinstance(item.get("source_ref"), str) or not item["source_ref"].strip():
            raise EvidenceCoverageError("HISTORY evidence source_ref missing")
        if not _is_sha256(item.get("source_hash")):
            raise EvidenceCoverageError("HISTORY evidence source_hash malformed")
        if item.get("role") not in {"PRIMARY_SEMANTIC_SUPPORT", "SUPPORTING", "IMPLEMENTATION_EVIDENCE", "AUDIT_EVIDENCE"}:
            raise EvidenceCoverageError("HISTORY evidence source role invalid")
        normalized_bindings[sid] = item

    if set(normalized_bindings) != set(record_source_ids):
        raise EvidenceCoverageError("HISTORY record Source_ID set does not match evidence source bindings")

    primary_id = coverage.get("primary_source_id")
    if primary_id not in normalized_bindings:
        raise EvidenceCoverageError("HISTORY evidence primary source is not bound")
    primary = normalized_bindings[primary_id]
    if coverage.get("primary_source_ref") != primary["source_ref"] or coverage.get("primary_source_hash") != primary["source_hash"]:
        raise EvidenceCoverageError("HISTORY evidence primary source identity mismatch")
    if handoff_source_ref != primary["source_ref"] or handoff_source_hash != primary["source_hash"]:
        raise EvidenceCoverageError("Sidecar source identity does not match HISTORY primary evidence source")

    field_coverage = coverage.get("field_coverage")
    if not isinstance(field_coverage, list):
        raise EvidenceCoverageError("HISTORY field coverage list missing")
    expected_fields = set(EVIDENCE_FIELDS[record_type])
    seen_fields: dict[str, dict[str, Any]] = {}
    for entry in field_coverage:
        if not isinstance(entry, dict) or set(entry) != {"field", "status", "source_ids", "note"}:
            raise EvidenceCoverageError("HISTORY field coverage entry malformed")
        field = entry.get("field")
        if field not in expected_fields or field in seen_fields:
            raise EvidenceCoverageError("HISTORY field coverage field invalid or duplicated")
        status = entry.get("status")
        if status not in {"SUPPORTED", "UNSUPPORTED"}:
            raise EvidenceCoverageError("HISTORY field coverage status invalid")
        sids = entry.get("source_ids")
        if not isinstance(sids, list) or any(sid not in normalized_bindings for sid in sids):
            raise EvidenceCoverageError("HISTORY field coverage references unbound source")
        if status == "SUPPORTED" and not sids:
            raise EvidenceCoverageError("supported HISTORY field requires at least one bound source")
        if status == "UNSUPPORTED" and sids:
            raise EvidenceCoverageError("unsupported HISTORY field may not claim supporting sources")
        if not isinstance(entry.get("note"), str) or not entry["note"].strip():
            raise EvidenceCoverageError("HISTORY field coverage note required")
        seen_fields[field] = entry

    if set(seen_fields) != expected_fields:
        raise EvidenceCoverageError("HISTORY field coverage is incomplete")

    coverage_status = coverage.get("coverage_status")
    promotion_status = coverage.get("promotion_evidence_status")
    unsupported = [f for f, e in seen_fields.items() if e["status"] == "UNSUPPORTED"]
    if coverage_status == "SUFFICIENT":
        if unsupported:
            raise EvidenceCoverageError("SUFFICIENT evidence coverage contains unsupported fields")
        if promotion_status != "ELIGIBLE_FOR_PROMOTION_REVIEW":
            raise EvidenceCoverageError("SUFFICIENT evidence coverage has wrong promotion status")
    elif coverage_status == "PARTIAL":
        # Partial observations may be preserved as evidence, but cannot carry promotion weight.
        if record_type != "OBSERVATION":
            raise EvidenceCoverageError("PARTIAL evidence coverage is allowed only for OBSERVATION records")
        if not unsupported:
            raise EvidenceCoverageError("PARTIAL evidence coverage must identify unsupported fields")
        if promotion_status != "INELIGIBLE_PENDING_SOURCE_REPAIR":
            raise EvidenceCoverageError("PARTIAL evidence coverage must be promotion-ineligible")
    else:
        raise EvidenceCoverageError("HISTORY evidence coverage status invalid")

    if not isinstance(coverage.get("assessment_summary"), str) or not coverage["assessment_summary"].strip():
        raise EvidenceCoverageError("HISTORY evidence coverage assessment summary required")

    return coverage
