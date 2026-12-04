from __future__ import annotations

import re
from copy import deepcopy
from typing import Any


class HistoryRecordSchemaError(ValueError):
    pass


# Exact workbook contracts for the authoritative HISTORY v1 workbook.  This is a
# deterministic mapping contract only; it does not mutate the workbook itself.
RECORD_TYPES = {
    "OBSERVATION": {
        "sheet": "OBSERVATION_INDEX",
        "id_field": "Observation_ID",
        "id_pattern": r"^O-\d{3,}$",
        "columns": (
            "Observation_ID", "Date", "Context", "Observation", "Provenance",
            "Interpretation_or_Hypothesis", "Competing_Explanations_or_Confounds",
            "Confidence_or_Status", "Changed_Current_State", "Source_ID",
        ),
        "required": (
            "Observation_ID", "Date", "Context", "Observation", "Provenance",
            "Interpretation_or_Hypothesis", "Competing_Explanations_or_Confounds",
            "Confidence_or_Status", "Changed_Current_State", "Source_ID",
        ),
    },
    "DECISION_REVISION": {
        "sheet": "DECISIONS_REVISIONS",
        "id_field": "Decision_ID",
        "id_pattern": r"^D-\d{3,}$",
        "columns": (
            "Decision_ID", "Date", "Type", "Topic", "Prior_State", "New_State",
            "Reason_or_Evidence", "Confidence", "Provenance", "Source_ID",
        ),
        "required": (
            "Decision_ID", "Date", "Type", "Topic", "Prior_State", "New_State",
            "Reason_or_Evidence", "Confidence", "Provenance", "Source_ID",
        ),
    },
    "PROJECT_CHANGE": {
        "sheet": "CHANGE_LOG",
        "id_field": "Change_ID",
        "id_pattern": r"^C-\d{3,}$",
        "columns": (
            "Change_ID", "Date", "Version", "Component", "Change", "Reason",
            "Actor_or_Provenance", "Verification", "Source_ID",
        ),
        "required": (
            "Change_ID", "Date", "Version", "Component", "Change", "Reason",
            "Actor_or_Provenance", "Verification", "Source_ID",
        ),
    },
    "PROVENANCE": {
        "sheet": "PROVENANCE",
        "id_field": "Record_ID",
        "id_pattern": r"^P-\d{3,}$",
        "columns": (
            "Record_ID", "Date", "Topic", "User_Contribution", "Assistant_Contribution",
            "Joint_Development_or_Endorsement", "Current_Attribution", "Confidence", "Source_ID",
        ),
        "required": (
            "Record_ID", "Date", "Topic", "User_Contribution", "Assistant_Contribution",
            "Joint_Development_or_Endorsement", "Current_Attribution", "Confidence", "Source_ID",
        ),
    },
    "GOAL_INTEREST": {
        "sheet": "GOALS_INTERESTS",
        "id_field": "Goal_ID",
        "id_pattern": r"^G-\d{3,}$",
        "columns": (
            "Goal_ID", "State", "Topic", "Selection_Date", "Origin", "Evidence_Basis",
            "Current_Rationale", "Injection_Policy", "Retrieval_Trigger", "Last_Reviewed",
            "Status_Notes", "Source_ID",
        ),
        "required": (
            "Goal_ID", "State", "Topic", "Selection_Date", "Origin", "Evidence_Basis",
            "Current_Rationale", "Injection_Policy", "Retrieval_Trigger", "Last_Reviewed",
            "Status_Notes", "Source_ID",
        ),
    },
    "SOURCE": {
        "sheet": "HISTORY_SOURCES",
        "id_field": "Source_ID",
        "id_pattern": r"^SRC-\d{3,}$",
        "columns": (
            "Source_ID", "File_Name", "Library_Path", "Library_File_ID", "Version_ID",
            "Role", "Evidence_Class", "Injection_Policy", "Retrieved_When", "Last_Verified",
        ),
        "required": (
            "Source_ID", "File_Name", "Library_Path",
            "Role", "Evidence_Class", "Injection_Policy", "Retrieved_When", "Last_Verified",
        ),
    },
}


def _scalar(value: Any, field: str) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise HistoryRecordSchemaError(f"history field {field!r} must be scalar")


def build_history_write_plan(record: dict[str, Any]) -> dict[str, Any]:
    """Validate one semantic HISTORY record and emit a deterministic append plan.

    The plan deliberately carries no workbook bytes and grants no mutation authority.
    A supervisor applies it against a freshly resolved authoritative workbook and must
    enforce header equality, unique record identity, version-preconditioned CAS, and
    independent readback before the Lumen transition can complete.
    """
    if not isinstance(record, dict):
        raise HistoryRecordSchemaError("history record must be an object")
    if record.get("schema") != "LUMEN-HISTORY-RECORD-1":
        raise HistoryRecordSchemaError("history record schema mismatch")
    record_type = record.get("record_type")
    if record_type not in RECORD_TYPES:
        raise HistoryRecordSchemaError("unsupported HISTORY record type")
    summary = record.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        raise HistoryRecordSchemaError("history record summary required")
    fields = record.get("fields")
    if not isinstance(fields, dict):
        raise HistoryRecordSchemaError("history record fields object required")

    spec = RECORD_TYPES[record_type]
    unknown = set(fields) - set(spec["columns"])
    if unknown:
        raise HistoryRecordSchemaError("history record contains unknown workbook fields: " + ",".join(sorted(unknown)))
    missing = [name for name in spec["required"] if name not in fields]
    if missing:
        raise HistoryRecordSchemaError("history record missing workbook fields: " + ",".join(missing))
    normalized = {name: _scalar(fields.get(name), name) for name in spec["columns"]}
    rid = normalized[spec["id_field"]]
    if not isinstance(rid, str) or not re.fullmatch(spec["id_pattern"], rid):
        raise HistoryRecordSchemaError(f"history record {spec['id_field']} format invalid")
    for name in spec["required"]:
        if normalized[name] is None or (isinstance(normalized[name], str) and not normalized[name].strip()):
            raise HistoryRecordSchemaError(f"history record field {name!r} may not be blank")

    return {
        "schema": "LUMEN-HISTORY-WORKBOOK-WRITE-PLAN-1",
        "operation": "APPEND_UNIQUE_RECORD",
        "record_type": record_type,
        "sheet": spec["sheet"],
        "id_field": spec["id_field"],
        "record_id": rid,
        "expected_header": list(spec["columns"]),
        "row_values": [normalized[name] for name in spec["columns"]],
        "duplicate_policy": "REJECT_IF_RECORD_ID_EXISTS",
        "header_policy": "EXACT_MATCH_REQUIRED",
        "row_policy": "APPEND_AFTER_LAST_NONEMPTY_ROW",
        "current_state_effect": "NONE",
        "canonical_effect": "NONE",
        "native_memory_effect": "NONE",
        "source_record": deepcopy(record),
    }
