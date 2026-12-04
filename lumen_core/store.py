from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Mapping, Sequence, TypeAlias


SQLiteValue: TypeAlias = None | int | float | str | bytes

TABLE_COLUMNS = {
    "archive_event": {
        "event_id", "temporal_id", "sequence_no", "parent_event_id",
        "event_type", "occurred_at", "recorded_at", "actor_ref", "source_ref",
        "payload_json",
        "effect_id", "event_hash", "exact_bytes", "durable_ref_json",
    },
    "evidence": {
        "evidence_id", "evidence_type", "observed_at", "recorded_at",
        "source_ref", "payload_json",
    },
    "interpretation": {
        "interpretation_id", "interpretation_type", "status", "created_at",
        "payload_json",
    },
    "interpretation_evidence": {
        "interpretation_id", "evidence_id", "relation_type", "qualifications_json",
    },
    "candidate": {
        "candidate_id", "candidate_type", "status", "created_at",
        "source_workspace_ref", "payload_json",
    },
    "candidate_evidence": {
        "candidate_id", "evidence_id", "relation_type", "qualifications_json",
    },
    "candidate_interpretation": {
        "candidate_id", "interpretation_id", "relation_type", "qualifications_json",
    },
    "decision": {
        "decision_id", "candidate_id", "decision_type", "decided_at",
        "actor_ref", "reason_json",
    },
    "governance_record": {
        "governance_id", "decision_id", "record_type", "recorded_at",
        "actor_ref", "payload_json",
    },
    "current_projection": {
        "projection_name", "target_type", "target_id", "derived_from_event_id",
        "updated_at",
    },
    "lineage": {
        "child_type", "child_id", "parent_type", "parent_id", "relation_type",
        "created_at", "qualifications_json",
    },
    "authority_grant": {
        "grant_id", "subject_ref", "capability", "scope_json", "granted_at",
        "revoked_at",
    },
    "operational_journal": {
        "journal_id", "record_type", "recorded_at", "actor_ref", "payload_json",
    },
    "schema_meta": {"key", "value"},
}


@dataclass(frozen=True)
class WriteRecord:
    table: str
    values: Mapping[str, SQLiteValue]




def _validate_record(record: WriteRecord) -> tuple[str, tuple[str, ...], tuple[SQLiteValue, ...]]:
    columns = TABLE_COLUMNS.get(record.table)
    if columns is None:
        raise ValueError(f"Unknown table: {record.table}")
    if not record.values:
        raise ValueError("A write record must include at least one column")

    names = tuple(record.values)
    unknown = set(names) - columns
    if unknown:
        raise ValueError(
            f"Unknown column for {record.table}: {', '.join(sorted(unknown))}"
        )
    if any(
        value is not None
        and not isinstance(value, (int, float, str, bytes))
        for value in record.values.values()
    ):
        raise ValueError("SQLite column values must be scalar values")
    return record.table, names, tuple(record.values[name] for name in names)


def _insert_record(
    connection: sqlite3.Connection,
    prepared: tuple[str, tuple[str, ...], tuple[SQLiteValue, ...]],
) -> None:
    table, columns, values = prepared
    quoted_columns = ", ".join(f'"{column}"' for column in columns)
    placeholders = ", ".join("?" for _ in columns)
    connection.execute(
        f'INSERT INTO "{table}" ({quoted_columns}) VALUES ({placeholders})',
        values,
    )


def _begin(connection: sqlite3.Connection) -> None:
    if connection.in_transaction:
        raise RuntimeError("Storage operation requires an idle connection")
    connection.execute("BEGIN IMMEDIATE")


def write_batch(
    connection: sqlite3.Connection,
    records: Sequence[WriteRecord],
) -> None:
    """Insert all records in one transaction, rolling back if any insert fails."""
    prepared = [_validate_record(record) for record in records]
    if not prepared:
        return

    _begin(connection)
    try:
        for record in prepared:
            _insert_record(connection, record)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise








def set_projection(
    connection: sqlite3.Connection,
    projection_name: str,
    target_type: str,
    target_id: str,
    derived_from_event_id: str,
    updated_at: str,
) -> None:
    """Replace the current row for a projection name in one transaction."""
    _begin(connection)
    try:
        connection.execute(
            """
            INSERT INTO current_projection (
                projection_name, target_type, target_id,
                derived_from_event_id, updated_at
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(projection_name) DO UPDATE SET
                target_type = excluded.target_type,
                target_id = excluded.target_id,
                derived_from_event_id = excluded.derived_from_event_id,
                updated_at = excluded.updated_at
            """,
            (
                projection_name,
                target_type,
                target_id,
                derived_from_event_id,
                updated_at,
            ),
        )
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
