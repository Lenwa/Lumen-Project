from __future__ import annotations

import sqlite3
import tempfile
from contextlib import closing,ExitStack
from uuid import uuid4
from pathlib import Path
from .controller_storage import database_custody


CORE_TABLES = (
    "archive_event",
    "evidence",
    "interpretation",
    "interpretation_evidence",
    "candidate",
    "candidate_evidence",
    "candidate_interpretation",
    "decision",
    "governance_record",
    "current_projection",
    "lineage",
    "authority_grant",
    "operational_journal",
    "schema_meta",
)

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schema" / "core.sql"
BUSY_TIMEOUT_MS = 5_000


def connect_database(path: Path) -> sqlite3.Connection:
    """Open a connection with the settings required by this database."""
    connection = sqlite3.connect(
        str(path),
        timeout=BUSY_TIMEOUT_MS / 1_000,
        isolation_level=None,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
    connection.execute("PRAGMA synchronous = FULL")

    journal_mode = connection.execute("PRAGMA journal_mode = WAL").fetchone()[0]
    if journal_mode.lower() != "wal":
        connection.close()
        raise RuntimeError(f"SQLite did not enable WAL mode for {path}")

    try:
        json_available = connection.execute(
            "SELECT json_valid('{}')"
        ).fetchone()[0]
    except sqlite3.DatabaseError as error:
        connection.close()
        raise RuntimeError("This SQLite build does not provide json_valid()") from error

    if json_available != 1:
        connection.close()
        raise RuntimeError("This SQLite build returned an invalid JSON check result")
    return connection


def apply_schema(connection: sqlite3.Connection, schema_sql: str) -> None:
    """Apply schema DDL and metadata as one transaction."""
    if connection.in_transaction:
        raise RuntimeError("Schema application requires an idle connection")

    script = f"BEGIN IMMEDIATE;\n{schema_sql.rstrip()}\nCOMMIT;"
    try:
        connection.executescript(script)
    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise


def _schema_objects(connection):
    return {(row[0], row[1]): " ".join(row[2].replace('"', '').split()).rstrip(';')
            for row in connection.execute("SELECT type,name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'")}


def check_schema(connection: sqlite3.Connection, schema_sql: str | None = None) -> list[str]:
    """Check full table definitions, constraints, indexes, triggers and schema identity."""
    with closing(sqlite3.connect(":memory:")) as expected:
        expected.executescript(schema_sql or SCHEMA_PATH.read_text(encoding="utf-8"))
        wanted = _schema_objects(expected)
        metadata = dict(expected.execute("SELECT key,value FROM schema_meta"))
    actual = _schema_objects(connection)
    issues = [f"missing:{kind}:{name}" for kind, name in sorted(wanted.keys() - actual.keys())]
    issues += [f"unexpected:{kind}:{name}" for kind, name in sorted(actual.keys() - wanted.keys())]
    issues += [f"definition:{kind}:{name}" for kind, name in sorted(wanted.keys() & actual.keys()) if wanted[kind,name] != actual[kind,name]]
    try:
        observed = dict(connection.execute("SELECT key,value FROM schema_meta"))
        issues += [f"metadata:{key}" for key,value in metadata.items() if observed.get(key) != value]
    except sqlite3.DatabaseError:
        issues.append("metadata:unreadable")
    return issues


def migrate_database(path: Path) -> Path | None:
    """Upgrade known 0.1.0 storage after an exclusive online backup; preserve all rows."""
    from .processing_lock import ProcessingLock
    path = Path(path).resolve()
    if not path.is_file():
        raise FileNotFoundError(path)
    with ProcessingLock(path.parent / "processing.lock"):
        with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
            version = db.execute("SELECT value FROM schema_meta WHERE key='schema_version'").fetchone()
            if version and version[0] == '0.2.0':
                issues = check_schema(db)
                if issues:
                    raise RuntimeError("Schema mismatch: " + ', '.join(issues))
                return None
            old_sql = SCHEMA_PATH.with_name('core_v0_1.sql').read_text(encoding='utf-8')
            issues = check_schema(db, old_sql)
            if issues:
                raise RuntimeError("Refusing migration of an unknown schema: " + ', '.join(issues))
        backup = path.parent / 'backups' / f'{path.stem}-before-0.2-{uuid4()}.db'
        backup_database(path, backup)
        with closing(connect_database(path)) as db:
            current_sql = SCHEMA_PATH.read_text(encoding='utf-8')
            archive_ddl = current_sql[current_sql.index('CREATE TABLE archive_event'):current_sql.index('CREATE TABLE evidence')]
            archive_indexes = current_sql[current_sql.index('CREATE INDEX idx_archive_event_parent'):current_sql.index('CREATE INDEX idx_candidate_status')]
            triggers = current_sql[current_sql.index('CREATE TRIGGER archive_event_no_update'):current_sql.index('INSERT INTO schema_meta')]
            script = '''BEGIN IMMEDIATE;
                DROP TRIGGER archive_event_no_update;
                DROP TRIGGER archive_event_no_delete;
                DROP INDEX idx_archive_event_parent;
                DROP INDEX idx_archive_event_recorded_at;
                DROP INDEX idx_archive_event_type;
                ALTER TABLE archive_event RENAME TO archive_event_old;
                ''' + archive_ddl + '''
                INSERT INTO archive_event(event_id,temporal_id,sequence_no,parent_event_id,event_type,occurred_at,recorded_at,actor_ref,source_ref,payload_json,exact_bytes)
                SELECT event_id,temporal_id,sequence_no,parent_event_id,event_type,occurred_at,recorded_at,actor_ref,source_ref,payload_json,CAST(payload_json AS BLOB) FROM archive_event_old;
                DROP TABLE archive_event_old;
                ''' + archive_indexes + triggers + "UPDATE schema_meta SET value='0.2.0' WHERE key='schema_version';"
            try:
                db.executescript(script)
                issues = check_schema(db)
                if issues:
                    raise RuntimeError("Migrated schema mismatch: " + ', '.join(issues))
                db.commit()
            except BaseException:
                db.rollback()
                raise
        return backup


def initialize_database(path: Path) -> None:
    """Create and initialize a new database without opening an existing target."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    resolved_target = target.resolve()

    # Exclusive creation is the overwrite guard: this fails if the path exists.
    try:
        with target.open("xb"):
            pass
    except FileExistsError:
        raise FileExistsError(
            f"Refusing to initialize existing database: {resolved_target}"
        ) from None

    connection: sqlite3.Connection | None = None
    try:
        connection = connect_database(target)
        schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
        apply_schema(connection, schema_sql)
        issues = check_schema(connection)
        if issues:
            raise RuntimeError("Schema verification failed: " + ", ".join(issues))
    except BaseException:
        if connection is not None:
            connection.close()
        for suffix in ("-wal", "-shm"):
            sidecar = Path(str(target) + suffix)
            if sidecar.exists():
                sidecar.unlink()
        target.unlink(missing_ok=True)
        raise
    else:
        connection.close()


def backup_database(source: Path, destination: Path) -> None:
    """Create an online SQLite backup without replacing an existing target."""
    source_path = Path(source).resolve()
    target = Path(destination)
    target.parent.mkdir(parents=True, exist_ok=True)

    try:
        with target.open("xb"):
            pass
    except FileExistsError:
        raise FileExistsError(
            f"Refusing to replace existing backup: {target.resolve()}"
        ) from None

    source_connection: sqlite3.Connection | None = None
    destination_connection: sqlite3.Connection | None = None
    custody=ExitStack()
    try:
        custody.enter_context(database_custody(source_path))
        source_uri = source_path.as_uri() + "?mode=ro"
        source_connection = sqlite3.connect(source_uri, uri=True)
        destination_connection = sqlite3.connect(str(target))
        source_connection.backup(destination_connection)
        result = destination_connection.execute("PRAGMA integrity_check").fetchone()[0]
        if result != "ok":
            raise RuntimeError(f"Backup integrity check failed: {result}")
    except BaseException:
        if destination_connection is not None:
            destination_connection.close()
            destination_connection = None
        if source_connection is not None:
            source_connection.close()
            source_connection = None
        target.unlink(missing_ok=True)
        raise
    finally:
        try:
            if destination_connection is not None:
                destination_connection.close()
            if source_connection is not None:
                source_connection.close()
        finally:
            custody.close()


def _database_disk_bytes(path: Path) -> int:
    return sum(
        candidate.stat().st_size
        for candidate in (
            path,
            Path(str(path) + "-wal"),
            Path(str(path) + "-shm"),
        )
        if candidate.exists()
    )


def measure_storage(
    database_path: Path,
    rows_per_table: int = 1_000,
    json_bytes: int = 500,
) -> dict[str, object]:
    """Measure synthetic growth on an online-backup copy of the source database."""
    if rows_per_table < 0:
        raise ValueError("rows_per_table must be zero or greater")
    if json_bytes < 2:
        raise ValueError("json_bytes must be at least 2")

    from .store import WriteRecord, write_batch

    table_rows: dict[str, list[WriteRecord]] = {name: [] for name in CORE_TABLES}
    payload_json = '"' + ("x" * (json_bytes - 2)) + '"'
    timestamp = "2026-01-01T00:00:00Z"

    for index in range(rows_per_table):
        suffix = f"{index:08d}"
        table_rows["archive_event"].append(
            WriteRecord("archive_event", {
                "event_id": f"measure-event-{suffix}",
                "temporal_id": f"measure-time-{suffix}",
                "sequence_no": index,
                "parent_event_id": None if index == 0 else f"measure-event-{index - 1:08d}",
                "event_type": "MEASURE",
                "recorded_at": timestamp,
                "payload_json": payload_json,
            })
        )
        table_rows["evidence"].append(
            WriteRecord("evidence", {
                "evidence_id": f"measure-evidence-{suffix}",
                "evidence_type": "MEASURE",
                "recorded_at": timestamp,
                "payload_json": payload_json,
            })
        )
        table_rows["interpretation"].append(
            WriteRecord("interpretation", {
                "interpretation_id": f"measure-interpretation-{suffix}",
                "interpretation_type": "MEASURE",
                "status": "ACTIVE",
                "created_at": timestamp,
                "payload_json": payload_json,
            })
        )
        table_rows["interpretation_evidence"].append(
            WriteRecord("interpretation_evidence", {
                "interpretation_id": f"measure-interpretation-{suffix}",
                "evidence_id": f"measure-evidence-{suffix}",
                "qualifications_json": payload_json,
            })
        )
        table_rows["candidate"].append(
            WriteRecord("candidate", {
                "candidate_id": f"measure-candidate-{suffix}",
                "candidate_type": "MEASURE",
                "status": "PENDING",
                "created_at": timestamp,
                "payload_json": payload_json,
            })
        )
        table_rows["candidate_evidence"].append(
            WriteRecord("candidate_evidence", {
                "candidate_id": f"measure-candidate-{suffix}",
                "evidence_id": f"measure-evidence-{suffix}",
                "qualifications_json": payload_json,
            })
        )
        table_rows["candidate_interpretation"].append(
            WriteRecord("candidate_interpretation", {
                "candidate_id": f"measure-candidate-{suffix}",
                "interpretation_id": f"measure-interpretation-{suffix}",
                "qualifications_json": payload_json,
            })
        )
        table_rows["decision"].append(
            WriteRecord("decision", {
                "decision_id": f"measure-decision-{suffix}",
                "candidate_id": f"measure-candidate-{suffix}",
                "decision_type": "DEFER",
                "decided_at": timestamp,
                "reason_json": payload_json,
            })
        )
        table_rows["governance_record"].append(
            WriteRecord("governance_record", {
                "governance_id": f"measure-governance-{suffix}",
                "decision_id": f"measure-decision-{suffix}",
                "record_type": "MEASURE",
                "recorded_at": timestamp,
                "payload_json": payload_json,
            })
        )
        table_rows["current_projection"].append(
            WriteRecord("current_projection", {
                "projection_name": f"measure-projection-{suffix}",
                "target_type": "candidate",
                "target_id": f"measure-candidate-{suffix}",
                "derived_from_event_id": f"measure-event-{suffix}",
                "updated_at": timestamp,
            })
        )
        table_rows["lineage"].append(
            WriteRecord("lineage", {
                "child_type": "candidate",
                "child_id": f"measure-candidate-{suffix}",
                "parent_type": "evidence",
                "parent_id": f"measure-evidence-{suffix}",
                "relation_type": "MEASURE",
                "created_at": timestamp,
                "qualifications_json": payload_json,
            })
        )
        table_rows["authority_grant"].append(
            WriteRecord("authority_grant", {
                "grant_id": f"measure-grant-{suffix}",
                "subject_ref": f"measure-subject-{suffix}",
                "capability": "MEASURE",
                "scope_json": payload_json,
                "granted_at": timestamp,
            })
        )
        table_rows["operational_journal"].append(
            WriteRecord("operational_journal", {
                "journal_id": f"measure-journal-{suffix}",
                "record_type": "MEASURE",
                "recorded_at": timestamp,
                "payload_json": payload_json,
            })
        )

    with tempfile.TemporaryDirectory(prefix="lumen-measure-") as temp_dir:
        scratch_path = Path(temp_dir) / "measurement.db"
        backup_database(database_path, scratch_path)
        baseline_bytes = _database_disk_bytes(scratch_path)
        connection = connect_database(scratch_path)
        page_size = connection.execute("PRAGMA page_size").fetchone()[0]
        try:
            for table in CORE_TABLES:
                if table_rows[table]:
                    write_batch(connection, table_rows[table])
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            connection.close()
        final_bytes = _database_disk_bytes(scratch_path)

    return {
        "baseline_bytes": baseline_bytes,
        "final_bytes": final_bytes,
        "growth_bytes": final_bytes - baseline_bytes,
        "sqlite_version": sqlite3.sqlite_version,
        "page_size": page_size,
        "rows_inserted_per_table": {
            table: len(table_rows[table]) for table in CORE_TABLES
        },
        "json_bytes": json_bytes,
    }
