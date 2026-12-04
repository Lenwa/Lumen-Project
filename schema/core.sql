-- Lumen core schema, version 0.2.0.
-- References remain plain text until relationship and governance rules are settled.

CREATE TABLE archive_event (
    event_id         TEXT PRIMARY KEY,
    temporal_id      TEXT UNIQUE,
    sequence_no      INTEGER NOT NULL UNIQUE CHECK (sequence_no >= 0),
    parent_event_id  TEXT,
    event_type       TEXT NOT NULL,
    occurred_at      TEXT,
    recorded_at      TEXT NOT NULL,
    actor_ref        TEXT,
    source_ref       TEXT,
    payload_json     TEXT NOT NULL CHECK (json_valid(payload_json)),
    effect_id        TEXT UNIQUE,
    event_hash       TEXT UNIQUE,
    exact_bytes      BLOB,
    durable_ref_json TEXT CHECK (durable_ref_json IS NULL OR json_valid(durable_ref_json))
) STRICT;

CREATE TABLE evidence (
    evidence_id      TEXT PRIMARY KEY,
    evidence_type    TEXT NOT NULL,
    observed_at      TEXT,
    recorded_at      TEXT NOT NULL,
    source_ref       TEXT,
    payload_json     TEXT NOT NULL CHECK (json_valid(payload_json))
) STRICT;

CREATE TABLE interpretation (
    interpretation_id    TEXT PRIMARY KEY,
    interpretation_type  TEXT NOT NULL,
    status               TEXT NOT NULL CHECK (
        status IN ('ACTIVE', 'SUPERSEDED', 'RETIRED')
    ),
    created_at           TEXT NOT NULL,
    payload_json         TEXT NOT NULL CHECK (json_valid(payload_json))
) STRICT;

CREATE TABLE interpretation_evidence (
    interpretation_id   TEXT NOT NULL,
    evidence_id         TEXT NOT NULL,
    relation_type       TEXT NOT NULL DEFAULT 'SUPPORTED_BY',
    qualifications_json TEXT CHECK (
        qualifications_json IS NULL OR json_valid(qualifications_json)
    ),
    PRIMARY KEY (interpretation_id, evidence_id, relation_type)
) STRICT;

CREATE TABLE candidate (
    candidate_id          TEXT PRIMARY KEY,
    candidate_type        TEXT NOT NULL,
    status                TEXT NOT NULL CHECK (
        status IN ('PENDING', 'ADMITTED', 'REJECTED', 'WITHDRAWN', 'EXPIRED')
    ),
    created_at            TEXT NOT NULL,
    source_workspace_ref  TEXT,
    payload_json          TEXT NOT NULL CHECK (json_valid(payload_json))
) STRICT;

CREATE TABLE candidate_evidence (
    candidate_id       TEXT NOT NULL,
    evidence_id        TEXT NOT NULL,
    relation_type      TEXT NOT NULL DEFAULT 'SUPPORTED_BY',
    qualifications_json TEXT CHECK (
        qualifications_json IS NULL OR json_valid(qualifications_json)
    ),
    PRIMARY KEY (candidate_id, evidence_id, relation_type)
) STRICT;

CREATE TABLE candidate_interpretation (
    candidate_id        TEXT NOT NULL,
    interpretation_id   TEXT NOT NULL,
    relation_type       TEXT NOT NULL DEFAULT 'DERIVED_FROM',
    qualifications_json TEXT CHECK (
        qualifications_json IS NULL OR json_valid(qualifications_json)
    ),
    PRIMARY KEY (candidate_id, interpretation_id, relation_type)
) STRICT;

CREATE TABLE decision (
    decision_id    TEXT PRIMARY KEY,
    candidate_id   TEXT,
    decision_type  TEXT NOT NULL CHECK (
        decision_type IN ('ADMIT', 'REJECT', 'DEFER', 'REVOKE', 'NO_EFFECT')
    ),
    decided_at     TEXT NOT NULL,
    actor_ref      TEXT,
    reason_json    TEXT NOT NULL CHECK (json_valid(reason_json))
) STRICT;

CREATE TABLE governance_record (
    governance_id  TEXT PRIMARY KEY,
    decision_id    TEXT,
    record_type    TEXT NOT NULL,
    recorded_at    TEXT NOT NULL,
    actor_ref      TEXT,
    payload_json   TEXT NOT NULL CHECK (json_valid(payload_json))
) STRICT;

CREATE TABLE current_projection (
    projection_name        TEXT PRIMARY KEY,
    target_type            TEXT NOT NULL,
    target_id              TEXT NOT NULL,
    derived_from_event_id  TEXT NOT NULL,
    updated_at             TEXT NOT NULL
) STRICT;

CREATE TABLE lineage (
    child_type          TEXT NOT NULL,
    child_id            TEXT NOT NULL,
    parent_type         TEXT NOT NULL,
    parent_id           TEXT NOT NULL,
    relation_type       TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    qualifications_json TEXT CHECK (
        qualifications_json IS NULL OR json_valid(qualifications_json)
    ),
    PRIMARY KEY (child_type, child_id, parent_type, parent_id, relation_type)
) STRICT;

CREATE TABLE authority_grant (
    grant_id     TEXT PRIMARY KEY,
    subject_ref  TEXT NOT NULL,
    capability   TEXT NOT NULL,
    scope_json   TEXT NOT NULL CHECK (json_valid(scope_json)),
    granted_at   TEXT NOT NULL,
    revoked_at   TEXT
) STRICT;

CREATE TABLE operational_journal (
    journal_id    TEXT PRIMARY KEY,
    record_type   TEXT NOT NULL,
    recorded_at   TEXT NOT NULL,
    actor_ref     TEXT,
    payload_json  TEXT NOT NULL CHECK (json_valid(payload_json))
) STRICT;

CREATE TABLE schema_meta (
    key    TEXT PRIMARY KEY,
    value  TEXT NOT NULL
) STRICT;

CREATE INDEX idx_archive_event_parent
    ON archive_event(parent_event_id);
CREATE INDEX idx_archive_event_recorded_at
    ON archive_event(recorded_at);
CREATE INDEX idx_archive_event_type
    ON archive_event(event_type);
CREATE INDEX idx_candidate_status
    ON candidate(status);
CREATE INDEX idx_operational_journal_recorded_at
    ON operational_journal(recorded_at);
CREATE INDEX idx_operational_journal_type
    ON operational_journal(record_type);

CREATE TRIGGER archive_event_no_update
BEFORE UPDATE ON archive_event
BEGIN
    SELECT RAISE(ABORT, 'archive_event is append-only');
END;

CREATE TRIGGER archive_event_no_delete
BEFORE DELETE ON archive_event
BEGIN
    SELECT RAISE(ABORT, 'archive_event is append-only');
END;

INSERT INTO schema_meta (key, value) VALUES
    ('schema_name', 'lumen_core'),
    ('schema_version', '0.2.0');
