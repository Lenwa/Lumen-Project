-- v0.4.6 -> v0.4.7 additive structural migration.
-- Runtime preflight validates predecessor trust configuration, requires governed reissue for any pre-v0.4.7 AuthorizationRecords,
-- installs successor trust configuration, and advances schema_meta atomically.
CREATE TABLE IF NOT EXISTS retrospective_integrity_evidence(
  evidence_id TEXT PRIMARY KEY, challenged_transition_id TEXT NOT NULL, challenged_checkpoint_hash TEXT NOT NULL,
  record_json TEXT NOT NULL, record_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS revocation_verdicts(
  verdict_id TEXT PRIMARY KEY, evidence_id TEXT NOT NULL, challenged_transition_id TEXT NOT NULL,
  disposition TEXT NOT NULL, record_json TEXT NOT NULL, record_digest TEXT NOT NULL,
  FOREIGN KEY(evidence_id) REFERENCES retrospective_integrity_evidence(evidence_id));
