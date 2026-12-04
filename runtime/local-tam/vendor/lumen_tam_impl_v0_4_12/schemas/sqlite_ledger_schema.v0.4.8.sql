CREATE TABLE IF NOT EXISTS schema_meta(
  schema_name TEXT PRIMARY KEY, schema_version TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS trust_configuration(
  config_id TEXT PRIMARY KEY, config_version TEXT NOT NULL, config_digest TEXT NOT NULL, config_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS trusted_objects(
  object_ref TEXT PRIMARY KEY, object_kind TEXT NOT NULL, issuer_ref TEXT NOT NULL, payload_json TEXT NOT NULL, payload_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS decision_proofs(
  proof_ref TEXT PRIMARY KEY, issuer_ref TEXT NOT NULL, decision_event_digest TEXT NOT NULL UNIQUE,
  evidence_ref TEXT NOT NULL, created_at TEXT NOT NULL,
  FOREIGN KEY(evidence_ref) REFERENCES trusted_objects(object_ref));
CREATE TABLE IF NOT EXISTS authority_decisions(
  decision_ref TEXT PRIMARY KEY, authority_instance_ref TEXT NOT NULL UNIQUE, issuer_ref TEXT NOT NULL,
  decision_proof_ref TEXT NOT NULL UNIQUE, created_at TEXT, parent_decision_ref TEXT,
  FOREIGN KEY(decision_proof_ref) REFERENCES decision_proofs(proof_ref));
CREATE TABLE IF NOT EXISTS capability_measurements(
  snapshot_ref TEXT PRIMARY KEY, snapshot_json TEXT NOT NULL, snapshot_digest TEXT NOT NULL,
  measurement_proof_ref TEXT NOT NULL UNIQUE, measurement_source_ref TEXT NOT NULL,
  attestation_kind TEXT NOT NULL, is_current INTEGER NOT NULL DEFAULT 0 CHECK(is_current IN (0,1)),
  FOREIGN KEY(measurement_proof_ref) REFERENCES trusted_objects(object_ref),
  FOREIGN KEY(measurement_source_ref) REFERENCES trusted_objects(object_ref));
CREATE TABLE IF NOT EXISTS semantic_aliases(
  route_id TEXT NOT NULL, canonical_effect_version TEXT NOT NULL, semantic_effect_key TEXT NOT NULL,
  semantic_identity_ref TEXT NOT NULL, relation TEXT NOT NULL, predecessor_effect_key TEXT, migration_ref TEXT,
  PRIMARY KEY(route_id,canonical_effect_version,semantic_effect_key));
CREATE TABLE IF NOT EXISTS semantic_migrations(
  migration_ref TEXT PRIMARY KEY, route_id TEXT NOT NULL, predecessor_version TEXT NOT NULL,
  predecessor_effect_key TEXT NOT NULL, predecessor_semantic_identity_ref TEXT NOT NULL,
  successor_version TEXT NOT NULL, successor_effect_key TEXT NOT NULL, successor_semantic_identity_ref TEXT NOT NULL,
  relation TEXT NOT NULL, issuer_ref TEXT NOT NULL, proof_ref TEXT NOT NULL UNIQUE,
  FOREIGN KEY(proof_ref) REFERENCES trusted_objects(object_ref));
CREATE TABLE IF NOT EXISTS auth_records(
  authorization_id TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS auth(
  authorization_id TEXT PRIMARY KEY, transition_id TEXT NOT NULL, state TEXT NOT NULL,
  reservation_attempt TEXT, reservation_seq INTEGER NOT NULL DEFAULT 0 CHECK(reservation_seq>=0), reservation_epoch_ref TEXT,
  FOREIGN KEY(authorization_id) REFERENCES auth_records(authorization_id));
CREATE TABLE IF NOT EXISTS recovery_budgets(
  root_authorization_id TEXT PRIMARY KEY, total INTEGER NOT NULL CHECK(total>=0), allocated INTEGER NOT NULL DEFAULT 0 CHECK(allocated>=0 AND allocated<=total));
CREATE TABLE IF NOT EXISTS lifecycle(
  lifecycle_event_id TEXT PRIMARY KEY, transition_id TEXT, seq INTEGER, state TEXT, prior_ref TEXT, attempt_id TEXT, reason TEXT, authority_ref TEXT, effective_at TEXT,
  UNIQUE(transition_id,seq));
CREATE TABLE IF NOT EXISTS lifecycle_head(transition_id TEXT PRIMARY KEY, seq INTEGER, lifecycle_event_id TEXT, state TEXT);
CREATE TABLE IF NOT EXISTS audit(
  audit_event_id TEXT PRIMARY KEY, correlation_id TEXT, event_type TEXT, payload TEXT, recorded_at TEXT, lifecycle_event_id TEXT,
  prev_hash TEXT, event_hash TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effects(
  effect_scope_key TEXT PRIMARY KEY, authority_instance_ref TEXT NOT NULL, semantic_identity_ref TEXT NOT NULL,
  budget INTEGER NOT NULL CHECK(budget>=1), consumed INTEGER NOT NULL CHECK(consumed>=0), reserved INTEGER NOT NULL CHECK(reserved>=0),
  dedupe_evidence_valid_until TEXT, CHECK(consumed+reserved<=budget));
CREATE TABLE IF NOT EXISTS compensation_lineage(
  authorization_id TEXT PRIMARY KEY, root_authorization_id TEXT NOT NULL, parent_authorization_id TEXT NOT NULL,
  depth INTEGER NOT NULL CHECK(depth>=1), max_depth INTEGER NOT NULL CHECK(max_depth>=0));
CREATE TABLE IF NOT EXISTS adjudication_manifests(
  adjudication_id TEXT PRIMARY KEY, adjudication_snapshot_ref TEXT NOT NULL, manifest_json TEXT NOT NULL, manifest_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS provenance_root_verifiers(
  issuer_ref TEXT PRIMARY KEY, public_key_hex TEXT NOT NULL, key_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS execution_leases(
  lease_ref TEXT PRIMARY KEY,
  authorization_id TEXT NOT NULL,
  reservation_epoch_ref TEXT NOT NULL,
  capability_snapshot_ref TEXT NOT NULL,
  capability_epoch TEXT NOT NULL,
  destination_route TEXT NOT NULL,
  destination_instance_ref TEXT NOT NULL,
  destination_is_live INTEGER NOT NULL CHECK(destination_is_live IN (0,1)),
  governed_subject TEXT NOT NULL,
  payload_identity TEXT,
  semantic_effect_key TEXT NOT NULL,
  operation_payload_digest TEXT NOT NULL,
  precondition_digest TEXT NOT NULL,
  valid_until TEXT NOT NULL,
  lease_digest TEXT NOT NULL,
  claimed INTEGER NOT NULL DEFAULT 0 CHECK(claimed IN (0,1)),
  FOREIGN KEY(authorization_id) REFERENCES auth_records(authorization_id),
  UNIQUE(authorization_id,reservation_epoch_ref));

CREATE TABLE IF NOT EXISTS route_admissions(
  route_id TEXT NOT NULL, destination_instance_ref TEXT NOT NULL, source_ref TEXT NOT NULL, admitted INTEGER NOT NULL CHECK(admitted=1), record_digest TEXT NOT NULL,
  PRIMARY KEY(route_id,destination_instance_ref));

CREATE TABLE IF NOT EXISTS retrospective_integrity_evidence(
  evidence_id TEXT PRIMARY KEY, challenged_transition_id TEXT NOT NULL, challenged_checkpoint_hash TEXT NOT NULL,
  record_json TEXT NOT NULL, record_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS revocation_verdicts(
  verdict_id TEXT PRIMARY KEY, evidence_id TEXT NOT NULL, challenged_transition_id TEXT NOT NULL,
  disposition TEXT NOT NULL, record_json TEXT NOT NULL, record_digest TEXT NOT NULL,
  FOREIGN KEY(evidence_id) REFERENCES retrospective_integrity_evidence(evidence_id));
