CREATE TABLE audit(
          audit_event_id TEXT PRIMARY KEY, correlation_id TEXT, event_type TEXT, payload TEXT, recorded_at TEXT, lifecycle_event_id TEXT,
          prev_hash TEXT, event_hash TEXT NOT NULL);

CREATE TABLE auth(
          authorization_id TEXT PRIMARY KEY, transition_id TEXT, attempt_id TEXT, budget INTEGER, consumed INTEGER,
          state TEXT, reservation_attempt TEXT, reservation_seq INTEGER NOT NULL DEFAULT 0, reservation_epoch_ref TEXT,
          payload_identity TEXT, destination TEXT, subject TEXT, compensation_budget INTEGER DEFAULT 0,
          semantic_effect_key TEXT NOT NULL, semantic_identity_ref TEXT NOT NULL, authority_instance_ref TEXT NOT NULL,
          authority_decision_ref TEXT NOT NULL, effect_scope_key TEXT NOT NULL, issuer_ref TEXT NOT NULL, issuer_proof_ref TEXT NOT NULL,
          enforcement_snapshot TEXT NOT NULL, effect_kind TEXT NOT NULL, compensation_target_ref TEXT,
          dedupe_evidence_valid_until TEXT, canonical_effect_version TEXT, reissued_from_authorization_ref TEXT,
          capability_snapshot_ref TEXT NOT NULL, capability_epoch TEXT NOT NULL, durability_profile_version TEXT NOT NULL,
          semantic_migration_ref TEXT, compensation_root_effect_ref TEXT, compensation_parent_effect_ref TEXT,
          compensation_depth INTEGER NOT NULL DEFAULT 0, max_compensation_depth INTEGER NOT NULL DEFAULT 1);

CREATE TABLE auth_records(
          authorization_id TEXT PRIMARY KEY, record_json TEXT NOT NULL, record_digest TEXT NOT NULL);

CREATE TABLE authority_decisions(
          decision_ref TEXT PRIMARY KEY, authority_instance_ref TEXT NOT NULL UNIQUE, issuer_ref TEXT NOT NULL,
          decision_proof_ref TEXT NOT NULL UNIQUE, created_at TEXT, parent_decision_ref TEXT,
          FOREIGN KEY(decision_proof_ref) REFERENCES decision_proofs(proof_ref));

CREATE TABLE capability_measurements(
          snapshot_ref TEXT PRIMARY KEY, snapshot_json TEXT NOT NULL, snapshot_digest TEXT NOT NULL,
          measurement_proof_ref TEXT NOT NULL UNIQUE, measurement_source_ref TEXT NOT NULL,
          attestation_kind TEXT NOT NULL, is_current INTEGER NOT NULL DEFAULT 0);

CREATE TABLE compensation_lineage(
          authorization_id TEXT PRIMARY KEY, root_authorization_id TEXT NOT NULL, parent_authorization_id TEXT NOT NULL,
          depth INTEGER NOT NULL, max_depth INTEGER NOT NULL);

CREATE TABLE decision_proofs(
          proof_ref TEXT PRIMARY KEY, issuer_ref TEXT NOT NULL, decision_event_digest TEXT NOT NULL UNIQUE,
          evidence_ref TEXT NOT NULL, created_at TEXT NOT NULL);

CREATE TABLE effects(
          effect_scope_key TEXT PRIMARY KEY, authority_instance_ref TEXT NOT NULL, semantic_identity_ref TEXT NOT NULL,
          budget INTEGER NOT NULL, consumed INTEGER NOT NULL, reserved INTEGER NOT NULL,
          dedupe_evidence_valid_until TEXT);

CREATE TABLE lifecycle(
          lifecycle_event_id TEXT PRIMARY KEY, transition_id TEXT, seq INTEGER, state TEXT, prior_ref TEXT, attempt_id TEXT, reason TEXT, authority_ref TEXT, effective_at TEXT,
          UNIQUE(transition_id,seq));

CREATE TABLE lifecycle_head(transition_id TEXT PRIMARY KEY, seq INTEGER, lifecycle_event_id TEXT, state TEXT);

CREATE TABLE recovery_budgets(
          root_authorization_id TEXT PRIMARY KEY, total INTEGER NOT NULL, allocated INTEGER NOT NULL DEFAULT 0);

CREATE TABLE semantic_aliases(
          route_id TEXT NOT NULL, canonical_effect_version TEXT NOT NULL, semantic_effect_key TEXT NOT NULL,
          semantic_identity_ref TEXT NOT NULL, relation TEXT NOT NULL, predecessor_effect_key TEXT, migration_ref TEXT,
          PRIMARY KEY(route_id,canonical_effect_version,semantic_effect_key));

CREATE TABLE semantic_migrations(
          migration_ref TEXT PRIMARY KEY, route_id TEXT NOT NULL, predecessor_version TEXT NOT NULL,
          predecessor_effect_key TEXT NOT NULL, predecessor_semantic_identity_ref TEXT NOT NULL,
          successor_version TEXT NOT NULL, successor_effect_key TEXT NOT NULL, successor_semantic_identity_ref TEXT NOT NULL,
          relation TEXT NOT NULL, issuer_ref TEXT NOT NULL, proof_ref TEXT NOT NULL UNIQUE);
