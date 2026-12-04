-- Lumen TAM reference ledger schema v0.2
-- Runtime code creates equivalent tables in tam/ledgers.py.
CREATE TABLE auth(authorization_id TEXT PRIMARY KEY, transition_id TEXT, attempt_id TEXT, budget INTEGER, consumed INTEGER, state TEXT, reservation_attempt TEXT, payload_identity TEXT, destination TEXT, subject TEXT, compensation_budget INTEGER DEFAULT 0, semantic_effect_key TEXT NOT NULL, authority_instance_ref TEXT NOT NULL, effect_scope_key TEXT NOT NULL, issuer_ref TEXT NOT NULL, enforcement_snapshot TEXT NOT NULL, effect_kind TEXT NOT NULL, compensation_target_ref TEXT, dedupe_evidence_valid_until TEXT);
CREATE TABLE effects(effect_scope_key TEXT PRIMARY KEY, authority_instance_ref TEXT NOT NULL, semantic_effect_key TEXT NOT NULL, budget INTEGER NOT NULL, consumed INTEGER NOT NULL, reserved INTEGER NOT NULL, dedupe_evidence_valid_until TEXT);
CREATE TABLE lifecycle(lifecycle_event_id TEXT PRIMARY KEY, transition_id TEXT, seq INTEGER, state TEXT, prior_ref TEXT, attempt_id TEXT, reason TEXT, authority_ref TEXT, effective_at TEXT, UNIQUE(transition_id,seq));
CREATE TABLE lifecycle_head(transition_id TEXT PRIMARY KEY, seq INTEGER, lifecycle_event_id TEXT, state TEXT);
CREATE TABLE audit(audit_event_id TEXT PRIMARY KEY, correlation_id TEXT, event_type TEXT, payload TEXT, recorded_at TEXT, lifecycle_event_id TEXT, prev_hash TEXT, event_hash TEXT NOT NULL);
