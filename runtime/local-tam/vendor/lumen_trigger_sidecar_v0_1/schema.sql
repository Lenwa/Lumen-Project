PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS schema_meta (
    schema_name TEXT PRIMARY KEY,
    schema_version TEXT NOT NULL,
    schema_fingerprint TEXT NOT NULL,
    created_at TEXT NOT NULL,
    migrated_at TEXT
);

CREATE TABLE IF NOT EXISTS trigger_events (
    trigger_id TEXT PRIMARY KEY,
    trigger_class TEXT NOT NULL CHECK (trigger_class IN (
        'SPONTANEOUS','USER_REQUESTED','INVOCATION_BOUND','TURN_GATED',
        'SESSION_BOUNDARY','THREAD_CLOSE','SCHEDULED','REPLAY','PLATFORM_EXTERNAL'
    )),
    observed_at TEXT NOT NULL,
    source_ref TEXT,
    candidate_id TEXT,
    result TEXT NOT NULL CHECK (result IN ('NO_CANDIDATE','NOMINATED','DUPLICATE','RECONSIDERED')),
    metadata_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS review_candidates (
    candidate_id TEXT PRIMARY KEY,
    semantic_identity TEXT NOT NULL UNIQUE,
    source_ref TEXT NOT NULL,
    source_hash TEXT NOT NULL,
    evidence_identity TEXT NOT NULL,
    trigger_class TEXT NOT NULL CHECK (trigger_class IN (
        'SPONTANEOUS','USER_REQUESTED','INVOCATION_BOUND','TURN_GATED',
        'SESSION_BOUNDARY','THREAD_CLOSE','SCHEDULED','REPLAY','PLATFORM_EXTERNAL'
    )),
    nominated_at TEXT NOT NULL,
    evidence_summary TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'ACTIVE','DEFERRED','ADMIT_PENDING','ADMIT_BLOCKED','CLOSED_ADMITTED'
    )),
    defer_count INTEGER NOT NULL DEFAULT 0 CHECK (defer_count BETWEEN 0 AND 1),
    next_review_after TEXT,
    expires_at TEXT NOT NULL,
    parent_candidate_id TEXT,
    reconsideration_reason TEXT,
    admit_transition_id TEXT UNIQUE,
    metadata_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(candidate_id, semantic_identity),
    CHECK (
        (status IN ('ACTIVE','DEFERRED') AND admit_transition_id IS NULL)
        OR (status IN ('ADMIT_PENDING','ADMIT_BLOCKED','CLOSED_ADMITTED') AND admit_transition_id IS NOT NULL)
    ),
    FOREIGN KEY(admit_transition_id) REFERENCES orchestration_outbox(transition_id)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE IF NOT EXISTS review_residue (
    candidate_id TEXT PRIMARY KEY,
    semantic_identity TEXT NOT NULL,
    final_disposition TEXT NOT NULL CHECK (final_disposition IN ('REJECTED','EXPIRED','SUPERSEDED')),
    reason_codes TEXT NOT NULL,
    source_ref TEXT NOT NULL,
    source_hash TEXT NOT NULL,
    evidence_identity TEXT NOT NULL,
    reviewed_at TEXT NOT NULL,
    reconsideration_rule TEXT NOT NULL,
    parent_candidate_id TEXT,
    replacement_candidate_id TEXT,
    metadata_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orchestration_outbox (
    transition_id TEXT PRIMARY KEY,
    candidate_id TEXT NOT NULL,
    semantic_identity TEXT NOT NULL,
    transition_kind TEXT NOT NULL CHECK (transition_kind IN ('CONTINUITY_ADMIT')),
    payload TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    destination_hint TEXT NOT NULL,
    created_at TEXT NOT NULL,
    delivery_state TEXT NOT NULL CHECK (delivery_state IN (
        'READY','RETRY_WAIT','ACKNOWLEDGED','BLOCKED','FAILED_STABLE'
    )),
    next_attempt_at TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    acknowledged_at TEXT,
    downstream_status TEXT,
    downstream_receipt TEXT,
    UNIQUE(candidate_id, transition_kind),
    FOREIGN KEY(candidate_id, semantic_identity)
        REFERENCES review_candidates(candidate_id, semantic_identity) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS downstream_receipts (
    transition_id TEXT PRIMARY KEY,
    payload_digest TEXT NOT NULL,
    downstream_result TEXT NOT NULL CHECK (downstream_result IN ('COMPLETED','BLOCKED','FAILED_STABLE')),
    receipt_ref TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    FOREIGN KEY(transition_id) REFERENCES orchestration_outbox(transition_id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_trigger_candidate ON trigger_events(candidate_id);
CREATE INDEX IF NOT EXISTS idx_candidates_status ON review_candidates(status);
CREATE INDEX IF NOT EXISTS idx_candidates_expires ON review_candidates(expires_at);
CREATE INDEX IF NOT EXISTS idx_candidates_review ON review_candidates(status, next_review_after);
CREATE INDEX IF NOT EXISTS idx_residue_semantic ON review_residue(semantic_identity);
CREATE INDEX IF NOT EXISTS idx_outbox_delivery ON orchestration_outbox(delivery_state, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_outbox_transition ON orchestration_outbox(transition_id);

CREATE TRIGGER IF NOT EXISTS trg_candidate_immutable_identity
BEFORE UPDATE ON review_candidates
WHEN NEW.candidate_id IS NOT OLD.candidate_id
  OR NEW.semantic_identity IS NOT OLD.semantic_identity
  OR NEW.source_ref IS NOT OLD.source_ref
  OR NEW.source_hash IS NOT OLD.source_hash
  OR NEW.evidence_identity IS NOT OLD.evidence_identity
  OR NEW.trigger_class IS NOT OLD.trigger_class
  OR NEW.nominated_at IS NOT OLD.nominated_at
  OR NEW.expires_at IS NOT OLD.expires_at
  OR NEW.parent_candidate_id IS NOT OLD.parent_candidate_id
  OR NEW.reconsideration_reason IS NOT OLD.reconsideration_reason
BEGIN
    SELECT RAISE(ABORT, 'immutable candidate field');
END;

CREATE TRIGGER IF NOT EXISTS trg_candidate_admit_link_guard
BEFORE UPDATE OF admit_transition_id ON review_candidates
WHEN NOT (
    OLD.admit_transition_id IS NULL
    AND NEW.admit_transition_id IS NOT NULL
    AND OLD.status IN ('ACTIVE','DEFERRED')
    AND NEW.status = 'ADMIT_PENDING'
)
BEGIN
    SELECT RAISE(ABORT, 'invalid candidate admit-transition binding');
END;

CREATE TRIGGER IF NOT EXISTS trg_candidate_state_guard
BEFORE UPDATE OF status ON review_candidates
WHEN NOT (
    NEW.status = OLD.status
    OR (OLD.status = 'ACTIVE' AND NEW.status IN ('DEFERRED','ADMIT_PENDING'))
    OR (OLD.status = 'DEFERRED' AND NEW.status = 'ADMIT_PENDING')
    OR (OLD.status = 'ADMIT_PENDING' AND NEW.status IN ('ADMIT_BLOCKED','CLOSED_ADMITTED'))
)
BEGIN
    SELECT RAISE(ABORT, 'invalid candidate state transition');
END;

CREATE TRIGGER IF NOT EXISTS trg_candidate_terminal_receipt_guard
BEFORE UPDATE OF status ON review_candidates
WHEN NEW.status IN ('ADMIT_BLOCKED','CLOSED_ADMITTED')
 AND NOT EXISTS (
    SELECT 1
      FROM downstream_receipts r
     WHERE r.transition_id = NEW.admit_transition_id
       AND (
           (NEW.status = 'CLOSED_ADMITTED' AND r.downstream_result = 'COMPLETED')
           OR (NEW.status = 'ADMIT_BLOCKED' AND r.downstream_result IN ('BLOCKED','FAILED_STABLE'))
       )
 )
BEGIN
    SELECT RAISE(ABORT, 'terminal candidate state requires matching downstream receipt');
END;

CREATE TRIGGER IF NOT EXISTS trg_candidate_delete_requires_residue
BEFORE DELETE ON review_candidates
WHEN OLD.status IN ('ACTIVE','DEFERRED')
 AND NOT EXISTS (SELECT 1 FROM review_residue WHERE candidate_id=OLD.candidate_id)
BEGIN
    SELECT RAISE(ABORT, 'active candidate deletion requires terminal residue');
END;

CREATE TRIGGER IF NOT EXISTS trg_candidate_id_not_reused_from_residue
BEFORE INSERT ON review_candidates
WHEN EXISTS (SELECT 1 FROM review_residue WHERE candidate_id=NEW.candidate_id)
BEGIN
    SELECT RAISE(ABORT, 'candidate_id already exists in terminal residue');
END;

CREATE TRIGGER IF NOT EXISTS trg_outbox_semantic_immutable
BEFORE UPDATE ON orchestration_outbox
WHEN NEW.transition_id IS NOT OLD.transition_id
  OR NEW.candidate_id IS NOT OLD.candidate_id
  OR NEW.semantic_identity IS NOT OLD.semantic_identity
  OR NEW.transition_kind IS NOT OLD.transition_kind
  OR NEW.payload IS NOT OLD.payload
  OR NEW.payload_digest IS NOT OLD.payload_digest
  OR NEW.destination_hint IS NOT OLD.destination_hint
  OR NEW.created_at IS NOT OLD.created_at
BEGIN
    SELECT RAISE(ABORT, 'immutable outbox semantic field');
END;

CREATE TRIGGER IF NOT EXISTS trg_outbox_insert_binding_guard
BEFORE INSERT ON orchestration_outbox
WHEN NOT EXISTS (
    SELECT 1
      FROM review_candidates c
     WHERE c.candidate_id = NEW.candidate_id
       AND c.semantic_identity = NEW.semantic_identity
       AND c.status = 'ADMIT_PENDING'
       AND c.admit_transition_id = NEW.transition_id
)
BEGIN
    SELECT RAISE(ABORT, 'outbox requires matching ADMIT_PENDING candidate binding');
END;

CREATE TRIGGER IF NOT EXISTS trg_outbox_delivery_state_guard
BEFORE UPDATE OF delivery_state ON orchestration_outbox
WHEN NOT (
    NEW.delivery_state = OLD.delivery_state
    OR (OLD.delivery_state = 'READY' AND NEW.delivery_state IN ('RETRY_WAIT','ACKNOWLEDGED','BLOCKED','FAILED_STABLE'))
    OR (OLD.delivery_state = 'RETRY_WAIT' AND NEW.delivery_state IN ('READY','ACKNOWLEDGED','BLOCKED','FAILED_STABLE'))
)
BEGIN
    SELECT RAISE(ABORT, 'invalid outbox delivery-state transition');
END;

CREATE TRIGGER IF NOT EXISTS trg_outbox_terminal_receipt_guard
BEFORE UPDATE OF delivery_state ON orchestration_outbox
WHEN NEW.delivery_state IN ('ACKNOWLEDGED','BLOCKED','FAILED_STABLE')
 AND NOT EXISTS (
    SELECT 1
      FROM downstream_receipts r
     WHERE r.transition_id = NEW.transition_id
       AND r.payload_digest = NEW.payload_digest
       AND (
           (NEW.delivery_state = 'ACKNOWLEDGED' AND r.downstream_result = 'COMPLETED')
           OR (NEW.delivery_state = 'BLOCKED' AND r.downstream_result = 'BLOCKED')
           OR (NEW.delivery_state = 'FAILED_STABLE' AND r.downstream_result = 'FAILED_STABLE')
       )
 )
BEGIN
    SELECT RAISE(ABORT, 'terminal outbox state requires matching downstream receipt');
END;

CREATE TRIGGER IF NOT EXISTS trg_outbox_immutable_delete
BEFORE DELETE ON orchestration_outbox BEGIN SELECT RAISE(ABORT, 'outbox transitions are immutable'); END;

CREATE TRIGGER IF NOT EXISTS trg_trigger_events_immutable_update
BEFORE UPDATE ON trigger_events BEGIN SELECT RAISE(ABORT, 'trigger events are immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_trigger_events_immutable_delete
BEFORE DELETE ON trigger_events BEGIN SELECT RAISE(ABORT, 'trigger events are immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_residue_immutable_update
BEFORE UPDATE ON review_residue BEGIN SELECT RAISE(ABORT, 'residue is immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_residue_immutable_delete
BEFORE DELETE ON review_residue BEGIN SELECT RAISE(ABORT, 'residue is immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_receipt_binding_guard
BEFORE INSERT ON downstream_receipts
WHEN NOT EXISTS (
    SELECT 1
      FROM orchestration_outbox o
      JOIN review_candidates c
        ON c.candidate_id = o.candidate_id
       AND c.semantic_identity = o.semantic_identity
       AND c.admit_transition_id = o.transition_id
     WHERE o.transition_id = NEW.transition_id
       AND o.payload_digest = NEW.payload_digest
       AND c.status = 'ADMIT_PENDING'
       AND o.delivery_state IN ('READY','RETRY_WAIT')
)
BEGIN
    SELECT RAISE(ABORT, 'receipt does not match pending transition identity');
END;

CREATE TRIGGER IF NOT EXISTS trg_receipt_apply_terminal_state
AFTER INSERT ON downstream_receipts
BEGIN
    UPDATE review_candidates
       SET status = CASE
           WHEN NEW.downstream_result = 'COMPLETED' THEN 'CLOSED_ADMITTED'
           ELSE 'ADMIT_BLOCKED'
       END,
           updated_at = NEW.observed_at
     WHERE admit_transition_id = NEW.transition_id;

    UPDATE orchestration_outbox
       SET delivery_state = CASE NEW.downstream_result
           WHEN 'COMPLETED' THEN 'ACKNOWLEDGED'
           WHEN 'BLOCKED' THEN 'BLOCKED'
           ELSE 'FAILED_STABLE'
       END,
           acknowledged_at = NEW.observed_at,
           downstream_status = NEW.downstream_result,
           downstream_receipt = NEW.receipt_ref
     WHERE transition_id = NEW.transition_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_receipts_immutable_update
BEFORE UPDATE ON downstream_receipts BEGIN SELECT RAISE(ABORT, 'receipts are immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_receipts_immutable_delete
BEFORE DELETE ON downstream_receipts BEGIN SELECT RAISE(ABORT, 'receipts are immutable'); END;

CREATE TABLE IF NOT EXISTS ingress_blocks (
    transition_id TEXT PRIMARY KEY,
    candidate_id TEXT NOT NULL,
    binding_digest TEXT NOT NULL,
    reason TEXT NOT NULL CHECK (reason IN (
        'STALE_UNCONSUMED','SOURCE_UNRESOLVABLE','SOURCE_HASH_MISMATCH','BINDING_INVALID','PAYLOAD_BINDING_MISMATCH'
    )),
    observed_at TEXT NOT NULL,
    details_json TEXT NOT NULL,
    FOREIGN KEY(transition_id) REFERENCES orchestration_outbox(transition_id) ON DELETE RESTRICT,
    FOREIGN KEY(candidate_id) REFERENCES review_candidates(candidate_id) ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS idx_ingress_blocks_candidate ON ingress_blocks(candidate_id);
CREATE TRIGGER IF NOT EXISTS trg_ingress_blocks_immutable_update
BEFORE UPDATE ON ingress_blocks BEGIN SELECT RAISE(ABORT, 'ingress blocks are immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_ingress_blocks_immutable_delete
BEFORE DELETE ON ingress_blocks BEGIN SELECT RAISE(ABORT, 'ingress blocks are immutable'); END;
