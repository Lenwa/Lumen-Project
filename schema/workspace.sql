PRAGMA application_id = 1280781907;
PRAGMA user_version = 1;
CREATE TABLE workspace_schema_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
CREATE TABLE workspace_note(
 note_id TEXT PRIMARY KEY, created_at TEXT NOT NULL, created_by TEXT NOT NULL,
 created_by_model_instance TEXT, current_revision INTEGER NOT NULL CHECK(current_revision>0),
 FOREIGN KEY(note_id,current_revision) REFERENCES workspace_note_revision(note_id,revision_no) DEFERRABLE INITIALLY DEFERRED
) STRICT;
CREATE TABLE workspace_note_revision(
 note_id TEXT NOT NULL REFERENCES workspace_note(note_id) ON DELETE CASCADE,
 revision_no INTEGER NOT NULL CHECK(revision_no>0), recorded_at TEXT NOT NULL,
 edited_by TEXT NOT NULL, edited_by_model_instance TEXT,
 note_type TEXT NOT NULL CHECK(note_type IN ('scratch','hypothesis','interpretation','question','observation_candidate','design_note','reflection','todo','investigation')),
 title TEXT, body TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('OPEN','RESOLVED','SUPERSEDED','ARCHIVED')),
 assessment TEXT, supersedes_note_id TEXT, supersedes_revision INTEGER,
 expires_at TEXT, deleted_at TEXT, content_sha256 TEXT NOT NULL,
 PRIMARY KEY(note_id,revision_no)
) STRICT;
CREATE TABLE workspace_note_reference(
 reference_id TEXT PRIMARY KEY, note_id TEXT NOT NULL, revision_no INTEGER NOT NULL,
 role TEXT NOT NULL CHECK(role IN ('SUBJECT','SOURCE')),
 target_kind TEXT NOT NULL CHECK(target_kind IN ('HISTORY_EVENT','BATCH','COMPONENT','OPEN_LOOP','NOTE','EXTERNAL_SOURCE')),
 target_store_id TEXT, target_id TEXT NOT NULL, target_revision INTEGER, target_sequence INTEGER,
 target_sha256 TEXT, qualification TEXT, ordinal INTEGER NOT NULL,
 FOREIGN KEY(note_id,revision_no) REFERENCES workspace_note_revision(note_id,revision_no) ON DELETE CASCADE
) STRICT;
CREATE TABLE workspace_note_submission(
 submission_id TEXT PRIMARY KEY, note_id TEXT NOT NULL, revision_no INTEGER NOT NULL,
 content_sha256 TEXT NOT NULL, batch_id TEXT NOT NULL, candidate_id TEXT NOT NULL,
 linked_at TEXT NOT NULL, linked_by TEXT NOT NULL, observed_status TEXT NOT NULL CHECK(observed_status='UNKNOWN'),
 receipt_ref TEXT, receipt_sha256 TEXT, checked_at TEXT, history_event_id TEXT, history_store_id TEXT,
 UNIQUE(note_id,revision_no,batch_id,candidate_id),
 FOREIGN KEY(note_id,revision_no) REFERENCES workspace_note_revision(note_id,revision_no)
) STRICT;
CREATE TABLE workspace_retention_hold(
 hold_id TEXT PRIMARY KEY, note_id TEXT NOT NULL, revision_no INTEGER NOT NULL,
 reason_kind TEXT NOT NULL CHECK(reason_kind IN ('EXPLICIT_PIN','NOTE_REFERENCE','SUBMISSION','PROVENANCE')),
 reason_ref TEXT NOT NULL, created_at TEXT NOT NULL, released_at TEXT,
 FOREIGN KEY(note_id,revision_no) REFERENCES workspace_note_revision(note_id,revision_no)
) STRICT;
CREATE INDEX workspace_revision_time ON workspace_note_revision(recorded_at);
CREATE INDEX workspace_revision_status ON workspace_note_revision(status,note_type);
CREATE INDEX workspace_reference_target ON workspace_note_reference(target_kind,target_store_id,target_id,target_revision);
CREATE INDEX workspace_hold_target ON workspace_retention_hold(note_id,revision_no,released_at);
CREATE VIEW workspace_current_note AS
 SELECT n.created_at,n.created_by,n.created_by_model_instance,r.*,'NON_AUTHORITATIVE' AS authority
 FROM workspace_note n JOIN workspace_note_revision r ON r.note_id=n.note_id AND r.revision_no=n.current_revision;
