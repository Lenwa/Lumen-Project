CREATE TABLE workspace_diary_entry(
 entry_id TEXT PRIMARY KEY, title TEXT, body TEXT NOT NULL, author TEXT NOT NULL,
 recorded_at TEXT NOT NULL, clock_id TEXT NOT NULL, sync_status TEXT NOT NULL,
 principal TEXT NOT NULL, chat_id TEXT NOT NULL, invocation_id TEXT NOT NULL,
 corrects_entry_id TEXT REFERENCES workspace_diary_entry(entry_id)
) STRICT;
CREATE TRIGGER workspace_diary_no_update BEFORE UPDATE ON workspace_diary_entry
 BEGIN SELECT RAISE(ABORT,'Diary entries are append-only'); END;
CREATE TRIGGER workspace_diary_no_delete BEFORE DELETE ON workspace_diary_entry
 BEGIN SELECT RAISE(ABORT,'Diary entries are append-only'); END;
CREATE TABLE workspace_controller_operation(
 operation_id TEXT PRIMARY KEY, request TEXT NOT NULL, result TEXT NOT NULL,
 recorded_at TEXT NOT NULL, clock_id TEXT NOT NULL, sync_status TEXT NOT NULL
) STRICT;
CREATE TRIGGER workspace_operation_no_update BEFORE UPDATE ON workspace_controller_operation
 BEGIN SELECT RAISE(ABORT,'Operation receipts are immutable'); END;
CREATE TRIGGER workspace_operation_no_delete BEFORE DELETE ON workspace_controller_operation
 BEGIN SELECT RAISE(ABORT,'Operation receipts are immutable'); END;
