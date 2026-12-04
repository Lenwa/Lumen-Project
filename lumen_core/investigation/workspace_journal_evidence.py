"""Read-only projection of original append-only Workspace journal entries."""
from .journal import digest
from .views import canonical

FIELDS = ('entry_id','title','body','author','recorded_at','clock_id','sync_status',
          'principal','chat_id','invocation_id','corrects_entry_id')


def entry_digest(entry):
    return digest(canonical({k:entry[k] for k in FIELDS}))


def projected(entry):
    return dict(note_id=entry['entry_id'],revision_no=1,recorded_at=entry['recorded_at'],
        note_type='journal',title=entry['title'],body=entry['body'],status='APPENDED',
        deleted_at=None,expires_at=None,edited_by=entry['author'],edited_by_model_instance=None,
        supersedes_note_id=None,supersedes_revision=None,content_sha256=entry_digest(entry))


def source_rows(journals):
    """One bounded query path; no persistent table, index, migration or copy."""
    sql=("SELECT r.note_id,r.revision_no,r.content_sha256,r.title,r.body,'NOTE' AS kind "
         "FROM captured c JOIN workspace_note_revision r ON r.note_id=c.note_id "
         "AND r.revision_no=c.revision_no AND r.content_sha256=c.sha WHERE c.kind='NOTE'")
    if journals:
        # Journal has no stored hash. Do not hash its whole collection per query:
        # selected entries are checked against capture-time digests by _read.
        sql += (" UNION ALL SELECT entry_id,1,NULL,title,body,'JOURNAL' FROM workspace_diary_entry "
                "WHERE entry_id IN (SELECT note_id FROM captured WHERE kind='JOURNAL')")
    return sql
