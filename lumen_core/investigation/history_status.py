"""Current History metadata; never a retrieval cutoff or History writer."""
from contextlib import closing
from pathlib import Path
import sqlite3

from .contracts import require_history_only,require_research_read_only
from .journal import digest, encoded, plain
from .paths import open_checked


def require_same_history_scope(original, source):
    require_research_read_only(original)
    require_research_read_only(source)
    if (original.core_domain_id != source.core_domain_id or original.scope != source.scope
            or original.output_parent != source.output_parent
            or plain(original.selection) != plain(source.selection)
            or original.workspace_path != source.workspace_path or original.workspace_uuid != source.workspace_uuid):
        raise ValueError('Current History source cannot expand the run scope or output authority')


def source_revision(config):
    """File change receipts detect graph updates as well as admitted entries."""
    files = []
    for suffix in ('', '-wal'):
        path = Path(str(config.core_path) + suffix)
        if not path.exists():
            continue
        with open_checked(path, mode='sqlite_rw', roots=config.approved_roots,
                          expected_identity=config.core_file_identity if not suffix else None) as checked:
            stat = checked.path.stat()
            if not suffix or stat.st_size:
                files.append([suffix, checked.identity, stat.st_size, stat.st_mtime_ns])
    return digest(encoded(files).encode())


def history_status(config):
    require_research_read_only(config)
    with open_checked(config.core_path, mode='sqlite_rw', roots=config.approved_roots,
                      expected_identity=config.core_file_identity) as checked:
        with closing(sqlite3.connect(checked.path.as_uri() + '?mode=ro', uri=True, timeout=3)) as db:
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            count = db.execute('SELECT count(*) FROM archive_event').fetchone()[0]
            head = db.execute('SELECT event_id,sequence_no,event_hash FROM archive_event ORDER BY sequence_no DESC LIMIT 1').fetchone()
            revision = source_revision(config)
            checked.verify()
    return {'history_record_count': count, 'history_head': dict(head) if head else None,
            'source_revision': revision, 'source_identity': config.core_file_identity}
