"""Owner-maintained relationship versions in the one shared History index."""
import hashlib
import json
import sqlite3
import time

from .journal import encoded

SCHEMA = 'LUMEN-RETAINED-RELATION-INDEX-1'
KIND = 'RELATION_INDEX_PUBLISHED'


def receipt(db, table='journal_entry'):
    row = db.execute('SELECT payload FROM ' + table +
                     " WHERE kind=? ORDER BY sequence DESC LIMIT 1", (KIND,)).fetchone()
    return json.loads(row[0]) if row else {}


def ready(db, publication, recorded):
    """Bounded receipt/route check; readers never audit or repair this index."""
    if (recorded.get('schema') != SCHEMA
            or recorded.get('head_sequence', -1) < publication['head_sequence']
            or recorded.get('projection_revision', -1) < publication['projection_revision']):
        return False
    try:
        db.execute('SELECT version_id FROM history_relation_document LIMIT 0')
        db.execute('SELECT version_id,ordinal,source,target '
                   'FROM history_relation_edge LIMIT 0')
    except sqlite3.OperationalError as error:
        if 'no such table' not in str(error):
            raise
        return False
    return True


def _digest(db, deadline):
    result = hashlib.sha256()
    for table, order in (('history_relation_document', 'version_id'),
                         ('history_relation_edge', 'version_id,ordinal')):
        for row in db.execute('SELECT * FROM search_cache.' + table + ' ORDER BY ' + order):
            if time.monotonic() > deadline:
                raise TimeoutError('Retained relationship index verification deadline')
            result.update(encoded({'table': table, 'row': list(row)}).encode())
            result.update(b'\n')
    return result.hexdigest()


def maintain(journal, db, publication, deadline):
    """Append changed versions only, after canonical owner verification.

    Migration, rows and receipt share the owner's existing atomic transaction.
    This function is never called by a controller read.
    """
    if not db.in_transaction:
        raise ValueError('Retained relationship preparation requires owner transaction')
    for sql in (
        'CREATE TABLE IF NOT EXISTS search_cache.history_relation_document('
        'version_id INTEGER PRIMARY KEY,event_id TEXT NOT NULL,head INTEGER NOT NULL,'
        'revision INTEGER NOT NULL,address TEXT NOT NULL,edge_count INTEGER NOT NULL) STRICT',
        'CREATE INDEX IF NOT EXISTS search_cache.history_relation_document_lookup '
        'ON history_relation_document(event_id,revision DESC,version_id DESC)',
        'CREATE TABLE IF NOT EXISTS search_cache.history_relation_edge('
        'version_id INTEGER NOT NULL,ordinal INTEGER NOT NULL,source TEXT NOT NULL,'
        'target TEXT NOT NULL,'
        'PRIMARY KEY(version_id,ordinal)) STRICT, WITHOUT ROWID',
        'CREATE INDEX IF NOT EXISTS search_cache.history_relation_source '
        'ON history_relation_edge(source,version_id)',
        'CREATE INDEX IF NOT EXISTS search_cache.history_relation_target '
        'ON history_relation_edge(target,version_id)',
    ):
        db.execute(sql)
    recorded = receipt(db)
    trusted = recorded.get('schema') == SCHEMA and _digest(db, deadline) == recorded.get('sha256')
    binding = {key: publication[key] for key in
               ('head_sequence', 'projection_revision', 'projection_sha256')}
    if trusted and ready(db, publication, recorded):
        return recorded
    if not trusted:
        db.execute('DELETE FROM search_cache.history_relation_edge')
        db.execute('DELETE FROM search_cache.history_relation_document')
    through = db.execute('SELECT coalesce(max(version_id),0) FROM '
                         'search_cache.history_relation_document').fetchone()[0]
    for row in db.execute('SELECT id,event_id,head,revision,record FROM history_version '
                          'WHERE id>? AND head<=? AND revision<=? ORDER BY id',
                          (through, publication['head_sequence'], publication['projection_revision'])):
        if time.monotonic() > deadline:
            raise TimeoutError('Retained relationship index preparation deadline')
        record = json.loads(row[4])
        edges = record.get('relations', [])
        # Canonical History refs all share this placeholder. Rebinding it to
        # any retained view preserves their address ordering.
        if record['ref']['view_id'] != 'history-content':
            raise ValueError('Retained relationship document is not canonical History')
        db.execute('INSERT INTO search_cache.history_relation_document VALUES(?,?,?,?,?,?)',
                   (*row[:4], encoded(record['ref']), len(edges)))
        for ordinal, edge in enumerate(edges, 1):
            db.execute('INSERT INTO search_cache.history_relation_edge VALUES(?,?,?,?)',
                       (row[0], ordinal, encoded(edge['source']), encoded(edge['target'])))
    recorded = dict(binding, schema=SCHEMA, sha256=_digest(db, deadline))
    journal._event(db, KIND, recorded)
    return recorded


def query_view(db, generation, head, revision):
    """Use indexed endpoints and small version metadata, never enumerate a graph.

    The prefix sums reproduce the legacy global row_number exactly, including
    zero-edge documents and changed projections at the same History head.
    Endpoint filters stay on the physical source/target indexes.
    """
    from .history_library import _literal
    db.execute('CREATE TEMP VIEW relation_projection AS WITH visible AS MATERIALIZED ('
        'SELECT d.version_id,d.address,d.edge_count FROM history_relation_document d '
        'WHERE d.head<=' + str(head) + ' AND d.revision<=' + str(revision) +
        ' AND d.version_id=(SELECT w.version_id FROM history_relation_document w '
        'WHERE w.event_id=d.event_id AND w.head<=' + str(head) + ' AND w.revision<=' + str(revision) +
        ' ORDER BY w.revision DESC,w.version_id DESC LIMIT 1)), positions AS MATERIALIZED ('
        'SELECT version_id,coalesce(sum(edge_count) OVER (ORDER BY address '
        'ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS prior FROM visible) '
        'SELECT p.prior+e.ordinal AS id,' + _literal(generation) + ' AS generation,'
        "e.source,e.target,json_extract(v.record,'$.relations['||(e.ordinal-1)||'].label') AS label,"
        "json_object('origin',json(v.record -> ('$.relations['||(e.ordinal-1)||'].origin')),"
        "'qualification',json(v.record -> ('$.relations['||(e.ordinal-1)||'].qualification')),"
        "'schema','LUMEN-RELATION-METADATA-2') AS qualification "
        'FROM history_relation_edge e JOIN positions p ON p.version_id=e.version_id '
        'JOIN history_version v ON v.id=e.version_id')
