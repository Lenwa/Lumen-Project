"""Index versioned HISTORY text without persisting another content copy."""
import json
import time

_LEGACY="CREATE VIRTUAL TABLE history_fts USING fts5(address UNINDEXED,text,tokenize='unicode61')"
_EXTERNAL="CREATE VIRTUAL TABLE history_fts USING fts5(address UNINDEXED,text,content='history_fts_source',content_rowid='id',tokenize='unicode61')"


def create_history_fts(db):
    # The alias preserves existing address/text queries and highlight column 1.
    # IDs are the immutable projection-version IDs, never the current view's ordinal.
    db.execute('CREATE VIEW IF NOT EXISTS search_cache.history_fts_source AS SELECT id,event_id AS address,text FROM history_version')
    db.execute(_EXTERNAL.replace('TABLE history_fts','TABLE IF NOT EXISTS search_cache.history_fts'))


def migrate_history_fts(journal,db,publication,deadline):
    """Upgrade only an already verified legacy index in the caller's transaction."""
    def normalized(sql):
        return ' '.join(sql.lower().replace('search_cache.','').replace('if not exists ','').split())
    row=db.execute("SELECT sql FROM search_cache.sqlite_schema WHERE name='history_fts'").fetchone()
    definition=normalized(row[0]) if row else ''
    if definition==normalized(_EXTERNAL):
        return
    if definition!=normalized(_LEGACY):
        raise ValueError('INDEX_CORRUPT: unsupported native full-text layout')
    if not db.in_transaction:
        raise ValueError('Native full-text migration requires atomic transaction')
    if time.monotonic()>deadline:
        raise TimeoutError('Native full-text migration deadline')
    # Refresh/publication callers do not otherwise install a SQL deadline.
    # Keep this same deadline through their remaining atomic transaction.
    db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
    from .history_native_index import native_digest
    latest=json.loads(db.execute("SELECT payload FROM journal_entry WHERE kind='INDEX_PUBLISHED' AND json_extract(payload,'$.backend')='HISTORY_NATIVE_1' ORDER BY sequence DESC LIMIT 1").fetchone()[0])
    # An old-view read can trigger an all-version migration. Verify the whole
    # latest publication before touching newer rows outside that selected cut.
    if latest!=publication and native_digest(db,latest['head_sequence'],deadline,latest['projection_revision'])!=latest['projection_sha256']:
        raise ValueError('INDEX_CORRUPT: newer History publication mismatch')
    if tuple(db.execute('SELECT count(*),coalesce(max(sequence_no),0) FROM history_base').fetchone())!=(latest['head_sequence'],latest['head_sequence']):
        raise ValueError('INDEX_CORRUPT: unpublished History prefix during full-text migration')
    if db.execute('SELECT 1 FROM history_version WHERE head>? OR revision>? LIMIT 1',(latest['head_sequence'],latest['projection_revision'])).fetchone():
        raise ValueError('INDEX_CORRUPT: unpublished History versions during full-text migration')
    if (db.execute('SELECT count(*) FROM history_fts').fetchone()[0]!=db.execute('SELECT count(*) FROM history_version').fetchone()[0]
        or db.execute('SELECT 1 FROM history_fts f LEFT JOIN history_version v ON v.id=f.rowid WHERE v.id IS NULL OR f.address IS NOT v.event_id OR f.text IS NOT v.text LIMIT 1').fetchone()):
        raise ValueError('INDEX_CORRUPT: full-text rows differ from retained versions')
    db.execute('DROP TABLE search_cache.history_fts')
    create_history_fts(db)
    # Include all retained versions, even when the selected view is older.
    # FTS work happens inside one short outer VM statement. A coarse callback
    # interval can miss it entirely; check each VM step for this rebuild only.
    db.set_progress_handler(lambda:int(time.monotonic()>deadline),1)
    db.execute("INSERT INTO search_cache.history_fts(history_fts) VALUES('rebuild')")
    db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
    db.execute("INSERT INTO search_cache.history_fts(history_fts,rank) VALUES('integrity-check',1)")
    if native_digest(db,latest['head_sequence'],deadline,latest['projection_revision'])!=latest['projection_sha256']:
        raise ValueError('INDEX_CORRUPT: full-text migration changed the published rows')
    journal._event(db,'NATIVE_FTS_MIGRATED',{
        'schema':'LUMEN-NATIVE-FTS-EXTERNAL-1','vector':latest['vector'],
        'trigger_vector':publication['vector'],
        'projection_revision':latest['projection_revision'],
        'projection_sha256':latest['projection_sha256']})
