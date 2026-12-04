"""Trusted HISTORY persistence and original-locator registry in the 14-table core."""
from __future__ import annotations

from contextlib import closing
import copy
import json
from pathlib import Path

from .database import connect_database
from .intake import timestamp
import hashlib
from . import runtime_support
from coupling.standing_history.journal import canonical_event_bytes, validate_journal_snapshot, _validate_v3_event_descriptor, _sha_canon
from coupling.durable_store import DurableStoreTarget, durable_ref_from_record_descriptor

IMPORT_ID = "local:history-import"
LOCAL_TARGET = {"schema": "LUMEN-DURABLE-STORE-TARGET-1", "provider": "LOCAL_SQLITE", "root_path": "/Lumen/HISTORY/events"}


class HistoryVerificationError(ValueError):
    """Shared store failure requiring recovery, never a rejected submission."""


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


class HistoryStore:
    def __init__(self, path: Path):
        self.path = Path(path).resolve()
        if not self.path.is_file():
            raise FileNotFoundError(self.path)
        self._head_anchor = None
        self._verification_identity = None
        self._batch_commits = None

    def head_state(self, grant, authority, expected_head=None):
        try:
            return self._head_state(grant, authority, expected_head)
        except Exception as error:
            raise HistoryVerificationError(str(error)) from error

    def _head_state(self, grant, authority, expected_head=None):
        """Audited local prefix, fresh SQL metadata, and exact newest-head bytes.

        Normal appends validate only the new event. Older payload corruption is
        detected by the next explicit audit/restart, rather than every append.
        Callers retain the existing exclusive processing owner.
        """
        identity=(encoded(grant),authority.key_id,hashlib.sha256(authority._key).digest())
        if self._head_anchor is None or self._verification_identity != identity:
            snapshot=self.snapshot()
            state=validate_journal_snapshot(snapshot,grant,admission_authority=authority,require_active_store=True)
            if state['ignored_artifact_count'] or state['journal_count'] != len(snapshot['records']):
                raise ValueError('Full HISTORY startup/recovery audit failed')
            head_event=next(item['event'] for item in snapshot['records'] if item['event']['event_hash']==state['journal_head_hash'])
            self._head_anchor=(state['journal_head_hash'],state['journal_head_sequence'],canonical_event_bytes(head_event))
            self._verification_identity=identity
        with closing(connect_database(self.path)) as db:
            db.execute('BEGIN')
            head=db.execute('SELECT event_hash,sequence_no,exact_bytes FROM archive_event ORDER BY sequence_no DESC LIMIT 1').fetchone()
            if head is None or (head[0],head[1],bytes(head[2])) != self._head_anchor:
                raise ValueError('HISTORY head changed unexpectedly; startup/recovery audit required')
            selected=expected_head or {'head_hash':head[0],'sequence':head[1]}
            if type(selected.get('sequence')) is not int or not 1 <= selected['sequence'] <= head[1]:
                raise ValueError('Selected HISTORY head sequence is invalid')
            rows=db.execute("""SELECT event_hash,sequence_no,
                COALESCE(json_extract(payload_json,'$.body.effect_id'),json_extract(payload_json,'$.effect_id')),
                COALESCE(json_extract(payload_json,'$.body.transition_id'),json_extract(payload_json,'$.transition_id')),
                json_extract(payload_json,'$.lineage.t0.body.t0_id')
                FROM archive_event WHERE sequence_no<=? ORDER BY sequence_no""",(selected['sequence'],)).fetchall()
            total=db.execute('SELECT count(*) FROM archive_event').fetchone()[0]
        if total != head[1] or len(rows)!=selected['sequence'] or rows[-1][0]!=selected.get('head_hash'):
            raise ValueError('HISTORY head/count differs from the selected prefix')
        # Preserve TAM's existing chain/replay digests without reauthenticating
        # all old payloads. Full audit proved this immutable prefix initially.
        baseline={key:grant['destination']['baseline_'+key] for key in ('library_file_id','library_path','library_version','sha256')}
        hashes=[row[0] for row in rows]
        activation=int(grant.get('pipeline_exclusivity_activation_sequence',10))
        if hashes[activation-1] != grant['pipeline_exclusivity_activation_event_hash']:
            raise ValueError('HISTORY activation head changed')
        boundary=grant.get('history_import_boundary')
        if boundary and (boundary['sequence']>len(hashes) or hashes[boundary['sequence']-1]!=boundary['event_hash']):
            raise ValueError('Imported HISTORY cutover head changed')
        store=grant['destination']['journal_store']
        return {'baseline':baseline,'journal_store':copy.deepcopy(store),'journal_folder_path':store['root_path'],
                'journal_count':len(rows),'journal_head_sequence':selected['sequence'],'journal_head_hash':hashes[-1],
                'journal_head_kind':'EVENT','chain_digest':_sha_canon({'baseline':baseline,'event_hashes':hashes}),
                'effects':{r[2] for r in rows},'transitions':{r[3] for r in rows},
                't0_ids':{r[4] for r in rows[activation:]},'ignored_artifacts':[],'ignored_artifact_count':0,
                'activation_event_hash':hashes[activation-1],'authoritative_event_hashes':hashes,
                'grandfathered_event_hashes':hashes[:activation]}

    def deployment(self):
        with closing(connect_database(self.path)) as db:
            row = db.execute("SELECT payload_json FROM operational_journal WHERE journal_id=?", (IMPORT_ID,)).fetchone()
        if row is None:
            raise RuntimeError("Current HISTORY has not been imported into this database")
        return json.loads(row[0])

    def import_snapshot(self, snapshot, grant, authority):
        try:
            state = validate_journal_snapshot(snapshot, grant, admission_authority=authority)
        except Exception as error:
            raise ValueError(f"Historical snapshot failed validation: {error}") from error
        if state['ignored_artifact_count'] != 0 or state['journal_count'] != len(snapshot['records']):
            raise ValueError("Historical snapshot contains invalid, duplicate or disconnected events")
        local_grant = copy.deepcopy(grant)
        local_grant['schema'] = 'LUMEN-STANDING-HISTORY-DELEGATION-6'
        local_grant['grant_id'] += '-local-sqlite'
        local_grant['destination']['journal_store'] = copy.deepcopy(LOCAL_TARGET)
        local_grant['history_import_boundary'] = {
            'journal_store': state['journal_store'],
            'sequence': state['journal_head_sequence'], 'event_hash': state['journal_head_hash'],
        }
        deployment = {'schema': 'LUMEN-LOCAL-HISTORY-DEPLOYMENT-1', 'grant': local_grant,
                      'original_grant': grant, 'original_snapshot': snapshot,
                      'sequence': state['journal_head_sequence'], 'event_hash': state['journal_head_hash']}
        raw = encoded(deployment)
        with closing(connect_database(self.path)) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                old = db.execute('SELECT payload_json FROM operational_journal WHERE journal_id=?', (IMPORT_ID,)).fetchone()
                if old:
                    if old[0] != raw:
                        raise ValueError('Database is already bound to a different historical import')
                    db.commit()
                    return {'sequence': deployment['sequence'], 'event_hash': deployment['event_hash']}
                if db.execute('SELECT count(*) FROM archive_event').fetchone()[0]:
                    raise ValueError('Historical import requires an empty archive; existing rows are preserved')
                parent_id = None
                ordered = sorted(snapshot['records'], key=lambda item: item['event'].get('body',item['event'])['sequence'])
                for descriptor in ordered:
                    event = descriptor['event']
                    body = event.get('body', event)
                    ref = durable_ref_from_record_descriptor(descriptor).to_dict()
                    exact = canonical_event_bytes(event)
                    db.execute('''INSERT INTO archive_event(event_id,sequence_no,parent_event_id,event_type,recorded_at,source_ref,payload_json,effect_id,event_hash,exact_bytes,durable_ref_json)
                        VALUES(?,?,?,?,?,?,?,?,?,?,?)''',
                        (body['event_id'],body['sequence'],parent_id,body.get('history_record',{}).get('record_type','HISTORY'),body['recorded_at'],body.get('source_ref'),exact.decode('utf-8'),body.get('effect_id'),event['event_hash'],exact,encoded(ref)))
                    parent_id = body['event_id']
                db.execute('INSERT INTO operational_journal(journal_id,record_type,recorded_at,actor_ref,payload_json) VALUES(?,?,?,?,?)',
                           (IMPORT_ID,'HISTORY_IMPORTED',timestamp(),'local:operator',raw))
                db.commit()
            except BaseException:
                db.rollback()
                raise
        return {'sequence': deployment['sequence'], 'event_hash': deployment['event_hash']}

    def snapshot(self):
        deployment = self.deployment()
        originals = {record['event']['event_hash']:record for record in deployment['original_snapshot']['records']}
        with closing(connect_database(self.path)) as db:
            rows = db.execute('SELECT exact_bytes,event_hash,durable_ref_json FROM archive_event ORDER BY sequence_no').fetchall()
        records = []
        for row in rows:
            event = json.loads(bytes(row[0]))
            if event['event_hash'] in originals:
                descriptor = copy.deepcopy(originals[event['event_hash']])
                descriptor['event'] = event
            else:
                import hashlib
                descriptor = {'durable_ref':json.loads(row[2]), 'event':event,
                              'file_sha256':hashlib.sha256(bytes(row[0])).hexdigest()}
            records.append(descriptor)
        return {'schema':'LUMEN-HISTORY-JOURNAL-SNAPSHOT-2','journal_store':copy.deepcopy(LOCAL_TARGET),
                'baseline':deployment['original_snapshot']['baseline'], 'listing_complete':True,
                'reported_file_count':len(records),'records':records}

    def register_source(self, source_ref: str, raw: bytes):
        self.register_sources({source_ref:raw})

    def register_sources(self, sources: dict[str, bytes]):
        """Promote a fully validated source set together, or none of it."""
        import base64
        rows=[]
        for source_ref,raw in sources.items():
            if not isinstance(source_ref,str) or not 0 < len(source_ref) <= 1024 or not isinstance(raw,bytes):
                raise ValueError('Source identity or exact bytes are invalid')
            payload = encoded({'source_ref':source_ref,'content_b64':base64.b64encode(raw).decode('ascii')})
            rows.append(('local:source:'+source_ref,payload))
        with closing(connect_database(self.path)) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                for key,payload in rows:
                    old = db.execute('SELECT payload_json FROM operational_journal WHERE journal_id=?',(key,)).fetchone()
                    if old and old[0] != payload:
                        raise ValueError('Source reference is already bound to different immutable bytes')
                    if not old:
                        db.execute('INSERT INTO operational_journal(journal_id,record_type,recorded_at,payload_json) VALUES(?,?,?,?)',
                                   (key,'LOCAL_SOURCE_REGISTERED',timestamp(),payload))
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def source(self, source_ref):
        import base64
        with closing(connect_database(self.path)) as db:
            row = db.execute('SELECT payload_json FROM operational_journal WHERE journal_id=? AND record_type=?',
                             ('local:source:'+source_ref,'LOCAL_SOURCE_REGISTERED')).fetchone()
        if row is None:
            raise KeyError(source_ref)
        return base64.b64decode(json.loads(row[0])['content_b64'],validate=True)

    def _validate_intent(self, intent, grant, authority):
        import hashlib
        from coupling.standing_history.journal import v3_event_filename
        event = intent.get('event')
        if (intent.get('schema') != 'LUMEN-HISTORY-JOURNAL-CREATE-INTENT-3' or intent.get('durable_store') != LOCAL_TARGET
                or grant['destination']['journal_store'] != LOCAL_TARGET
                or intent.get('operation') != 'CREATE_IMMUTABLE_DURABLE_OBJECT' or intent.get('expected_object_absent') is not True):
            raise ValueError('Effect does not target the selected local HISTORY store')
        if not isinstance(event,dict) or set(event) != {'body','lineage','event_hash'}:
            raise ValueError('Effect lacks the authenticated HISTORY envelope')
        exact = canonical_event_bytes(event)
        body = event['body']
        expected_ref = 'HISTORY:journal:' + hashlib.sha256(LOCAL_TARGET['root_path'].encode()).hexdigest()[:24]
        if (intent.get('canonical_json') != exact.decode('utf-8') or hashlib.sha256(exact).hexdigest() != intent.get('file_sha256')
                or intent.get('effect_id') != body.get('effect_id') or intent.get('destination_instance_ref') != expected_ref
                or body.get('destination_instance_ref') != expected_ref
                or intent.get('destination_path') != LOCAL_TARGET['root_path']+'/'+v3_event_filename(event)
                or body.get('parent') != {'kind':'EVENT','sha256':intent.get('expected_parent_hash')}
                or body.get('sequence') != intent.get('expected_parent_sequence',-1)+1
                or intent.get('transaction_ref') != 'history-journal-create:'+event['event_hash']):
            raise ValueError('Sealed effect identity, bytes or parent binding disagree')
        # commit_intent also authenticates this new event's complete lineage.
        return exact

    def commit_intent(self, intent, grant, authority):
        exact = self._validate_intent(intent,grant,authority)
        event = intent['event']
        body = event['body']
        ref = {'schema':'LUMEN-DURABLE-OBJECT-REF-1','provider':'LOCAL_SQLITE',
               'object_id':body['event_id'],'path':intent['destination_path'],'revision':body['sequence']}
        receipt = {'effect_id':body['effect_id'],'event_id':body['event_id'],'event_hash':event['event_hash'],
                   'destination_path':intent['destination_path'],'transaction_ref':intent['transaction_ref'],
                   'file_sha256':intent['file_sha256'],'journal_store':LOCAL_TARGET,'durable_ref':ref,
                   'expected_parent_hash':intent['expected_parent_hash'],'expected_parent_sequence':intent['expected_parent_sequence']}
        receipt_key = 'local:effect:'+body['effect_id']
        with closing(connect_database(self.path)) as db:
            old = db.execute('SELECT exact_bytes FROM archive_event WHERE effect_id=?',(body['effect_id'],)).fetchone()
            prior = db.execute('SELECT payload_json FROM operational_journal WHERE journal_id=?',(receipt_key,)).fetchone()
            if old or prior:
                if not old or not prior or bytes(old[0]) != exact or prior[0] != encoded(receipt):
                    raise ValueError('Effect replay conflicts with its immutable event or original receipt')
                return json.loads(prior[0])
        state=self.head_state(grant,authority)
        _,_,verified=_validate_v3_event_descriptor(
            {'durable_ref':ref,'file_sha256':intent['file_sha256'],'event':event},
            store=DurableStoreTarget.from_dict(LOCAL_TARGET),
            expected_baseline=state['baseline'],admission_authority=authority)
        if (body['effect_id'] in state['effects'] or body['transition_id'] in state['transitions']
                or verified['t0']['t0_id'] in state['t0_ids']):
            raise ValueError('New HISTORY event replays a spent effect, transition or T0')
        with closing(connect_database(self.path)) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                head = db.execute('SELECT event_id,event_hash,sequence_no FROM archive_event ORDER BY sequence_no DESC LIMIT 1').fetchone()
                if not head or (head[1],head[2]) != (intent['expected_parent_hash'],intent['expected_parent_sequence']):
                    raise ValueError('History head changed before commit; retain the original effect for diagnosis')
                db.execute('''INSERT INTO archive_event(event_id,sequence_no,parent_event_id,event_type,recorded_at,source_ref,payload_json,effect_id,event_hash,exact_bytes,durable_ref_json)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?)''',
                    (body['event_id'],body['sequence'],head[0],body['history_record']['record_type'],body['recorded_at'],body['source_ref'],exact.decode('utf-8'),body['effect_id'],event['event_hash'],exact,encoded(ref)))
                db.execute('INSERT INTO operational_journal(journal_id,record_type,recorded_at,actor_ref,payload_json) VALUES(?,?,?,?,?)',
                           (receipt_key,'HISTORY_EFFECT_COMMITTED',timestamp(),'local:tam-writer',encoded(receipt)))
                db.commit()
            except BaseException:
                db.rollback()
                raise
        self._head_anchor=(event['event_hash'],body['sequence'],exact)
        if self._batch_commits is not None:
            self._batch_commits.append({'event_id':body['event_id'],'head_hash':event['event_hash'],'sequence':body['sequence']})
        return receipt

    def readback(self, intent):
        with closing(connect_database(self.path)) as db:
            row = db.execute('SELECT exact_bytes,durable_ref_json FROM archive_event WHERE effect_id=?',(intent['effect_id'],)).fetchone()
            receipt = db.execute('SELECT payload_json FROM operational_journal WHERE journal_id=?',('local:effect:'+intent['effect_id'],)).fetchone()
        if row is None and receipt is None:
            return {'schema':'LUMEN-HISTORY-JOURNAL-READBACK-2','authoritative_absence':True,
                    'effect_id':intent['effect_id'],'destination_path':intent['destination_path'],'transaction_ref':intent['transaction_ref'],'journal_store':LOCAL_TARGET}
        if row is None or receipt is None or bytes(row[0]) != intent['canonical_json'].encode('utf-8'):
            raise ValueError('Committed event/receipt is absent or differs from sealed bytes')
        recorded = json.loads(receipt[0])
        if any(recorded[key] != intent[key] for key in ('effect_id','transaction_ref','destination_path','file_sha256')):
            raise ValueError('Committed receipt differs from sealed identity')
        return {'schema':'LUMEN-HISTORY-JOURNAL-READBACK-2','journal_store':LOCAL_TARGET,
                'durable_ref':json.loads(row[1]), 'destination_path':recorded['destination_path'],
                'transaction_ref':recorded['transaction_ref'],'file_sha256':recorded['file_sha256'],
                'event':json.loads(bytes(row[0]))}

    def observe_unsealed_effect(self,effect_id):
        """Observe an original TAM reservation before it has a sealed event."""
        if not isinstance(effect_id,str) or not effect_id.startswith('COUPLING_EFFECT:'):
            raise ValueError('Observation must identify the original runtime effect')
        with closing(connect_database(self.path)) as db:
            event=db.execute('SELECT 1 FROM archive_event WHERE effect_id=?',(effect_id,)).fetchone()
            receipt=db.execute('SELECT 1 FROM operational_journal WHERE journal_id=?',('local:effect:'+effect_id,)).fetchone()
        if event or receipt:
            raise ValueError('Unsealed reservation unexpectedly has a committed event or receipt')
        return {'schema':'LUMEN-HISTORY-JOURNAL-READBACK-2','journal_store':LOCAL_TARGET,
                'authoritative_absence':True,'effect_id':effect_id,'observation_phase':'BEFORE_SEALED_INTENT'}
