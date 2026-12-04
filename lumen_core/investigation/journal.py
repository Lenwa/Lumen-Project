"""Durable local custody ledger. No provider transport or live-store fallback."""
from contextlib import contextmanager, closing
from dataclasses import fields, is_dataclass
from collections.abc import Mapping
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4
from ..controller_clock import default_clock

from .contracts import (RunBinding, CompletedViews, ViewBinding, Policy, Checkpoint,
                        InvocationReceipt, ArtifactRef, CLAIM_SCOPES)


def plain(value):
    if is_dataclass(value):
        return {f.name: plain(getattr(value, f.name)) for f in fields(value)
                if f.name not in {'max_bytes','event_date_from','event_date_through','event_date_status'} or getattr(value,f.name) is not None}
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, Mapping):
        return {k: plain(v) for k, v in value.items()}
    return value


def view_descriptor(views):
    return {'directory': str(views.directory), 'vector_id': views.vector_id,
            'bindings': plain(views.bindings)}


def encoded(value):
    return json.dumps(plain(value), ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False)


def digest(body):
    return hashlib.sha256(body).hexdigest()


def semantic_payload(raw):
    """Clock envelope is hash-covered metadata, not part of the domain receipt."""
    payload = json.loads(raw)
    payload.pop('_clock',None)
    return payload


def now():
    return default_clock.sample().recorded_at


class RunWriterBusy(OSError):
    """A verified run's exclusive writer lease is already held."""


class Journal:
    @classmethod
    def create(cls, run_dir, task_bytes, config, views, *, fixed_view=False, claim_scope=None, learning_context=None):
        if claim_scope is not None and (not isinstance(claim_scope,str) or claim_scope not in CLAIM_SCOPES):
            raise ValueError('Unknown requested claim scope')
        if learning_context is not None:
            from ..lesson_context import validate_research_snapshot
            validate_research_snapshot(learning_context,task_bytes.decode('utf-8'))
        from .views import verify_views
        if not Path(views.directory).is_relative_to(config.output_parent):
            raise ValueError('Views outside approved run output')
        verify_views(views)
        manifest=json.loads(views.manifest_bytes)
        if manifest['scope']!=config.scope or manifest['selection']!=plain(config.selection):
            raise ValueError('Acquired view selection differs from configured authority')
        from .paths import checked_directory,hold_directory
        run_dir = Path(run_dir)
        checked_directory(run_dir.parent, roots=config.approved_roots)
        if run_dir.parent.resolve() != config.output_parent.resolve():
            raise ValueError('Run requires explicitly approved output parent')
        if run_dir.name!=config.run_id:
            raise ValueError('Run directory must use the configured run ID')
        with hold_directory(run_dir.parent,roots=config.approved_roots):
            if run_dir.exists():
                raise FileExistsError('Existing run must never be reinitialized')
            initializing = run_dir.parent / '_initializing'
            initializing.mkdir(exist_ok=True)
            # Public consumers discover only direct child Journal directories.
            with hold_directory(initializing,roots=config.approved_roots):
                # An interrupted initial transaction is not a published run. Keep
                # its private attempt intact; the caller retains task/view custody
                # and can retry without mistaking a partial directory for a Journal.
                staging = initializing / uuid4().hex
                staging.mkdir(exist_ok=False)
                path = staging / 'journal.db'
                with closing(sqlite3.connect(path)) as db:
                    db.row_factory = sqlite3.Row
                    db.executescript((Path(__file__).parents[2] / 'schema' / 'investigation.sql').read_text())
                    db.execute('INSERT INTO run VALUES(?,?,?,?,?,?,?,?)',
                               (config.run_id, encoded(config), encoded(view_descriptor(views)), digest(task_bytes),
                                encoded(config.policy), 1, 'READY', 0))
                    db.execute('INSERT INTO task_revision VALUES(?,?,?)', ('task-1', task_bytes, digest(task_bytes)))
                    cls._event(db, 'CREATED', {'task_sha256': digest(task_bytes), 'vector': views.vector_id,
                                             'config_sha256': digest(encoded(config).encode()),
                                             'views':view_descriptor(views),
                                             'history_head':next(s for s in manifest['stores'] if s['store_kind']=='CORE')['head'],
                                             **({'claim_scope':claim_scope} if claim_scope is not None else {}),
                                             **({'learning_context':learning_context} if learning_context is not None else {})})
                    if fixed_view:
                        cls._event(db, 'RESEARCH_VIEW_FIXED', {'fixed_view':True})
                    journal = cls(staging, config, views)
                    journal.learning_context = learning_context
                    cp = journal._checkpoint(db)
                    body = encoded(cp)
                    db.execute('INSERT INTO checkpoint VALUES(?,?,?)', (cp.checkpoint_id, cp.committed_step, body))
                    cls._event(db, 'CHECKPOINT_SAVED', {'id':cp.checkpoint_id, 'body_sha256':digest(body.encode())})
                    db.commit()
                # Same-volume publication happens only after SQLite closes. Windows
                # rename refuses an existing destination, including a competing run.
                staging.rename(run_dir)
                journal.directory = run_dir
                journal.path = run_dir / 'journal.db'
        return journal

    def __init__(self, run_dir, config, views):
        self.directory = Path(run_dir)
        self.path = self.directory / 'journal.db'
        self.config, self.views = config, views
        self._identity = self.path.stat().st_ino
        from .paths import open_checked
        with open_checked(self.path,mode='sqlite_rw',roots=config.approved_roots) as checked:
            self._native_identity=checked.identity
        self._active = None
        self._lease = None
        self.learning_context = None

    @contextmanager
    def writer(self):
        if self._lease is not None:
            import threading
            if self._lease_thread!=threading.get_ident():
                raise OSError('Another thread owns the run writer lease')
            yield
            return
        import msvcrt
        import threading
        from .paths import open_checked,hold_directory
        from contextlib import ExitStack
        roots=self.config.approved_roots if hasattr(self,'config') else (self.directory.parent,)
        with ExitStack() as custody:
            custody.enter_context(hold_directory(self.directory,roots=roots))
            path=self.directory/'writer.lock'
            if not path.exists():
                try:
                    with open_checked(path,mode='xb',roots=roots) as created:
                        created.file.write(b'1')
                except FileExistsError:
                    pass
            custody.enter_context(open_checked(path,mode='sqlite_rw',roots=roots))
            lock=custody.enter_context(path.open('r+b'))
            if lock.read()!=b'1':
                raise ValueError('Unknown run lease file; no reset')
            lock.seek(0)
            try:
                msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
            except OSError as exc:
                if exc.errno not in (13,36):
                    raise
                raise RunWriterBusy('Another writer owns the retained run lease') from exc
            self._lease=lock
            self._lease_thread=threading.get_ident()
            try:
                yield
            finally:
                self._lease=None
                lock.seek(0)
                msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)

    @classmethod
    def open(cls, run_dir, *, history_only=False,expected_config=None,expected_file_identity=None):
        run_dir=Path(run_dir).absolute()
        path = run_dir / 'journal.db'
        if not path.is_file():
            raise FileNotFoundError('Journal unavailable; never reinitialized on resume')
        from .paths import open_checked,hold_directory
        with open_checked(path,mode='rb',roots=(run_dir.parent,),expected_identity=expected_file_identity) as checked:
            header=checked.file.read(100)
            expected_identity=checked.identity
            if len(header)!=100 or header[:16]!=b'SQLite format 3\x00' or int.from_bytes(header[68:72],'big')!=1280266825 or int.from_bytes(header[60:64],'big') not in (2,3):
                raise ValueError('Journal header identity/schema failure before SQLite access')
        probe=object.__new__(cls)
        probe.directory,probe._lease=run_dir,None
        # Recover SQLite's own rollback journal only after checked native custody,
        # recognized header and exclusive writer lease. No initialization occurs.
        with hold_directory(run_dir,roots=(run_dir.parent,)), open_checked(path,mode='sqlite_rw',roots=(run_dir.parent,),expected_identity=expected_identity), probe.writer(), closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True)) as db:
            if db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                raise ValueError('Journal integrity failure')
            if db.execute('PRAGMA application_id').fetchone()[0] != 1280266825 or db.execute('PRAGMA user_version').fetchone()[0] not in (2,3):
                raise ValueError('Journal identity/schema failure')
            row = db.execute('SELECT config, views FROM run').fetchone()
            if row is None or db.execute('SELECT count(*) FROM run').fetchone()[0] != 1:
                raise ValueError('Journal run binding unavailable')
        from .contracts import config_from_dict
        config = config_from_dict(json.loads(row[0]), validate_paths=False)
        if history_only:
            from .contracts import require_history_only
            require_history_only(config)
        if expected_config is not None:
            wanted=plain(expected_config); actual=plain(config)
            wanted.pop('task_path'); actual.pop('task_path')
            if wanted!=actual:
                raise ValueError('Run outside the fixed server profile')
        v = json.loads(row[1])
        # Manifest is exact bytes held in the sealed view, not a reconstructed JSON object.
        directory = Path(v['directory'])
        if not directory.is_relative_to(config.output_parent):
            raise ValueError('Retained view outside original output authority')
        views = CompletedViews(directory, v['vector_id'], b'',
                               tuple(ViewBinding(**b) for b in v['bindings']))
        journal = cls(run_dir, config, views)
        journal.verify()
        with open_checked(directory/'manifest.json',mode='rb',roots=config.approved_roots) as file:
            views=CompletedViews(directory,v['vector_id'],file.file.read(),views.bindings)
        journal.views=views
        from .views import verify_views
        verify_views(views)
        journal.verify()
        return journal

    @contextmanager
    def connection(self, write=False, *, index=False, after_commit=None, defer_cache_spill=False):
        if defer_cache_spill and not (write and index):
            raise ValueError('Deferred cache spill requires an atomic index writer')
        from .paths import hold_directory,open_checked
        if self.path.stat().st_ino != self._identity:
            raise ValueError('Journal file identity changed')
        from contextlib import ExitStack
        with ExitStack() as custody:
            custody.enter_context(hold_directory(self.directory,roots=self.config.approved_roots))
            custody.enter_context(open_checked(self.path,mode='sqlite_rw',roots=self.config.approved_roots,expected_identity=self._native_identity))
            if write:
                custody.enter_context(self.writer())
            db=custody.enter_context(closing(sqlite3.connect(self.path.as_uri() + ('?mode=rw' if write else '?mode=ro'), uri=True, timeout=3)))
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA foreign_keys=ON')
            if index:
                from .search_cache import attach_cache
                attach_cache(self,db,custody,write)
            if defer_cache_spill:
                # Set before BEGIN: attached pagers latch this flag when their
                # write transaction starts. Keep the committed publication
                # readable until the final atomic DELETE-journal commit.
                db.execute('PRAGMA cache_spill=OFF')
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            try:
                if db.execute('PRAGMA application_id').fetchone()[0]!=1280266825 or db.execute('PRAGMA user_version').fetchone()[0] not in (2,3):
                    raise ValueError('Journal database identity/schema changed')
                if db.execute('SELECT id FROM run').fetchone()[0]!=self.config.run_id:
                    raise ValueError('Journal run identity changed')
                yield db
                if self.path.stat().st_ino != self._identity:
                    raise ValueError('Journal file identity changed')
                if write:
                    cp=self._checkpoint(db)
                    body=encoded(cp)
                    created=db.execute('INSERT OR IGNORE INTO checkpoint VALUES(?,?,?)',(cp.checkpoint_id,cp.committed_step,body)).rowcount
                    if created:
                        self._event(db,'CHECKPOINT_SAVED',{'id':cp.checkpoint_id,'body_sha256':digest(body.encode())})
                    db.commit()
                    if after_commit is not None:
                        after_commit(db)
            except BaseException:
                db.rollback()
                raise

    @property
    def claim_scope(self):
        with self.connection() as db:
            row=db.execute("SELECT payload FROM journal_entry WHERE kind='CREATED' ORDER BY sequence LIMIT 1").fetchone()
        payload=semantic_payload(row[0])
        if 'claim_scope' not in payload:return None
        scope=payload['claim_scope']
        if not isinstance(scope,str) or scope not in CLAIM_SCOPES:
            raise ValueError('Corrupt requested claim scope')
        return scope

    @property
    def policy(self):
        with self.connection() as db:
            return Policy(**json.loads(db.execute('SELECT policy FROM run').fetchone()[0]))

    @property
    def binding(self):
        with self.connection() as db:
            r = db.execute('SELECT * FROM run').fetchone()
            return RunBinding(r['id'], 'task-1', r['task_sha256'], self.views.vector_id, r['policy_revision'])

    @property
    def active_attempt(self):
        return self._active

    @staticmethod
    def _event(db, kind, payload):
        row = db.execute('SELECT sequence,hash FROM journal_entry ORDER BY sequence DESC LIMIT 1').fetchone()
        sequence, previous = (row[0]+1, row[1]) if row else (1, '')
        clock_stamp = default_clock.sample()
        stamp = clock_stamp.recorded_at
        body = encoded(dict(payload, _clock={'clock_id':clock_stamp.clock_id,
                                           'sync_status':clock_stamp.sync_status}))
        h = digest(encoded([sequence, kind, stamp, body, previous]).encode())
        db.execute('INSERT INTO journal_entry VALUES(?,?,?,?,?,?)', (sequence, kind, stamp, body, previous, h))
        return sequence

    def event(self, kind, payload):
        with self.connection(True) as db:
            self._event(db, kind, payload)

    def verify(self):
        with self.connection() as db:
            previous, sequence = '', 0
            for row in db.execute('SELECT * FROM journal_entry ORDER BY sequence'):
                sequence += 1
                if row['sequence'] != sequence or row['previous_hash'] != previous or row['hash'] != digest(encoded([sequence, row['kind'], row['recorded_at'], row['payload'], previous]).encode()):
                    raise ValueError('Corrupt journal history')
                previous = row['hash']
            task = db.execute('SELECT * FROM task_revision').fetchone()
            if task is None or digest(task['body']) != task['sha256'] or task['sha256'] != db.execute('SELECT task_sha256 FROM run').fetchone()[0]:
                raise ValueError('Corrupt task custody')
            # Reconstruct each receipt family once, inside this verified snapshot.
            # Capture binds to the latest completed bytes receipt; the other
            # families bind to the first receipt in Journal sequence order.
            first_receipts={kind:{} for kind in ('PACKET_PREPARED','READ_RESERVED',
                'MODEL_RESERVED','READ_COMMITTED','CHECKPOINT_SAVED')}
            raw_receipts={}
            for event in db.execute("SELECT kind,payload FROM journal_entry WHERE kind IN ('CAPTURED','CAPTURE_LIMIT','PACKET_PREPARED','READ_RESERVED','MODEL_RESERVED','READ_COMMITTED','CHECKPOINT_SAVED') ORDER BY sequence"):
                receipt=json.loads(event['payload'])
                if event['kind'] in ('CAPTURED','CAPTURE_LIMIT'):
                    # File-import CAPTURE_LIMIT uses 'operation', not 'id'; it
                    # does not attest to a completed raw-byte capture.
                    if receipt.get('id') is not None:
                        raw_receipts[receipt['id']]=receipt
                else:
                    first_receipts[event['kind']].setdefault(receipt['id'],receipt)
            for row in db.execute('SELECT * FROM operation WHERE raw IS NOT NULL'):
                if digest(row['raw']) != row['raw_sha256']:
                    raise ValueError('Corrupt raw custody')
                receipt=raw_receipts.get(row['id'])
                if receipt is None or receipt['sha256']!=row['raw_sha256'] or receipt['size']!=len(row['raw']):
                    raise ValueError('Raw bytes differ from custody receipt')
            for row in db.execute('SELECT * FROM context_packet'):
                if digest(row['input']) != row['sha256']:
                    raise ValueError('Corrupt input custody')
                receipt=first_receipts['PACKET_PREPARED'].get(row['id'])
                if receipt is None or receipt['sha256']!=row['sha256'] or receipt['metadata_sha256']!=digest(encoded([row['binding'],row['spans'],row['omissions']]).encode()):
                    raise ValueError('Corrupt packet metadata custody')
            initial=db.execute("SELECT payload FROM journal_entry WHERE kind='CREATED' ORDER BY sequence LIMIT 1").fetchone()
            if initial is None or json.loads(initial[0])['config_sha256']!=digest(db.execute('SELECT config FROM run').fetchone()[0].encode()):
                raise ValueError('Corrupt configuration custody')
            if json.loads(initial[0])['task_sha256']!=db.execute('SELECT task_sha256 FROM run').fetchone()[0]:
                raise ValueError('Task differs from immutable creation receipt')
            self.learning_context=json.loads(initial[0]).get('learning_context')
            if self.learning_context is not None:
                from ..lesson_context import validate_research_snapshot
                validate_research_snapshot(self.learning_context,task['body'].decode('utf-8'))
            revisions=[json.loads(r[0]) for r in db.execute("SELECT payload FROM journal_entry WHERE kind='POLICY_REVISED' ORDER BY sequence")]
            expected_policy=revisions[-1]['policy'] if revisions else plain(self.config.policy)
            current=db.execute('SELECT policy,policy_revision FROM run').fetchone()
            if json.loads(current[0])!=expected_policy or current[1]!=len(revisions)+1:
                raise ValueError('Policy differs from recorded authority/capacity history')
            refreshed=db.execute("SELECT payload FROM journal_entry WHERE kind='VIEWS_REFRESHED' ORDER BY sequence DESC LIMIT 1").fetchone()
            expected_views=json.loads(refreshed[0])['current'] if refreshed else json.loads(initial[0])['views']
            if json.loads(db.execute('SELECT views FROM run').fetchone()[0])!=expected_views:
                raise ValueError('Retained views differ from journal receipt')
            for row in db.execute('SELECT * FROM observation'):
                packetid=db.execute('SELECT request FROM operation WHERE id=?',(row['invocation_id'],)).fetchone()
                if packetid is None:
                    raise ValueError('Observation has no invocation custody')
                packetid=json.loads(packetid[0])['packet_id']
                packet=db.execute('SELECT spans FROM context_packet WHERE id=?',(packetid,)).fetchone()
                event=db.execute('SELECT kind,payload FROM journal_entry WHERE sequence=?',(row['sequence'],)).fetchone()
                if event is not None and event[0]=='REPLY_ADDRESS_ACKNOWLEDGED':
                    from .reply_receipt import receipt
                    payload=semantic_payload(event[1])
                    if row['role']!='ADDRESS' or payload!=receipt(db,row['invocation_id'],json.loads(row['ref']),reply_sequence=payload.get('reply_sequence')):
                        raise ValueError('Observation differs from exact acknowledged reply address')
                    continue
                if packet is None or json.loads(row['ref']) not in json.loads(packet[0]) or event is None or event[0]!='DELIVERY_OBSERVED' or json.loads(event[1])['operation']!=row['invocation_id']:
                    raise ValueError('Observation differs from exact observed packet')
                exposures=json.loads(event[1])['exposures']
                if {'ref':json.loads(row['ref']),'role':row['role']} not in exposures:
                    raise ValueError('Observation role differs from delivery receipt')
            for row in db.execute('SELECT * FROM operation'):
                eventkind={'READ':'READ_RESERVED','MODEL':'MODEL_RESERVED'}.get(row['kind'])
                if eventkind:
                    receipt=first_receipts[eventkind].get(row['id'])
                    if receipt is None or receipt['request_sha256']!=digest(row['request'].encode()):
                        raise ValueError('Corrupt operation reservation')
                if row['kind']=='READ' and row['state']=='COMMITTED':
                    receipt=first_receipts['READ_COMMITTED'].get(row['id'])
                    if receipt is None or receipt['result_sha256']!=digest(row['result'].encode()):
                        raise ValueError('Corrupt committed result')
            from .cursor_recovery import verify_recoveries
            verify_recoveries(db,self.config)
            from .scope_recovery import verify_rejections
            verify_rejections(db,self.config)
            for row in db.execute('SELECT * FROM checkpoint'):
                receipt=first_receipts['CHECKPOINT_SAVED'].get(row['id'])
                if receipt is None or receipt['body_sha256']!=digest(row['body'].encode()):
                    raise ValueError('Corrupt retained checkpoint')
            pin_receipts=[semantic_payload(r[0]) for r in db.execute("SELECT payload FROM journal_entry WHERE kind='PIN_RECEIPT'")]
            release_receipts=[json.loads(r[0]) for r in db.execute("SELECT payload FROM journal_entry WHERE kind='RELEASE_VERIFIED'")]
            for row in db.execute('SELECT * FROM link_hold'):
                receipt=next((r for r in pin_receipts if r['hold_id']==row['id'] and r['operation_id']==row['operation_id']),None)
                operation=db.execute('SELECT result,state FROM operation WHERE id=?',(row['operation_id'],)).fetchone()
                if receipt is None or receipt['ref']!=json.loads(row['ref']) or receipt['author']!=row['author'] or operation is None or operation['state']!='PINNED' or json.loads(operation['result'])!=receipt:
                    raise ValueError('Owned hold differs from immutable pin receipt')
                released=any(r['hold_id']==row['id'] for r in release_receipts)
                if (row['state']=='RELEASED')!=released:
                    raise ValueError('Hold release differs from verified receipt')
            cp=self._checkpoint(db)
            saved=db.execute('SELECT body FROM checkpoint WHERE id=?',(cp.checkpoint_id,)).fetchone()
            if saved is None or saved[0]!=encoded(cp):
                raise ValueError('Current state differs from retained checkpoint')

    def get_operation(self, operation_id):
        with self.connection() as db:
            row = db.execute('SELECT * FROM operation WHERE id=?', (operation_id,)).fetchone()
            return dict(row) if row else None

    def store_packet(self, packet):
        if packet.binding != self.binding:
            raise ValueError('Packet binding changed')
        if len(packet.input_bytes) > self.policy.context_bytes:
            raise ValueError('CONTEXT_LIMIT')
        from .contracts import InventoryHandle
        with self.connection() as db:
            reads=[json.loads(row[0]) for row in db.execute("SELECT result FROM operation WHERE kind='READ' AND state='COMMITTED'")]
        available=[]
        for read in reads:
            for record in read['records']:
                available.append(record['ref'])
                available.extend(record.get('offered_refs',[]))
                for rel in record.get('relations',[]):
                    available.extend(rel[k] for k in ('source','target') if isinstance(rel.get(k),dict))
            for rel in read['relations']:
                available.extend(rel[k] for k in ('source','target') if isinstance(rel.get(k),dict))
        for span in packet.included_spans:
            if encoded(span).encode() not in packet.input_bytes:
                raise ValueError('Packet span address is absent from exact input')
            if isinstance(span,ArtifactRef):
                if plain(span) not in available:
                    raise ValueError('Packet span was never returned by a committed read')
            elif isinstance(span,InventoryHandle):
                if not any((b.view_id,b.store_kind,b.store_id)==(span.view_id,span.store_kind,span.store_id) for b in self.views.bindings):
                    raise ValueError('Inventory span outside bound views')
                domains=self.config.selection['core_tables'] if span.store_kind=='CORE' else ('NOTE',)
                if span.store_kind=='WORKSPACE':
                    descriptor=next(s for s in json.loads(self.views.manifest_bytes)['stores'] if s['store_kind']=='WORKSPACE')
                    if descriptor.get('schema_version')=='2' and 'JOURNAL' in descriptor.get('collections',[]):domains=('NOTE','JOURNAL')
                if span.domain not in domains:
                    raise ValueError('Inventory span outside configured selection')
            else:
                raise ValueError('Unknown packet span type')
        with self.connection(True) as db:
            row = db.execute('SELECT * FROM context_packet WHERE id=?', (packet.packet_id,)).fetchone()
            values = (packet.packet_id, encoded(packet.binding), packet.input_bytes, digest(packet.input_bytes), encoded(packet.included_spans), encoded(packet.omissions))
            if row:
                if tuple(row) != values:
                    raise ValueError('Packet ID conflict')
            else:
                db.execute('INSERT INTO context_packet VALUES(?,?,?,?,?,?)', values)
                self._event(db, 'PACKET_PREPARED', {'id': packet.packet_id, 'sha256': values[3],
                            'metadata_sha256':digest(encoded([values[1],values[4],values[5]]).encode())})

    def reserve_model(self, operation_id, packet, readback, surface_id):
        if not isinstance(surface_id, str) or not surface_id.strip() or readback != packet.input_bytes:
            raise ValueError('Exact readback and attributed surface required')
        self.store_packet(packet)
        request = encoded({'packet_id': packet.packet_id, 'surface_id': surface_id, 'sha256': digest(readback)})
        with self.connection(True) as db:
            row = db.execute('SELECT * FROM operation WHERE id=?', (operation_id,)).fetchone()
            if row:
                if row['kind'] != 'MODEL' or row['request'] != request:
                    raise ValueError('Operation ID conflict')
                return InvocationReceipt(operation_id, packet.packet_id, digest(readback), surface_id, row['state'], row['reservation'])
            if db.execute("SELECT count(*) FROM operation WHERE kind='MODEL' AND state IN ('RESERVED','DELIVERED','CAPTURE_LIMIT','CAPTURED')").fetchone()[0]:
                raise ValueError('Uncertain invocation blocks new reservation')
            count = db.execute("SELECT count(*) FROM operation WHERE kind='MODEL'").fetchone()[0]
            if count >= self.policy.max_model_reservations:
                raise ValueError('MODEL_LIMIT')
            db.execute('INSERT INTO operation VALUES(?,?,?,?,NULL,NULL,NULL,?)', (operation_id, 'MODEL', 'RESERVED', request, count+1))
            self._event(db, 'MODEL_RESERVED', {'id': operation_id, 'packet': packet.packet_id,'request_sha256':digest(request.encode())})
        return InvocationReceipt(operation_id, packet.packet_id, digest(readback), surface_id, 'RESERVED', count+1)

    def capture_raw(self, operation_id, raw):
        if not isinstance(raw, bytes):
            raise TypeError('Raw custody requires bytes')
        with self.connection(True) as db:
            row = db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'", (operation_id,)).fetchone()
            if row is None:
                raise ValueError('Unknown invocation')
            if row['state'] in ('DISPOSITION','REJECTED'):
                raise ValueError('Disposed invocation cannot be recaptured')
            if row['raw'] is not None:
                if row['raw'] != raw:
                    raise ValueError('Same ID different raw bytes')
                if row['state'] != 'CAPTURE_LIMIT':
                    return {'state': row['state'], 'sha256': row['raw_sha256'], 'replay': True}
            state = 'CAPTURE_LIMIT' if len(raw) > self.policy.raw_response_bytes else 'CAPTURED'
            if row['state'] == 'CAPTURE_LIMIT' and row['raw'] is None:
                expected = json.loads(row['result'])
                from .paths import open_checked
                with open_checked(Path(expected['file']),mode='rb',roots=self.config.approved_roots,expected_identity=expected['identity']) as original:
                    stat=original.path.stat()
                    if (stat.st_size,stat.st_mtime_ns)!=(expected['size'],expected['mtime_ns']) or len(raw)!=stat.st_size:
                        raise ValueError('Original oversize response changed')
                    if len(raw)<=self.policy.raw_response_bytes and original.file.read(len(raw)+1)!=raw:
                        raise ValueError('Original oversize response required')
            # Oversize bytes are retained but never acknowledged as a completed capture.
            db.execute('UPDATE operation SET state=?,raw=?,raw_sha256=? WHERE id=?', (state, raw, digest(raw), operation_id))
            self._event(db, state, {'id': operation_id, 'size': len(raw), 'sha256': digest(raw)})
            return {'state': state, 'sha256': digest(raw), 'replay': False}

    def capture_limit_file(self,operation_id,path,identity,stat,prefix):
        if len(prefix)!=self.policy.raw_response_bytes+1:
            raise ValueError('Bounded oversize capture requires limit-plus-one prefix')
        descriptor={'file':str(path),'identity':identity,'size':stat.st_size,'mtime_ns':stat.st_mtime_ns,
                    'prefix_sha256':digest(prefix),'prefix_bytes':len(prefix)}
        with self.connection(True) as db:
            row=db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'",(operation_id,)).fetchone()
            if row is None or row['raw'] is not None or row['state'] not in ('RESERVED','DELIVERED','CAPTURE_LIMIT'):
                raise ValueError('No pending invocation for oversize import')
            if row['state']=='CAPTURE_LIMIT' and json.loads(row['result'])!=descriptor:
                raise ValueError('Original oversize import binding changed')
            db.execute("UPDATE operation SET state='CAPTURE_LIMIT',result=? WHERE id=?",(encoded(descriptor),operation_id))
            self._event(db,'CAPTURE_LIMIT',{'operation':operation_id,'import':descriptor,'complete_capture':False})
        return {'state':'CAPTURE_LIMIT','pending':True,'bytes_read':len(prefix),'original_unchanged':True}

    def validate_read_binding(self, request):
        """Only an exact pending reservation can retain an earlier policy binding.

        Task/view/action custody stays immutable. Execution still consults the
        current policy for capacity and deadlines; an old request grants none.
        """
        current=self.binding
        if request.binding==current:
            return
        saved=self.get_operation(request.operation_id)
        original=request.binding
        same_context=all(getattr(original,key)==getattr(current,key)
            for key in ('run_id','task_id','task_sha256','view_vector_id'))
        if (same_context and type(original.policy_revision) is int
                and 0<original.policy_revision<current.policy_revision
                and saved is not None and saved['kind']=='READ' and saved['state']=='RESERVED'
                and saved['request']==encoded(request)):
            return
        raise ValueError('Read binding changed')

    def reserve_read(self, request):
        self.validate_read_binding(request)
        body = encoded(request)
        with self.connection(True) as db:
            row = db.execute('SELECT * FROM operation WHERE id=?', (request.operation_id,)).fetchone()
            if row:
                if row['kind'] != 'READ' or row['request'] != body:
                    raise ValueError('Operation ID conflict')
                return {'state': row['state'], 'result': json.loads(row['result']) if row['result'] else None}
            count = db.execute("SELECT count(*) FROM operation WHERE kind='READ'").fetchone()[0]
            if count >= self.policy.max_logical_reads:
                raise ValueError('READ_LIMIT')
            db.execute('INSERT INTO operation VALUES(?,?,?,?,NULL,NULL,NULL,?)', (request.operation_id, 'READ', 'RESERVED', body, count+1))
            self._event(db, 'READ_RESERVED', {'id': request.operation_id,'request_sha256':digest(body.encode())})
            return {'state': 'RESERVED', 'result': None}

    def reserve_attempt(self, operation_id):
        with self.connection(True) as db:
            row = db.execute("SELECT state,request FROM operation WHERE id=? AND kind='READ'", (operation_id,)).fetchone()
            if row is None or row[0] not in ('RESERVED',):
                raise ValueError('No pending read')
            if db.execute('SELECT count(*) FROM attempt').fetchone()[0] >= self.policy.max_backend_attempts:
                raise ValueError('ATTEMPT_LIMIT')
            aid = str(uuid4())
            db.execute('INSERT INTO attempt VALUES(?,?,?,NULL)', (aid, operation_id, 'RESERVED'))
            self._event(db, 'ATTEMPT_RESERVED', {'id': aid, 'operation': operation_id,
                'policy_revision':db.execute('SELECT policy_revision FROM run').fetchone()[0],
                'request_policy_revision':json.loads(row['request'])['binding']['policy_revision']})
            return {'attempt_id': aid, 'operation_id': operation_id}

    @contextmanager
    def claim_attempt(self, operation_id, attempt_id):
        with self.writer():
            with self._claim_attempt(operation_id,attempt_id) as active:
                yield active

    @contextmanager
    def _claim_attempt(self, operation_id, attempt_id):
        if self._active is not None:
            raise ValueError('One active attempt per journal')
        with self.connection(True) as db:
            changed = db.execute("UPDATE attempt SET state='STARTED',started_at=? WHERE id=? AND operation_id=? AND state='RESERVED'", (now(), attempt_id, operation_id)).rowcount
            if changed != 1:
                raise ValueError('Attempt already started or wrong reservation')
            self._event(db, 'ATTEMPT_STARTED', {'id': attempt_id, 'operation': operation_id})
        self._active = {'operation_id': operation_id, 'attempt_id': attempt_id,
                        'request': json.loads(self.get_operation(operation_id)['request']),
                        'deadline': (float('inf') if self.policy.backend_seconds is None
                                     else time.monotonic()+self.policy.backend_seconds)}
        try:
            yield self._active
        finally:
            self._active = None

    def _checkpoint(self, db):
        r = db.execute('SELECT * FROM run').fetchone()
        binding = RunBinding(r['id'], 'task-1', r['task_sha256'], self.views.vector_id, r['policy_revision'])
        pending = tuple(row[0] for row in db.execute("SELECT id FROM operation WHERE state NOT IN ('COMMITTED','ACCEPTED','DISPOSITION','REJECTED','PUBLISHED','PINNED','RELEASED') ORDER BY id"))
        usage = {'model_reservations': db.execute("SELECT count(*) FROM operation WHERE kind='MODEL'").fetchone()[0],
                 'logical_reads': db.execute("SELECT count(*) FROM operation WHERE kind='READ'").fetchone()[0],
                 'backend_attempts': db.execute('SELECT count(*) FROM attempt').fetchone()[0]}
        sequence=db.execute("SELECT coalesce(max(sequence),0) FROM journal_entry WHERE kind!='CHECKPOINT_SAVED'").fetchone()[0]
        cp = Checkpoint('checkpoint-'+str(sequence), binding, r['state'], r['step'], pending, usage)
        return cp

    def checkpoint(self):
        with self.connection() as db:
            return self._checkpoint(db)

    def commit_read(self, result, *, source_views=None):
        if self._active is None or self._active['operation_id'] != result.operation_id:
            raise ValueError('Commit requires active matching attempt')
        with self.connection(True) as db:
            row = db.execute('SELECT * FROM operation WHERE id=?', (result.operation_id,)).fetchone()
            if row['state'] == 'COMMITTED':
                raise ValueError('Read already committed')
            from .continuation import source_views as resolve_source
            from .contracts import parse_action
            # Resolve again from the reserved request; callers cannot choose a
            # different result source merely by supplying a descriptor.
            action=json.loads(row['request'])['action']
            wire={'kind':action['kind'],'why':action['why'],'target':action['target']}
            if action['kind']=='SEARCH':
                wire.update(mode=action['mode'],scope=action['scope'])
            for key in ('cursor_id','time_query'):
                if action.get(key) is not None: wire[key]=action[key]
            expected=resolve_source(self,parse_action(encoded(wire).encode(),max_bytes=self.policy.raw_response_bytes),row['id'])
            if tuple(result.views) != expected.bindings or (source_views is not None and source_views!=expected):
                raise ValueError('Result view binding changed')
            db.execute("UPDATE operation SET state='COMMITTED',result=? WHERE id=?", (encoded(result), result.operation_id))
            if result.cursor_proposal:
                cid = result.cursor_proposal['id']
                db.execute('INSERT INTO cursor VALUES(?,?,1)', (cid, encoded(result.cursor_proposal)))
            db.execute("UPDATE attempt SET state='COMMITTED' WHERE id=?", (self._active['attempt_id'],))
            db.execute("UPDATE run SET step=step+1,state='READY'")
            self._event(db, 'READ_COMMITTED', {'id': result.operation_id, 'result_sha256': digest(encoded(result).encode())})
            cp = self._checkpoint(db)
            return cp

    def delivered_refs(self):
        with self.connection() as db:
            return tuple(ArtifactRef(**json.loads(row[0])) for row in db.execute('SELECT DISTINCT ref FROM observation ORDER BY ref') if 'object_id' in json.loads(row[0]))

    def delivered_handles(self):
        from .contracts import InventoryHandle
        with self.connection() as db:
            return tuple(InventoryHandle(**json.loads(row[0])) for row in db.execute('SELECT DISTINCT ref FROM observation ORDER BY ref') if 'domain' in json.loads(row[0]))

    def delivered_content_refs(self):
        with self.connection() as db:
            return tuple(ArtifactRef(**json.loads(row[0])) for row in db.execute("SELECT DISTINCT ref FROM observation WHERE role='CONTENT' ORDER BY ref"))

    def resume(self):
        self.verify()
        return {'checkpoint': plain(self.checkpoint()), 'uncertain': list(self.checkpoint().pending_operations), 'automatic_resend': False}

    def revise_policy(self, policy, author):
        if not isinstance(author, str) or not author.strip():
            raise ValueError('Policy revision requires attribution')
        current = self.policy
        if (policy.allow_note_publication, policy.allow_live_pin) != (current.allow_note_publication, current.allow_live_pin):
            raise ValueError('Policy revision cannot expand effect authority')
        # Validate dataclass values through the same strict configuration boundary.
        from .contracts import config_from_dict
        candidate = plain(self.config)
        candidate['policy'] = plain(policy)
        config_from_dict(candidate, validate_paths=False)
        with self.connection(True) as db:
            db.execute('UPDATE run SET policy=?,policy_revision=policy_revision+1', (encoded(policy),))
            self._event(db, 'POLICY_REVISED', {'policy': plain(policy), 'author': author})
        return self.checkpoint()
