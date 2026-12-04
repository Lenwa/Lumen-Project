"""Non-authoritative notebook. No dependency on the HISTORY writer or admission code."""
from contextlib import contextmanager, closing
from datetime import datetime, timezone, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from uuid import UUID, uuid4
from .controller_clock import default_clock
from .controller_storage import database_custody

APP_ID = 1280781907
VERSION = 1
AUTHORITY = 'NON_AUTHORITATIVE'
TYPES = {'scratch','hypothesis','interpretation','question','observation_candidate','design_note','reflection','todo','investigation'}
KINDS = {'HISTORY_EVENT','BATCH','COMPONENT','OPEN_LOOP','NOTE','EXTERNAL_SOURCE'}
DEFAULTS = {'trash_days':30,'keep_revisions':20,'revision_days':90,'collection_enabled':True}
FIELDS = {'note_type','title','body','status','assessment','expires_at'}
REFERENCE_FIELDS = {'role','target_kind','target_store_id','target_id','target_revision','target_sequence','target_sha256','qualification'}


class Conflict(ValueError):
    pass


def text(value, name, maximum=500, optional=False):
    if optional and value is None:
        return None
    if not isinstance(value, str) or not value.strip() or len(value.encode('utf-8')) > maximum:
        raise ValueError(name+' must be nonblank text within its size limit')
    return value


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace('Z','+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('Timestamp must include a timezone')
    return parsed.astimezone(timezone.utc).isoformat()


def content_digest(snapshot, references):
    return hashlib.sha256(json.dumps({'schema':1,'snapshot':snapshot,'references':references},sort_keys=True,ensure_ascii=False,separators=(',',':')).encode('utf-8')).hexdigest()


class WorkspaceStore:
    def __init__(self, path, clock=None):
        self.path = Path(path).resolve()
        self.clock = clock or default_clock.now
        self.store_id = None
        if not self.path.is_file():
            raise FileNotFoundError('Workspace database is unavailable; initialize it explicitly')
        with self.connection():
            pass

    @classmethod
    def initialize(cls, path, clock=None):
        path = Path(path).resolve()
        if path.exists():
            return cls(path, clock)
        path.parent.mkdir(parents=True, exist_ok=True)
        # Exclusive creation avoids initializing a file another caller just created.
        with path.open('xb'):
            pass
        try:
            with closing(sqlite3.connect(path)) as db:
                db.executescript('BEGIN IMMEDIATE;\n'+(Path(__file__).resolve().parents[1]/'schema/workspace.sql').read_text())
                db.executemany('INSERT INTO workspace_schema_meta VALUES (?,?)', [('store_id',str(uuid4())),('schema_version','1'),('settings',json.dumps(DEFAULTS))])
                db.commit()
        except Exception:
            # Keep failed initialization visible; never repurpose or delete unknown data.
            raise
        return cls(path, clock)

    def _check_database(self, db):
        if db.execute('PRAGMA application_id').fetchone()[0] != APP_ID or db.execute('PRAGMA user_version').fetchone()[0] != VERSION:
            raise ValueError('Unrecognized workspace database or unsupported schema version')
        row = db.execute("SELECT value FROM workspace_schema_meta WHERE key='store_id'").fetchone()
        if row is None:
            raise ValueError('Workspace database identity is missing')
        actual = row[0]
        try:
            UUID(actual)
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError('Workspace database identity is invalid') from exc
        if self.store_id is None:
            self.store_id = actual
        elif actual != self.store_id:
            raise ValueError('Workspace database identity changed; explicitly reopen the intended store')

    @contextmanager
    def connection(self, write=False):
        mode = 'rw' if write else 'ro'
        with database_custody(self.path), closing(sqlite3.connect(self.path.as_uri()+'?mode='+mode, uri=True, timeout=3)) as db:
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA foreign_keys=ON')
            if write:
                db.execute('BEGIN IMMEDIATE')
            else:
                db.execute('PRAGMA query_only=ON')
                db.execute('BEGIN')
            try:
                # Bind/check identity in the same snapshot that supplies content or mutations.
                self._check_database(db)
                yield db
                if write:
                    self._check_database(db)
                    db.commit()
            except Exception:
                db.rollback()
                raise

    def now(self):
        return self.clock().astimezone(timezone.utc).isoformat()

    def _refs(self, db, identifier, revision):
        return [dict(r) for r in db.execute('SELECT * FROM workspace_note_reference WHERE note_id=? AND revision_no=? ORDER BY ordinal', (identifier,revision))]

    def _verified_revision(self, db, identifier, revision):
        row = db.execute('SELECT * FROM workspace_note_revision WHERE note_id=? AND revision_no=?', (identifier,revision)).fetchone()
        if row is None:
            return None, []
        refs = self._refs(db,identifier,revision)
        snapshot = dict(row)
        stored_digest = snapshot.pop('content_sha256')
        # Keep the v1 writer's exact payload; exclude reference IDs and read-time qualifiers.
        normalized = [{key:ref[key] for key in REFERENCE_FIELDS | {'ordinal'}} for ref in refs]
        if content_digest(snapshot,normalized) != stored_digest:
            raise ValueError('Workspace content digest mismatch for '+identifier+' revision '+str(revision))
        return row, refs

    def _get(self, db, identifier, revision=None, include_deleted=False):
        note = db.execute('SELECT * FROM workspace_note WHERE note_id=?', (identifier,)).fetchone()
        base = {'authority':AUTHORITY,'store_id':self.store_id,'note_id':identifier}
        if note is None:
            return dict(base,result='UNAVAILABLE',reason='NOT_FOUND_OR_PURGED')
        number = note['current_revision'] if revision is None else revision
        row, refs = self._verified_revision(db,identifier,number)
        if row is None:
            return dict(base,result='UNAVAILABLE',reason='REVISION_UNAVAILABLE',revision_no=number)
        holds = [dict(r) for r in db.execute('SELECT * FROM workspace_retention_hold WHERE note_id=? AND released_at IS NULL', (identifier,))]
        if row['deleted_at'] and not include_deleted:
            return dict(base,result='DELETED',revision_no=number,deleted_at=row['deleted_at'],restorable=revision is None,holds=holds)
        result = dict(note); result.update(dict(row)); result.update(base)
        result.update(result='OK',references=refs,holds=holds)
        result['submissions'] = [dict(r) for r in db.execute('SELECT * FROM workspace_note_submission WHERE note_id=? AND revision_no=?',(identifier,number))]
        for ref in result['references']:
            ref['resolution'] = 'UNRESOLVED'
            if ref['target_kind'] == 'NOTE' and ref['target_store_id'] == self.store_id:
                target, _ = self._verified_revision(db,ref['target_id'],ref['target_revision'])
                ref['resolution'] = 'MISSING' if target is None else ('IDENTITY_MISMATCH' if ref['target_sha256'] and target['content_sha256'] != ref['target_sha256'] else 'RESOLVED')
        return result

    def get(self, identifier, revision=None, include_deleted=False):
        with self.connection() as db:
            return self._get(db,identifier,revision,include_deleted)

    def _validate(self, data):
        if data['note_type'] not in TYPES or data['status'] not in {'OPEN','RESOLVED','SUPERSEDED','ARCHIVED'}:
            raise ValueError('Invalid note type or status')
        text(data['body'],'body',256*1024)
        for key, maximum in [('title',500),('assessment',4000)]:
            text(data.get(key),key,maximum,True)
        if data.get('expires_at'):
            if data['note_type'] != 'scratch':
                raise ValueError('Only scratch notes may expire')
            data['expires_at'] = timestamp(data['expires_at'])

    def _references(self, db, refs):
        if not isinstance(refs,list) or len(refs)>100:
            raise ValueError('references must be a list of at most 100 items')
        allowed = REFERENCE_FIELDS
        result = []
        for ordinal, source in enumerate(refs):
            if not isinstance(source,dict) or set(source)-allowed:
                raise ValueError('Invalid reference fields')
            ref = {key:source.get(key) for key in allowed}
            if ref['role'] not in {'SUBJECT','SOURCE'} or ref['target_kind'] not in KINDS:
                raise ValueError('Invalid reference role or kind')
            text(ref['target_id'],'target_id',4000)
            for key in ('target_revision','target_sequence'):
                if ref[key] is not None and (type(ref[key]) is not int or ref[key]<1):
                    raise ValueError('Reference number must be positive')
            for key in ('target_store_id','target_sha256','qualification'):
                text(ref[key],key,4000,True)
            if ref['target_kind']=='NOTE':
                if ref['target_revision'] is None:
                    raise ValueError('NOTE references require an exact revision')
                ref['target_store_id'] = ref['target_store_id'] or self.store_id
                if ref['target_store_id']==self.store_id:
                    target, _ = self._verified_revision(db,ref['target_id'],ref['target_revision'])
                    if target is None:
                        raise ValueError('Local referenced note revision is unavailable')
                    if ref['target_sha256'] and ref['target_sha256'] != target['content_sha256']:
                        raise ValueError('Referenced note digest does not match')
                    ref['target_sha256'] = target['content_sha256']
            ref['ordinal'] = ordinal
            result.append(ref)
        return result

    def _hold(self, db, identifier, revision, reason, reference):
        hold = str(uuid4())
        db.execute('INSERT INTO workspace_retention_hold VALUES (?,?,?,?,?,?,NULL)',(hold,identifier,revision,reason,reference,self.now()))
        return hold

    def _snapshot(self, db, identifier, revision, data, refs, author, model=None):
        self._validate(data)
        text(author,'author'); text(model,'model',500,True)
        refs=list(refs)
        if data.get('supersedes_note_id') and not any(r.get('target_kind')=='NOTE' and r.get('role')=='SUBJECT' and (r.get('target_store_id') or self.store_id)==self.store_id and r.get('target_id')==data['supersedes_note_id'] and r.get('target_revision')==data['supersedes_revision'] for r in refs if isinstance(r,dict)):
            refs.append({'role':'SUBJECT','target_kind':'NOTE','target_store_id':self.store_id,'target_id':data['supersedes_note_id'],'target_revision':data['supersedes_revision'],'qualification':'Supersedes'})
        refs = self._references(db,refs)
        snapshot = dict(data, note_id=identifier,revision_no=revision,recorded_at=self.now(),edited_by=author,edited_by_model_instance=model)
        digest = content_digest(snapshot,refs)
        snapshot['content_sha256'] = digest
        keys = list(snapshot)
        db.execute('INSERT INTO workspace_note_revision('+','.join(keys)+') VALUES ('+','.join('?' for _ in keys)+')',list(snapshot.values()))
        for ref in refs:
            reference = str(uuid4())
            values = dict(ref, reference_id=reference,note_id=identifier,revision_no=revision)
            db.execute('INSERT INTO workspace_note_reference('+','.join(values)+') VALUES ('+','.join('?' for _ in values)+')',list(values.values()))
            if ref['target_kind']=='NOTE' and ref['target_store_id']==self.store_id:
                self._hold(db,ref['target_id'],ref['target_revision'],'NOTE_REFERENCE',reference)
        db.execute('UPDATE workspace_note SET current_revision=? WHERE note_id=?',(revision,identifier))

    def _create(self, db, body, author, note_type='scratch', references=None, model_instance=None, **fields):
        if set(fields)-{'title','assessment','expires_at','supersedes_note_id','supersedes_revision'}:
            raise ValueError('Unknown create fields')
        identifier = 'N-'+str(uuid4())
        data = dict(note_type=note_type,title=None,body=body,status='OPEN',assessment=None,supersedes_note_id=None,supersedes_revision=None,expires_at=None,deleted_at=None)
        data.update(fields)
        db.execute('INSERT INTO workspace_note VALUES (?,?,?,?,1)',(identifier,self.now(),text(author,'author'),model_instance))
        self._snapshot(db,identifier,1,data,references or [],author,model_instance)
        return identifier

    def create(self, body, author, **fields):
        if 'supersedes_note_id' in fields or 'supersedes_revision' in fields:
            raise ValueError('Use the supersede operation')
        with self.connection(True) as db:
            identifier = self._create(db,body,author,**fields)
            receipt = self._get(db,identifier)
        return receipt

    def _current(self, db, identifier, expected):
        row = self._get(db,identifier,include_deleted=True)
        if row['result'] != 'OK':
            raise ValueError('Note is unavailable')
        if type(expected) is not int or row['revision_no'] != expected:
            raise Conflict('Stale revision; current revision is '+str(row['revision_no']))
        return row

    def _change(self, db, current, author, changes, references=None, model=None):
        keys = FIELDS | {'supersedes_note_id','supersedes_revision','deleted_at'}
        data = {key:current[key] for key in keys}; data.update(changes)
        refs = references if references is not None else [{k:v for k,v in ref.items() if k in REFERENCE_FIELDS} for ref in current['references']]
        self._snapshot(db,current['note_id'],current['revision_no']+1,data,refs,author,model)

    def update(self, identifier, expected_revision, author, references=None, model_instance=None, **changes):
        if set(changes)-FIELDS:
            raise ValueError('Unknown update fields')
        with self.connection(True) as db:
            current = self._current(db,identifier,expected_revision)
            if current['deleted_at']:
                raise ValueError('Restore the note before editing')
            status = changes.get('status',current['status'])
            allowed = {'OPEN':{'OPEN','RESOLVED','ARCHIVED'},'RESOLVED':{'RESOLVED','OPEN','ARCHIVED'},'ARCHIVED':{'ARCHIVED','OPEN'},'SUPERSEDED':{'SUPERSEDED'}}
            if status not in allowed[current['status']]:
                raise ValueError('Invalid lifecycle transition; use supersede for replacement')
            self._change(db,current,author,changes,references,model_instance)
            receipt = self._get(db,identifier)
        return receipt

    def _trash(self, identifier, expected, author, restore=False):
        with self.connection(True) as db:
            current = self._current(db,identifier,expected)
            if bool(current['deleted_at']) == (not restore):
                raise ValueError('Note is already in the requested trash state')
            changes = {'deleted_at':None if restore else self.now()}
            if restore:
                changes['expires_at'] = None
            self._change(db,current,author,changes)
            receipt = self._get(db,identifier)
        return receipt

    def delete(self, identifier, expected_revision, author):
        return self._trash(identifier,expected_revision,author)

    def restore(self, identifier, expected_revision, author):
        return self._trash(identifier,expected_revision,author,True)

    def supersede(self, identifier, expected_revision, *, body, author, **fields):
        with self.connection(True) as db:
            old = self._current(db,identifier,expected_revision)
            if old['deleted_at'] or old['status'] not in {'OPEN','RESOLVED'}:
                raise ValueError('Only open/resolved non-trashed notes can be superseded')
            self._change(db,old,author,{'status':'SUPERSEDED'})
            new = self._create(db,body,author,supersedes_note_id=identifier,supersedes_revision=expected_revision,**fields)
            receipt = self._get(db,new)
        return receipt

    def pin(self, identifier, revision, author):
        text(author,'author')
        with self.connection(True) as db:
            if self._get(db,identifier,revision,True)['result'] != 'OK':
                raise ValueError('Revision unavailable')
            return self._hold(db,identifier,revision,'EXPLICIT_PIN',author)

    def unpin(self, hold_id, author):
        text(author,'author')
        with self.connection(True) as db:
            db.execute("UPDATE workspace_retention_hold SET released_at=? WHERE hold_id=? AND reason_kind='EXPLICIT_PIN' AND released_at IS NULL",(self.now(),hold_id))

    def link_submission(self, identifier, revision, batch, candidate, author):
        for name,value in [('batch',batch),('candidate',candidate),('author',author)]: text(value,name)
        with self.connection(True) as db:
            note = self._get(db,identifier,revision,True)
            if note['result'] != 'OK': raise ValueError('Revision unavailable')
            old = db.execute('SELECT * FROM workspace_note_submission WHERE note_id=? AND revision_no=? AND batch_id=? AND candidate_id=?',(identifier,revision,batch,candidate)).fetchone()
            if old: return dict(old)
            submission = str(uuid4())
            db.execute("INSERT INTO workspace_note_submission(submission_id,note_id,revision_no,content_sha256,batch_id,candidate_id,linked_at,linked_by,observed_status) VALUES (?,?,?,?,?,?,?,?,'UNKNOWN')",(submission,identifier,revision,note['content_sha256'],batch,candidate,self.now(),author))
            self._hold(db,identifier,revision,'SUBMISSION',submission)
            return dict(db.execute('SELECT * FROM workspace_note_submission WHERE submission_id=?',(submission,)).fetchone())

    def settings(self):
        with self.connection() as db:
            return json.loads(db.execute("SELECT value FROM workspace_schema_meta WHERE key='settings'").fetchone()[0])

    def set_settings(self, changes, author):
        text(author,'author')
        if not isinstance(changes,dict) or set(changes)-set(DEFAULTS): raise ValueError('Unknown settings')
        for name,value in changes.items():
            if name=='collection_enabled':
                if type(value) is not bool: raise ValueError('collection_enabled must be boolean')
            elif type(value) is not int or not 1<=value<=3650:
                raise ValueError(name+' must be between 1 and 3650')
        with self.connection(True) as db:
            settings = json.loads(db.execute("SELECT value FROM workspace_schema_meta WHERE key='settings'").fetchone()[0]); settings.update(changes)
            db.execute("UPDATE workspace_schema_meta SET value=? WHERE key='settings'",(json.dumps(settings),))
            db.execute("INSERT OR REPLACE INTO workspace_schema_meta VALUES ('settings_changed',?)",(json.dumps({'at':self.now(),'by':author}),))
        return settings

    def search(self, query='', include_trash=False, note_type=None, status=None, author=None, target_id=None, role=None, attachment=None, queue=False, trash_only=False, offset=0, limit=100):
        if not isinstance(query,str) or len(query)>500 or len(query.split())>20: raise ValueError('Invalid query')
        if type(offset) is not int or offset<0 or type(limit) is not int or not 1<=limit<=100: raise ValueError('Invalid page')
        if note_type is not None and note_type not in TYPES: raise ValueError('Invalid type')
        if status is not None and status not in {'OPEN','RESOLVED','SUPERSEDED','ARCHIVED'}: raise ValueError('Invalid status')
        if role is not None and role not in {'SUBJECT','SOURCE'}: raise ValueError('Invalid reference role')
        if attachment is not None and type(attachment) is not bool: raise ValueError('Invalid attachment filter')
        terms = query.casefold().split(); found=[]; skipped=0; deadline=time.monotonic()+5
        with self.connection() as db:
            db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
            for row in db.execute('SELECT * FROM workspace_current_note ORDER BY recorded_at DESC,note_id'):
                if time.monotonic()>deadline: raise TimeoutError('Narrow the workspace search')
                if row['deleted_at'] and not include_trash: continue
                if trash_only and not row['deleted_at']: continue
                if not include_trash and status is None and row['status'] not in {'OPEN','RESOLVED'}: continue
                if note_type and row['note_type']!=note_type or status and row['status']!=status or author and row['created_by']!=author: continue
                refs=self._refs(db,row['note_id'],row['revision_no']); attached=any(r['role']=='SUBJECT' for r in refs)
                if attachment is not None and attached!=attachment: continue
                if target_id and not any(r['target_id']==target_id and (role is None or r['role']==role) for r in refs): continue
                if queue and (attached or row['status']!='OPEN' or row['note_type'] not in {'question','hypothesis','todo','investigation'}): continue
                literal=json.dumps(dict(row,references=refs),ensure_ascii=False).casefold()
                if not all(term in literal for term in terms): continue
                if skipped<offset: skipped+=1; continue
                if len(found)==limit: return {'authority':AUTHORITY,'notes':found,'has_more':True}
                found.append(self._get(db,row['note_id'],include_deleted=include_trash))
        return {'authority':AUTHORITY,'notes':found,'has_more':False}

    def collect(self, hourly=False):
        report={'authority':AUTHORITY,'at':self.now(),'expired':0,'purged':0,'pruned':0,'blocked':[]}
        with self.connection(True) as db:
            deadline=time.monotonic()+8
            db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
            settings=json.loads(db.execute("SELECT value FROM workspace_schema_meta WHERE key='settings'").fetchone()[0])
            last=db.execute("SELECT value FROM workspace_schema_meta WHERE key='last_collection'").fetchone()
            if not settings['collection_enabled'] or hourly and last and self.clock()-datetime.fromisoformat(last[0])<timedelta(hours=1):
                return dict(report,skipped=True)
            now=self.clock().astimezone(timezone.utc)
            for row in db.execute('SELECT * FROM workspace_current_note WHERE deleted_at IS NULL AND expires_at IS NOT NULL AND expires_at<=? LIMIT 100',(self.now(),)).fetchall():
                self._change(db,self._get(db,row['note_id'],include_deleted=True),'workspace-maintenance',{'deleted_at':self.now()}); report['expired']+=1
            trash_cutoff=(now-timedelta(days=settings['trash_days'])).isoformat()
            report['blocked']=[row[0] for row in db.execute('''SELECT n.note_id FROM workspace_current_note n WHERE n.deleted_at IS NOT NULL AND n.deleted_at<=?
                AND EXISTS(SELECT 1 FROM workspace_retention_hold h WHERE h.note_id=n.note_id AND h.released_at IS NULL) LIMIT 100''',(trash_cutoff,))]
            report['blocked']=[{'note_id':identifier,'reasons':[r[0] for r in db.execute('SELECT DISTINCT reason_kind FROM workspace_retention_hold WHERE note_id=? AND released_at IS NULL',(identifier,))]} for identifier in report['blocked']]
            for row in db.execute('''SELECT n.note_id FROM workspace_current_note n WHERE n.deleted_at IS NOT NULL AND n.deleted_at<=?
                AND NOT EXISTS(SELECT 1 FROM workspace_retention_hold h WHERE h.note_id=n.note_id AND h.released_at IS NULL) LIMIT 100''',(trash_cutoff,)).fetchall():
                identifier=row[0]
                db.execute('DELETE FROM workspace_retention_hold WHERE note_id=? AND released_at IS NOT NULL',(identifier,))
                db.execute('DELETE FROM workspace_note WHERE note_id=?',(identifier,)); report['purged']+=1
                self._release_reference_holds(db)
            cutoff=(now-timedelta(days=settings['revision_days'])).isoformat()
            eligible=db.execute('''SELECT r.note_id,r.revision_no FROM workspace_note_revision r JOIN workspace_note n ON n.note_id=r.note_id
                WHERE r.revision_no!=n.current_revision AND r.recorded_at<?
                AND (SELECT COUNT(*) FROM workspace_note_revision newer WHERE newer.note_id=r.note_id AND newer.revision_no>=r.revision_no)>?
                AND NOT EXISTS(SELECT 1 FROM workspace_retention_hold h WHERE h.note_id=r.note_id AND h.revision_no=r.revision_no AND h.released_at IS NULL) LIMIT 1000''',(cutoff,settings['keep_revisions'])).fetchall()
            for identifier,revision in eligible:
                db.execute('DELETE FROM workspace_retention_hold WHERE note_id=? AND revision_no=? AND released_at IS NOT NULL',(identifier,revision))
                db.execute('DELETE FROM workspace_note_revision WHERE note_id=? AND revision_no=?',(identifier,revision)); report['pruned']+=1
            self._release_reference_holds(db)
            db.execute("INSERT OR REPLACE INTO workspace_schema_meta VALUES ('last_collection',?)",(self.now(),))
        return report

    def _release_reference_holds(self, db):
        db.execute("UPDATE workspace_retention_hold SET released_at=? WHERE reason_kind='NOTE_REFERENCE' AND released_at IS NULL AND NOT EXISTS(SELECT 1 FROM workspace_note_reference r WHERE r.reference_id=workspace_retention_hold.reason_ref)",(self.now(),))
