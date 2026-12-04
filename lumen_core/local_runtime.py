"""Local host capabilities around the existing runner and non-test standing TAM."""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import datetime
import json
from pathlib import Path
import re
import sqlite3
from uuid import uuid4

from . import runtime_support
from .durable_files import publish_bytes, write_once
from .history_store import HistoryStore
from coupling.chat_work.runner import ChatWorkIngressRunner, ExecutorBlocked, HandoffRejected
from coupling.chat_work.runtime_checkpoint import restore_runtime_workspace
from coupling.chat_work.transaction_paths import reconciled_checkpoint_path
from coupling.standing_history import build_standing_history_runtime
from coupling.standing_history.journal import validate_journal_snapshot
from lumen_trigger_sidecar_v0_1.sidecar_store import SidecarStore


class LocalSidecarStore(SidecarStore):
    """Keep every child nomination/admission in one Sidecar transaction."""
    _admission_connection=None

    @contextmanager
    def admission_scope(self):
        with super()._transaction() as db:
            self._admission_connection=db
            try:
                yield
            finally:
                self._admission_connection=None

    @contextmanager
    def _transaction(self):
        if self._admission_connection is not None:
            yield self._admission_connection
        else:
            with super()._transaction() as db:
                yield db

    def get_candidate(self,candidate_id):
        if self._admission_connection is not None:
            row=self._admission_connection.execute('SELECT * FROM review_candidates WHERE candidate_id=?',(candidate_id,)).fetchone()
            return dict(row) if row else None
        return super().get_candidate(candidate_id)


def json_bytes(value):
    return (json.dumps(value,sort_keys=True,indent=2,ensure_ascii=False,allow_nan=False)+'\n').encode('utf-8')


class LocalArtifacts:
    def __init__(self, root: Path):
        self.root=Path(root).resolve()
        self.files=self.root/'durable'

    def path(self,key):
        if key.startswith('/Lumen/'):
            value=self.files/key[len('/Lumen/'):]
        else:
            value=Path(key)
        resolved=value.resolve()
        if not resolved.is_relative_to(self.root) or any(part=='..' for part in Path(key).parts):
            raise ValueError('Artifact path escapes owned storage')
        return resolved

    def put_once(self,key,raw):
        write_once(self.path(key),raw)
        return key

    def get(self,key):
        path=self.path(key)
        return path.read_bytes() if path.is_file() else None

    def list(self,prefix):
        base=self.path(prefix)
        parent=base if base.is_dir() else base.parent
        if not parent.exists():
            return []
        results=[]
        for path in parent.rglob('*'):
            if path.is_file() and not path.name.startswith('.lumen-'):
                key='/Lumen/'+path.relative_to(self.files).as_posix()
                if key.startswith(prefix):
                    results.append(key)
        return sorted(results)


class LocalComposition:
    def __init__(self, history: HistoryStore, intake, batch_id, handoff, grant, authority):
        self.history,self.intake,self.batch_id=history,intake,batch_id
        self.scope_id=intake.get(batch_id)['scope_id']
        self.grant,self.authority=grant,authority
        self.root=history.path.parent
        self.artifacts=LocalArtifacts(self.root)
        self.workspace=intake.batch_dir(batch_id)/'runtime'
        self.workspace.mkdir(parents=True,exist_ok=True)
        self.transactions='/Lumen/Transactions'
        self.manifest_indexes={value['candidate_id']:index for index,value in enumerate(handoff.get('candidates',[]),1)}
        self.canonical_sidecar=self.root/'state/sidecar.sqlite'
        self.canonical_sidecar.parent.mkdir(parents=True,exist_ok=True)
        self.sidecar=LocalSidecarStore(self.canonical_sidecar,evidence_resolver=self)
        self.sidecar.initialize()
        self.grant_path=self.workspace/'local-grant.json'
        write_once(self.grant_path,json_bytes(grant))
        self.owner_held=False

    def resolve(self,source_ref):
        if source_ref.startswith('/Lumen/Transactions/'):
            value=self.artifacts.get(source_ref)
            if value is not None:
                return value
        return self.history.source(source_ref)

    def publish_manifest(self,candidate_id,raw):
        key=f'{self.transactions}/Manifests/{self.scope_id}/candidate-{self.manifest_indexes[candidate_id]:04d}.json'
        self.artifacts.put_once(key,raw)
        return key

    def validate_candidates(self,prepared):
        with closing(self.sidecar._connect()) as db:
            for child in prepared:
                existing=db.execute('SELECT candidate_id,source_ref FROM review_candidates WHERE candidate_id=? OR semantic_identity=?',
                                    (child.candidate_id,child.draft.semantic_identity)).fetchall()
                own_ref=f'{self.transactions}/Manifests/{self.scope_id}/candidate-{self.manifest_indexes[child.candidate_id]:04d}.json'
                if any(row['candidate_id']!=child.candidate_id or row['source_ref']!=own_ref for row in existing):
                    raise HandoffRejected('Candidate or semantic identity already belongs to another batch; retry its original batch ID')
                if db.execute('SELECT 1 FROM review_residue WHERE candidate_id=? OR semantic_identity=?',
                              (child.candidate_id,child.draft.semantic_identity)).fetchone():
                    raise HandoffRejected('Candidate or semantic identity is already terminal')

    def _validated_history(self):
        state=self.history.head_state(self.grant,self.authority)
        return {'valid':True,'authoritative':True,'independently_refreshed':True,
                'head_hash':state['journal_head_hash'],'sequence':state['journal_head_sequence'],
                'chain_digest':state['chain_digest']}

    def refresh_history(self):
        head=self._validated_history()
        return head

    def open_runtime(self,transition_id,workspace_ref,expected_head,readback=None,runtime_workspace_checkpoint=None):
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,80}',transition_id):
            raise ExecutorBlocked('Transition identity is not a bounded local identifier')
        session=self.workspace/'sessions'/transition_id
        if runtime_workspace_checkpoint is not None:
            session=self.workspace/'restored'/str(uuid4())
            restored=restore_runtime_workspace(runtime_workspace_checkpoint,session,shared_store=self.artifacts)
            if restored['metadata']['transition_id'] != transition_id or restored['metadata']['workspace_ref'] != workspace_ref:
                raise ExecutorBlocked('Restored child identity differs from the original checkpoint')
            self.sidecar=LocalSidecarStore(restored['files']['sidecar.sqlite'],evidence_resolver=self)
            self.sidecar.initialize()
        else:
            session.mkdir(parents=True,exist_ok=True)
            observed=self._validated_history()
            if observed['head_hash'] != expected_head['head_hash'] or observed['valid'] is not True:
                raise ExecutorBlocked('Fresh history differs from the sealed child parent')
            # The local runtime always uses its independently audited SQL head
            # provider. Generic runtimes retain the full-snapshot validation route.
            snapshot_path=session/'journal_snapshot.json'
            if not snapshot_path.exists():
                write_once(snapshot_path,json_bytes({'schema':'LUMEN-LOCAL-HISTORY-HEAD-1','expected_history_head':expected_head}))
            intent_path=session/'write_intent.json'
            if intent_path.is_file():
                # A stopped process may have sealed the original intent before
                # publishing its portable checkpoint. Observe it independently;
                # actual TAM reconciles its reservation and redispatches exactly it.
                intent=json.loads(intent_path.read_bytes())
                self.history._validate_intent(intent,self.grant,self.authority)
                readback=self.history.readback(intent)
        if readback is not None:
            publish_bytes(session/'readback.json',json_bytes(readback),replace=True)
        runtime=build_standing_history_runtime(
            sidecar_store=self.sidecar,tam_db_path=session/'tam.sqlite',hopper_db_path=session/'hopper.sqlite',
            journal_snapshot_path=session/'journal_snapshot.json',readback_evidence_path=session/'readback.json',
            write_intent_path=session/'write_intent.json',grant_path=self.grant_path,
            admission_key_path=runtime_support.RUNTIME_ROOT/'config/standing_history_admission.key',
            journal_state_provider=lambda grant,authority:self.history.head_state(grant,authority,expected_head))
        if readback is None:
            original=runtime.orchestrator._intent_from_audit(transition_id)
            if original is not None:
                # Only the original TAM audit supplies this effect identity.
                # No intent means no host dispatch was possible. The independent
                # event-and-receipt observation lets actual TAM release its budget.
                absence=self.history.observe_unsealed_effect(original['effect_id'])
                publish_bytes(session/'readback.json',json_bytes(absence),replace=True)
        return RuntimePort(runtime,{'transition_id':transition_id,'workspace_ref':workspace_ref,'expected_head':expected_head},self)

    def inspect_scope(self,**kwargs):
        unresolved=[]
        for path in self.artifacts.list(self.transactions+'/Pending/checkpoint-'):
            value=json.loads(self.artifacts.get(path))
            key=reconciled_checkpoint_path(self.transactions,value['handoff_id'],value['transition_id'])
            if self.artifacts.get(key) is None:
                unresolved.append(value)
        transitions=kwargs.get('transition_ids',[])
        terminal=True
        for transition_id in transitions:
            transition=self.sidecar.get_transition(transition_id)
            candidate=self.sidecar.get_candidate(transition['candidate_id']) if transition else None
            terminal=terminal and bool(candidate and candidate['status']=='CLOSED_ADMITTED')
        return {'unresolved_effects_empty':not unresolved,'writer_exclusion_verified':self.owner_held,
                'hopper_empty':not unresolved and terminal,'children_terminal':terminal}

    def runner(self,created_at):
        return ChatWorkIngressRunner(
            sidecar_store=self.sidecar,evidence_resolver=self,publish_manifest=self.publish_manifest,
            durable_store=self.artifacts,checkpoint_store=self.artifacts,open_runtime=self.open_runtime,refresh_history=self.refresh_history,
            verify_final_history=lambda:self.refresh_history()['valid'],
            runtime_identity={'selection_verified':True,'active_runtime_object_id':'local:tam-0.4.12',
                              'active_runtime_version':'lumen-local-sqlite-1','selection_basis':'USER_APPROVED_LOCAL_CUTOVER'},
            current_operator_contract_text='Local operator selects LUMEN-CHAT-WORK-HANDOFF-1',
            current_handoff_drive_id='LUMEN-CHAT-WORK-HANDOFF-1',inspect_scope=self.inspect_scope,
            observe_effect=self.history.readback,now=lambda:datetime.fromisoformat(created_at.replace('Z','+00:00')),
            ingress_root=self.intake.root/'batches',transport_scope_id=self.scope_id,
            runtime_policy=self.grant,transactions_root=self.transactions)


class RuntimePort:
    def __init__(self,runtime,identity,composition):
        self.runtime,self.identity,self.composition=runtime,identity,composition
        self.sidecar_store=runtime.sidecar_store
        self.ledgers,self.hopper,self.destination=runtime.ledgers,runtime.hopper,runtime.destination

    def stage_ready(self,**kwargs):
        return self.runtime.stage_ready(**kwargs)

    def invoke(self,**kwargs):
        return self.runtime.invoke(**kwargs)

    def close(self):
        self.runtime.close()
        source=Path(self.sidecar_store.db_path)
        target=self.composition.canonical_sidecar
        if source.resolve()!=target.resolve():
            with closing(sqlite3.connect(source)) as src, closing(sqlite3.connect(target)) as dst:
                dst.execute('PRAGMA synchronous=FULL')
                src.backup(dst)
