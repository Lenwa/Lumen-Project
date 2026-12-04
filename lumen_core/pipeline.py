"""Explicit-submission processing from durable intake through actual TAM reconciliation."""
from __future__ import annotations

import base64
import sqlite3
from contextlib import closing
import logging
from pathlib import Path

from . import runtime_support
from .history_store import HistoryStore, HistoryVerificationError
from .intake import IntakeStore, strict_json
from .local_runtime import LocalComposition, json_bytes
from .processing_lock import ProcessingLock, ProcessingBusy
from .pipeline_control import PipelineControl
from coupling.chat_work.runner import HandoffRejected, ExecutorBlocked, verify_handoff, ChatWorkIngressRunner
from lumen_trigger_sidecar_v0_1.ingress_binding import sha256_ref, IngressBindingError
from coupling.chat_work.transaction_paths import related_effect_path
from coupling.standing_history.authority import DelegatedHistoryAuthorityCoordinator
from coupling.standing_history.lineage import AdmissionAuthority

log=logging.getLogger('lumen.pipeline')


class LocalPipeline:
    def __init__(self,database_path:Path,intake:IntakeStore):
        self.history=HistoryStore(database_path)
        self.intake=intake

    def process_next(self):
        if PipelineControl(self.history.path.parent).status()['paused']:
            return None
        pending=self.intake.pending()
        return self.process(pending[0]) if pending else None

    def process(self,batch_id):
        receipt=self.intake.get(batch_id)
        if receipt['status'] in {'complete','rejected'}:
            return receipt
        try:
            with ProcessingLock(self.history.path.parent/'processing.lock'):
                pending=self.intake.pending()
                if not pending or pending[0] != batch_id:
                    return self.intake.get(batch_id)
                control=PipelineControl(self.history.path.parent)
                if not control.begin(batch_id):
                    return self.intake.get(batch_id)
                try:
                    return self._process_owned(batch_id)
                finally:
                    control.finish(batch_id)
        except ProcessingBusy:
            return self.intake.get(batch_id)

    def _process_owned(self,batch_id):
        execution_started=False
        runner=None
        try:
            self.intake.ensure_file(batch_id)
            raw=self.intake.raw(batch_id)
            value=strict_json(raw)
            sources=[]
            if isinstance(value,dict) and value.get('schema')=='LUMEN-LOCAL-SUBMISSION-1':
                if set(value)!={'schema','handoff','sources'} or not isinstance(value['sources'],list):
                    raise HandoffRejected('Local submission shape is invalid')
                handoff=value['handoff']
                frozen=json_bytes(handoff)
                sources=value['sources']
            elif isinstance(value,dict) and value.get('schema')=='LUMEN-CHAT-WORK-HANDOFF-1':
                handoff,frozen=value,raw
            else:
                raise HandoffRejected('Submit a complete Handoff-1 or LOCAL-SUBMISSION-1; arbitrary table records are forbidden')
            if not isinstance(handoff,dict):
                raise HandoffRejected('Handoff must be an object')
            proposed={}
            for source in sources:
                if not isinstance(source,dict) or set(source)!={'source_ref','content_b64'} or not isinstance(source['source_ref'],str) or source['source_ref'] in proposed:
                    raise HandoffRejected('Source entries must bind a unique source_ref to exact base64 bytes')
                proposed[source['source_ref']]=base64.b64decode(source['content_b64'],validate=True)
            deployment=self.history.deployment()
            grant=DelegatedHistoryAuthorityCoordinator._validate_grant(deployment['grant'])
            authority=AdmissionAuthority.from_hex_file(runtime_support.RUNTIME_ROOT/'config/standing_history_admission.key',key_id=grant['history_admission_key_id'])
            def resolve(ref):
                if ref in proposed:
                    try:
                        previous=self.history.source(ref)
                    except KeyError:
                        previous=proposed[ref]
                    if previous != proposed[ref]:
                        raise HandoffRejected('Source reference is already bound to different immutable bytes')
                    return proposed[ref]
                return self.history.source(ref)
            prepared=verify_handoff(handoff,resolve)
            from .scheduled_authorization import grant_for_batch
            grant=grant_for_batch(self.history.path.parent,grant,batch_id,
                                  self.intake.get(batch_id)['actor'],prepared)
            grant=DelegatedHistoryAuthorityCoordinator._validate_grant(grant)
            denied=[child.candidate_id for child in prepared if child.draft.trigger_class.value not in grant['allowed_trigger_classes']]
            if denied:
                reason='Production trigger not permitted by standing grant: '+', '.join(
                    child.candidate_id+'='+child.draft.trigger_class.value for child in prepared if child.candidate_id in denied)
                from .route_quarantine import quarantine_pre_effect
                quarantine_pre_effect(self.history,self.intake,batch_id,reason)
                return self.intake.get(batch_id)
            used={binding['source_ref'] for child in prepared for binding in child.source_bindings}
            provenance=handoff['scope']['scope_provenance']
            if 'source_ref' in provenance:
                if sha256_ref(resolve(provenance['source_ref'])) != provenance['source_hash']:
                    raise HandoffRejected('Scope source bytes differ from their binding')
                used.add(provenance['source_ref'])
            if set(proposed)-used:
                raise HandoffRejected('Submission contains sources unused by the verified handoff')
            composition=LocalComposition(self.history,self.intake,batch_id,handoff,grant,authority)
            composition.validate_candidates(prepared)
            self.history.register_sources(proposed)
            composition.owner_held=True
            starting=self.history.head_state(grant,authority)
            start_head={'head_hash':starting['journal_head_hash'],'sequence':starting['journal_head_sequence']}
            self.history._batch_commits=[]
            runner=composition.runner(self.intake.get(batch_id)['received_at'])
            self.intake.update(batch_id,'processing')
            execution_started=True
            result=runner.start(handoff,frozen_bytes=frozen)
            while result.get('status')=='HOST_EFFECT_REQUIRED':
                # The checkpoint and sealed intent were emitted by the existing
                # authorized runtime. No caller-supplied table/effect is accepted.
                checkpoint=result['checkpoint_path']
                _,intent=runner._load_checkpoint(checkpoint)
                self.history.commit_intent(intent,grant,authority)
                readback=self.history.readback(intent)
                composition.artifacts.put_once(related_effect_path(checkpoint,'verified-readback.json'),json_bytes(readback))
                result=runner.resume(checkpoint)
            if result.get('status')=='SCOPE_COMPLETE':
                final=self.history.head_state(grant,authority)
                commits=self.history._batch_commits
                expected=commits[-1] if commits else start_head
                if (final['journal_head_sequence']!=start_head['sequence']+len(commits)
                        or final['journal_head_hash']!=expected['head_hash']
                        or result['final_head'] != {'head_hash':final['journal_head_hash'],'sequence':final['journal_head_sequence']}):
                    raise ValueError('Batch final head/count differs from its committed events')
                result['head_verification']={'start_head':start_head,'end_head':result['final_head'],
                                             'new_commits':len(commits),'event_ids':[x['event_id'] for x in commits]}
                self.intake.update(batch_id,'complete',result=result)
            else:
                self.intake.update(batch_id,'blocked',code=result.get('status','INCOMPLETE'),result=result)
        except (HandoffRejected,IngressBindingError) as error:
            admitted=self._has_admitted_work(batch_id)
            self.intake.update(batch_id,'blocked' if admitted else 'rejected',code='ADMITTED_SCOPE_REQUIRES_DIAGNOSIS' if admitted else 'INVALID_SUBMISSION',message=str(error))
        except HistoryVerificationError as error:
            self.intake.update(batch_id,'blocked',code='HISTORY_REQUIRES_RECOVERY',message=str(error))
        except (ValueError,UnicodeError,TypeError) as error:
            status='blocked' if execution_started or self._has_admitted_work(batch_id) else 'rejected'
            self.intake.update(batch_id,status,code='EFFECT_REQUIRES_DIAGNOSIS' if execution_started else 'INVALID_SUBMISSION',message=str(error))
        except Exception as error:
            log.exception('Batch %s remains retained',batch_id)
            self.intake.update(batch_id,'blocked',code=type(error).__name__,message=str(error))
        finally:
            self.history._batch_commits=None
        return self.intake.get(batch_id)

    def _has_admitted_work(self,batch_id):
        """Check persisted state even when validation failed before runner creation.
        Unreadable or contradictory recovery state must retain the writer hold.
        """
        try:
            scope=self.intake.get(batch_id)['scope_id']
            reader=object.__new__(ChatWorkIngressRunner)
            reader.ingress_root=self.intake.root/'batches'
            reader.transport_scope_id=scope
            try:
                state=reader._load_scope(scope)
            except KeyError:
                state={}
            if state.get('transitions'):
                return True
            path=self.history.path.parent/'state/sidecar.sqlite'
            if path.exists():
                prefix=f'/Lumen/Transactions/Manifests/{scope}/'
                with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
                    row=db.execute('SELECT 1 FROM review_candidates WHERE admit_transition_id IS NOT NULL AND substr(source_ref,1,?)=? LIMIT 1',(len(prefix),prefix)).fetchone()
                    if row: return True
            return False
        except Exception:
            return True
