"""Quarantine route-invalid batches only before any production effect authority."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from .durable_files import write_once
from .local_runtime import LocalSidecarStore, LocalArtifacts, json_bytes


def quarantine_pre_effect(history, intake, batch_id, reason):
    """Caller holds processing.lock. Unknown evidence raises; never release a hold."""
    receipt = intake.get(batch_id)
    folder = intake.batch_dir(batch_id)
    scope = receipt['scope_id']
    snapshots = sorted(folder.glob('scope-????????.json'))
    if not snapshots:
        if folder.is_symlink() or folder.is_junction():
            raise ValueError('Linked batch state cannot be quarantined')
        entries=list(folder.iterdir())
        if (any(path.name!='submission.json' or not path.is_file() or path.is_symlink() or path.is_junction() for path in entries)
                or not entries or (folder/'submission.json').read_bytes()!=intake.raw(batch_id)):
            raise ValueError('Retained recovery evidence has no scope checkpoint; retain recovery hold')
        canonical=history.path.parent/'state/sidecar.sqlite'
        if canonical.exists():
            with closing(sqlite3.connect(canonical.resolve().as_uri()+'?mode=ro',uri=True)) as db:
                if db.execute('SELECT 1 FROM review_candidates WHERE source_ref LIKE ? LIMIT 1',
                              ('/Lumen/Transactions/Manifests/'+scope+'/%',)).fetchone():
                    raise ValueError('Admitted Sidecar work has no scope checkpoint; retain recovery hold')
        with closing(sqlite3.connect(history.path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
            for table in ('archive_event','operational_journal'):
                if db.execute('SELECT 1 FROM '+table+' WHERE payload_json LIKE ? LIMIT 1',('%'+scope+'%',)).fetchone():
                    raise ValueError('Production evidence exists without a scope checkpoint')
        artifacts=LocalArtifacts(history.path.parent)
        for key in artifacts.list('/Lumen/Transactions/Pending/checkpoint-'):
            value=json.loads(artifacts.get(key))
            if value.get('handoff_id')==scope:
                raise ValueError('External checkpoint exists without a scope checkpoint')
        intake.update(batch_id, 'rejected', code='PRODUCTION_ROUTE_REJECTED', message=reason)
        return
    state = json.loads(snapshots[-1].read_bytes())
    frozen=json.loads(intake.raw(batch_id))
    handoff=frozen.get('handoff',frozen)
    original_ids=[child['candidate_id'] for child in handoff['candidates']]
    if state['handoff_id'] != scope or state['schema'] != 'LUMEN-WORK-SCOPE-STATE-1':
        raise ValueError('Route quarantine scope identity mismatch')
    if set(state['candidate_status'].values()) - {'SIDECAR_ADMITTED', 'RUNTIME_EXECUTING'}:
        raise ValueError('Route quarantine requires pre-effect candidate states')
    transitions = list(state['transitions'].values())
    if (state['candidate_ids'] != original_ids or set(state['transitions']) != set(original_ids)
            or set(state['candidate_status']) != set(original_ids)
            or len(transitions) != len(original_ids) or len(set(transitions)) != len(transitions)):
        raise ValueError('Route quarantine requires all original transitions')
    if folder.is_symlink() or folder.is_junction():
        raise ValueError('Linked batch state cannot be quarantined')
    def walk_error(error):
        raise error
    paths=[]
    for directory,dirs,files in os.walk(folder,followlinks=False,onerror=walk_error):
        paths.extend(Path(directory)/name for name in dirs+files)
    for path in paths:
        if path.is_symlink() or path.is_junction():
            raise ValueError('Linked recovery state cannot be quarantined')
        if path.name in {'write_intent.json', 'readback.json'}:
            raise ValueError('A production intent or readback requires recovery')
        if path.name == 'tam.sqlite':
            with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)) as db:
                for table in ('auth', 'auth_records', 'effects', 'execution_leases', 'adjudication_manifests'):
                    if db.execute('SELECT count(*) FROM '+table).fetchone()[0]:
                        raise ValueError('Production authority exists; retain recovery hold')
    with closing(sqlite3.connect(history.path.resolve().as_uri()+'?mode=ro', uri=True)) as db:
        for transition in transitions:
            if db.execute('SELECT 1 FROM archive_event WHERE payload_json LIKE ? LIMIT 1', ('%'+transition+'%',)).fetchone():
                raise ValueError('Committed HISTORY requires recovery')
            if db.execute('SELECT 1 FROM operational_journal WHERE payload_json LIKE ? LIMIT 1', ('%'+transition+'%',)).fetchone():
                raise ValueError('Production receipt requires recovery')
    artifacts = LocalArtifacts(history.path.parent)
    for key in artifacts.list('/Lumen/Transactions/Pending/checkpoint-'):
        value = json.loads(artifacts.get(key))
        if value.get('handoff_id') == scope or value.get('transition_id') in transitions:
            raise ValueError('External checkpoint requires reconciliation')
    sidecar = LocalSidecarStore(history.path.parent/'state/sidecar.sqlite')
    with closing(sidecar._connect()) as db:
        own_ids={row[0] for row in db.execute('SELECT candidate_id FROM review_candidates WHERE source_ref LIKE ?',
                                             ('/Lumen/Transactions/Manifests/'+scope+'/%',))}
        if own_ids != set(original_ids):
            raise ValueError('Canonical Sidecar scope differs from frozen submission')
    for candidate, transition in state['transitions'].items():
        row = sidecar.get_candidate(candidate)
        outbox = sidecar.get_transition(transition)
        expected_ref='/Lumen/Transactions/Manifests/'+scope+'/candidate-'+str(original_ids.index(candidate)+1).zfill(4)+'.json'
        if not row or row['status'] != 'ADMIT_PENDING' or row['admit_transition_id'] != transition or row['source_ref'] != expected_ref:
            raise ValueError('Sidecar candidate differs from pre-effect scope')
        if not outbox or outbox['candidate_id'] != candidate:
            raise ValueError('Sidecar outbox identity mismatch')
    proof = {'schema': 'LUMEN-PRE-EFFECT-QUARANTINE-1', 'scope_id': scope,
             'batch_id': batch_id, 'reason': reason, 'transition_ids': transitions,
             'production_authority_absent': True, 'history_effect_absent': True}
    write_once(folder/'route-quarantine-proof.json', json_bytes(proof))
    for transition in transitions:
        sidecar.record_ingress_block(transition, reason='BINDING_INVALID',
                                     details={'scope_id': scope, 'stage': 'PRODUCTION_ROUTE_PREFLIGHT',
                                              'rejection_code': 'PRODUCTION_ROUTE_REJECTED',
                                              'reason': reason, 'pre_effect_proof': proof['schema']})
    intake.update(batch_id, 'rejected', code='PRODUCTION_ROUTE_REJECTED', message=reason, result=proof)
