"""Disposable native Workspace and public transcript fixtures; no live data."""
import copy
import hashlib
import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def sha(value):
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def load(name):
    path = ROOT / 'tools/continuity-handoffs' / (name + '.py')
    if not path.exists():
        return None
    spec = importlib.util.spec_from_file_location('continuity_' + name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def handoff():
    return dict(schema='LUMEN-CONTINUITY-HANDOFF-1', note_type='design_note',
                handoff_id='handoff-1', project_id='project', subject_key='harbor', author='Reviewer',
                created_at='2026-11-01T01:00:00+00:00', source_chat_id='talking', source_host_id='fixture',
                summary='A working account, with its source and limitations retained.',
                coverage=dict(completed_turn_ids=[], through_turn_id=None, source_windows=[], gaps=[],
                              pending_turn_id=None, producer_review_claim='Reviewer reports reading the selected passages.'),
                claims=[dict(item_id='claim-1', operation='add', previous_ref=None, kind='report',
                             evidence_state='unresolved', statement='A provisional report.', source_refs=[])],
                open_questions=[], next_options=[], action_boundaries=[], related_subjects=[], unresolved_conflicts=[])


def registry(root, store_id='fixture-store'):
    return dict(schema='LUMEN-CONTINUITY-REGISTRY-1', enabled=False, project_id='project',
                live_root=str(root), implementation_root=str(ROOT), source_host_id='fixture',
                workspace_path=str(root/'workspace.db'), workspace_store_id=store_id,
                runtime_path=str(root/'runtime'), root_manifest_id=None,
                allowed_receiving_chat_ids=['talking', 'music'], background_drafts=False,
                source_chats={chat:dict(source_host_id='fixture', transcript_path=str(root/(chat+'.jsonl')),
                                       cwd=str(root), session_metadata_sha256='0'*64, watcher_enrolled_at=None)
                              for chat in ('talking','music')}, projects={'project':{'chat_ids':['talking','music']}},
                limits={}, source_policy={})


def transcript(reg, chat='talking'):
    meta=dict(type='session_meta', payload=dict(id=chat, cwd=reg['live_root']))
    path=Path(reg['source_chats'][chat]['transcript_path'])
    path.write_text(canonical(meta)+'\n', encoding='utf-8')
    selected={key:meta['payload'].get(key) for key in ('id','cwd','timestamp','source','originator','cli_version','model_provider','parent_thread_id')}
    reg['source_chats'][chat]['session_metadata_sha256']=sha(json.dumps(selected,sort_keys=True,ensure_ascii=False))
    return path


def turn(path, ident='completed-1', complete=True, extra=None):
    records=[dict(type='event_msg',payload=dict(type='task_started',turn_id=ident)),
             dict(type='response_item',payload=dict(type='message',role='user',content=[dict(type='input_text',text='Build the harbor.')])),
             dict(type='response_item',payload=dict(type='message',role='assistant',phase='analysis',content=[dict(type='output_text',text='PRIVATE')])),
             dict(type='response_item',payload=dict(type='message',role='assistant',phase='final_answer',content=[dict(type='output_text',text='The harbor doorway is built. é')]))]
    records.extend(extra or [])
    if complete:records.append(dict(type='event_msg',payload=dict(type='task_complete',turn_id=ident)))
    with path.open('a',encoding='utf-8') as f:
        for record in records:f.write(canonical(record)+'\n')


def workspace(root):
    from lumen_core.workspace_store import WorkspaceStore
    from lumen_core.workspace_controller_store import ControllerStore, migrate_workspace
    from lumen_core.workspace_controller import WorkspaceController
    from lumen_core.workspace_mcp import WorkspaceDispatcher
    from lumen_core.controller_clock import HostClock
    now=lambda:datetime(2026,11,1,tzinfo=timezone.utc)
    ws=WorkspaceStore.initialize(root/'workspace.db',clock=now)
    migrate_workspace(ws.path,ws.store_id)
    dispatcher=WorkspaceDispatcher(WorkspaceController(ControllerStore(ws.path,ws.store_id,clock=HostClock(reader=now))),owner='continuity-fixture')
    def note(args):return dispatcher.call('workspace_note',copy.deepcopy(args),metadata={'openai/session':'talking'})
    def journal(args):return dispatcher.call('workspace_journal',copy.deepcopy(args),metadata={'openai/session':'talking'})
    return ws,note,journal


def published(value=None,identifier='N-fixture-1'):
    """Projection-only input; synthetic digests are not real Workspace receipts."""
    from lumen_core.continuity_contract import all_refs,digest
    h=copy.deepcopy(value or handoff())
    ref=dict(kind='NOTE',store_id='fixture-store',object_id=identifier,revision=1,content_sha256=digest(h))
    check=dict(schema='LUMEN-CONTINUITY-SOURCE-CHECK-1',handoff_sha256=digest(h),accepted_refs=all_refs(h),
               confirmed_turn_ids=h['coverage']['completed_turn_ids'],pending_turn_id=h['coverage']['pending_turn_id'],
               gaps=[],producer_review_claim={'author':h['author'],'claim':h['coverage']['producer_review_claim']})
    return {'handoff':h,'handoff_ref':ref,'source_check':check,'source_check_origin':'FIXTURE'}


def catalog(envelopes):
    from lumen_core.continuity_contract import digest
    entries=[{'handoff_id':e['handoff']['handoff_id'],'subject_key':e['handoff']['subject_key'],
              'handoff_ref':e['handoff_ref'],'operation_id':'operation-'+str(i)} for i,e in enumerate(envelopes)]
    return {'project_id':'project','store_id':'fixture-store','allowed_chat_ids':['talking','music'],
            'entries':entries,'handoffs':copy.deepcopy(envelopes),'handoff_count':len(entries),
            'catalog_head':{'entry_id':'J-fixture','body_sha256':digest(entries)},
            'manifest_ref':{'kind':'NOTE','store_id':'fixture-store','object_id':'N-root','revision':2,'content_sha256':'b'*64}}
