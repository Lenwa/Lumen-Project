"""Manual, model-free continuity writer. No hooks, watcher acknowledgment or polling."""
import argparse
import importlib.util
import json
import sys
from datetime import datetime,timezone
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
from lumen_core.continuity_contract import canonical, validate_registry, receiving_chat_ids
from lumen_core.continuity_store import HandoffCatalog, reference_cache
from lumen_core.controller_clock import HostClock
from lumen_core.workspace_store import WorkspaceStore
from lumen_core.workspace_controller_store import ControllerStore
from lumen_core.workspace_controller import WorkspaceController
from lumen_core.workspace_mcp import WorkspaceDispatcher
from sources import verify_sources


def read_json(path):
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:raise ValueError('Duplicate JSON field')
            result[key]=value
        return result
    return json.loads(Path(path).read_text(encoding='utf-8-sig'),object_pairs_hook=pairs,
                      parse_constant=lambda value:(_ for _ in ()).throw(ValueError('Non-finite JSON')))


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='command',required=True)
    for command in ('prepare','commit','recover','rebuild-cache','status','preview','observe-delivery','hub-reconcile','hub-change','hub-recover-membership'):
        p=sub.add_parser(command);p.add_argument('--config',required=True)
        p.add_argument('--caller-chat-id',required=command!='observe-delivery',help='Attribution/custody, not a claim of consent; use the same caller on recovery.')
        p.add_argument('--principal',default='lumen-continuity-local-publisher')
        if command in ('prepare','commit','recover'):p.add_argument('--operation-id',required=True)
        if command=='prepare':p.add_argument('--input',required=True)
        if command=='hub-change':
            p.add_argument('--member-chat-id',required=True);p.add_argument('--operation',choices=['opt_out','suspend','resume'],required=True)
            p.add_argument('--reason',required=True);p.add_argument('--author',required=True);p.add_argument('--operation-id',required=True)
        if command=='hub-recover-membership':p.add_argument('--operation-id',required=True)
        if command=='preview':p.add_argument('--prompt')
        if command=='observe-delivery':
            p.add_argument('--chat-id',required=True);p.add_argument('--turn-id',required=True);p.add_argument('--packet-ref',required=True)
    detail=sub.add_parser('projection-details');detail.add_argument('--config',required=True)
    detail.add_argument('--sha256',required=True);detail.add_argument('--offset',type=int,default=0);detail.add_argument('--max-bytes',type=int,default=16384)
    args=parser.parse_args(argv)
    try:
        reg=validate_registry(read_json(args.config))
        if args.command=='projection-details':
            from lumen_core.continuity_projection import read_details
            print(canonical(read_details(reg['runtime_path'],args.sha256,args.offset,args.max_bytes)));return 0
        def module(name):
            spec=importlib.util.spec_from_file_location('lumen_continuity_'+name,Path(__file__).with_name(name+'.py'))
            value=importlib.util.module_from_spec(spec);spec.loader.exec_module(value);return value
        selection=module('select')
        if args.command=='preview':
            path=Path(reg['runtime_path'])/'cache.json'
            if path.stat().st_size>reg['limits'].get('cache_utf8_bytes',524288):raise ValueError('Oversized cache')
            membership=module('membership').delivery_decision(reg,args.caller_chat_id)
            if membership['status'] not in ('ACTIVE','LEGACY'):result={'status':membership['status'],'cards':[]}
            else:
                cached=read_json(path)
                if cached.get('allowed_chat_ids')!=receiving_chat_ids(reg) or any(cached.get(key)!=reg[registered] for key,registered in [('project_id','project_id'),('store_id','workspace_store_id'),('source_host_id','source_host_id')]):
                    raise ValueError('Cache registry identity mismatch')
                result=selection.select_handoffs(cached,args.caller_chat_id,args.prompt,datetime.now(timezone.utc),authorized_member=membership['status']=='ACTIVE')
            print(canonical(result));return 0
        ws=WorkspaceStore(Path(reg['workspace_path']))
        # Local UTC is explicitly UNVERIFIED_SYNC. Native order and revisions decide
        # publication; this new command does not query NTP or change global clocks.
        store=ControllerStore(ws.path,ws.store_id,clock=HostClock(clock_id='continuity-host-utc'))
        dispatcher=WorkspaceDispatcher(WorkspaceController(store),owner=args.principal)
        def call(tool,request):return dispatcher.call(tool,request,metadata={'openai/session':args.caller_chat_id or args.chat_id})
        if args.command=='observe-delivery':
            observer=module('native_delivery');result=observer.observe_delivery(reg,args.chat_id,args.turn_id,read_json(args.packet_ref))
            if result['status']=='NATIVE_CONTEXT_OBSERVED':
                if ws.store_id!=reg['workspace_store_id']:raise ValueError('Workspace identity mismatch')
                result={'observation':result,'saved':observer.persist_record(result,reg['runtime_path'],lambda a:call('workspace_journal',a))}
            print(canonical(result));return 0
        catalog=HandoffCatalog(ws,lambda a:call('workspace_note',a),lambda a:call('workspace_journal',a),
                               Path(reg['runtime_path']),registry=reg,scope={'principal':args.principal,'chat_id':args.caller_chat_id})
        def compile_cache(cut):
            data=catalog.materialize(cut)
            watcher=read_json(reg['watcher_state_path']) if reg.get('watcher_state_path') else {}
            coverage=module('coverage').coverage_from(watcher,data,{})
            return selection.build_cache(data,coverage,reg,datetime.now(timezone.utc))
        if args.command=='hub-reconcile':
            result=module('membership').reconcile_members(reg,read_json(reg['watcher_state_path']),catalog,compile_cache)
        elif args.command=='hub-change':
            event=module('membership').change_member(reg,args.member_chat_id,args.operation,author=args.author,reason=args.reason,now=datetime.now(timezone.utc).isoformat())
            result=catalog.publish_membership(event,args.operation_id,compile_cache)
        elif args.command=='hub-recover-membership':
            frozen=catalog._load(catalog._path(args.operation_id))
            if frozen.get('kind')!='MEMBERSHIP':raise ValueError('NOT_A_MEMBERSHIP_OPERATION')
            result=catalog.recover(args.operation_id,compile_cache)
        elif args.command=='prepare':
            handoff=read_json(args.input);watcher=read_json(reg['watcher_state_path']) if reg.get('watcher_state_path') else {}
            checked=verify_sources(handoff,reg,watcher)
            prepared=catalog.prepare(handoff,checked,args.operation_id)
            result={'phase':prepared['phase'],'operation_id':args.operation_id,'prepared_sha256':prepared['prepared_sha256'],
                    'confirmed_turn_ids':checked['confirmed_turn_ids'],'pending_turn_id':checked['pending_turn_id'],'gaps':checked['gaps']}
        elif args.command in ('commit','recover'):result=catalog.recover(args.operation_id,compile_cache)
        elif args.command=='rebuild-cache':result=catalog.rebuild_cache(compile_cache)
        else:result=catalog.status()
        print(canonical(result));return 0
    except (OSError,ValueError,KeyError,TypeError,RuntimeError) as exc:
        print(canonical({'phase':'FAILED','command':args.command,'error':type(exc).__name__,'detail':str(exc),
                         'operation_id':getattr(args,'operation_id',None),'qualification':'No success claimed. Preserve exact operation and caller for recovery.'}))
        return 1


if __name__=='__main__':raise SystemExit(main())
