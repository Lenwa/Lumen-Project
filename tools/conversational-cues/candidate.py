"""Prepare/submit one source-bound candidate using the existing Workspace writer.

Preparation is read-only. Explicit submit writes only the candidate note, never
its sources, the association catalog, History or a controller research view.
"""
import argparse
import json
from pathlib import Path
import re
import sys

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
sys.path.insert(0,str(ROOT/'tools/continuation-checker'))
from association_store import note_reference


def prepare(workspace,request):
    if not isinstance(request,dict) or set(request)-{'operation_id','author','title','body','sources'}:
        raise ValueError('CANDIDATE_REQUEST')
    for key,limit in (('operation_id',180),('author',500),('title',500),('body',30000)):
        if not isinstance(request.get(key),str) or not request[key].strip() or len(request[key].encode('utf-8'))>limit:
            raise ValueError('CANDIDATE_'+key.upper())
    refs=request.get('sources')
    if not isinstance(refs,list) or not 1<=len(refs)<=12:raise ValueError('CANDIDATE_SOURCES')
    routes=[]
    for ref in refs:
        if (not isinstance(ref,dict) or ref.get('store_id')!=workspace.store_id or ref.get('kind')!='NOTE'
                or not re.fullmatch(r'N-[0-9a-fA-F-]{36}',str(ref.get('object_id','')))
                or type(ref.get('revision')) is not int or ref['revision']<1
                or not re.fullmatch(r'[0-9a-f]{64}',str(ref.get('content_sha256','')))):
            raise ValueError('CANDIDATE_SOURCE_PIN')
        n=workspace.get(ref['object_id'],revision=ref['revision'])
        if n.get('content_sha256')!=ref['content_sha256']:raise ValueError('CANDIDATE_SOURCE_CHANGED')
        route=note_reference(ref,'Explicitly selected exact source revision. Attribution and qualifications remain in the original; a link alone is not evidence of model reading.')
        if route not in routes:routes.append(route)
    return dict(operation='create',operation_id=request['operation_id'],author=request['author'],title=request['title'],
                note_type='interpretation',body='ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\n'+request['body'],references=routes)


def submit(workspace,request,write):
    prepared=prepare(workspace,request)
    result=write(prepared)
    if result.get('result')!='OK' or not result.get('note_id'):raise ValueError('CANDIDATE_WRITE_UNCONFIRMED')
    n=workspace.get(result['note_id'],revision=result['revision_no'])
    from lumen_core.workspace_store import REFERENCE_FIELDS
    actual=[{k:v for k,v in r.items() if k in REFERENCE_FIELDS and v is not None} for r in n['references']]
    expected=[{k:v for k,v in r.items() if v is not None} for r in prepared['references']]
    if n['body']!=prepared['body'] or n['title']!=prepared['title'] or actual!=expected:raise ValueError('CANDIDATE_READBACK')
    return dict(note_id=n['note_id'],revision=n['revision_no'],content_sha256=n['content_sha256'],readback_verified=True,
                status='PENDING_WEB_REVIEW',qualification='Candidate saved, not reviewed or published.')


def checked_path(root,path):
    root=Path(root).resolve();original=Path(path).absolute()
    if not original.is_relative_to(root):raise ValueError('CANDIDATE_PATH_SCOPE')
    for part in (original,*original.parents):
        if part==root:break
        if part.is_symlink() or getattr(part,'is_junction',lambda:False)():raise ValueError('CANDIDATE_PATH_CUSTODY')
    resolved=original.resolve()
    if not resolved.is_relative_to(root):raise ValueError('CANDIDATE_PATH_SCOPE')
    return resolved


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('prepare','submit'))
    parser.add_argument('--root',type=Path,default=ROOT)
    parser.add_argument('--request',required=True,type=Path)
    parser.add_argument('--session',required=True)
    args=parser.parse_args();root=args.root.resolve();path=checked_path(root,args.request)
    database=checked_path(root,root/'data/workspace.db')
    if path.stat().st_size>65536:raise ValueError('CANDIDATE_REQUEST_PATH')
    from lumen_core.workspace_store import WorkspaceStore
    ws=WorkspaceStore(database);request=json.loads(path.read_text(encoding='utf-8-sig'))
    if args.command=='prepare':result=prepare(ws,request)
    else:
        from lumen_core.workspace_controller import WorkspaceController
        from lumen_core.workspace_controller_store import ControllerStore
        from lumen_core.workspace_mcp import WorkspaceDispatcher
        writer=WorkspaceDispatcher(WorkspaceController(ControllerStore(ws.path,ws.store_id)),owner='lumen-web-candidate')
        result=submit(ws,request,lambda prepared:writer.call('workspace_note',prepared,metadata={'openai/session':args.session}))
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':main()
