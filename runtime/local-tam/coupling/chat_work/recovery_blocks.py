"""Versioned recovery manifests over immutable compressed content-addressed blocks."""
import hashlib
import io
import json
import os
from pathlib import Path
import zipfile
import zlib

SCHEMA='LUMEN-RUNTIME-WORKSPACE-CHECKPOINT-2'
BLOCK=65536
NAMES={'sidecar.sqlite','tam.sqlite','hopper.sqlite','journal_snapshot.json','write_intent.json','readback.json'}

def _ref(digest): return '/Lumen/RuntimeChunks/sha256-'+digest+'.zlib'

def _decode(raw,digest,length):
    if not isinstance(raw,bytes):raise ValueError('Recovery block unavailable: '+digest)
    try:
        decoder=zlib.decompressobj();value=decoder.decompress(raw,BLOCK+1)
        if not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
            raise ValueError('Recovery block framing mismatch')
    except zlib.error as exc:raise ValueError('Corrupt recovery block: '+digest) from exc
    if len(value)!=length or hashlib.sha256(value).hexdigest()!=digest:
        raise ValueError('Recovery block hash/length mismatch: '+digest)
    return value

def _capture(stream,store):
    digest=hashlib.sha256();parts=[];size=0
    while raw:=stream.read(BLOCK):
        sha=hashlib.sha256(raw).hexdigest();ref=_ref(sha);retained=store.get(ref)
        if retained is None:
            store.put_once(ref,zlib.compress(raw,6));retained=store.get(ref)
        _decode(retained,sha,len(raw))
        parts.append({'sha256':sha,'byte_length':len(raw)})
        digest.update(raw);size+=len(raw)
    return {'sha256':digest.hexdigest(),'byte_length':size,'blocks':parts}

def _pack(files,metadata):
    if not isinstance(metadata,dict) or not files or set(files)-NAMES:raise ValueError('Recovery names/metadata mismatch')
    manifest={'schema':SCHEMA,'metadata':metadata,'files':files};result=io.BytesIO()
    with zipfile.ZipFile(result,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=6) as archive:
        archive.writestr('workspace.json',json.dumps(manifest,sort_keys=True,separators=(',',':'),allow_nan=False).encode())
    return result.getvalue()

def capture_payloads(payloads,metadata,store):
    if not payloads or set(payloads)-NAMES:raise ValueError('Unknown recovery filename')
    return _pack({name:_capture(io.BytesIO(raw),store) for name,raw in sorted(payloads.items())},metadata)

def capture_files(paths,metadata,store):
    if not paths or set(paths)-NAMES:raise ValueError('Unknown recovery filename')
    files={}
    for name,path in sorted(paths.items()):
        path=Path(path);before=path.stat()
        if path.is_symlink() or before.st_nlink!=1:raise ValueError('Linked recovery input')
        with path.open('rb') as stream:files[name]=_capture(stream,store)
        after=path.stat()
        if (before.st_ino,before.st_size,before.st_mtime_ns)!=(after.st_ino,after.st_size,after.st_mtime_ns):
            raise ValueError('Recovery input changed while captured')
    return _pack(files,metadata)

def manifest_from_blob(blob):
    try:
        with zipfile.ZipFile(io.BytesIO(blob)) as archive:
            if archive.namelist()!=['workspace.json'] or archive.getinfo('workspace.json').file_size>16*1024*1024:
                raise ValueError('Shared recovery archive member set/size mismatch')
            def closed(pairs):
                result={}
                for key,value in pairs:
                    if key in result:raise ValueError('Duplicate recovery manifest key')
                    result[key]=value
                return result
            manifest=json.loads(archive.read('workspace.json'),object_pairs_hook=closed)
        if (set(manifest)!={'schema','metadata','files'} or manifest['schema']!=SCHEMA
                or not isinstance(manifest['metadata'],dict) or not isinstance(manifest['files'],dict)
                or not manifest['files'] or set(manifest['files'])-NAMES):raise ValueError('Shared recovery manifest shape mismatch')
        for item in manifest['files'].values():
            if set(item)!={'sha256','byte_length','blocks'}:raise ValueError('Shared file descriptor mismatch')
            length=item['byte_length'];parts=item['blocks']
            if type(length) is not int or not 0<=length<=64*1024**3 or not isinstance(parts,list) or len(parts)!=(length+BLOCK-1)//BLOCK:
                raise ValueError('Shared file length/block count mismatch')
            for part in [item,*parts]:
                sha=part.get('sha256')
                if not isinstance(sha,str) or len(sha)!=64 or any(ch not in '0123456789abcdef' for ch in sha):raise ValueError('Invalid recovery hash')
            for n,part in enumerate(parts):
                if set(part)!={'sha256','byte_length'} or type(part['byte_length']) is not int or part['byte_length']!=min(BLOCK,length-n*BLOCK):
                    raise ValueError('Invalid recovery block length')
        return manifest
    except (zipfile.BadZipFile,KeyError,TypeError,AttributeError,json.JSONDecodeError) as exc:raise ValueError('Invalid shared recovery archive') from exc

def iter_file(item,store):
    digest=hashlib.sha256();size=0
    for part in item['blocks']:
        value=_decode(store.get(_ref(part['sha256'])),part['sha256'],part['byte_length'])
        digest.update(value);size+=len(value);yield value
    if size!=item['byte_length'] or digest.hexdigest()!=item['sha256']:raise ValueError('Assembled recovery file hash/length mismatch')

def inspect_shared(blob,store):
    if store is None:raise ValueError('Shared recovery store required')
    manifest=manifest_from_blob(blob)
    for item in manifest['files'].values():
        for _ in iter_file(item,store):pass
    return manifest

def restore_shared(blob,target,store):
    if store is None:raise ValueError('Shared recovery store required')
    manifest=manifest_from_blob(blob);root=Path(target).absolute()
    if root.is_symlink() or root.is_junction() or (root.exists() and any(root.iterdir())):raise ValueError('Recovery target must be a fresh unlinked workspace')
    root.mkdir(parents=True,exist_ok=True);paths={}
    for name,item in sorted(manifest['files'].items()):
        path=root/name
        with path.open('xb') as stream:
            for block in iter_file(item,store):stream.write(block)
            stream.flush();os.fsync(stream.fileno())
        paths[name]=path
    return {'metadata':manifest['metadata'],'files':paths,'manifest':manifest}
