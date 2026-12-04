"""Bounded strict JSON and its exact bytes, scoped to one verification stage."""
from __future__ import annotations
from dataclasses import dataclass
import hashlib,json,math,os
from pathlib import Path

def file_identity(stat):
    return (stat.st_dev,stat.st_ino,stat.st_size,stat.st_mtime_ns,stat.st_ctime_ns)

def parse_json_bytes(raw,limit=2*1024*1024):
    if len(raw)>limit:raise ValueError('METHOD_INPUT_BOUND')
    def pairs(items):
        value={}
        for key,item in items:
            if key in value:raise ValueError('METHOD_DUPLICATE_KEY')
            value[key]=item
        return value
    def finite(text):
        value=float(text)
        if not math.isfinite(value):raise ValueError('METHOD_NONFINITE')
        return value
    return json.loads(raw.decode('utf-8-sig'),object_pairs_hook=pairs,parse_float=finite,
                      parse_constant=lambda _:(_ for _ in ()).throw(ValueError('METHOD_NONFINITE')))

@dataclass(frozen=True)
class JsonSnapshot:
    raw: bytes
    value: object
    raw_sha256: str
    identity: tuple

def read_json_snapshot(path,limit=2*1024*1024):
    path=Path(path)
    # Check every existing component before resolving, including Windows junctions.
    for part in (path,*path.parents):
        if part.is_symlink() or (hasattr(part,'is_junction') and part.is_junction()):raise ValueError('METHOD_PATH_ALIAS')
    before=path.stat()
    if before.st_size>limit:raise ValueError('METHOD_INPUT_BOUND')
    with path.open('rb') as stream:
        opened=os.fstat(stream.fileno())
        raw=stream.read(limit+1)
        closed=os.fstat(stream.fileno())
    identity=file_identity(before)
    # On Windows path.stat and fstat expose different ctime meanings after an
    # atomic rename. Compare ctime within each observation domain, and compare
    # device/inode/size/mtime across the path and open descriptor.
    if (file_identity(path.stat())!=identity or file_identity(closed)!=file_identity(opened)
            or file_identity(opened)[:4]!=identity[:4] or len(raw)!=before.st_size):
        raise ValueError('METHOD_CHANGED_DURING_READ')
    return JsonSnapshot(raw,parse_json_bytes(raw,limit),hashlib.sha256(raw).hexdigest(),identity)
