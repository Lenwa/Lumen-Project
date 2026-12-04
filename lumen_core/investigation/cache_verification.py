"""Brief publication reuse plus trusted hashes of every row used as evidence.

Hashes are captured in the same pass that matches the immutable publication.
Discovery completeness is not certified by row checks. Native custody remains
separate and runs on every connection under the existing writer reservation.
"""
from collections import OrderedDict
import hashlib
import json
import os
import sys
from threading import Lock
import time
from .journal import encoded

_VERIFIED=OrderedDict()
_LOCK=Lock()
_TTL_SECONDS=300
_MAX_CACHES=16
_MAX_HASH_BYTES=64*1024*1024


class RowChecksums:
    """Bounded trusted metadata; never retain record text or source copies."""
    def __init__(self):
        self.rows={}
        self.alias_counts={}
        self.bytes=0

    def _charge(self,key,value):
        # Actual object sizes plus a conservative mapping allocation allowance.
        self.bytes+=sys.getsizeof(key)+sys.getsizeof(value)+128
        if self.bytes>_MAX_HASH_BYTES:
            raise ValueError('INDEX_LIMIT: verification hash metadata exceeds limit')

    @staticmethod
    def _alias_key(generation,alias):
        return hashlib.sha256(encoded([generation,alias]).encode('utf-8')).digest()

    def add(self,table,row,payload):
        entries=self.rows.setdefault(table,{})
        key=row[0]
        checksum=hashlib.sha256(payload).digest()
        if key in entries:
            raise ValueError('INDEX_CORRUPT: duplicate row identity')
        self._charge(key,checksum)
        entries[key]=checksum
        if table=='search_document':
            aliases=json.loads(row[2]).get('identity_aliases',[])
            # Count each document once, as the existing SQL EXISTS lookup does.
            for alias in set(a for a in aliases if isinstance(a,str)):
                alias_key=self._alias_key(row[1],alias)
                if alias_key not in self.alias_counts:
                    self._charge(alias_key,0)
                self.alias_counts[alias_key]=self.alias_counts.get(alias_key,0)+1

    def alias_count(self,generation,alias):
        return self.alias_counts.get(self._alias_key(generation,alias),0)

    def check(self,table,row):
        expected=self.rows.get(table,{}).get(row[0])
        actual=hashlib.sha256(encoded({'table':table,'row':list(row)}).encode('utf-8')).digest()
        if expected is None or expected!=actual:
            raise ValueError('INDEX_CORRUPT: evidence row differs from verified publication')


def checked_documents(rows,checksums,*,fts=False):
    if checksums is None:
        raise ValueError('INDEX_CORRUPT: evidence row verification unavailable')
    for row in rows:
        checksums.check('search_document',row[:4])
        if fts:
            checksums.check('search_fts',row[4:6])
        yield (row[2],)


def checked_relations(rows,checksums):
    if checksums is None:
        raise ValueError('INDEX_CORRUPT: relation row verification unavailable')
    for row in rows:
        checksums.check('relation_projection',row)
        yield row[2:]


def verification_token(journal,publication):
    path=journal.directory/'search-cache.db'
    def metadata():
        value=path.stat()
        return (value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,value.st_ctime_ns)
    before=metadata()
    with path.open('rb') as stream:
        header=stream.read(100)
    if len(header)!=100 or before!=metadata():
        raise ValueError('INDEX_CORRUPT: cache changed while sampling verification token')
    return (os.path.normcase(str(path.absolute())),journal._native_identity,
            publication['vector'],publication['generation'],publication.get('projection_sha256'),
            before,header)


def verified_checksums(token):
    with _LOCK:
        saved=_VERIFIED.get(token[0])
        if saved is None or saved[0]!=token or time.monotonic()>=saved[1]:
            _VERIFIED.pop(token[0],None)
            return None
        _VERIFIED.move_to_end(token[0])
        return saved[2]


def is_verified(token):
    return verified_checksums(token) is not None


def remember_verified(token,checked_at,checksums):
    with _LOCK:
        _VERIFIED[token[0]]=(token,checked_at+_TTL_SECONDS,checksums)
        _VERIFIED.move_to_end(token[0])
        while len(_VERIFIED)>_MAX_CACHES or sum(saved[2].bytes for saved in _VERIFIED.values())>_MAX_HASH_BYTES:
            _VERIFIED.popitem(last=False)


def forget_verified(journal):
    with _LOCK:
        _VERIFIED.pop(os.path.normcase(str((journal.directory/'search-cache.db').absolute())),None)
