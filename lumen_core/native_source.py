"""Verified native locations and bounded logical-byte access to original sources.

Relocation never changes a saved source binding. Missing native paths may follow
one exact current native metadata row; callers still verify the embedded session
digest and public row hashes. Compressed bytes are streamed, never materialized
as a second transcript or persisted in the derived index.
"""
from contextlib import closing
import io
import os
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

CHUNK_BYTES = 65536
MAX_COMPRESSED_BYTES = 32 * 1024 * 1024
MAX_LOGICAL_BYTES = 32 * 1024 * 1024
MAX_DECODE_BYTES = 128 * 1024 * 1024
MAX_DECODE_SECONDS = 5
MAX_FRAME_BLOCKS = 65536


def checked_path(path):
    path = Path(path)
    if (not path.is_absolute() or path.is_symlink()
            or os.path.normcase(str(path.absolute())) != os.path.normcase(str(path.resolve()))):
        raise ValueError('NATIVE_SOURCE_PATH_ALIAS')
    return path


def _metadata_path(value):
    # Native SQLite metadata may use Windows' extended local-drive spelling.
    # Remove only that documented prefix, then perform ordinary alias checks.
    if isinstance(value, str) and value.startswith('\\\\?\\'):
        value = value[4:]
    if not isinstance(value, str) or not value:
        raise ValueError('NATIVE_LOCATION_METADATA_PATH')
    return checked_path(value)


def resolve_source_path(registry, chat, source):
    """Resolve a missing registered path using exact read-only native metadata."""
    original = checked_path(source['transcript_path'])
    original_exists=original.is_file()
    if original_exists and original.suffix!='.zst':
        return original
    native_home = checked_path(Path(os.environ.get('CODEX_HOME', Path.home() / '.codex')).absolute())
    sessions, archive = (checked_path(native_home / name) for name in ('sessions', 'archived_sessions'))
    configured = registry.get('hub_policy', {}).get('session_root')
    if configured and checked_path(configured) != sessions:
        if original_exists:return original  # Existing custom-store binding; relocation is unavailable.
        raise ValueError('NATIVE_LOCATION_SESSION_ROOT_MISMATCH')
    if not any(original.is_relative_to(root) for root in (sessions, archive)):
        raise ValueError('NATIVE_LOCATION_OUTSIDE_SESSION_ROOT')
    database = checked_path(native_home / 'state_5.sqlite')
    # Do not use immutable=1: it can omit committed WAL relocations. Failure to
    # obtain current read-only metadata is an explicit source gap.
    try:
        with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True, timeout=0.25)) as db:
            rows = db.execute('SELECT id, rollout_path, cwd, source FROM threads WHERE id=? LIMIT 2', (chat,)).fetchall()
    except sqlite3.Error as error:
        if original_exists:return original  # Offline metadata does not erase a verified bound original.
        raise ValueError('NATIVE_LOCATION_METADATA_UNAVAILABLE') from error
    if not rows and original_exists:return original
    if len(rows) != 1:
        raise ValueError('NATIVE_LOCATION_METADATA_NOT_UNIQUE')
    identity, location, cwd, origin = rows[0]
    if (identity != chat or _metadata_path(cwd) != checked_path(Path(source.get('cwd',registry['live_root'])).absolute())
            or origin not in ('vscode', 'cli', 'appServer')):
        raise ValueError('NATIVE_LOCATION_METADATA_SCOPE')
    current = _metadata_path(location)
    if not any(current.is_relative_to(root) for root in (sessions, archive)):
        raise ValueError('NATIVE_LOCATION_OUTSIDE_SESSION_ROOT')
    if current.suffix not in ('.jsonl', '.zst') or current.suffix == '.zst' and not current.name.endswith('.jsonl.zst'):
        raise ValueError('NATIVE_LOCATION_FORMAT')
    if current.is_file():
        return current
    if current.suffix == '.jsonl':
        compressed = checked_path(str(current) + '.zst')
        if compressed.is_file():
            return compressed
    raise ValueError('NATIVE_LOCATION_SOURCE_UNAVAILABLE')


def _logical_stat(physical, size):
    return SimpleNamespace(st_dev=physical.st_dev, st_ino=physical.st_ino,
                           st_size=size, st_mtime_ns=physical.st_mtime_ns,
                           compressed_bytes=physical.st_size)


def read_source_header(path, limit=65537):
    """Read one bounded identity line plus metadata from one original handle.

    Large old compressed sources may be enrolled without decompressing their
    histories. Frame content size is an unreviewed baseline, not body validation.
    Ordinary source reads retain all existing structural/byte/time bounds.
    """
    path=checked_path(path)
    if type(limit) is not int or not 1<=limit<=65537:raise ValueError('NATIVE_IDENTITY_READ_BOUND')
    with path.open('rb') as source:
        before=os.fstat(source.fileno())
        if path.suffix!='.zst':return source.readline(limit),before
        try:
            import zstandard
            parameters=zstandard.get_frame_parameters(source.read(18))
            if not 0<=parameters.content_size<=8*1024**3 or parameters.window_size>32*1024**2:
                raise ValueError('NATIVE_IDENTITY_FRAME_LIMIT')
            source.seek(0);started=time.monotonic()
            prefix=io.BytesIO(source.read(256*1024))
            with zstandard.ZstdDecompressor(max_window_size=32*1024**2).stream_reader(
                    prefix,read_size=65536,closefd=False) as decoder:
                with io.BufferedReader(decoder,buffer_size=8192) as reader:
                    raw=reader.readline(limit)
            if time.monotonic()-started>MAX_DECODE_SECONDS:raise ValueError('NATIVE_IDENTITY_DECODE_TIME_LIMIT')
            after=os.fstat(source.fileno())
            if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise ValueError('NATIVE_IDENTITY_CHANGED_DURING_READ')
            return raw,_logical_stat(before,parameters.content_size)
        except ImportError as error:raise ValueError('NATIVE_ZSTANDARD_DEPENDENCY_UNAVAILABLE') from error
        except zstandard.ZstdError as error:raise ValueError('NATIVE_IDENTITY_FRAME_INVALID') from error


class _DecodeBudget(io.RawIOBase):
    """Charge decoder output before buffering, including seek read-ahead."""
    def __init__(self, owner, decoder):
        self.owner, self.decoder = owner, decoder

    def readable(self):
        return True

    def readinto(self, buffer):
        self.owner._time_check()
        remaining = MAX_DECODE_BYTES - self.owner.decoded_bytes
        if remaining <= 0:
            raise ValueError('NATIVE_COMPRESSED_DECODE_BYTE_LIMIT')
        try:
            count = self.decoder.readinto(memoryview(buffer)[:min(len(buffer), CHUNK_BYTES, remaining + 1)])
        except self.owner.zstd.ZstdError as error:
            raise ValueError('NATIVE_COMPRESSED_DECODE_INVALID') from error
        self.owner._time_check()
        self.owner.decoded_bytes += count
        if self.owner.decoded_bytes > MAX_DECODE_BYTES:
            raise ValueError('NATIVE_COMPRESSED_DECODE_BYTE_LIMIT')
        return count

    def close(self):
        self.decoder.close()
        super().close()


class _CompressedStream:
    """Seekable logical offsets with bounded streamed replay, never a body cache."""
    def __init__(self, path):
        try:
            import zstandard
        except ImportError as error:
            raise ValueError('NATIVE_ZSTANDARD_DEPENDENCY_UNAVAILABLE') from error
        self.zstd = zstandard
        self.file = checked_path(path).open('rb')
        self.reader = None
        self.deadline = time.monotonic() + MAX_DECODE_SECONDS
        self.decoded_bytes = 0
        self.position = self.decoded_position = 0
        try:
            physical = os.fstat(self.file.fileno())
            if physical.st_size > MAX_COMPRESSED_BYTES:
                raise ValueError('NATIVE_COMPRESSED_SOURCE_LIMIT')
            header = self.file.read(18)
            parameters = zstandard.get_frame_parameters(header)
            self.size = parameters.content_size
            if not 0 <= self.size <= MAX_LOGICAL_BYTES or parameters.window_size > MAX_LOGICAL_BYTES:
                raise ValueError('NATIVE_COMPRESSED_SOURCE_LIMIT')
            # Validate one complete frame structurally without expanding it.
            # stream_reader alone accepts some truncated checksum trailers.
            self.file.seek(zstandard.frame_header_size(header))
            for _ in range(MAX_FRAME_BLOCKS):
                self._time_check()
                block = self.file.read(3)
                if len(block) != 3:
                    raise ValueError('NATIVE_COMPRESSED_FRAME_INCOMPLETE')
                encoded = int.from_bytes(block, 'little')
                last, kind, size = encoded & 1, (encoded >> 1) & 3, encoded >> 3
                if kind == 3 or size > 128 * 1024:
                    raise ValueError('NATIVE_COMPRESSED_FRAME_INVALID')
                self.file.seek(1 if kind == 1 else size, 1)
                if self.file.tell() > physical.st_size:
                    raise ValueError('NATIVE_COMPRESSED_FRAME_INCOMPLETE')
                if last:
                    if parameters.has_checksum:
                        self.file.seek(4, 1)
                    if self.file.tell() != physical.st_size:
                        raise ValueError('NATIVE_COMPRESSED_FRAME_BOUNDARY')
                    break
            else:
                raise ValueError('NATIVE_COMPRESSED_FRAME_BLOCK_LIMIT')
            self._reset()
        except zstandard.ZstdError as error:
            self.close()
            raise ValueError('NATIVE_COMPRESSED_FRAME_INVALID') from error
        except BaseException:
            self.close()
            raise

    def _time_check(self):
        if time.monotonic() > self.deadline:
            raise ValueError('NATIVE_COMPRESSED_DECODE_TIME_LIMIT')

    def _reset(self):
        if self.reader is not None:
            self.reader.close()
        self.file.seek(0)
        decoder = self.zstd.ZstdDecompressor(
            max_window_size=MAX_LOGICAL_BYTES).stream_reader(
                self.file, read_size=CHUNK_BYTES, closefd=False)
        self.reader = io.BufferedReader(_DecodeBudget(self, decoder), buffer_size=CHUNK_BYTES)
        self.decoded_position = 0

    def _chunk(self, amount, *, line=False):
        self._time_check()
        raw = self.reader.readline(amount) if line else self.reader.read(amount)
        self._time_check()
        self.decoded_position += len(raw)
        return raw

    def _position_reader(self):
        if self.position < self.decoded_position:
            self._reset()
        while self.decoded_position < self.position:
            raw = self._chunk(min(CHUNK_BYTES, self.position - self.decoded_position))
            if not raw:
                raise ValueError('NATIVE_COMPRESSED_DECODE_INCOMPLETE')

    def tell(self):
        return self.position

    def seek(self, offset, whence=0):
        target = offset if whence == 0 else self.position + offset if whence == 1 else self.size + offset if whence == 2 else -1
        if type(target) is not int or not 0 <= target <= self.size:
            raise ValueError('NATIVE_COMPRESSED_SEEK_BOUND')
        self.position = target
        return target

    def read(self, amount=-1):
        if type(amount) is not int or amount < 0:
            raise ValueError('NATIVE_COMPRESSED_READ_BOUND')
        self._position_reader()
        remaining = min(amount, self.size - self.position)
        chunks = []
        while remaining:
            raw = self._chunk(min(CHUNK_BYTES, remaining))
            if not raw:
                raise ValueError('NATIVE_COMPRESSED_DECODE_INCOMPLETE')
            chunks.append(raw)
            remaining -= len(raw)
            self.position += len(raw)
        return b''.join(chunks)

    def readline(self, amount=-1):
        if type(amount) is not int or amount < 0:
            raise ValueError('NATIVE_COMPRESSED_READ_BOUND')
        self._position_reader()
        remaining = min(amount, self.size - self.position)
        chunks = []
        while remaining:
            raw = self._chunk(min(CHUNK_BYTES, remaining), line=True)
            if not raw:
                raise ValueError('NATIVE_COMPRESSED_DECODE_INCOMPLETE')
            chunks.append(raw)
            remaining -= len(raw)
            self.position += len(raw)
            if raw.endswith(b'\n'):
                break
        return b''.join(chunks)

    def source_stat(self):
        return _logical_stat(os.fstat(self.file.fileno()), self.size)

    def close(self):
        if self.reader is not None:
            self.reader.close()
        self.file.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def open_source(path):
    path = checked_path(path)
    return _CompressedStream(path) if path.suffix == '.zst' else path.open('rb')


def stream_stat(stream):
    return stream.source_stat() if isinstance(stream, _CompressedStream) else os.fstat(stream.fileno())


def source_stat(path):
    if Path(path).suffix != '.zst':
        return checked_path(path).stat()
    with open_source(path) as stream:
        return stream_stat(stream)
