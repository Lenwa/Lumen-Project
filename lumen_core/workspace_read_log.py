"""Bounded, metadata-only reader for the existing Workspace tunnel log."""
import json
import math
import os
from pathlib import Path

MAX_LOG_BYTES = 5_000_000


def _open_log(path):
    if os.name != 'nt':
        return path.open('rb')
    # Read access only, while permitting the single writer to append or rotate.
    # The ordinary Windows Python open route does not share delete/rename access.
    import ctypes
    from ctypes import wintypes
    import msvcrt
    api = ctypes.WinDLL('kernel32', use_last_error=True)
    api.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                               wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    api.CreateFileW.restype = wintypes.HANDLE
    api.CloseHandle.argtypes = [wintypes.HANDLE]
    api.CloseHandle.restype = wintypes.BOOL
    handle = api.CreateFileW(str(path), 0x80000000, 0x00000007, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        descriptor = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except BaseException:
        api.CloseHandle(handle)
        raise
    try:
        return os.fdopen(descriptor, 'rb')
    except BaseException:
        os.close(descriptor)
        raise


def _event(raw):
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeError, RecursionError):
        return None
    if not isinstance(value, dict) or value.get('event') != 'workspace_read':
        return None
    elapsed = value.get('elapsed_ms')
    try:
        valid_elapsed = type(elapsed) in (int, float) and math.isfinite(elapsed) and elapsed >= 0
    except OverflowError:
        valid_elapsed = False
    if (not isinstance(value.get('timestamp'), str)
            or value.get('operation') not in ('get', 'search', 'unknown')
            or value.get('collection') not in ('journal', 'note', 'scratchpad', 'unknown')
            or type(value.get('body_characters')) is not int or value['body_characters'] < 0
            or not valid_elapsed
            or not isinstance(value.get('records'), list)):
        return None
    records = []
    for item in value['records']:
        if not isinstance(item, dict) or not isinstance(item.get('record_id'), str):
            continue
        record = {'record_id': item['record_id']}
        if type(item.get('revision')) is int and item['revision'] >= 1:
            record['revision'] = item['revision']
        records.append(record)
    result = {key: value[key] for key in
              ('event', 'timestamp', 'operation', 'collection', 'body_characters', 'elapsed_ms')}
    result.update(records=records, caller='unknown')
    if type(value.get('truncated')) is bool:
        result['truncated'] = value['truncated']
    return result


def read_log(path, *, limit=20):
    if type(limit) is not int or not 20 <= limit <= 50:
        raise ValueError('Log limit must be an integer from 20 through 50')
    entries = []
    scan_limited = False
    path = Path(path)
    for generation in range(4):
        source = path if generation == 0 else Path(str(path) + '.' + str(generation))
        try:
            with _open_log(source) as stream:
                size = stream.seek(0, 2)
                start = max(0, size - MAX_LOG_BYTES)
                stream.seek(start)
                raw = stream.read(MAX_LOG_BYTES)
        except FileNotFoundError:
            continue
        except OSError:
            raise ValueError('Workspace read log unavailable') from None
        scan_limited |= start > 0
        lines = raw.split(b'\n')
        # Ignore both a cut first line and an unfinished writer's last line.
        if start:
            lines = lines[1:]
        lines = lines[:-1]
        for line in reversed(lines):
            event = _event(line)
            if event is not None:
                entries.append(event)
                if len(entries) > limit:
                    return dict(entries=entries[:limit], limit=limit, has_more=True,
                                scan_limited=scan_limited, metric='body_characters')
    return dict(entries=entries, limit=limit, has_more=False,
                scan_limited=scan_limited, metric='body_characters')
