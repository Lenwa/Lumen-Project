"""Exact public native rows and body-free descriptors, shared by index/readers.

Envelope inspection skips JSON values without decoding their strings. Only a
positively classified public message is decoded as message content.
"""
import hashlib
import json
import re
from .native_source import open_source

# Native image envelopes can dwarf their public text. Bound the envelope
# separately; only original public text is returned, never image payloads.
MAX_RECORD_BYTES = 64 * 1024 * 1024
MAX_MESSAGE_BYTES = 65536
MAX_PUBLIC_BYTES = 65536
MAX_MESSAGES = 16
_STRING_RUN = re.compile(rb'[^"\\\x00-\x1f]+')
_NUMBER = re.compile(rb'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?')
_PREFIX = re.compile(rb'^\s*\{\s*(?:"timestamp"\s*:\s*"[^"\r\n]*"\s*,\s*)?(?:"ordinal"\s*:\s*[0-9]+\s*,\s*)?"type"\s*:\s*"([^"\\]+)"\s*,\s*"payload"\s*:\s*')
_PRIVATE = {'reasoning', 'function_call', 'function_call_output', 'custom_tool_call', 'custom_tool_call_output', 'agent_message', 'configuration_update', 'additional_tools'}
_OUTER_PRIVATE = {'token_usage_record', 'world_state', 'inter_agent_communication_metadata'}


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _space(raw, offset):
    while offset < len(raw) and raw[offset] in b' \t\r\n':
        offset += 1
    return offset


def _string_end(raw, offset):
    offset += 1
    while offset < len(raw):
        # Scan ordinary bytes in C; large image strings must not incur a
        # Python iteration per byte. Escapes and controls retain exact checks.
        run = _STRING_RUN.match(raw, offset)
        if run:
            offset = run.end()
            if offset == len(raw): break
        char = raw[offset]
        if char == 34:
            return offset + 1
        if char < 32:
            raise ValueError('NATIVE_JSON_STRING')
        if char == 92:
            offset += 1
            if offset >= len(raw) or raw[offset] not in b'"\\/bfnrtu':
                raise ValueError('NATIVE_JSON_ESCAPE')
            if raw[offset] == 117:
                if len(raw[offset + 1:offset + 5]) != 4 or not all(c in b'0123456789abcdefABCDEF' for c in raw[offset + 1:offset + 5]):
                    raise ValueError('NATIVE_JSON_ESCAPE')
                offset += 4
        offset += 1
    raise ValueError('NATIVE_JSON_INCOMPLETE')


def _value_end(raw, offset, depth=0):
    if depth > 64:
        raise ValueError('NATIVE_JSON_DEPTH')
    offset = _space(raw, offset)
    if offset >= len(raw):
        raise ValueError('NATIVE_JSON_INCOMPLETE')
    char = raw[offset]
    if char == 34:
        return _string_end(raw, offset)
    if char == 123:
        return _fields(raw, offset, depth + 1, collect=False)[1]
    if char == 91:
        offset = _space(raw, offset + 1)
        if offset < len(raw) and raw[offset] == 93:
            return offset + 1
        while True:
            offset = _space(raw, _value_end(raw, offset, depth + 1))
            if offset < len(raw) and raw[offset] == 93:
                return offset + 1
            if offset >= len(raw) or raw[offset] != 44:
                raise ValueError('NATIVE_JSON_ARRAY')
            offset = _space(raw, offset + 1)
    for literal in (b'true', b'false', b'null'):
        if raw.startswith(literal, offset):
            return offset + len(literal)
    match = _NUMBER.match(raw, offset)
    if match:
        return match.end()
    raise ValueError('NATIVE_JSON_VALUE')


def _fields(raw, offset, depth=0, collect=True):
    if offset >= len(raw) or raw[offset] != 123:
        raise ValueError('NATIVE_JSON_OBJECT')
    fields = {}
    offset = _space(raw, offset + 1)
    if offset < len(raw) and raw[offset] == 125:
        return fields, offset + 1
    while True:
        if offset >= len(raw) or raw[offset] != 34:
            raise ValueError('NATIVE_JSON_KEY')
        stop = _string_end(raw, offset)
        if stop - offset > 512:
            raise ValueError('NATIVE_JSON_KEY_BOUND')
        # Decode keys only, never the strings in an unselected payload value.
        key = json.loads(raw[offset:stop]) if collect else None
        offset = _space(raw, stop)
        if offset >= len(raw) or raw[offset] != 58:
            raise ValueError('NATIVE_JSON_COLON')
        begin = _space(raw, offset + 1)
        stop = _value_end(raw, begin, depth + 1)
        if collect:
            if key in fields:
                raise ValueError('NATIVE_JSON_DUPLICATE_KEY')
            fields[key] = (begin, stop)
        offset = _space(raw, stop)
        if offset < len(raw) and raw[offset] == 125:
            return fields, offset + 1
        if offset >= len(raw) or raw[offset] != 44:
            raise ValueError('NATIVE_JSON_OBJECT')
        offset = _space(raw, offset + 1)


def _metadata(raw, fields, key):
    span = fields.get(key)
    if span is None:
        return None
    value = raw[span[0]:span[1]]
    if len(value) > 2048:
        raise ValueError('NATIVE_METADATA_BOUND')
    result = json.loads(value)
    if result is not None and not isinstance(result, str):
        raise ValueError('NATIVE_METADATA_TYPE')
    return result


def inspect_record(raw):
    """Inspect a complete bounded envelope; private payload strings stay opaque."""
    fields, stop = _fields(raw, _space(raw, 0))
    if _space(raw, stop) != len(raw):
        raise ValueError('NATIVE_JSON_TRAILING')
    kind = _metadata(raw, fields, 'type')
    payload = fields.get('payload')
    if payload is None:
        raise ValueError('NATIVE_PAYLOAD_REQUIRED')
    contents, _ = _fields(raw, payload[0])
    sub = _metadata(raw, contents, 'type')
    if kind == 'event_msg':
        if sub in ('task_started', 'task_complete'):
            turn = _metadata(raw, contents, 'turn_id')
            if not isinstance(turn, str) or not 0 < len(turn) <= 160:
                raise ValueError('NATIVE_TURN_ID')
            return {'kind': sub, 'turn_id': turn, 'timestamp': _metadata(raw, fields, 'timestamp')}
        return {'kind': 'private'}
    if kind == 'turn_context':
        return {'kind': 'context', 'turn_id': _metadata(raw, contents, 'turn_id')}
    if kind == 'realtime_item':
        if sub in ('realtime_session_closed', 'bem_item_promoted'):
            return {'kind': 'private'}
        if sub == 'transcript_segment':
            role = _metadata(raw, contents, 'role')
            if role not in ('user', 'assistant'):
                raise ValueError('NATIVE_REALTIME_ROLE_UNKNOWN')
            text = json.loads(raw)['payload'].get('text')
            if not isinstance(text, str):
                raise ValueError('NATIVE_PUBLIC_CONTENT')
            if not text.strip(): return {'kind': 'private'}
            return {'kind': 'public', 'role': role, 'text': text, 'native_id': _metadata(raw, contents, 'id')}
        raise ValueError('NATIVE_REALTIME_KIND_UNKNOWN')
    if kind == 'response_item':
        if sub != 'message':
            if sub in _PRIVATE:
                return {'kind': 'private'}
            raise ValueError('NATIVE_RESPONSE_KIND_UNKNOWN')
        role = _metadata(raw, contents, 'role')
        phase = _metadata(raw, contents, 'phase')
        channel = _metadata(raw, contents, 'channel')
        if role != 'user' and not (role == 'assistant' and (phase in ('final', 'final_answer') or channel == 'final')):
            return {'kind': 'private'}
        # This is the sole full-payload decode: an original public message.
        record = json.loads(raw)
        content = record['payload'].get('content', [])
        if not isinstance(content, list) or any(not isinstance(p, dict) for p in content):
            raise ValueError('NATIVE_PUBLIC_CONTENT')
        parts = [p.get('text', '') for p in content if p.get('type') in ('input_text', 'output_text', 'text')]
        if any(not isinstance(text, str) for text in parts):
            raise ValueError('NATIVE_PUBLIC_CONTENT')
        text = '\n'.join(parts)
        if not text.strip() or text.lstrip().startswith(('<environment_context>', '<permissions instructions>', '<collaboration_mode>')):
            return {'kind': 'private'}
        return {'kind': 'public', 'role': role, 'text': text, 'native_id': _metadata(raw, contents, 'id')}
    if kind in _OUTER_PRIVATE or kind in ('compacted', 'session_meta'):
        return {'kind': 'private'}
    raise ValueError('NATIVE_RECORD_KIND_UNKNOWN')


def skippable_prefix(raw):
    """Only positively identified native private envelopes may span scan ticks."""
    match = _PREFIX.match(raw[:4096])
    if not match:
        return False
    kind = match[1].decode('ascii', errors='ignore')
    if kind in _OUTER_PRIVATE or kind == 'compacted':
        return True
    if kind not in ('response_item','event_msg'):
        return False
    payload = raw[match.end():4096]
    sub = re.match(rb'^\s*\{\s*"type"\s*:\s*"([^"\\]+)"\s*[,}]', payload)
    if not sub:return False
    subtype=sub[1].decode('ascii', errors='ignore')
    # App item notifications duplicate native content, sometimes in very large
    # envelopes. Original public sources remain response_item messages; these
    # event types are neither task_started nor task_complete.
    return subtype in (_PRIVATE if kind=='response_item' else {'item_started','item_completed'})


def descriptor(record, raw, begin, end, turn):
    return {'message_start_byte': begin, 'message_end_byte': end, 'message_row_sha256': sha(raw),
            'message_sha256': sha(record['text'].encode()), 'role': record['role'],
            'message_id': record['native_id'] or f"{turn}/{record['role']}/bytes-{begin}"}


def window_read_bytes(window):
    rows = window.get('messages', [])
    if not isinstance(rows, list) or len(rows) > MAX_MESSAGES:
        raise ValueError('NATIVE_PUBLIC_POINTER_BOUND')
    # Charge exact delimiter lengths, not two maximum-size image envelopes.
    total = 0
    for start, end in ((window.get('turn_start_byte'), window.get('start_end_byte')),
                       (window.get('completion_start_byte'), window.get('turn_end_byte'))):
        if type(start) is not int or type(end) is not int or not 0 <= start < end or end - start > MAX_RECORD_BYTES:
            raise ValueError('NATIVE_PUBLIC_POINTER_BOUND')
        total += end - start + 1  # possible preceding newline alignment read
    for row in rows:
        start, end = row.get('message_start_byte'), row.get('message_end_byte')
        if type(start) is not int or type(end) is not int or not 0 < end - start <= MAX_RECORD_BYTES:
            raise ValueError('NATIVE_PUBLIC_POINTER_BOUND')
        total += end - start + 1
    return total


def _read_row(stream, begin, end, source_end, *, adjacent_end=None):
    if type(begin) is not int or type(end) is not int or not 0 <= begin < end <= source_end or end - begin > MAX_RECORD_BYTES:
        raise ValueError('NATIVE_PUBLIC_ROW_BOUND')
    if begin and begin != adjacent_end:
        stream.seek(begin - 1)
        if stream.read(1) != b'\n':
            raise ValueError('NATIVE_PUBLIC_ROW_ALIGNMENT')
    stream.seek(begin)
    raw = stream.read(end - begin)
    if not raw.endswith(b'\n') or b'\n' in raw[:-1]:
        raise ValueError('NATIVE_PUBLIC_ROW_ALIGNMENT')
    return raw


def read_window(path, window, *, chat_id, source_host_id, transcript_path):
    """Reopen exact markers/rows without expanding a physical tool-heavy turn."""
    if window.get('gaps'):
        raise ValueError('NATIVE_PUBLIC_WINDOW_PARTIAL')
    window_read_bytes(window)
    start, end = window.get('turn_start_byte'), window.get('turn_end_byte')
    first_end, last_start = window.get('start_end_byte'), window.get('completion_start_byte')
    turn = window.get('turn_id')
    records = []
    with open_source(path) as stream:
        source_end = stream.seek(0, 2)
        first = _read_row(stream, start, first_end, source_end)
        # Retain only bounded candidate row bytes. No public payload is decoded
        # until the completion delimiter is verified, but decoding stays forward.
        previous = first_end
        candidates = []
        for pointer in window['messages']:
            begin, stop = pointer.get('message_start_byte'), pointer.get('message_end_byte')
            if type(begin) is not int or type(stop) is not int or not previous <= begin < stop <= last_start:
                raise ValueError('NATIVE_PUBLIC_ROW_OUTSIDE_TURN')
            candidates.append(_read_row(stream, begin, stop, source_end, adjacent_end=previous))
            previous = stop
        last = _read_row(stream, last_start, end, source_end, adjacent_end=previous)
        opened, completed = inspect_record(first), inspect_record(last)
        if (opened.get('kind') != 'task_started' or completed.get('kind') != 'task_complete'
                or opened.get('turn_id') != turn or completed.get('turn_id') != turn
                or sha(first) != window.get('turn_start_sha256') or sha(last) != window.get('turn_end_sha256')
                or completed.get('timestamp') != window.get('timestamp')):
            raise ValueError('NATIVE_PUBLIC_DELIMITER_MISMATCH')
        total = 0
        for pointer, raw in zip(window['messages'], candidates):
            begin, stop = pointer.get('message_start_byte'), pointer.get('message_end_byte')
            public = inspect_record(raw)
            if public.get('kind') != 'public' or descriptor(public, raw, begin, stop, turn) != pointer:
                raise ValueError('NATIVE_PUBLIC_ROW_MISMATCH')
            size = len(public['text'].encode())
            total += size
            if size > MAX_MESSAGE_BYTES or total > MAX_PUBLIC_BYTES:
                raise ValueError('NATIVE_PUBLIC_TEXT_BOUND')
            ref = {'kind': 'PUBLIC_MESSAGE', 'chat_id': chat_id, 'source_host_id': source_host_id,
                   'transcript_path': transcript_path, 'turn_id': turn, **pointer,
                   'turn_start_byte': start, 'turn_end_byte': end, 'start_end_byte': first_end,
                   'completion_start_byte': last_start, 'turn_start_sha256': sha(first),
                   'turn_end_sha256': sha(last), 'completion_timestamp': completed.get('timestamp')}
            records.append({'text': public['text'], 'complete': True, 'ref': ref})
    return records


def read_reference(path, ref, *, chat_id, source_host_id, transcript_path):
    pointer = {k: ref.get(k) for k in ('message_start_byte', 'message_end_byte', 'message_row_sha256', 'message_sha256', 'role', 'message_id')}
    window = {k: ref.get(k) for k in ('turn_id', 'turn_start_byte', 'turn_end_byte', 'start_end_byte', 'completion_start_byte', 'turn_start_sha256', 'turn_end_sha256')}
    window.update(messages=[pointer], timestamp=ref.get('completion_timestamp'), gaps=[])
    result = read_window(path, window, chat_id=chat_id, source_host_id=source_host_id, transcript_path=transcript_path)
    if len(result) != 1 or result[0]['ref'] != ref:
        raise ValueError('NATIVE_PUBLIC_REFERENCE_MISMATCH')
    return result
