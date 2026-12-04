"""Bounded presentation and exact reopening of this run's public action claims."""
import json
import re
from .journal import encoded, digest

SCHEMA = 'LUMEN-ACTION-HISTORY-1'
MAX_ACTIONS = 8
MAX_BYTES = 32768
QUALIFICATION = 'Exact retained public reasoner claims; not primary evidence, permission or independent corroboration.'


def presentation(db, run_id, answers):
    count = db.execute("SELECT count(*) FROM journal_entry WHERE kind='ACTION_ACCEPTED'").fetchone()[0]
    last = db.execute("SELECT sequence,hash FROM journal_entry WHERE kind='ACTION_ACCEPTED' ORDER BY sequence DESC LIMIT 1").fetchone()
    ref = dict(schema=SCHEMA, run_id=run_id, count=count,
               through_sequence=last[0] if last else 0, through_hash=last[1] if last else '0'*64)
    recent = []
    for (payload,) in db.execute("SELECT payload FROM journal_entry WHERE kind='ACTION_ACCEPTED' ORDER BY sequence DESC LIMIT ?", (MAX_ACTIONS,)):
        action = json.loads(payload)
        request = db.execute('SELECT request FROM operation WHERE id=?', (action['operation'],)).fetchone()
        packet_id = json.loads(request[0])['packet_id']
        binding = db.execute('SELECT binding FROM context_packet WHERE id=?', (packet_id,)).fetchone()
        action['reasoner_view_vector_id'] = json.loads(binding[0])['view_vector_id']
        if len(encoded([action, *recent]).encode('utf-8')) > MAX_BYTES:
            break  # Keep a contiguous recent suffix; the exact prefix remains reopenable.
        recent.insert(0, action)
    pending = {a['question_id'] for a in answers}
    questions = []
    if pending:
        for (payload,) in db.execute("SELECT payload FROM journal_entry WHERE kind='ACTION_ACCEPTED' ORDER BY sequence"):
            action = json.loads(payload)
            if action['operation'] in pending and action['action']['kind'] == 'ASK_USER':
                questions.append(dict(question_id=action['operation'], question=action['action']['question'], attribution='REASONER_CLAIM'))
    return recent, ref, questions


def read_history(journal, ref, offset, entry_offset):
    keys = {'schema','run_id','count','through_sequence','through_hash'}
    if (not isinstance(ref, dict) or set(ref) != keys or ref['schema'] != SCHEMA or ref['run_id'] != journal.binding.run_id
            or type(ref['count']) is not int or ref['count'] < 0
            or type(ref['through_sequence']) is not int or ref['through_sequence'] < 0
            or not isinstance(ref['through_hash'], str) or not re.fullmatch('[a-f0-9]{64}', ref['through_hash'])
            or type(offset) is not int or not 0 <= offset <= ref['count']
            or type(entry_offset) is not int or entry_offset < 0):
        raise ValueError('ACTION_HISTORY_REFERENCE')
    journal.verify()
    with journal.connection() as db:
        count = db.execute("SELECT count(*) FROM journal_entry WHERE kind='ACTION_ACCEPTED' AND sequence<=?", (ref['through_sequence'],)).fetchone()[0]
        last = db.execute("SELECT sequence,hash FROM journal_entry WHERE kind='ACTION_ACCEPTED' AND sequence<=? ORDER BY sequence DESC LIMIT 1", (ref['through_sequence'],)).fetchone()
        if count != ref['count'] or (tuple(last) if last else (0,'0'*64)) != (ref['through_sequence'],ref['through_hash']):
            raise ValueError('ACTION_HISTORY_PREFIX_MISMATCH')
        rows = list(db.execute("SELECT sequence,hash,payload FROM journal_entry WHERE kind='ACTION_ACCEPTED' AND sequence<=? ORDER BY sequence LIMIT ? OFFSET ?", (ref['through_sequence'],MAX_ACTIONS,offset)))
    if (not rows and entry_offset) or (rows and entry_offset >= len(rows[0][2])):
        raise ValueError('ACTION_HISTORY_OFFSET')
    entries = []
    position = offset
    def result(cursor):
        return {'prior_reasoner_claim':dict(history_ref=ref, entries=entries, next_cursor=cursor,
                   complete=cursor is None, qualification=QUALIFICATION)}
    # The entire serialized reply fits the same configured source-content budget.
    limit = journal.policy.content_bytes
    for sequence, hash_value, payload in rows:
        start = entry_offset if position == offset else 0
        low, high = start, len(payload)
        item = dict(index=position,sequence=sequence,hash=hash_value,payload_sha256=digest(payload.encode('utf-8')),
                    entry_offset=start,total_characters=len(payload),text='',complete=False)
        entries.append(item)
        def set_end(end):
            item.update(text=payload[start:end],complete=end==len(payload))
            cursor = ({'offset':position+1,'entry_offset':0} if position+1<ref['count'] else None) if item['complete'] else {'offset':position,'entry_offset':end}
            return cursor
        while low < high:
            mid = (low+high+1)//2
            if len(encoded(result(set_end(mid))).encode('utf-8')) <= limit:low=mid
            else:high=mid-1
        cursor = set_end(low)
        if low == start:
            entries.pop()
            if not entries:raise ValueError('ACTION_HISTORY_CONTENT_LIMIT')
            return result({'offset':position,'entry_offset':start})
        if low < len(payload):return result(cursor)
        position += 1
        if position == ref['count']:return result(None)
    value = result({'offset':position,'entry_offset':0} if position < ref['count'] else None)
    if len(encoded(value).encode('utf-8')) > limit:raise ValueError('ACTION_HISTORY_CONTENT_LIMIT')
    return value
