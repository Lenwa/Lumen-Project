"""Retire only provably unexecuted wrong-scope SEARCH captures."""
import json
from .journal import encoded,digest,semantic_payload
from .response_custody import parse_captured_action


def rejection_receipt(db,config,operation_id):
    op=db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'",(operation_id,)).fetchone()
    if op is None or op['state'] not in ('CAPTURED','REJECTED') or op['raw'] is None:
        raise ValueError('Scope rejection requires a captured, unaccepted model action')
    action=parse_captured_action(db,op)
    if action.kind!='SEARCH' or action.scope==config.scope:
        raise ValueError('Only a mismatched SEARCH scope can be retired')
    try:scope_bytes=action.scope.encode('utf-8')
    except UnicodeError:raise ValueError('Malformed non-UTF8 scope is not eligible for automatic rejection') from None
    read_id=operation_id+':read'
    if db.execute('SELECT 1 FROM operation WHERE id=?',(read_id,)).fetchone():
        raise ValueError('Read custody prevents automatic scope rejection')
    if db.execute("SELECT 1 FROM journal_entry WHERE kind IN ('READ_RESERVED','READ_COMMITTED') AND json_extract(payload,'$.id')=?",(read_id,)).fetchone():
        raise ValueError('Read receipt prevents automatic scope rejection')
    if db.execute("SELECT 1 FROM journal_entry WHERE (kind='ACTION_ACCEPTED' AND json_extract(payload,'$.operation')=?) OR (kind='RESEARCH_TOOL_REPLY' AND json_extract(payload,'$.key')=?)",(operation_id,operation_id)).fetchone():
        raise ValueError('Committed action custody prevents automatic scope rejection')
    request=json.loads(op['request'])
    packet=db.execute('SELECT binding,input,sha256 FROM context_packet WHERE id=?',(request['packet_id'],)).fetchone()
    if packet is None or packet['sha256']!=request['sha256'] or digest(packet['input'])!=packet['sha256'] or digest(op['raw'])!=op['raw_sha256']:
        raise ValueError('Scope rejection invocation custody mismatch')
    reservation=db.execute("SELECT payload FROM journal_entry WHERE kind='MODEL_RESERVED' AND json_extract(payload,'$.id')=? ORDER BY sequence LIMIT 1",(operation_id,)).fetchone()
    if reservation is None or json.loads(reservation[0])['request_sha256']!=digest(op['request'].encode()):
        raise ValueError('Scope rejection reservation custody mismatch')
    capture=db.execute("SELECT payload FROM journal_entry WHERE kind='CAPTURED' AND json_extract(payload,'$.id')=? ORDER BY sequence DESC LIMIT 1",(operation_id,)).fetchone()
    if capture is None or json.loads(capture[0])['sha256']!=op['raw_sha256']:
        raise ValueError('Scope rejection byte receipt mismatch')
    binding=json.loads(packet['binding'])
    if binding['run_id']!=config.run_id or binding['task_sha256']!=db.execute('SELECT task_sha256 FROM run').fetchone()[0]:
        raise ValueError('Scope rejection task binding mismatch')
    return dict(schema='SEARCH-SCOPE-REJECTION-1',operation_id=operation_id,
        reason='SEARCH_SCOPE_MISMATCH',classification='CONTROLLER_PRE_READ_REJECTION',
        expected_scope=config.scope,supplied_scope=action.scope[:160],supplied_scope_truncated=len(action.scope)>160,
        supplied_scope_sha256=digest(scope_bytes),raw_sha256=op['raw_sha256'],request_sha256=digest(op['request'].encode()),
        packet_id=request['packet_id'],packet_sha256=packet['sha256'],view_vector_id=binding['view_vector_id'],
        task_sha256=binding['task_sha256'],read_reserved=False,original_capture_preserved=True)


def verify_rejections(db,config):
    receipts={}
    for row in db.execute("SELECT payload FROM journal_entry WHERE kind='ACTION_SCOPE_REJECTED' ORDER BY sequence"):
        payload=semantic_payload(row[0]);ident=payload.get('operation_id')
        if ident in receipts or payload!=rejection_receipt(db,config,ident):
            raise ValueError('Scope rejection differs from immutable custody receipt')
        receipts[ident]=payload
    rejected={row[0] for row in db.execute("SELECT id FROM operation WHERE state='REJECTED'")}
    if rejected!=set(receipts):raise ValueError('Rejected state lacks a matching scope receipt')
    return list(receipts.values())


def recover_unexecuted_scope(journal):
    with journal.connection() as db:
        pending=[dict(row) for row in db.execute("SELECT * FROM operation WHERE kind='MODEL' AND state='CAPTURED' ORDER BY reservation")]
    for op in pending:
        with journal.connection() as db:
            try:
                action=parse_captured_action(db,op)
                if action.kind=='SEARCH':action.scope.encode('utf-8')
            except (ValueError,TypeError,UnicodeError,RecursionError):continue
            if action.kind!='SEARCH' or action.scope==journal.config.scope:continue
            # A reserved read is uncertain, even if its scope was wrong. Never
            # convert it into a definitive rejection or refund its charges.
            if db.execute('SELECT 1 FROM operation WHERE id=?',(op['id']+':read',)).fetchone():continue
            payload=rejection_receipt(db,journal.config,op['id'])
        with journal.connection(True) as db:
            if payload!=rejection_receipt(db,journal.config,op['id']):
                raise ValueError('Scope rejection custody changed')
            journal._event(db,'ACTION_SCOPE_REJECTED',payload)
            changed=db.execute("UPDATE operation SET state='REJECTED' WHERE id=? AND state='CAPTURED'",(op['id'],)).rowcount
            if changed!=1:raise ValueError('Scope rejection state changed before commit')


def last_rejection(journal):
    with journal.connection() as db:
        row=db.execute("SELECT payload FROM journal_entry WHERE kind='ACTION_SCOPE_REJECTED' ORDER BY sequence DESC LIMIT 1").fetchone()
    return {'last_action_rejection':semantic_payload(row[0])} if row else {}
