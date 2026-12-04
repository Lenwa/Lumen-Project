"""Local-owner recovery of one captured continuation; never global reactivation."""
import json
from .contracts import parse_action
from .journal import encoded,digest,semantic_payload


def recovery_receipt(db,config,operation,author,reason):
    if (not isinstance(author,str) or not author.strip() or not isinstance(reason,str)
            or not reason.strip() or len(reason.encode())>4096):
        raise ValueError('Attributed cursor recovery reason required')
    op=db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'",(operation,)).fetchone()
    if op is None or op['raw'] is None:
        raise ValueError('Cursor recovery requires an exact captured action')
    from .response_custody import parse_captured_action
    action=parse_captured_action(db,op)
    if action.kind not in ('SEARCH','INSPECT') or action.cursor_id is None:
        raise ValueError('Captured action has no continuation cursor')
    row=db.execute('SELECT binding,active FROM cursor WHERE id=?',(action.cursor_id,)).fetchone()
    if row is None or row['active']!=0:
        raise ValueError('Recovery requires a retained inactive cursor')
    cursor=json.loads(row['binding'])
    from .trm import _query
    if (cursor.get('query')!=_query(action) or cursor.get('scope')!=config.scope
            or cursor.get('selection_sha256')!=digest(encoded(config.selection).encode())):
        raise ValueError('Recovery query or scope differs from original cursor')
    origins=[]
    for read in db.execute("SELECT id,result FROM operation WHERE kind='READ' AND state='COMMITTED'"):
        result=json.loads(read['result'])
        if (result.get('cursor_proposal') or {}).get('id')==action.cursor_id:
            if result['cursor_proposal']!=cursor or not all(v['manifest_sha256']==cursor['vector'] for v in result['views']):
                raise ValueError('Retained cursor differs from immutable committed proposal')
            origins.append((read['id'],digest(read['result'].encode())))
    if len(origins)!=1:
        raise ValueError('Original committed cursor proposal unavailable or ambiguous')
    publications=[(r['sequence'],json.loads(r['payload'])) for r in db.execute("SELECT sequence,payload FROM journal_entry WHERE kind IN ('INDEX_PUBLISHED','LIBRARY_BOUND') ORDER BY sequence")]
    publications=[(s,p) for s,p in publications if p['vector']==cursor['vector'] and p['generation']==cursor['generation']]
    if not publications or len({p.get('projection_sha256') for _,p in publications})!=1:
        raise ValueError('Original cursor index publication unavailable or inconsistent')
    sequence,publication=publications[0]
    request=json.loads(op['request'])
    packet=db.execute('SELECT sha256 FROM context_packet WHERE id=?',(request['packet_id'],)).fetchone()
    if packet is None or packet[0]!=request['sha256'] or digest(op['raw'])!=op['raw_sha256']:
        raise ValueError('Recovery invocation custody mismatch')
    return {'channel':'LOCAL_OWNER_CONTROL','author':author,'reason':reason,'operation':operation,
        'read_operation':operation+':read','raw_sha256':op['raw_sha256'],
        'packet_id':request['packet_id'],'packet_sha256':packet[0],
        'cursor_id':action.cursor_id,'cursor_binding_sha256':digest(row['binding'].encode()),
        'source_read':origins[0][0],'source_result_sha256':origins[0][1],
        'source_vector':cursor['vector'],'index_publication_sequence':sequence,
        'generation':cursor['generation'],'projection_sha256':publication['projection_sha256']}


def authorize_recovery(journal,operation,author,reason):
    """Owner-only entry point, deliberately absent from model-facing tools."""
    with journal.writer():
        journal.verify()
        with journal.connection(True) as db:
            payload=recovery_receipt(db,journal.config,operation,author,reason)
            for row in db.execute("SELECT payload FROM journal_entry WHERE kind='CURSOR_RECOVERY_AUTHORIZED'"):
                prior=semantic_payload(row[0])
                if prior['operation']==operation:
                    if prior!=payload: raise ValueError('Cursor recovery approval conflict')
                    return prior
            op=db.execute('SELECT state FROM operation WHERE id=?',(operation,)).fetchone()
            if op[0]!='CAPTURED': raise ValueError('Only the pending captured action can be authorized')
            journal._event(db,'CURSOR_RECOVERY_AUTHORIZED',payload)
        return payload


def validate_recovery_action(journal,request):
    """A recovered read ID belongs to the whole captured action, including why."""
    with journal.connection() as db:
        for row in db.execute("SELECT payload FROM journal_entry WHERE kind='CURSOR_RECOVERY_AUTHORIZED'"):
            payload=semantic_payload(row[0])
            if payload.get('read_operation')!=request.operation_id:
                continue
            expected=recovery_receipt(db,journal.config,payload['operation'],payload['author'],payload['reason'])
            if payload!=expected:
                raise ValueError('Cursor recovery receipt differs from original custody')
            op=db.execute('SELECT * FROM operation WHERE id=?',(payload['operation'],)).fetchone()
            from .response_custody import parse_captured_action
            action=parse_captured_action(db,op)
            if request.action!=action:
                raise ValueError('Recovered read action differs from captured action')


def cursor_binding(journal,cursor_id,operation_id=None):
    with journal.connection() as db:
        row=db.execute('SELECT binding,active FROM cursor WHERE id=?',(cursor_id,)).fetchone()
        if row is None: raise ValueError('Unknown or expired cursor')
        if row['active']: return json.loads(row['binding'])
        for event in db.execute("SELECT payload FROM journal_entry WHERE kind='CURSOR_RECOVERY_AUTHORIZED'"):
            payload=semantic_payload(event[0])
            if payload.get('read_operation')==operation_id and payload.get('cursor_id')==cursor_id:
                expected=recovery_receipt(db,journal.config,payload['operation'],payload['author'],payload['reason'])
                if payload!=expected: raise ValueError('Cursor recovery receipt differs from original custody')
                return json.loads(row['binding'])
    raise ValueError('Unknown or expired cursor')


def verify_recoveries(db,config):
    for row in db.execute("SELECT payload FROM journal_entry WHERE kind='CURSOR_RECOVERY_AUTHORIZED'"):
        payload=semantic_payload(row[0])
        expected=recovery_receipt(db,config,payload['operation'],payload['author'],payload['reason'])
        if payload!=expected:
            raise ValueError('Cursor recovery receipt differs from original custody')
