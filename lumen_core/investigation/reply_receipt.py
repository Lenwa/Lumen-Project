"""Address acknowledgement for last_result outside an immutable packet.

The exact captured target proves address awareness, never content exposure.
The receipt binds the original tool reply, packet and raw action without
changing their bytes or widening the packet's delivery observation.
"""
import json
from .contracts import parse_action, ArtifactRef
from .journal import encoded,digest,plain


def addresses(result):
    refs=[]
    for record in result['records']:
        refs.append(record['ref'])
        refs.extend(record.get('offered_refs',[]))
        for relation in record.get('relations',[]):
            refs.extend(relation[k] for k in ('source','target','origin') if isinstance(relation.get(k),dict))
    for relation in result['relations']:
        refs.extend(relation[k] for k in ('source','target','origin') if isinstance(relation.get(k),dict))
    return refs


def receipt(db,operation,ref,*,reply_sequence=None):
    op=db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'",(operation,)).fetchone()
    if op is None or op['raw'] is None:
        raise ValueError('Reply acknowledgement requires captured invocation')
    from .response_custody import parse_captured_action
    action=parse_captured_action(db,op)
    return _address_receipt(db,op,action,ref,reply_sequence=reply_sequence)


def prospective_receipt(journal,operation,raw):
    """Validate a proposed address without recording capture or exposure."""
    with journal.connection() as db:
        op=db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'",(operation,)).fetchone()
        if op is None or op['raw'] is not None or op['state'] not in ('RESERVED','DELIVERED'):
            raise ValueError('Prospective acknowledgement requires uncaptured invocation')
        action=parse_action(raw,max_bytes=journal.policy.raw_response_bytes)
        proposed=dict(op);proposed['raw_sha256']=digest(raw)
        return _address_receipt(db,proposed,action,plain(action.target))


def _address_receipt(db,op,action,ref,*,reply_sequence=None):
    operation=op['id']
    if action.kind not in ('INSPECT','SEARCH') or not isinstance(action.target,ArtifactRef) or plain(action.target)!=ref:
        raise ValueError('Acknowledged address differs from captured target')
    request=json.loads(op['request'])
    packet=db.execute('SELECT sha256,binding FROM context_packet WHERE id=?',(request['packet_id'],)).fetchone()
    if packet is None or packet[0]!=request['sha256']:
        raise ValueError('Acknowledged packet custody mismatch')
    rows=db.execute("SELECT sequence,payload FROM journal_entry WHERE kind='RESEARCH_TOOL_REPLY' ORDER BY sequence")
    for row in rows:
        if reply_sequence is not None and row['sequence']!=reply_sequence: continue
        value=json.loads(row['payload'])
        reply=value['reply']
        same_packet=(reply.get('operation_id')==operation and reply.get('packet_id')==request['packet_id']
                     and reply.get('packet_sha256')==packet[0])
        continuity={}
        if not same_packet:
            # A result address may outlive its next packet. The current exact
            # target acknowledges only that address, never the source content.
            source=db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'",(reply.get('operation_id'),)).fetchone()
            if source is None or source['reservation']>=op['reservation']: continue
            source_request=json.loads(source['request'])
            source_packet=db.execute('SELECT sha256,binding FROM context_packet WHERE id=?',(source_request['packet_id'],)).fetchone()
            if (source_packet is None or source_packet[0]!=source_request['sha256']
                    or reply.get('packet_id')!=source_request['packet_id']
                    or reply.get('packet_sha256')!=source_packet[0]): continue
            original,current=json.loads(source_packet[1]),json.loads(packet[1])
            if any(original[k]!=current[k] for k in ('run_id','task_id','task_sha256')): continue
            reserved=next((r['sequence'] for r in db.execute("SELECT sequence,payload FROM journal_entry WHERE kind='MODEL_RESERVED'")
                           if json.loads(r['payload'])['id']==operation),None)
            if reserved is None or row['sequence']>=reserved: continue
            delivery=next((r for r in db.execute("SELECT sequence,payload FROM journal_entry WHERE kind='DELIVERY_OBSERVED' ORDER BY sequence")
                           if json.loads(r['payload']).get('operation')==source['id']
                           and reserved is not None and r['sequence']<reserved),None)
            if delivery is None: continue
            continuity={'source_operation':source['id'],'source_packet_id':source_request['packet_id'],
                        'source_packet_sha256':source_packet[0],'source_delivery_sequence':delivery['sequence'],
                        'source_delivery_sha256':digest(delivery['payload'].encode())}
        result=reply.get('last_result')
        read=db.execute("SELECT result FROM operation WHERE id=? AND kind='READ' AND state='COMMITTED'",(value['key']+':read',)).fetchone()
        if not result or read is None or json.loads(read[0])!=result or ref not in addresses(result): continue
        return {'operation':operation,'author':'CALLER_EXACT_ADDRESS_ACK','role':'ADDRESS','ref':ref,
                'reply_sequence':row['sequence'],'reply_sha256':digest(row['payload'].encode()),
                'packet_id':request['packet_id'],'packet_sha256':packet[0],'raw_sha256':op['raw_sha256'],**continuity}
    raise ValueError('Exact address not returned with acknowledged packet')


def acknowledge(journal,operation):
    op=journal.get_operation(operation)
    action=parse_action(op['raw'],max_bytes=journal.policy.raw_response_bytes)
    if action.kind not in ('INSPECT','SEARCH') or not isinstance(action.target,ArtifactRef): return
    if action.target in journal.delivered_refs(): return
    with journal.connection(True) as db:
        try:
            payload=receipt(db,operation,plain(action.target))
        except ValueError:
            return  # Normal route guard still rejects unacknowledged addresses.
        seq=journal._event(db,'REPLY_ADDRESS_ACKNOWLEDGED',payload)
        db.execute('INSERT INTO observation VALUES(?,?,?,?,?)',
            (operation+':reply-address',operation,encoded(payload['ref']),seq,'ADDRESS'))
