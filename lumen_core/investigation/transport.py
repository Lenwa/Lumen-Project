"""Manual export/readback/observation/capture; never sends a model request."""
import json
from .journal import encoded, plain, digest, semantic_payload
from .paths import open_checked


class ManualTransport:
    def __init__(self,journal):
        self.journal=journal

    def export(self,packet,path):
        self.journal.store_packet(packet)
        with open_checked(path,mode='xb',roots=self.journal.config.approved_roots) as file:
            file.file.write(packet.input_bytes)
        self.journal.event('PACKET_EXPORTED',{'packet':packet.packet_id,'sha256':digest(packet.input_bytes)})
        return {'packet_id':packet.packet_id,'sha256':digest(packet.input_bytes),'delivery_observed':False}

    def reserve(self,operation_id,packet,readback,surface_id):
        return self.journal.reserve_model(operation_id,packet,readback,surface_id)

    def observe_delivery(self,operation_id,evidence,author):
        self.journal.verify()
        if not isinstance(evidence,bytes) or not evidence or not author.strip():
            raise ValueError('Exact observation evidence and author required')
        with self.journal.connection(True) as db:
            row=db.execute("SELECT * FROM operation WHERE id=? AND kind='MODEL'",(operation_id,)).fetchone()
            if row is None:
                raise ValueError('Unknown invocation')
            request=json.loads(row['request'])
            packet=db.execute('SELECT * FROM context_packet WHERE id=?',(request['packet_id'],)).fetchone()
            if packet is None or packet['sha256']!=request['sha256']:
                raise ValueError('Packet custody mismatch')
            content=[]
            for result in db.execute("SELECT result FROM operation WHERE kind='READ' AND state='COMMITTED'"):
                for record in json.loads(result[0])['records']:
                    if record.get('text') and encoded(record).encode() in packet['input']:
                        content.append(record['ref'])
            exposures=[{'ref':ref,'role':'CONTENT' if ref in content else 'ADDRESS'} for ref in json.loads(packet['spans'])]
            payload={'operation':operation_id,'author':author,'evidence_base64':__import__('base64').b64encode(evidence).decode(),'exposures':exposures}
            prior=db.execute("SELECT payload FROM journal_entry WHERE kind='DELIVERY_OBSERVED' ORDER BY sequence").fetchall()
            for old in prior:
                p=semantic_payload(old[0])
                if p['operation']==operation_id:
                    if p!=payload:
                        raise ValueError('Delivery observation conflict')
                    return self.journal._checkpoint(db)
            if row['state'] not in ('RESERVED','CAPTURED','CAPTURE_LIMIT'):
                raise ValueError('Invocation cannot be observed in current state')
            seq=self.journal._event(db,'DELIVERY_OBSERVED',payload)
            for n,exposure in enumerate(exposures):
                db.execute('INSERT INTO observation VALUES(?,?,?,?,?)',(operation_id+':'+str(n),operation_id,encoded(exposure['ref']),seq,exposure['role']))
            if row['state']=='RESERVED':
                db.execute("UPDATE operation SET state='DELIVERED' WHERE id=?",(operation_id,))
            return self.journal._checkpoint(db)

    def capture(self,operation_id,raw):
        return self.journal.capture_raw(operation_id,raw)
