"""Readable, lossless HISTORY field presentation; original envelopes stay sealed."""
import json

VERSION = 'lumen-research-4'
LEGACY_VERSION = 'lumen-research-1'


def history_body(payload):
    if not isinstance(payload, dict):
        return {}
    body = payload.get('body', payload)
    return body if isinstance(body, dict) else {}


def history_text(data, payload):
    body = history_body(payload)
    history = body.get('history_record')
    if not isinstance(history, dict):
        # Unrecognized envelopes are still readable, without repeating binary custody.
        value = {k: v for k, v in data.items() if k not in ('exact_bytes', 'payload_json')}
        if payload is not None:
            value['payload'] = payload
        return json.dumps(value, ensure_ascii=False, indent=2)
    fields = history.get('fields')
    ordered = dict(history)
    if isinstance(fields, dict):
        lead = ('Observation', 'Prior_State', 'New_State', 'Reason_or_Evidence',
                'Current_Rationale', 'Origin', 'Evidence_Basis', 'Current_Attribution',
                'User_Contribution', 'Assistant_Contribution', 'Joint_Development_or_Endorsement',
                'Change', 'Description', 'Confidence_or_Status', 'Confidence',
                'Competing_Explanations_or_Confounds', 'Status_Notes', 'Provenance')
        ordered['fields'] = {k: fields[k] for k in (*lead, *sorted(fields)) if k in fields}
    ordered = {k: ordered[k] for k in ('record_type', 'summary', 'fields', *sorted(ordered)) if k in ordered}
    header = {'event_id': data.get('event_id'), 'sequence': data.get('sequence_no'),
              'candidate_id': body.get('candidate_id'), 'recorded_at_admission': data.get('recorded_at'),
              'occurred_at': data.get('occurred_at')}
    text = json.dumps(header, ensure_ascii=False) + '\n' + json.dumps(ordered, ensure_ascii=False, indent=2)
    if isinstance(body.get('evidence_coverage'), dict):
        text += '\nDECLARED EVIDENCE COVERAGE (historical assessment; not independently reverified)\n'
        text += json.dumps(body['evidence_coverage'], ensure_ascii=False, indent=2)
    return text
