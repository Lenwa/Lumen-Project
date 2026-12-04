"""Parse retained captures under their recorded capacity, not a later limit."""
import json
from .contracts import parse_action


def parse_captured_action(db, operation):
    """Preserve historical custody across later attributed capacity changes.

    The capture event and preceding policy event are already part of the
    verified Journal chain. A larger current limit cannot legalize an earlier
    oversized capture; a smaller current limit cannot erase valid old custody.
    """
    capture=db.execute("SELECT sequence FROM journal_entry WHERE kind IN ('CAPTURED','CAPTURE_LIMIT') "
        "AND json_extract(payload,'$.id')=? ORDER BY sequence DESC LIMIT 1",(operation['id'],)).fetchone()
    if capture is None:
        raise ValueError('Captured action has no byte-custody receipt')
    revised=db.execute("SELECT payload FROM journal_entry WHERE kind='POLICY_REVISED' "
        'AND sequence<? ORDER BY sequence DESC LIMIT 1',(capture[0],)).fetchone()
    policy=(json.loads(revised[0])['policy'] if revised else
            json.loads(db.execute('SELECT config FROM run').fetchone()[0])['policy'])
    return parse_action(operation['raw'],max_bytes=policy['raw_response_bytes'])
