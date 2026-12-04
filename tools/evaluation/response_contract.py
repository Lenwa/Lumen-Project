"""Select public final messages and validate bounded research actions.

Callers supply events isolated to one completed turn. Shape validation confers no
execution authority; the calling experiment still enforces tools and budgets.
"""
import json


OUTPUT_SCHEMA = {
    'type': 'object',
    'properties': {
        'action': {'type': 'string', 'enum': ['search', 'read', 'final']},
        'query': {'type': ['string', 'null'], 'maxLength': 500,
                  'description': 'Search only; at most 20 words and 500 UTF-8 bytes. Otherwise null.'},
        'id': {'type': ['string', 'null'], 'maxLength': 500,
               'description': 'Read only; nonblank source ID. Otherwise null.'},
        'answer': {'type': ['string', 'null'],
                   'description': 'Final only; nonblank answer. Otherwise null.'},
    },
    'required': ['action', 'query', 'id', 'answer'],
    'additionalProperties': False,
}


def final_message(events, *, thread_id, turn_id):
    """Return one final and separate commentary; reject ambiguous/incomplete turns.

    Legacy unphased messages are refused. Deltas are not final messages. Interrupted
    or errored turns cannot authorize an action even if an item completed earlier.
    No private reasoning is requested, inspected or returned.
    """
    if not isinstance(events, list) or not all(isinstance(x, str) and x for x in (thread_id, turn_id)):
        raise ValueError('Public event list and exact thread/turn binding required')
    finals, commentary, completions = [], [], 0
    for event in events:
        if not isinstance(event, dict):
            raise ValueError('Public events must be objects')
        params = event.get('params', {})
        if not isinstance(params, dict):
            raise ValueError('Public event parameters must be objects')
        item = params.get('item', {})
        if event.get('method') == 'turn/completed':
            turn = params.get('turn', {})
            if (not isinstance(turn, dict) or params.get('threadId') != thread_id
                    or turn.get('id') != turn_id or turn.get('status') != 'completed'
                    or turn.get('error') is not None):
                raise ValueError('Mismatched or unsuccessful completed turn')
            completions += 1
        elif event.get('method') == 'item/completed' and isinstance(item, dict) and item.get('type') == 'agentMessage':
            if params.get('threadId') != thread_id or params.get('turnId') != turn_id:
                raise ValueError('Agent message belongs to another thread or turn')
            if not isinstance(item.get('text'), str):
                raise ValueError('Agent message requires text')
            phase = item.get('phase')
            if phase == 'commentary':
                commentary.append(item['text'])
            elif phase == 'final_answer':
                finals.append(item)
            else:
                raise ValueError('Unknown or unphased agent message')
    if completions != 1 or len(finals) != 1:
        raise ValueError('Exactly one completed turn and one final_answer required')
    return dict(text=finals[0]['text'], commentary=commentary, message_id=finals[0].get('id'),
                thread_id=thread_id, turn_id=turn_id, phase='final_answer')


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError('Duplicate JSON field: '+key)
        result[key] = value
    return result


def _nonfinite(value):
    raise ValueError('Non-finite JSON number: '+value)


def parse_action(text):
    """Accept minimal or native-schema shape; never repair prose or join objects."""
    if not isinstance(text, str):
        raise ValueError('Action must be JSON text')
    value = json.loads(text, object_pairs_hook=_pairs, parse_constant=_nonfinite)
    if not isinstance(value, dict) or set(value)-{'action', 'query', 'id', 'answer'}:
        raise ValueError('Unknown action fields or non-object action')
    action = value.get('action')
    if action not in ('search', 'read', 'final'):
        raise ValueError('Action must be search, read or final')
    field = {'search': 'query', 'read': 'id', 'final': 'answer'}[action]
    active = value.get(field)
    if not isinstance(active, str) or (action != 'search' and not active.strip()):
        raise ValueError('Missing or invalid active action field: '+field)
    if any(value.get(key) is not None for key in {'query', 'id', 'answer'}-{field}):
        raise ValueError('Inactive action fields must be null or absent')
    if action == 'search' and (len(active.encode('utf-8')) > 500 or len(active.split()) > 20):
        raise ValueError('Search requires a short subject query: at most 20 words and 500 UTF-8 bytes')
    if action == 'read' and len(active.encode('utf-8')) > 500:
        raise ValueError('Source ID exceeds its bound')
    return {'action': action, field: active}
