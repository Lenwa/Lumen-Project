"""Opt-in compact delivery over existing verified Workspace reads."""
import re
from . import workspace_reference_projection as reference_view

OPTIONS = {'view', 'if_revision', 'if_sha256', 'body_offset', 'body_limit'} | reference_view.OPTIONS
METADATA = {'authority', 'store_id', 'note_id', 'entry_id', 'revision_no', 'content_sha256',
            'title', 'note_type', 'status', 'recorded_at', 'created_at', 'deleted_at',
            'result', 'reason', 'corrects_entry_id', 'restorable', 'created_by', 'edited_by', 'author'}


def validate(args):
    if not OPTIONS.intersection(args):
        return False
    operation = args.get('operation')
    view = args.get('view', 'content')
    if view not in ('metadata', 'content', 'references'):
        raise ValueError('Read view must be metadata, content or references')
    for key in ('if_revision', 'revision'):
        if key in args and (type(args[key]) is not int or args[key] < 1):
            raise ValueError(key+' must be a positive integer')
    if view == 'references':
        reference_view.validate(args)
        return True
    if reference_view.OPTIONS.intersection(args):
        raise ValueError('Reference page options require view=references')
    if operation == 'search':
        if view != 'metadata' or OPTIONS.intersection(args)-{'view'}:
            raise ValueError('Search supports only view=metadata')
        return True
    if operation != 'get':
        raise ValueError('Read options require get or metadata search')
    if view == 'metadata' and OPTIONS.intersection(args)-{'view'}:
        raise ValueError('Metadata view cannot include content or conditional options')
    if 'if_sha256' in args and (not isinstance(args['if_sha256'],str)
                               or not re.fullmatch('[0-9a-f]{64}',args['if_sha256'])):
        raise ValueError('if_sha256 must be a lowercase SHA-256 digest')
    offset, limit = args.get('body_offset',0), args.get('body_limit',8000)
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 32000:
        raise ValueError('Body offset must be nonnegative and limit must be 1–32000 characters')
    if args.get('collection') == 'journal':
        if {'if_revision','if_sha256','revision'}.intersection(args):
            raise ValueError('Journal entries are immutable; revision conditions apply to notes and scratchpads')
    elif offset and 'revision' not in args:
        raise ValueError('Continuing a note body requires its exact revision')
    return True


def _metadata(record):
    result = {key:value for key,value in record.items() if key in METADATA}
    if isinstance(record.get('body'),str):
        result['body_characters'] = len(record['body'])
    if isinstance(record.get('references'), list):
        result['reference_count'] = len(record['references'])
    result['view'] = 'metadata'
    return result


def project(value, args):
    if args.get('operation') == 'search':
        key = 'entries' if args['collection'] == 'journal' else 'notes'
        return dict(value, **{key:[_metadata(record) for record in value.get(key,[])]}, view='metadata')
    result = _metadata(value)
    if args.get('view') == 'references':
        return reference_view.project(value, args, result)
    if args.get('view') == 'metadata' or not isinstance(value.get('body'),str):
        return result
    conditions = [value.get('revision_no') == args['if_revision']] if 'if_revision' in args else []
    if 'if_sha256' in args:
        conditions.append(value.get('content_sha256') == args['if_sha256'])
    if conditions and all(conditions):
        return dict(result, result='NOT_MODIFIED')
    offset, limit = args.get('body_offset',0), args.get('body_limit',8000)
    body = value['body']
    if offset > len(body):
        raise ValueError('Body offset exceeds this revision length')
    end = min(len(body),offset+limit)
    continuation = None
    if end < len(body):
        continuation = {key:item for key,item in args.items() if key not in OPTIONS}
        continuation.update(view='content',body_offset=end,body_limit=limit)
        if args['collection'] != 'journal':
            continuation['revision'] = value['revision_no']
    return dict(result, view='content', body=body[offset:end], body_offset=offset,
                returned_characters=end-offset, truncated=end < len(body), continuation=continuation)
