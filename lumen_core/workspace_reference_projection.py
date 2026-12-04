"""Whole, exact references paged separately from note bodies. No store writes."""
import json

OPTIONS = {'reference_offset', 'reference_limit', 'reference_bytes'}
QUALIFICATION = 'STRUCTURAL_REFERENCE_NOT_SEMANTIC_SUPPORT'
MAX_BYTES = 32768


def validate(args):
    if args.get('operation') != 'get' or args.get('collection') not in ('note', 'scratchpad'):
        raise ValueError('Reference view requires a note or scratchpad get')
    if {'body_offset', 'body_limit', 'if_revision', 'if_sha256'}.intersection(args):
        raise ValueError('Reference view cannot include body or conditional options')
    offset = args.get('reference_offset', 0)
    limit = args.get('reference_limit', 5)
    budget = args.get('reference_bytes', 4096)
    if type(offset) is not int or offset < 0:
        raise ValueError('Reference offset must be a nonnegative integer')
    if type(limit) is not int or not 1 <= limit <= 20:
        raise ValueError('Reference limit must be 1–20 items')
    if type(budget) is not int or not 512 <= budget <= MAX_BYTES:
        raise ValueError('Reference budget must be 512–32768 UTF-8 JSON array bytes')
    if offset and 'revision' not in args:
        raise ValueError('Continuing references requires their exact revision')


def byte_size(value):
    return len(json.dumps(value, ensure_ascii=False, allow_nan=False,
                          separators=(',', ':')).encode('utf-8'))


def project(value, args, metadata):
    if value.get('result') != 'OK' or not isinstance(value.get('references'), list):
        return dict(metadata, view='references')
    refs = value['references']
    offset, limit = args.get('reference_offset', 0), args.get('reference_limit', 5)
    budget = args.get('reference_bytes', 4096)
    if offset > len(refs):
        raise ValueError('Reference offset exceeds this revision count')
    page = []
    for ref in refs[offset:offset+limit]:
        if byte_size(page+[ref]) > budget:
            break
        page.append(ref)
    end = offset+len(page)
    truncated = end < len(refs)
    blocked = truncated and not page
    continuation = None
    if truncated and not blocked:
        continuation = {key: item for key, item in args.items()
                        if key in ('collection', 'operation', 'identifier', 'include_deleted')}
        continuation.update(view='references', revision=value['revision_no'],
                            reference_offset=end, reference_limit=limit, reference_bytes=budget)
    result = dict(metadata, view='references', references=page, reference_count=len(refs),
                  reference_offset=offset, returned_references=len(page),
                  reference_bytes_used=byte_size(page), reference_budget=budget,
                  reference_qualification=QUALIFICATION, reference_budget_blocked=blocked,
                  truncated=truncated, continuation=continuation)
    if blocked:
        result['next_reference_bytes_required'] = byte_size([refs[offset]])
        result['reference_item_exceeds_maximum'] = result['next_reference_bytes_required'] > MAX_BYTES
    return result
