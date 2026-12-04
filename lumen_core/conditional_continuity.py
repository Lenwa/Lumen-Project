"""Source-quoted conditions on existing claims, never a policy or truth score."""
import copy

SCHEMA = 'LUMEN-CONDITIONAL-CONTINUATION-1'
FIELDS = ('rationale', 'applies_when', 'reopen_when')


def validate(item, collection):
    if 'continuation' not in item:
        return
    if collection != 'claims':
        raise ValueError('CONTINUATION_CLAIM_REQUIRED')
    value = item['continuation']
    if value is None:
        if item['operation'] == 'add':
            raise ValueError('CONTINUATION_RETIREMENT_REQUIRES_REVISION')
        return
    from .continuity_contract import canonical
    if (not isinstance(value, dict) or value.get('schema') != SCHEMA
            or set(value) - {'schema', *FIELDS} or not (set(value) & set(FIELDS))
            or len(canonical(value).encode('utf-8')) > 4000):
        raise ValueError('CONTINUATION_SHAPE')
    for field in FIELDS:
        if field not in value:
            continue
        clauses = value[field]
        if not isinstance(clauses, list) or not 1 <= len(clauses) <= 3:
            raise ValueError('CONTINUATION_CLAUSES')
        for clause in clauses:
            if not isinstance(clause, dict) or set(clause) != {'quote', 'source_ref'}:
                raise ValueError('CONTINUATION_CLAUSE')
            quote = clause['quote']
            if (not isinstance(quote, str) or not quote.strip() or len(quote.encode('utf-8')) > 600
                    or quote not in item['statement'] or clause['source_ref'] not in item['source_refs']
                    or not isinstance(clause['source_ref'],dict) or clause['source_ref'].get('kind')!='PUBLIC_MESSAGE'):
                raise ValueError('CONTINUATION_SUPPORT')


def bind_draft(item, delta, prior, passages, support):
    """Only host-known supported passages can supply condition source addresses."""
    check_revision(item, prior)
    if 'continuation' not in item:
        return
    value = item['continuation']
    if value is None:
        delta['continuation'] = None
        validate(delta, item['collection'])
        return
    if not isinstance(value, dict) or not value or set(value) - set(FIELDS):
        raise ValueError('CONTINUATION_SHAPE')
    bound = {'schema': SCHEMA}
    for field, clauses in value.items():
        if not isinstance(clauses, list) or not 1 <= len(clauses) <= 3:
            raise ValueError('CONTINUATION_CLAUSES')
        bound[field] = []
        for clause in clauses:
            if not isinstance(clause, dict) or set(clause) != {'passage_id', 'quote'}:
                raise ValueError('CONTINUATION_CLAUSE')
            ident, quote = clause['passage_id'], clause['quote']
            if (not isinstance(ident, str) or ident not in passages or not isinstance(quote, str)
                    or not quote.strip() or not any(s['passage_id'] == ident and quote in s['quote'] for s in support)):
                raise ValueError('CONTINUATION_SUPPORT')
            bound[field].append({'quote': quote, 'source_ref': copy.deepcopy(passages[ident]['ref'])})
    delta['continuation'] = bound
    validate(delta, item['collection'])


def check_revision(item, prior):
    if prior and prior.get('continuation') is not None and 'continuation' not in item:
        raise ValueError('CONTINUATION_EXPLICIT_REVISION_REQUIRED')


def context_text(item):
    """Whole claim with typed source quotes; selection budgets this entire view."""
    from .continuity_contract import canonical
    text = item['statement']
    if 'continuation' not in item:
        return text
    if item['continuation'] is None:
        return text + '\nContinuation conditions explicitly not retained in this revision; earlier note remains history.'
    return text + '\nAttributed condition metadata (source quotes, not verified applicability or permission):\n' + canonical(item['continuation'])
