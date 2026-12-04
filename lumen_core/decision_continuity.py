"""Typed source-era decision context inside existing lifecycle claims.

These validators preserve links; no stored stage supplies execution authority.
"""
import copy

SCHEMA = 'LUMEN-DECISION-THREAD-1'
STATES = {'PROPOSED','ACCEPTED','DECLINED','MODIFIED','DEFERRED','IN_PROGRESS',
          'COMPLETED','WITHDRAWN','SUPERSEDED','UNCLEAR'}
HUMAN_RESPONSE = {'ACCEPTED','DECLINED','MODIFIED','DEFERRED','WITHDRAWN','UNCLEAR'}
TERMINAL = {'DECLINED','COMPLETED','WITHDRAWN','SUPERSEDED'}


def validate(item, collection='claims'):
    from .continuity_contract import _ref, _shape, _text
    if 'decision' not in item:return
    decision=item['decision']
    if collection!='claims' or item.get('kind')!='decision':raise ValueError('DECISION_CLAIM_KIND')
    _shape(decision,('schema','title','state','proposal_ref','response_ref'))
    if decision['schema']!=SCHEMA or decision['state'] not in STATES:raise ValueError('DECISION_SCHEMA_STATE')
    _text(decision['title'],'decision title',240)
    state=decision['state'];root=decision['proposal_ref'];response=decision['response_ref']
    if root is not None:
        _shape(root,('note_ref','item_id'));_ref(root['note_ref'])
        if root['note_ref']['kind']!='NOTE' or root['item_id']!=item['item_id']:raise ValueError('DECISION_EXACT_ROOT')
    if item['operation']=='add':
        if state not in ('PROPOSED','UNCLEAR') or root is not None:raise ValueError('DECISION_INITIAL_STATE')
    elif state not in ('PROPOSED','UNCLEAR') and root is None:raise ValueError('DECISION_ROOT_REQUIRED')
    if state in HUMAN_RESPONSE and response is None:raise ValueError('DECISION_USER_RESPONSE_REQUIRED')
    if state=='PROPOSED' and response is not None:raise ValueError('DECISION_PROPOSAL_IS_NOT_RESPONSE')
    if response is not None:
        _ref(response)
        if response.get('kind')!='PUBLIC_MESSAGE' or response.get('role')!='user' or response not in item['source_refs']:
            raise ValueError('DECISION_CURRENT_OUTER_USER_REQUIRED')
    if state in TERMINAL and item['operation']!='close':raise ValueError('DECISION_TERMINAL_MUST_CLOSE')
    if item['operation']=='close' and state not in TERMINAL|{'UNCLEAR'}:raise ValueError('DECISION_CLOSE_STATE')
    if not item['source_refs']:raise ValueError('DECISION_SOURCES_REQUIRED')


def root_refs(item):
    root=item.get('decision',{}).get('proposal_ref')
    return [root['note_ref']] if root else []


def check_lineage(node, nodes, canonical):
    """Check exact roots against already materialized same-subject item nodes."""
    previous=node.get('previous_ref');parent=None
    if previous:parent=nodes.get((canonical(previous['note_ref']),previous['item_id']))
    if parent and 'decision' in parent and 'decision' not in node:raise ValueError('DECISION_METADATA_DROPPED')
    if 'decision' not in node:return
    root=node['decision']['proposal_ref']
    if parent and 'decision' in parent:
        expected=parent['decision']['proposal_ref']
        if expected is None and parent['decision']['state']=='PROPOSED':expected=parent['item_ref']
        if root!=expected:raise ValueError('DECISION_ROOT_CHANGED')
    if root is not None:
        original=nodes.get((canonical(root['note_ref']),root['item_id']))
        if (not original or original.get('kind')!='decision' or 'decision' not in original
                or original['decision']['state']!='PROPOSED' or original['decision']['proposal_ref'] is not None):
            raise ValueError('DECISION_ROOT_OUTSIDE_PROPOSAL_LINEAGE')


def bind_draft(value, delta, prior, by_id, support_ids):
    """Bind reviewer-selected IDs; never accept model-written references."""
    from .continuity_contract import _shape
    _shape(value,('state','title','response_passage_id'))
    if prior is not None and ('decision' not in prior or prior.get('kind')!='decision'):
        raise ValueError('DECISION_TYPED_PRIOR_REQUIRED')
    root=None
    if prior:
        root=copy.deepcopy(prior['decision']['proposal_ref'])
        if root is None and prior['decision']['state']=='PROPOSED':root=copy.deepcopy(prior['previous_ref'])
    response=None;identifier=value['response_passage_id']
    if identifier is not None:
        if not isinstance(identifier,str) or identifier not in by_id or identifier not in support_ids:
            raise ValueError('DECISION_RESPONSE_NOT_IN_SUPPORT')
        response=copy.deepcopy(by_id[identifier]['ref'])
    delta.update(kind='decision',evidence_state='source_report',decision={
        'schema':SCHEMA,'title':value['title'],'state':value['state'],
        'proposal_ref':root,'response_ref':response})
    validate(delta)
