"""Owner-approved daily nominations, bounded before the unchanged TAM route."""
import copy
import json
import re


def grant_for_batch(data_root, grant, batch_id, actor, prepared):
    scheduled=[child for child in prepared if child.draft.trigger_class.value=='SCHEDULED']
    if not scheduled:
        return grant
    match=re.fullmatch(r'reviewer-morning-consolidation-(\d{8})-\d+',batch_id)
    path=data_root/'daily-consolidation-authorization.json'
    if not match or not path.is_file():
        return grant
    policy=json.loads(path.read_text(encoding='utf-8'))
    if (set(policy)!={'schema','enabled','actor','authorized_at','authorization'}
            or policy['schema']!='LUMEN-DAILY-CONSOLIDATION-AUTHORIZATION-1'
            or type(policy['enabled']) is not bool
            or not all(isinstance(policy[k],str) and policy[k].strip()
                       for k in ('actor','authorized_at','authorization'))):
        raise ValueError('Daily consolidation authorization is malformed')
    if not policy['enabled'] or actor!=policy['actor']:
        return grant
    for child in scheduled:
        if not re.fullmatch('reviewer-morning-'+match[1]+r'-\d+',child.candidate_id):
            return grant
        if not any(binding['role']=='PRIMARY_SEMANTIC_SUPPORT'
                   and binding['source_ref'].startswith('lumen-capture:'+batch_id+'/')
                   for binding in child.source_bindings):
            return grant
    effective=copy.deepcopy(grant)
    if 'SCHEDULED' not in effective['allowed_trigger_classes']:
        effective['allowed_trigger_classes'].append('SCHEDULED')
    effective['grant_semantics'] += (
        ' Local host-invoked daily consolidation exception for batch '+batch_id+
        ', actor '+actor+', authorized '+policy['authorized_at']+'. '+policy['authorization']+
        ' This exact batch retains SCHEDULED provenance and all evidence, Sidecar, TAM, '
        'append-only destination, replay and reconciliation requirements. '
        'No general autonomous-background authority is granted.')
    return effective
