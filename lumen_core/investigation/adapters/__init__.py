"""Retrieval authorization is owned by the run, never by model-supplied IDs."""
from dataclasses import asdict
import json
import time

from ..contracts import ArtifactRef, InventoryHandle, encode, parse_action
from ..views import verify_views


class RouteGuard:
    def __init__(self,journal,config,views):
        self.journal,self.config,self.views = journal,config,views

    def validate_request(self,request):
        if request is None:
            raise ValueError('Read binding mismatch')
        if request.binding != self.journal.binding:
            validate=getattr(self.journal,'validate_read_binding',None)
            if validate is None:
                raise ValueError('Read binding mismatch')
            validate(request)
        action = request.action
        if action.mode=='ORIENTATION' and json.loads(self.views.manifest_bytes)['decoder_version'] not in ('lumen-research-3','lumen-research-4'):
            raise ValueError('Orientation requires reader version 3 or later')
        # Internal defaults are not legal unused wire fields: emit exactly the
        # grammar of this action, then run the same strict boundary validation.
        wire = {'kind':action.kind,'why':action.why}
        if action.kind == 'SEARCH':
            wire.update(mode=action.mode,target=encode(action.target),scope=action.scope)
        elif action.kind == 'INSPECT':
            wire['target'] = encode(action.target)
            if action.max_bytes is not None:wire['max_bytes']=action.max_bytes
        else:
            raise ValueError('Adapter only accepts read actions')
        if action.cursor_id is not None:
            wire['cursor_id'] = action.cursor_id
        if action.time_query is not None:
            wire['time_query'] = encode(action.time_query)
        from ..journal import encoded
        parsed = parse_action(encoded(wire).encode(),max_bytes=self.journal.policy.raw_response_bytes)
        if parsed != action:
            raise ValueError('Direct action has unused or invalid fields')
        if action.kind == 'SEARCH' and action.scope != self.config.scope:
            raise ValueError('Read scope mismatch')
        if action.time_query is not None and action.time_query.basis=='RECORDED_STATE' and action.time_query.question_class!='NOW':
            if action.time_query.recorded_before is None and action.time_query.sequence_through is None:
                raise ValueError('Temporal question requires an explicit recorded-state cut')
        if action.time_query is not None and action.time_query.basis=='OBSERVED_EXPOSURE':
            invocation = action.time_query.invocation_id
            if invocation is None:
                raise ValueError('Observed exposure requires an actual observed invocation')
            with self.journal.connection() as db:
                observations = db.execute("SELECT payload FROM journal_entry WHERE kind='DELIVERY_OBSERVED'").fetchall()
            if not any(json.loads(row[0]).get('operation')==invocation for row in observations):
                raise ValueError('Observed exposure requires an actual observed invocation')
        if isinstance(action.target,(ArtifactRef,InventoryHandle)):
            ref = action.target
            if not any((b.view_id,b.store_kind,b.store_id)==(ref.view_id,ref.store_kind,ref.store_id) for b in self.views.bindings):
                raise ValueError('Read target is outside selected views')
            if isinstance(ref,ArtifactRef):
                if ref not in self.journal.delivered_refs():
                    raise ValueError('Exact target has not been observed delivered')
                self._selected(ref.store_kind,ref.kind,ref.object_id)
            else:
                self._selected(ref.store_kind,ref.domain,None)
                # Inventory handles are trusted initial domains, delivered in context.
                if not hasattr(self.journal,'delivered_handles') or ref not in self.journal.delivered_handles():
                    raise ValueError('Inventory domain has not been observed delivered')

    def _selected(self,store_kind,domain,object_id):
        selection = self.config.selection
        if store_kind == 'CORE':
            if domain not in selection['core_tables']:
                raise ValueError('Core domain outside selected scope')
        else:
            descriptor=next((s for s in json.loads(self.views.manifest_bytes)['stores'] if s['store_kind']=='WORKSPACE'),{})
            domains=('NOTE','JOURNAL') if descriptor.get('schema_version')=='2' and 'JOURNAL' in descriptor.get('collections',[]) else ('NOTE',)
            if domain not in domains or (object_id is not None and selection['workspace_notes'] != '*' and object_id not in selection['workspace_notes']):
                raise ValueError('Workspace target outside selected scope')

    def authorize(self,request):
        self.validate_request(request)
        active = self.journal.active_attempt
        if not active or active['operation_id'] != request.operation_id or active['request'] != encode(request):
            raise ValueError('Read requires matching charged active attempt')
        if time.monotonic() > active['deadline']:
            raise TimeoutError('Backend attempt deadline exceeded')
        verify_views(self.views,active['deadline'])


def result(request,views,records,*,sources=(),status='OK',coverage=None):
    from ..contracts import ReadResult
    return ReadResult(request.operation_id,views.bindings,status,tuple(records),(),tuple(sources),
                      coverage or {'enumeration_complete':True,'members_delivered':len(records),'gaps':[]},
                      {'entries':len(records)},None)


def bounded_result(request,views,records,guard,*,status='OK'):
    from ..views import canonical
    policy = guard.journal.policy
    check_deadline(guard)
    selected, gaps, used = [],[],0
    for record in records:
        size = len(canonical(record))
        if len(selected)>=policy.max_entries or used+size>policy.content_bytes:
            gaps.append({'reason':'RESULT_LIMIT','ref':record['ref']})
            continue
        selected.append(record)
        used += size
    coverage = {'enumeration_complete':True,'member_delivery_complete':not gaps,'members_delivered':len(selected),
                'gaps':gaps[:1],'omitted_count':len(gaps)}
    if len(canonical(coverage))>policy.metadata_bytes:
        coverage = {'member_delivery_complete':False,'gaps':['METADATA_LIMIT']}
    return result(request,views,selected,status='PARTIAL' if gaps else status,coverage=coverage)


def check_deadline(guard):
    if guard is not None:
        active = guard.journal.active_attempt
        if active is not None and time.monotonic()>active['deadline']:
            raise TimeoutError('Backend attempt deadline exceeded')
