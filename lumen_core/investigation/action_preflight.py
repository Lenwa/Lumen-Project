"""Check correctable caller mistakes before new response bytes become immutable.

The execution guard still runs after capture. This does not dispose or rewrite
older captures, reserve a read, or turn knowledge of an address into content.
"""
from .contracts import ArtifactRef,ReadRequest
from .adapters import RouteGuard


class PreflightError(ValueError):
    def __init__(self,reason):
        self.reason=reason
        super().__init__(reason)


class _AddressView:
    def __init__(self,journal,ref):
        self._journal,self._ref=journal,ref

    def __getattr__(self,name):
        return getattr(self._journal,name)

    def delivered_refs(self):
        return (*self._journal.delivered_refs(),self._ref)


_REASONS={
    'Temporal question requires an explicit recorded-state cut':'TEMPORAL_CUT_REQUIRED',
    'Observed exposure requires an actual observed invocation':'EXPOSURE_NOT_OBSERVED',
    'Read target is outside selected views':'TARGET_NOT_AVAILABLE',
    'Exact target has not been observed delivered':'TARGET_NOT_AVAILABLE',
    'Inventory domain has not been observed delivered':'TARGET_NOT_AVAILABLE',
    'Core domain outside selected scope':'TARGET_NOT_AVAILABLE',
    'Workspace target outside selected scope':'TARGET_NOT_AVAILABLE',
    'Unknown or expired cursor':'CURSOR_NOT_VALID',
    'Cursor query/view/generation mismatch':'CURSOR_NOT_VALID',
    'Invalid cursor position':'CURSOR_NOT_VALID',
}


def validate(journal,trm,operation,action,raw):
    if action.kind in ('HOLD','DECIDE'):
        if any(ref not in journal.delivered_content_refs() for ref in action.support):
            raise PreflightError('SUPPORT_NOT_DELIVERED')
        return
    if action.kind not in ('SEARCH','INSPECT'):return
    from .continuation import routed_trm
    from .cursor_recovery import validate_recovery_action
    request=ReadRequest(operation+':read',journal.binding,action)
    try:
        validate_recovery_action(journal,request)
        routed=routed_trm(journal,trm,action,request.operation_id)
        source=routed.guard.journal
        if isinstance(action.target,ArtifactRef) and action.target not in source.delivered_refs():
            from .reply_receipt import prospective_receipt
            try:prospective_receipt(journal,operation,raw)
            except ValueError:pass  # The regular guard will reject this address.
            else:source=_AddressView(source,action.target)
        RouteGuard(source,routed.guard.config,routed.guard.views).validate_request(request)
        routed.validate_cursor(request)
    except ValueError as exc:
        reason=_REASONS.get(str(exc))
        if reason is not None:raise PreflightError(reason) from None
        raise  # Infrastructure/custody failures are not caller input mistakes.
