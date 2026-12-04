"""Source-view routing without changing the invocation's reasoning binding."""
import json
from pathlib import Path
from .contracts import ArtifactRef, InventoryHandle, CompletedViews, ViewBinding
from .journal import plain,digest


def retained_views(journal):
    with journal.connection() as db:
        initial=json.loads(db.execute("SELECT payload FROM journal_entry WHERE kind='CREATED' ORDER BY sequence LIMIT 1").fetchone()[0])
        descriptors=[initial['views']]+[json.loads(r[0])['current'] for r in db.execute("SELECT payload FROM journal_entry WHERE kind='VIEWS_REFRESHED' ORDER BY sequence")]
    return descriptors


def source_views(journal,action,operation_id=None):
    vector=None
    if action.cursor_id is not None:
        from .cursor_recovery import cursor_binding
        vector=cursor_binding(journal,action.cursor_id,operation_id)['vector']
    target=action.target if isinstance(action.target,(ArtifactRef,InventoryHandle)) else None
    descriptors=retained_views(journal)
    matches=[d for d in descriptors if (vector is None or d['vector_id']==vector) and
        (target is None or any((b['view_id'],b['store_kind'],b['store_id'])==(target.view_id,target.store_kind,target.store_id) for b in d['bindings']))]
    if vector is None and target is None:
        return journal.views
    if not matches:
        raise ValueError('Read target is outside selected views')
    descriptor=matches[-1]
    if descriptor['vector_id']==journal.views.vector_id:
        return journal.views
    directory=Path(descriptor['directory'])
    if not directory.is_relative_to(journal.config.output_parent):
        raise ValueError('Retained source outside run output authority')
    from .paths import open_checked
    with open_checked(directory/'manifest.json',mode='rb',roots=journal.config.approved_roots) as file:
        raw=file.file.read(1024*1024+1)
    if len(raw)>1024*1024 or digest(raw)!=descriptor['vector_id']:
        raise ValueError('Retained source manifest digest mismatch')
    views=CompletedViews(directory,descriptor['vector_id'],raw,tuple(ViewBinding(**b) for b in descriptor['bindings']))
    manifest=json.loads(raw)
    expected=tuple(ViewBinding(s['view_id'],s['store_kind'],s['store_id'],s['schema_version'],s['acquired_at'],views.vector_id) for s in manifest['stores'])
    if expected!=views.bindings:
        raise ValueError('Retained source descriptor differs from manifest')
    if manifest['scope']!=journal.config.scope or manifest['selection']!=plain(journal.config.selection):
        raise ValueError('Retained source expands configured scope')
    return views


class SourceJournal:
    """Read facade: source provenance differs from current reasoner provenance."""
    def __init__(self,journal,views):
        self._journal,self.views=journal,views

    @property
    def binding(self):
        return self._journal.binding

    def __getattr__(self,name):
        return getattr(self._journal,name)


def routed_trm(journal,trm,action,operation_id=None):
    views=source_views(journal,action,operation_id)
    if views.vector_id==journal.views.vector_id:
        return trm
    from .adapters import RouteGuard
    from .adapters.core import CoreAdapter
    from .trm import TRM
    source=SourceJournal(journal,views)
    guard=RouteGuard(source,journal.config,views)
    adapters=[CoreAdapter(views,guard)]
    if any(b.store_kind=='WORKSPACE' for b in views.bindings):
        from .adapters.workspace import WorkspaceAdapter
        adapters.append(WorkspaceAdapter(views,guard))
    from .history_native import is_history_native
    if is_history_native(views):
        from .adapters.history_native import HistoryNativeAdapter
        from .history_native_trm import HistoryNativeTRM
        native=(HistoryNativeAdapter(views,guard),)
        if any(b.store_kind=='WORKSPACE' for b in views.bindings):
            from .workspace_native import WorkspaceNativeAdapter
            from .shared_history_trm import SharedHistoryTRM
            return SharedHistoryTRM(source,native+(WorkspaceNativeAdapter(views,guard),),guard)
        return HistoryNativeTRM(source,native,guard)
    return TRM(source,tuple(adapters),guard)
