"""History-only controller construction and retained packet decoding."""
import json
from .contracts import require_history_only,require_research_read_only,ContextPacket,RunBinding,artifact_from_dict
from .views import RouteGuard
from .adapters.core import CoreAdapter
from .trm import TRM
from .controller import Controller

def controller(j):
    require_research_read_only(j.config)
    guard=RouteGuard(j,j.config,j.views)
    from .history_native import is_history_native
    if is_history_native(j.views):
        from .adapters.history_native import HistoryNativeAdapter
        from .history_native_trm import HistoryNativeTRM
        adapters=(HistoryNativeAdapter(j.views,guard),)
        if j.config.workspace_path is not None:
            from .workspace_native import WorkspaceNativeAdapter
            from .shared_history_trm import SharedHistoryTRM
            return Controller(j,SharedHistoryTRM(j,adapters+(WorkspaceNativeAdapter(j.views,guard),),guard))
        return Controller(j,HistoryNativeTRM(j,adapters,guard))
    require_history_only(j.config)
    adapters=(CoreAdapter(j.views,guard),)
    return Controller(j,TRM(j,adapters,guard))


def packet(j,identity):
    with j.connection() as db:
        r=db.execute('SELECT * FROM context_packet WHERE id=?',(identity,)).fetchone()
    if r is None:
        raise ValueError('Unknown prepared packet')
    from lumen_core.investigation.contracts import InventoryHandle
    spans=tuple(artifact_from_dict(v) if 'object_id' in v else InventoryHandle(**v) for v in json.loads(r['spans']))
    return ContextPacket(r['id'],RunBinding(**json.loads(r['binding'])),r['input'],spans,tuple(json.loads(r['omissions'])))


