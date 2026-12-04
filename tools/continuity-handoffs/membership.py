"""M10 adapter: one existing publication owner, per-chat tickets, no inference."""
from lumen_core.continuity_membership import *

def acquire_member_windows(registry,ticket,cuts):
    import importlib.util
    from pathlib import Path
    spec=importlib.util.spec_from_file_location('hub_public_sources',Path(__file__).with_name('sources.py'))
    reader=importlib.util.module_from_spec(spec);spec.loader.exec_module(reader)
    acquire_public_windows=reader.acquire_public_windows
    basis={k:ticket[k] for k in ('policy_epoch','member_epoch','event_ref')}
    require_scope(registry,ticket['chat_id'],basis)
    result=acquire_public_windows(registry,ticket['chat_id'],cuts)
    require_scope(registry,ticket['chat_id'],basis)
    return result
