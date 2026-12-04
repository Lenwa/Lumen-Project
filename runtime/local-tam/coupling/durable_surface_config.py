from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from coupling.durable_store import PROVIDER_GOOGLE_DRIVE, PROVIDER_LOCAL_SQLITE

CONFIG_SCHEMA = "LUMEN-DURABLE-SURFACE-CONFIG-1"
EXPECTED_CONFIG_PATH = "config/durable_surface.json"


class DurableSurfaceConfigRejected(RuntimeError):
    pass


def load_durable_surface_config(path: str | Path | None = None) -> dict[str, Any]:
    root = Path(__file__).resolve().parents[1]
    config_path = Path(path) if path is not None else root / EXPECTED_CONFIG_PATH
    if not config_path.is_file():
        raise DurableSurfaceConfigRejected("durable surface configuration missing")
    try:
        value = json.loads(config_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise DurableSurfaceConfigRejected("durable surface configuration malformed") from exc
    required = {
        "schema", "provider", "surface_root", "docs_root", "current_path",
        "history_workbook_path", "journal_path", "runtime_successor_root", "transactions_root",
    }
    if not isinstance(value, dict) or set(value) != required or value.get("schema") != CONFIG_SCHEMA:
        raise DurableSurfaceConfigRejected("durable surface configuration shape/schema mismatch")
    if value.get("provider") not in {PROVIDER_GOOGLE_DRIVE, PROVIDER_LOCAL_SQLITE}:
        raise DurableSurfaceConfigRejected("durable surface provider mismatch")
    root_path = value.get("surface_root")
    prefix = "/Lumen/" if value["provider"] == PROVIDER_LOCAL_SQLITE else "/Google Drive/"
    if not isinstance(root_path, str) or not root_path.startswith(prefix):
        raise DurableSurfaceConfigRejected("durable surface root malformed")
    for key in ("current_path", "history_workbook_path", "journal_path", "runtime_successor_root", "transactions_root"):
        path_value = value.get(key)
        if not isinstance(path_value, str) or not (path_value == root_path or path_value.startswith(root_path.rstrip("/") + "/")):
            raise DurableSurfaceConfigRejected(f"{key} escapes durable surface root")
    docs_root = value.get("docs_root")
    if not isinstance(docs_root, str) or not docs_root.startswith(prefix):
        raise DurableSurfaceConfigRejected("durable docs root malformed")
    return dict(value)
