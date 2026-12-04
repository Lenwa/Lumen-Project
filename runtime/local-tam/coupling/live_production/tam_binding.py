from __future__ import annotations

import importlib
import sys
from pathlib import Path

EXPECTED_VERSION = "0.4.12"


def _inside(path: Path, parent: Path) -> bool:
    try:
        path.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def _module_origin(module):
    origin = getattr(module, "__file__", None)
    if origin:
        return origin
    spec = getattr(module, "__spec__", None)
    return getattr(spec, "origin", None) if spec is not None else None


def _assert_loaded_tam_modules_contained(expected_tam: Path) -> None:
    """Reject any already-loaded tam or tam.* module outside vendored v0.4.12.

    Checking only the top-level package is insufficient because Python resolves an
    already-populated ``sys.modules['tam.<submodule>']`` without consulting the
    parent package path.  Every loaded TAM module and package path is therefore
    required to originate inside the exact vendored tree.
    """
    foreign = []
    for name, module in sorted(sys.modules.items()):
        if name != "tam" and not name.startswith("tam."):
            continue
        if module is None:
            foreign.append(f"{name}=<null module>")
            continue
        origin = _module_origin(module)
        if not origin or origin in {"built-in", "frozen"}:
            foreign.append(f"{name}=<unresolved origin:{origin}>")
        elif not _inside(Path(origin), expected_tam):
            foreign.append(f"{name}={origin}")
        package_path = getattr(module, "__path__", None)
        if package_path is not None:
            for entry in package_path:
                if not _inside(Path(entry), expected_tam):
                    foreign.append(f"{name}.__path__={entry}")
    if foreign:
        raise RuntimeError(
            "production-live import rejected: loaded tam.* module is outside vendored v0.4.12: "
            + "; ".join(foreign)
        )


def ensure_v0412_binding():
    package_root = Path(__file__).resolve().parents[2]
    expected_root = package_root / "vendor" / "lumen_tam_impl_v0_4_12"
    expected_tam = expected_root / "tam"
    if not expected_tam.is_dir():
        raise RuntimeError("vendored TAM v0.4.12 tree is missing")

    # Audit the complete currently loaded TAM namespace before any new import.
    _assert_loaded_tam_modules_contained(expected_tam)

    loaded = sys.modules.get("tam")
    if loaded is None:
        root_text = str(expected_root)
        if root_text not in sys.path:
            sys.path.insert(0, root_text)
        loaded = importlib.import_module("tam")

    # Re-audit after top-level import, then import the version anchor and audit again.
    _assert_loaded_tam_modules_contained(expected_tam)
    ledgers = importlib.import_module("tam.ledgers")
    _assert_loaded_tam_modules_contained(expected_tam)
    if getattr(ledgers.LocalLedgers, "SCHEMA_VERSION", None) != EXPECTED_VERSION:
        raise RuntimeError("production-live bound TAM schema is not v0.4.12")
    return loaded
