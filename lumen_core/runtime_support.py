"""Select the editable pinned runtime; never import code from the reference extraction."""
from pathlib import Path
import sys

RUNTIME_ROOT = Path(__file__).resolve().parents[1] / "runtime/local-tam"
for path in (RUNTIME_ROOT, RUNTIME_ROOT / "vendor", RUNTIME_ROOT / "vendor/lumen_tam_impl_v0_4_12"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
