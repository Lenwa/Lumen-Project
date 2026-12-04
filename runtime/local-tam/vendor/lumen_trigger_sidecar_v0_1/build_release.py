"""Generate MANIFEST.json and a deterministic immutable release ZIP."""

from __future__ import annotations

import hashlib
import json
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path


PACKAGE_NAME = "lumen_trigger_sidecar_v0_1_2_ingress_binding"
ARCHIVE_ROOT = "lumen_trigger_sidecar_v0_1"
IMPLEMENTATION_VERSION = "0.1.2"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def included_files(root: Path):
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        if "__pycache__" in path.parts or path.suffix == ".pyc" or rel == "MANIFEST.json":
            continue
        yield path, rel


def build(root: Path, zip_path: Path) -> dict:
    entries = [{"path": rel, "sha256": sha256(path), "size_bytes": path.stat().st_size}
               for path, rel in included_files(root)]
    identity_bytes = b"".join(
        item["path"].encode("utf-8") + b"\0" + item["sha256"].encode("ascii") + b"\0"
        for item in entries
    )
    manifest = {
        "package_name": PACKAGE_NAME,
        "implementation_version": IMPLEMENTATION_VERSION,
        "schema_name": "lumen_trigger_sidecar",
        "schema_version": "v0.1.2",
        "created_at": "2026-09-22T00:00:00.000000Z",
        "scope_statement": (
            "Continuity-review workflow mechanics with mandatory deterministic Trigger-egress evidence binding, "
            "immutable orchestration outbox, and pre-T0 freshness/source revalidation; no destination authority, "
            "HISTORY/CURRENT/canonical mutation, native-memory mutation, or autonomous execution."
        ),
        "test_command": "python -m unittest discover -s lumen_trigger_sidecar_v0_1/tests -t . -v",
        "test_result_summary": (
            "79 Sidecar regression tests passed under v0.1.2; raw CandidatePacket production nomination disabled; "
            "bound nomination, supersession/reconsideration binding, schema migration, and pre-T0 revalidation covered"
        ),
        "package_identity_algorithm": "sha256 over sorted UTF-8 path, NUL, lowercase file SHA-256, NUL",
        "overall_package_hash": hashlib.sha256(identity_bytes).hexdigest(),
        "manifest_self_hash": None,
        "files": entries,
    }
    manifest_path = root / "MANIFEST.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    all_paths = [(path, rel) for path, rel in included_files(root)]
    all_paths.append((manifest_path, "MANIFEST.json"))
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for path, rel in sorted(all_paths, key=lambda item: item[1]):
            info = zipfile.ZipInfo(f"{ARCHIVE_ROOT}/{rel}", date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            archive.writestr(info, path.read_bytes(), compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)
    return {
        "manifest": str(manifest_path),
        "overall_package_hash": manifest["overall_package_hash"],
        "zip": str(zip_path),
        "zip_sha256": sha256(zip_path),
        "files_in_manifest": len(entries),
        "files_in_zip": len(all_paths),
    }


if __name__ == "__main__":
    package_root = Path(__file__).resolve().parent
    output = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else package_root.parent / f"{PACKAGE_NAME}.zip"
    print(json.dumps(build(package_root, output), indent=2, sort_keys=True))
