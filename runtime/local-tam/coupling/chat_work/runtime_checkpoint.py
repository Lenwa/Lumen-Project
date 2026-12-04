"""Exact, portable snapshot of the activated child runtime workspace."""
from __future__ import annotations

import hashlib
from contextlib import closing
import io
import json
import os
import sqlite3
import tempfile
import zipfile
from pathlib import Path
from typing import Any

from lumen_trigger_sidecar_v0_1.hashing import canonical_json


SCHEMA = "LUMEN-RUNTIME-WORKSPACE-CHECKPOINT-1"
DATABASES = ("sidecar.sqlite", "tam.sqlite", "hopper.sqlite")
OPTIONAL_FILES = {"readback.json": "_readback_path"}
REQUIRED_FILES = {"journal_snapshot.json": "_snapshot_path", "write_intent.json": "_intent_path"}
_ALLOWED_MEMBERS = set(DATABASES) | set(REQUIRED_FILES) | set(OPTIONAL_FILES) | {"workspace.json"}


def _digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _sqlite_snapshot(source: str | Path) -> bytes:
    src_path = Path(source)
    if not src_path.is_file():
        raise ValueError(f"runtime SQLite store is missing: {src_path.name}")
    with tempfile.TemporaryDirectory() as temp:
        target = Path(temp) / "snapshot.sqlite"
        src = sqlite3.connect(str(src_path), timeout=10)
        dst = sqlite3.connect(str(target), timeout=10)
        try:
            if src.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise ValueError(f"runtime SQLite store failed quick_check: {src_path.name}")
            src.backup(dst, pages=256, sleep=0.01)
            dst.commit()
            if dst.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise ValueError(f"runtime SQLite snapshot failed quick_check: {src_path.name}")
        finally:
            dst.close()
            src.close()
        return target.read_bytes()


def _runtime_paths(runtime: Any) -> dict[str, Path]:
    try:
        paths = {
            "sidecar.sqlite": Path(runtime.sidecar_store.db_path),
            "tam.sqlite": Path(runtime.ledgers.db_path),
            "hopper.sqlite": Path(runtime.hopper.db_path),
        }
        destination = runtime.destination
        for archive_name, attr in REQUIRED_FILES.items():
            paths[archive_name] = Path(getattr(destination, attr))
        for archive_name, attr in OPTIONAL_FILES.items():
            paths[archive_name] = Path(getattr(destination, attr))
    except (AttributeError, TypeError) as exc:
        raise ValueError("runtime does not expose the complete child checkpoint surface") from exc
    if any(str(path) in {"", ":memory:"} for path in paths.values()):
        raise ValueError("in-memory runtime workspaces cannot be durably resumed")
    return paths


def capture_runtime_workspace(runtime: Any, metadata: dict[str, Any], *, shared_store=None) -> bytes:
    """Snapshot Sidecar, TAM, FIFO, head snapshot, intent, and any readback."""
    required_identity = {"workspace_ref", "transition_id", "effect_id", "candidate_id", "expected_history_head"}
    if not isinstance(metadata, dict) or set(metadata) != required_identity:
        raise ValueError("runtime checkpoint identity shape mismatch")
    if any(not isinstance(metadata[key], str) or not metadata[key].strip()
           for key in ("workspace_ref", "transition_id", "effect_id", "candidate_id")):
        raise ValueError("runtime checkpoint identity values must be nonempty strings")
    if not isinstance(metadata["expected_history_head"], dict):
        raise ValueError("runtime checkpoint requires the exact authoritative history head")
    paths = _runtime_paths(runtime)
    payloads: dict[str, bytes] = {}
    for name in DATABASES:
        payloads[name] = _sqlite_snapshot(paths[name])
    for name in REQUIRED_FILES:
        if not paths[name].is_file():
            raise ValueError(f"runtime checkpoint file is missing: {name}")
        payloads[name] = paths[name].read_bytes()
    for name in OPTIONAL_FILES:
        if paths[name].is_file():
            payloads[name] = paths[name].read_bytes()
    if shared_store is not None:
        from .recovery_blocks import capture_payloads
        return capture_payloads(payloads,metadata,shared_store)
    files = {name: {"sha256": _digest(raw), "byte_length": len(raw)}
             for name, raw in sorted(payloads.items())}
    manifest = {"schema": SCHEMA, "metadata": metadata, "files": files}
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name, raw in [("workspace.json", (canonical_json(manifest) + "\n").encode()), *sorted(payloads.items())]:
            info = zipfile.ZipInfo(name, (2026, 9, 27, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100600 << 16
            archive.writestr(info, raw)
    return output.getvalue()


def inspect_runtime_workspace(blob: bytes, *, shared_store=None) -> dict[str, Any]:
    if not isinstance(blob, bytes):
        raise ValueError("runtime workspace checkpoint must be bytes")
    try:
        with zipfile.ZipFile(io.BytesIO(blob)) as archive:
            names = archive.namelist()
            if len(names) != len(set(names)) or set(names) - _ALLOWED_MEMBERS or "workspace.json" not in names:
                raise ValueError("runtime workspace archive member set is invalid")
            if archive.getinfo('workspace.json').file_size > 16 * 1024 * 1024:
                raise ValueError('Runtime manifest exceeds the recovery size limit')
            manifest = json.loads(archive.read("workspace.json").decode("utf-8"))
            from .recovery_blocks import SCHEMA as SHARED_SCHEMA,inspect_shared
            if manifest.get('schema')==SHARED_SCHEMA:
                manifest=inspect_shared(blob,shared_store)
                if not set(DATABASES + tuple(REQUIRED_FILES))<=set(manifest['files']):raise ValueError('Shared runtime checkpoint omits required state')
                return manifest
            if set(manifest) != {"schema", "metadata", "files"} or manifest["schema"] != SCHEMA:
                raise ValueError("runtime workspace manifest schema/shape mismatch")
            entries = manifest["files"]
            if not isinstance(entries, dict) or not set(DATABASES + tuple(REQUIRED_FILES)) <= set(entries):
                raise ValueError("runtime workspace manifest omits required state")
            if set(names) != set(entries) | {"workspace.json"}:
                raise ValueError("runtime workspace archive differs from its manifest")
            for name, item in entries.items():
                raw = archive.read(name)
                if (not isinstance(item, dict) or set(item) != {"sha256", "byte_length"}
                        or item["sha256"] != _digest(raw) or item["byte_length"] != len(raw)):
                    raise ValueError(f"runtime workspace file hash/length mismatch: {name}")
            metadata = manifest["metadata"]
            if not isinstance(metadata, dict):
                raise ValueError("runtime workspace identity metadata is malformed")
            return manifest
    except (zipfile.BadZipFile, KeyError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("runtime workspace checkpoint is not a valid closed archive") from exc


def restore_runtime_workspace(blob: bytes, target: str | Path, *, shared_store=None) -> dict[str, Any]:
    """Restore a checkpoint into an empty fresh workspace and verify every database."""
    manifest = inspect_runtime_workspace(blob,shared_store=shared_store)
    from .recovery_blocks import SCHEMA as SHARED_SCHEMA,restore_shared
    if manifest['schema']==SHARED_SCHEMA:
        result=restore_shared(blob,target,shared_store)
        for name in DATABASES:
            with closing(sqlite3.connect(result['files'][name].as_uri()+'?mode=ro&immutable=1',uri=True)) as conn:
                if conn.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('Restored SQLite database failed quick_check: '+name)
        return result
    root = Path(target)
    if root.exists() and any(root.iterdir()):
        raise ValueError("runtime workspace restoration target must be empty")
    root.mkdir(parents=True, exist_ok=True)
    file_paths: dict[str, Path] = {}
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        for name in sorted(manifest["files"]):
            if name not in _ALLOWED_MEMBERS or Path(name).name != name:
                raise ValueError("runtime workspace archive contains an unsafe path")
            path = root / name
            raw = archive.read(name)
            with path.open("xb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            file_paths[name] = path
    for name in DATABASES:
        with closing(sqlite3.connect(str(file_paths[name]))) as conn:
            if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise ValueError(f"restored SQLite database failed quick_check: {name}")
    return {"metadata": manifest["metadata"], "files": file_paths, "manifest": manifest}
