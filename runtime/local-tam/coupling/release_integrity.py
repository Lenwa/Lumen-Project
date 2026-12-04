from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

ANCHOR_SCHEMA = "LUMEN-SUCCESSOR-RELEASE-ANCHOR-2"
EXCLUDED = {"MANIFEST.json", "SHA256SUMS.txt"}


class ReleaseIntegrityRejected(RuntimeError):
    pass


def sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def tree(root: Path) -> dict[str, str]:
    root = Path(root)
    return {p.relative_to(root).as_posix(): sha(p) for p in sorted(root.rglob("*"))
            if p.is_file() and "__pycache__" not in p.parts and ".pytest_cache" not in p.parts
            and p.suffix != ".pyc" and not (p.parent == root and p.name in EXCLUDED)}


def package_hash(root: Path) -> str:
    entries = tree(root)
    material = "".join(f"{name}\0{entries[name]}\n" for name in sorted(entries)).encode()
    return hashlib.sha256(material).hexdigest()


def authenticate_release_anchor(*, anchor_path: Path, manifest_path: Path) -> dict[str, Any]:
    """Validate release-anchor structure using typed semantics only.

    Package, manifest, predecessor, receipt, and ZIP digests may be present in the
    anchor as provenance/debug metadata, but none of them participates in the
    acceptance decision. Authority comes from the externally selected object and
    the typed schema/status/version relationships validated here and downstream.
    """
    try:
        anchor = json.loads(Path(anchor_path).read_text(encoding="utf-8-sig"))
        manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8-sig"))
    except Exception as exc:
        raise ReleaseIntegrityRejected("release anchor or manifest unavailable/malformed") from exc
    if set(anchor) != {"schema", "predecessor", "successor", "status", "verification_receipt"} or anchor["schema"] != ANCHOR_SCHEMA:
        raise ReleaseIntegrityRejected("release anchor shape/schema mismatch")
    if anchor["status"] != "INACTIVE / AWAITING ACTIVATION DECISION":
        raise ReleaseIntegrityRejected("release anchor status mismatch")
    succ = anchor.get("successor")
    if not isinstance(succ, dict) or succ.get("version") != manifest.get("version"):
        raise ReleaseIntegrityRejected("release anchor successor version mismatch")
    vr = anchor.get("verification_receipt")
    if not isinstance(vr, dict) or vr.get("schema") != "LUMEN-ACTIVATION-VERIFICATION-RECEIPT-1":
        raise ReleaseIntegrityRejected("release anchor verification receipt schema mismatch")
    return manifest


def verify_declared_successor(predecessor_root: Path, successor_root: Path, authenticated_manifest: dict[str, Any]) -> dict[str, Any]:
    """Verify the declared *paths* changed; file digests are provenance only."""
    changes = authenticated_manifest.get("authorized_successor_changes")
    if not isinstance(changes, dict) or set(changes) != {"modified", "added", "removed"}:
        raise ReleaseIntegrityRejected("authorized successor change declaration missing/malformed")

    def files(root: Path) -> dict[str, bytes]:
        root = Path(root)
        return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*"))
                if p.is_file() and "__pycache__" not in p.parts and ".pytest_cache" not in p.parts
                and p.suffix != ".pyc" and not (p.parent == root and p.name in EXCLUDED)}

    before, after = files(predecessor_root), files(successor_root)
    observed_added = set(after) - set(before)
    observed_removed = set(before) - set(after)
    observed_modified = {p for p in set(before) & set(after) if before[p] != after[p]}
    try:
        declared_modified = set(changes["modified"])
        declared_added = set(changes["added"])
        declared_removed = set(changes["removed"])
    except Exception as exc:
        raise ReleaseIntegrityRejected("authorized successor change declaration malformed") from exc
    if (observed_modified, observed_added, observed_removed) != (declared_modified, declared_added, declared_removed):
        raise ReleaseIntegrityRejected("observed successor tree delta differs from declaration")
    return {"status": "PASS", "modified": len(observed_modified), "added": len(observed_added), "removed": len(observed_removed)}
