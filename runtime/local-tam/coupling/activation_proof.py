"""Stdlib-only authentication of non-authoritative activation-readiness evidence."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import tempfile
from typing import Any
import zipfile

from .release_integrity import ANCHOR_SCHEMA, package_hash, verify_declared_successor
from .durable_store import DurableObjectRef, DurableStoreRefError, PROVIDER_GOOGLE_DRIVE
from .durable_surface_config import load_durable_surface_config

RECEIPT_SCHEMA = "LUMEN-ACTIVATION-VERIFICATION-RECEIPT-1"
INVENTORY_SCHEMA = "LUMEN-ACTIVATION-CRITICAL-CHECK-INVENTORY-1"
EXPECTED_ACTIVATION_CHECKS = frozenset({
    "audit_chain_reconstruction", "declared_successor_delta", "dependency_identity",
    "evidence_coverage", "live_production_authority", "manifest_and_inventory",
    "negative_readback", "production_authoritative_state", "prompt2_complete_baseline",
    "prompt3r_crash_restart_matrix", "prompt3r_regression_matrix",
    "release_anchor_identity", "replay_and_control_rejection", "sealed_pending_effect",
    "standing_history", "stdlib_runtime_boundary", "trigger_sidecar",
    "work_host_capability_proof",
})


def classify_readiness(results: Any) -> str:
    """Classify build evidence without treating the first live effect as a prerequisite.

    This result is non-authoritative. A governed cutover and its exact live
    readback/reconciliation remain separate transitions.
    """
    if not isinstance(results, dict) or set(results) != EXPECTED_ACTIVATION_CHECKS:
        raise ActivationProofRejected("activation-critical result set mismatch")
    if any(not isinstance(value, dict) or value.get("status") != "PASS"
           for key, value in results.items() if key != "work_host_capability_proof"):
        raise ActivationProofRejected("non-host activation-critical check failed")
    host = results["work_host_capability_proof"]
    if not isinstance(host, dict):
        raise ActivationProofRejected("host capability evidence is malformed")
    if host.get("status") == "BLOCKED":
        return "NOT_READY_FOR_ACTIVATION_REVIEW"
    if host.get("status") == "PRE_CUTOVER_PASS":
        if (host.get("controlled_self_hosting_status") != "PASS"
                or host.get("authenticated_connector_transport_status") != "PASS"
                or host.get("live_connector_effect_verified") is not False
                or not isinstance(host.get("evidence"), str) or not host["evidence"].strip()):
            raise ActivationProofRejected("pre-cutover host proof is incomplete or claims a live effect")
        return "PRE_CUTOVER_READY"
    if host.get("status") == "PASS":
        return "VERIFIED_FOR_ACTIVATION"
    raise ActivationProofRejected("host capability proof status is unsupported")


TYPED_DEPENDENCY_CONTRACTS = {
    "sidecar_manifest": "vendor/lumen_trigger_sidecar_v0_1/MANIFEST.json",
    "tam_contract": "vendor/lumen_tam_impl_v0_4_12/IMPLEMENTATION_CONTRACT_v0.4.12.md",
    "tam_schema": "vendor/lumen_tam_impl_v0_4_12/schemas/sqlite_ledger_schema.v0.4.12.sql",
}

class ActivationProofRejected(RuntimeError):
    pass

def sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def _load(path: Path, label: str) -> dict[str, Any]:
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    except Exception as exc:
        raise ActivationProofRejected(f"{label} unavailable or malformed") from exc
    if not isinstance(value, dict):
        raise ActivationProofRejected(f"{label} must be an object")
    return value

def _exact(value: dict[str, Any], keys: set[str], label: str) -> None:
    if set(value) != keys:
        raise ActivationProofRejected(f"{label} shape mismatch")

def _zip_manifest(successor_zip: Path) -> tuple[str, bytes, dict[str, Any]]:
    try:
        with zipfile.ZipFile(successor_zip) as archive:
            roots = {name.split("/", 1)[0] for name in archive.namelist() if "/" in name}
            if len(roots) != 1:
                raise ActivationProofRejected("successor ZIP root is ambiguous")
            root = next(iter(roots)); raw = archive.read(root + "/MANIFEST.json")
        return root, raw, json.loads(raw)
    except ActivationProofRejected:
        raise
    except Exception as exc:
        raise ActivationProofRejected("successor ZIP or manifest unavailable") from exc

def _verify_typed_dependency_contracts(package_root: Path) -> None:
    """Verify dependency versions/contracts without byte-fingerprint gating."""
    sidecar = _load(package_root / TYPED_DEPENDENCY_CONTRACTS["sidecar_manifest"], "sidecar manifest")
    if sidecar.get("implementation_version") != "0.1.2" or sidecar.get("schema_version") != "v0.1.2":
        raise ActivationProofRejected("Sidecar typed dependency version mismatch")
    for label in ("tam_contract", "tam_schema"):
        path = package_root / TYPED_DEPENDENCY_CONTRACTS[label]
        if not path.is_file():
            raise ActivationProofRejected(f"TAM typed dependency contract missing: {label}")


def verify_activation_proof(*, package_root: Path, successor_zip: Path,
                            predecessor_zip: Path, release_anchor: Path,
                            verification_receipt: Path,
                            release_anchor_library_id: str | None = None,
                            release_anchor_durable_ref: dict[str, Any] | None = None) -> dict[str, Any]:
    package_root = Path(package_root)
    try:
        anchor_digest = sha(release_anchor)
    except OSError as exc:
        raise ActivationProofRejected("release anchor unavailable") from exc
    # Release-anchor SHA is provenance metadata only. External typed identity
    # (Drive durable ref or Library ID) is the authority-bearing locator.
    external_anchor_ref: dict[str, Any]
    if release_anchor_durable_ref is not None:
        if release_anchor_library_id is not None:
            raise ActivationProofRejected("release anchor identity is ambiguous")
        try:
            ref = DurableObjectRef.from_dict(release_anchor_durable_ref)
        except DurableStoreRefError as exc:
            raise ActivationProofRejected("release anchor durable identity is malformed") from exc
        surface = load_durable_surface_config()
        runtime_root = surface["runtime_successor_root"].rstrip("/")
        if ref.provider != PROVIDER_GOOGLE_DRIVE or not (ref.path == runtime_root or ref.path.startswith(runtime_root + "/")):
            raise ActivationProofRejected("release anchor durable identity is outside the configured runtime surface")
        external_anchor_ref = {"durable_ref": ref.to_dict()}
    else:
        if not isinstance(release_anchor_library_id, str) or re.fullmatch(r"libfile_[0-9a-f]{32}", release_anchor_library_id) is None:
            raise ActivationProofRejected("release anchor external identity is not authenticated")
        external_anchor_ref = {"library_file_id": release_anchor_library_id}
    anchor = _load(release_anchor, "release anchor")
    receipt = _load(verification_receipt, "verification receipt")
    inventory_path = package_root / "ACTIVATION_CRITICAL_CHECKS.json"
    inventory = _load(inventory_path, "activation-critical check inventory")
    manifest = _load(package_root / "MANIFEST.json", "manifest")
    _verify_typed_dependency_contracts(package_root)
    _exact(anchor, {"schema", "status", "predecessor", "successor", "verification_receipt"}, "release anchor")
    if anchor["schema"] != ANCHOR_SCHEMA or anchor["status"] != "INACTIVE / AWAITING ACTIVATION DECISION":
        raise ActivationProofRejected("release anchor schema or status mismatch")
    _exact(receipt, {"schema", "status", "authority", "successor", "predecessor", "verifier",
                     "check_inventory", "results", "dependencies", "generated_at"}, "verification receipt")
    if receipt["schema"] != RECEIPT_SCHEMA or receipt["status"] not in {
        "VERIFIED_FOR_ACTIVATION", "PRE_CUTOVER_READY", "NOT_READY_FOR_ACTIVATION_REVIEW"
    }:
        raise ActivationProofRejected("verification receipt schema or status mismatch")
    if receipt["authority"] != "NON_AUTHORITATIVE_BUILD_EVIDENCE":
        raise ActivationProofRejected("verification receipt claims authority")
    _exact(inventory, {"schema", "statement", "checks"}, "check inventory")
    if inventory["schema"] != INVENTORY_SCHEMA or set(inventory["checks"]) != EXPECTED_ACTIVATION_CHECKS:
        raise ActivationProofRejected("activation-critical check inventory mismatch")
    if any(not isinstance(item, dict) or item.get("activation_critical") is not True
           for item in inventory["checks"].values()):
        raise ActivationProofRejected("activation-critical check was weakened")
    root, manifest_raw, zip_manifest = _zip_manifest(Path(successor_zip))
    if root != package_root.name:
        raise ActivationProofRejected("successor ZIP root does not match extracted package")
    if zip_manifest.get("version") != manifest.get("version"):
        raise ActivationProofRejected("successor ZIP version differs from extracted package")
    computed = package_hash(package_root)  # provenance only
    successor = {"version":manifest.get("version"), "zip_sha256":sha(successor_zip),
                 "manifest_sha256":hashlib.sha256(manifest_raw).hexdigest(),
                 "manifest_package_hash":computed}
    predecessor = manifest.get("repair_predecessor")
    if not isinstance(predecessor, dict):
        raise ActivationProofRejected("manifest predecessor missing")
    if "durable_ref" in predecessor:
        try:
            predecessor_ref = DurableObjectRef.from_dict(predecessor["durable_ref"])
        except DurableStoreRefError as exc:
            raise ActivationProofRejected("activation predecessor durable identity is malformed") from exc
        predecessor_identity = {"version": predecessor.get("version"),
            "durable_ref": predecessor_ref.to_dict(), "zip_sha256": sha(predecessor_zip),
            "manifest_package_hash": predecessor.get("manifest_package_hash")}
    else:
        predecessor_library_id = predecessor.get("library_file_id")
        if not isinstance(predecessor_library_id, str) or re.fullmatch(
                r"libfile_[0-9a-f]{32}", predecessor_library_id) is None:
            raise ActivationProofRejected(
                "activation predecessor is not anchored by an authenticated durable identity"
            )
        predecessor_identity = {"version": predecessor.get("version"),
            "library_file_id": predecessor_library_id, "zip_sha256": sha(predecessor_zip),
            "manifest_package_hash": predecessor.get("manifest_package_hash")}
    try:
        with zipfile.ZipFile(predecessor_zip) as archive:
            predecessor_manifests = [name for name in archive.namelist()
                                     if name.count("/") == 1 and name.endswith("/MANIFEST.json")]
            if len(predecessor_manifests) != 1:
                raise ActivationProofRejected("predecessor ZIP root is ambiguous")
            predecessor_manifest = json.loads(archive.read(predecessor_manifests[0]))
    except ActivationProofRejected:
        raise
    except Exception as exc:
        raise ActivationProofRejected("predecessor ZIP manifest unavailable") from exc
    if predecessor_manifest.get("version") != predecessor_identity["version"]:
        raise ActivationProofRejected("predecessor ZIP version mismatch")
    for label, item in (("receipt successor", receipt.get("successor")), ("anchor successor", anchor.get("successor"))):
        if not isinstance(item, dict) or item.get("version") != successor["version"]:
            raise ActivationProofRejected(f"{label} version mismatch")
    for label, item in (("receipt predecessor", receipt.get("predecessor")), ("anchor predecessor", anchor.get("predecessor"))):
        if not isinstance(item, dict) or item.get("version") != predecessor_identity["version"]:
            raise ActivationProofRejected(f"{label} version mismatch")
    if not isinstance(anchor.get("verification_receipt"), dict) or anchor["verification_receipt"].get("schema") != RECEIPT_SCHEMA:
        raise ActivationProofRejected("verification receipt schema is not externally anchored")
    verifier = package_root / "verify_prompt3r.py"
    verifier_meta = receipt.get("verifier")
    if not isinstance(verifier_meta, dict) or verifier_meta.get("path") != "verify_prompt3r.py" or verifier_meta.get("version") != "0.3.9-stdlib-activation-proof" or verifier_meta.get("runtime") != "PYTHON_STDLIB_ONLY":
        raise ActivationProofRejected("verifier typed identity mismatch")
    inventory_meta = receipt.get("check_inventory")
    if not isinstance(inventory_meta, dict) or inventory_meta.get("path") != "ACTIVATION_CRITICAL_CHECKS.json" or inventory_meta.get("schema") != INVENTORY_SCHEMA or inventory_meta.get("checks") != sorted(EXPECTED_ACTIVATION_CHECKS):
        raise ActivationProofRejected("receipt check inventory identity mismatch")
    results = receipt["results"]
    if classify_readiness(results) != receipt["status"]:
        raise ActivationProofRejected("receipt readiness status differs from authenticated check results")
    if receipt["dependencies"] != {
        "production_required": ["python>=3.11", "cryptography==46.0.0 (Ed25519 authority paths)"],
        "production_optional_by_profile": ["stdlib-only non-authority operations; no Ed25519 authority verification"],
        "test_only": ["jsonschema", "openpyxl", "pytest"],
    }:
        raise ActivationProofRejected("production dependency boundary mismatch")
    development_parent = manifest.get("development_parent")
    if not isinstance(development_parent, dict):
        raise ActivationProofRejected("exact development parent identity missing")
    development_zip = package_root / "dependencies" / "development_v0_3_20_parent.zip"
    if not development_zip.is_file():
        raise ActivationProofRejected("development parent ZIP is missing")
    with tempfile.TemporaryDirectory(prefix="lumen-v021-development-parent-") as directory:
        try:
            with zipfile.ZipFile(development_zip) as archive:
                parent_names = [name for name in archive.namelist()
                                if name.count("/") == 1 and name.endswith("/MANIFEST.json")]
                if len(parent_names) != 1:
                    raise ActivationProofRejected("development parent ZIP manifest root is ambiguous")
                parent_manifest = json.loads(archive.read(parent_names[0]))
                if parent_manifest.get("version") != development_parent.get("version"):
                    raise ActivationProofRejected("development parent ZIP version mismatch")
                archive.extractall(directory)
            roots = [p for p in Path(directory).iterdir() if p.is_dir()]
            if len(roots) != 1: raise ActivationProofRejected("development parent ZIP root is ambiguous")
            delta = verify_declared_successor(roots[0], package_root, manifest)
        except ActivationProofRejected:
            raise
        except Exception as exc:
            raise ActivationProofRejected("declared successor verification failed") from exc
    return {"status":receipt["status"], "authority":"NON_AUTHORITATIVE_BUILD_EVIDENCE",
            "live_connector_effect_verified":results["work_host_capability_proof"].get("live_connector_effect_verified") is True,
            "post_cutover_live_validation_required":receipt["status"] == "PRE_CUTOVER_READY",
            "successor":successor, "predecessor":predecessor_identity,
            "release_anchor_ref": external_anchor_ref,
            "release_anchor_sha256":anchor_digest,
            "verification_receipt_sha256":sha(verification_receipt),
            "check_inventory_sha256":sha(inventory_path), "declared_successor_delta":delta,
            "fresh_authoritative_state_required":True}
