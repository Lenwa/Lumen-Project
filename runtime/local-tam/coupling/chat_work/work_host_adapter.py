"""Concrete, least-authority adapter for the ChatGPT Work host.

The Work host supplies a narrow Drive capability port and the activated runtime
factory. No credentials, HTTP client, generic path writer, or authority signer is
bundled here. Drive journal effects pass through the pinned Supervisor Bridge.
"""
from __future__ import annotations

import importlib.util
import json
import re
import tempfile
from pathlib import Path
from typing import Any, Protocol

from coupling.durable_surface_config import load_durable_surface_config
from .runner import ChatWorkIngressRunner, ExecutorBlocked
from .transaction_paths import related_effect_path

CURRENT_OPERATOR_CONTRACT_ID = "1B0zQ5FKX5FguvSXI50szx7NANMbT6182duEg-5IEdd0"
CURRENT_HANDOFF_CONTRACT_ID = "1ZZhjXtKttF8a_JRZi-R-LNRTWReXRhvQUvNTo8qMzQo"
CURRENT_DURABLE_SURFACE_MAP_ID = "12U9MWBCITe-_5vG2CmYF4bHo5hloXY5C"
ACTIVE_HISTORY_EVENTS_FOLDER_ID = "1nbR7S5KjMLtAe3beN3z_JLj4F43tSL_N"
# Provenance metadata only. Runtime execution MUST NOT depend on this digest.
BRIDGE_SOURCE_SHA256 = "dabfe4df8937a98abed6898046b1f99c8f91c46d0652bf152d48dc89e4fdb407"


def _field(section: str, label: str) -> str:
    matches = re.findall(r"(?m)^- " + re.escape(label) + r": `([^`\n]+)`\s*$", section)
    if len(matches) != 1:
        raise ExecutorBlocked(f"current map has no unique {label}")
    return matches[0]


def _optional_field(section: str, label: str) -> str | None:
    matches = re.findall(r"(?m)^- " + re.escape(label) + r": `([^`\n]+)`\s*$", section)
    return matches[0] if len(matches) == 1 else None


def _named_drive_id(map_text: str, name: str) -> str:
    """Resolve one named current Drive locator from the durable-surface map."""
    pattern = (r"(?m)^- `" + re.escape(name) + r"`\s*$"
               r"\n\s+- Drive ID: `([^`\n]+)`\s*$")
    matches = re.findall(pattern, map_text)
    if len(matches) != 1:
        raise ExecutorBlocked(f"current map has no unique Drive ID for {name}")
    return matches[0]


def resolve_map_locators(map_text: str) -> dict[str, str]:
    """Resolve current host/runtime locators from the map; hashes are not authority."""
    return {
        "operator_contract_id": _named_drive_id(map_text, "LUMEN_LOOK_OPERATOR_INVOCATION_CONTRACT_CURRENT"),
        "handoff_contract_id": _named_drive_id(map_text, "LUMEN_CHAT_TO_WORK_HANDOFF_SCHEMA_1_CURRENT"),
        "durable_surface_map_id": _named_drive_id(map_text, "LUMEN_DURABLE_SURFACE_MAP.md"),
        "history_events_folder_id": _field(map_text, "authoritative events folder Drive ID"),
    }


def _live_runtime(map_text: str) -> dict[str, str]:
    """Resolve active runtime from the current map by typed locator/version.

    Historical activation receipts and package digests remain provenance only;
    they do not gate ordinary Lumen Look runtime selection.
    """
    try:
        active = map_text.split("### Activated runtime\n", 1)[1].split("\n### ", 1)[0]
        successor = map_text.split("## 2. Active runtime successor\n", 1)[1].split("\n## ", 1)[0]
        selected = {
            "drive_object_id": _field(active, "Active ZIP Drive ID"),
            "version": _field(successor, "version"),
        }
        for key, label in (
            ("zip_sha256", "Active ZIP SHA-256"),
            ("manifest_sha256", "Manifest SHA-256 (inside exact ZIP)"),
            ("manifest_package_hash", "Manifest/package hash"),
        ):
            value = _optional_field(active, label)
            if value is not None:
                selected[key] = value
    except (IndexError, ValueError, TypeError) as exc:
        raise ExecutorBlocked("current map is malformed") from exc
    return selected


class DriveCapabilities(Protocol):
    def read_id(self, object_id: str) -> bytes: ...
    def read_path(self, path: str) -> bytes | None: ...
    def create_file(self, path: str, content: bytes) -> dict[str, Any]: ...
    def list_paths(self, prefix: str) -> list[str]: ...
    def inspect_scope(self, **kwargs) -> dict[str, Any]: ...
    def refresh_history(self) -> dict[str, Any]: ...
    def observe_effect(self, intent: dict[str, Any]) -> dict[str, Any]: ...


class _PathStore:
    """Immutable transaction objects; allowed roots are fixed by package config."""
    def __init__(self, drive: DriveCapabilities, root: str):
        self.drive, self.root = drive, root.rstrip("/")

    def _check(self, path: str):
        allowed = (self.root + "/Pending", self.root + "/Handoffs", self.root + "/Reconciled")
        if not isinstance(path, str) or not any(path == r or path.startswith(r + "/") for r in allowed):
            raise ExecutorBlocked("host adapter denied transaction path outside fixed transaction roots")

    def put_once(self, path: str, raw: bytes):
        self._check(path)
        old = self.drive.read_path(path)
        if old is None:
            self.drive.create_file(path, bytes(raw))
            old = self.drive.read_path(path)
        if old != raw:
            raise ExecutorBlocked("immutable transaction object failed exact readback")
        return path

    def get(self, path: str):
        self._check(path)
        return self.drive.read_path(path)

    def list(self, prefix: str):
        self._check(prefix.rstrip("/"))
        return self.drive.list_paths(prefix)


class WorkHostAdapter:
    """Bind the existing runner to exact host contracts and Drive/Bridge methods."""
    def __init__(self, *, drive: DriveCapabilities, package_root: str | Path,
                 operator_contract_id: str, handoff_contract_id: str,
                 durable_surface_map_id: str, bridge_module_path: str | Path,
                 runtime_identity: dict[str, Any], sidecar_store: Any,
                 evidence_resolver: Any, publish_manifest, open_runtime,
                 verify_final_history, runtime_workspace: str | Path,
                 active_runtime_zip_id: str | None = None, active_runtime_zip: bytes | None = None,
                 bridge_sha256: str | None = None,
                 bundled_handoff_contract_id: str | None = None,
                 now=None):
        self.drive = drive
        if not all(isinstance(x, str) and x for x in (operator_contract_id, handoff_contract_id, durable_surface_map_id)):
            raise ExecutorBlocked("host contract/map locators must be nonempty typed IDs")
        self.root = Path(package_root).resolve()
        self.config = load_durable_surface_config(self.root / "config" / "durable_surface.json")
        bridge_path = Path(bridge_module_path).resolve()
        if not bridge_path.is_file():
            raise ExecutorBlocked("Drive Supervisor Bridge module is unavailable")
        spec = importlib.util.spec_from_file_location("lumen_pinned_drive_supervisor_bridge", bridge_path)
        if spec is None or spec.loader is None:
            raise ExecutorBlocked("pinned Drive Supervisor Bridge cannot be loaded")
        bridge = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(bridge)
        self.bridge = bridge
        self.workspace = Path(runtime_workspace)
        self.workspace.mkdir(parents=True, exist_ok=True)
        operator_raw = drive.read_id(operator_contract_id)
        handoff_raw = drive.read_id(handoff_contract_id)
        map_raw = drive.read_id(durable_surface_map_id)
        if (not operator_raw.strip() or not handoff_raw.strip() or not map_raw.strip()
                or handoff_contract_id.encode("ascii") not in operator_raw):
            raise ExecutorBlocked("exact current Work contracts are unavailable")
        map_text = map_raw.decode("utf-8", "strict")
        locators = resolve_map_locators(map_text)
        if (operator_contract_id != locators["operator_contract_id"]
                or handoff_contract_id != locators["handoff_contract_id"]
                or durable_surface_map_id != locators["durable_surface_map_id"]):
            raise ExecutorBlocked("host contract inputs differ from current durable-surface map locators")
        self.history_events_folder_id = locators["history_events_folder_id"]
        selected = _live_runtime(map_text)
        if selected["drive_object_id"] not in map_text:
            raise ExecutorBlocked("current durable-surface map does not resolve active runtime identity")
        if active_runtime_zip_id is not None and active_runtime_zip_id != selected["drive_object_id"]:
            raise ExecutorBlocked("supplied runtime object ID differs from current activation")
        # ZIP, manifest, package and Bridge digests are provenance metadata only.
        # They never confer authority and never gate ordinary Lumen Look execution.
        runtime_identity = dict(runtime_identity or {})
        if runtime_identity.get("activation_verified") is False:
            raise ExecutorBlocked("caller disputes current activation")
        runtime_identity.update({
            "activation_verified": True,
            "active_runtime_object_id": selected["drive_object_id"],
            "active_runtime_version": selected["version"],
        })
        self.store = _PathStore(drive, self.config["transactions_root"])
        self.runner = ChatWorkIngressRunner(
            sidecar_store=sidecar_store, evidence_resolver=evidence_resolver,
            publish_manifest=publish_manifest, durable_store=self.store,
            open_runtime=open_runtime, refresh_history=drive.refresh_history,
            verify_final_history=verify_final_history, runtime_identity=runtime_identity,
            current_operator_contract_text=operator_raw.decode("utf-8"),
            current_handoff_drive_id=handoff_contract_id,
            bundled_handoff_contract_id=bundled_handoff_contract_id,
            inspect_scope=drive.inspect_scope, observe_effect=drive.observe_effect,
            dispatch_effect=None, now=now, ingress_root=self.workspace / 'ingress')

    def dispatch_host_effect(self, checkpoint_path: str) -> bytes:
        """Dispatch only through the runner's verified same-child checkpoint gate."""
        return self.runner.dispatch_host_effect(
            checkpoint_path, lambda intent: self._dispatch_effect(intent, checkpoint_path))

    def redispatch_after_authoritative_absence(self, checkpoint_path: str,
                                                 absence: dict[str, Any]) -> bytes:
        return self.runner.redispatch_after_authoritative_absence(
            checkpoint_path, absence,
            lambda intent: self._dispatch_effect(intent, checkpoint_path))

    def _dispatch_effect(self, intent: dict[str, Any], checkpoint_path: str) -> bytes:
        checkpoint, sealed_intent = self.runner._load_checkpoint(checkpoint_path)
        if sealed_intent != intent or checkpoint.get("effect_id") != intent.get("effect_id"):
            raise ExecutorBlocked("host effect differs from verified durable same-child checkpoint")
        with tempfile.TemporaryDirectory(prefix="lumen-drive-bridge-") as tmp:
            root = Path(tmp)
            ip = root / "intent.json"
            ip.write_text(json.dumps(intent, sort_keys=True, indent=2) + "\n", encoding="utf-8")
            prepared = self.bridge.prepare(str(ip), str(root / "prepared"))
            if prepared.get("status") != "HOST_WRITE_REQUIRED" or prepared.get("expected_object_absent") is not True:
                raise ExecutorBlocked("Bridge did not produce a create-only host request")
            payload = Path(prepared["payload_path"]).read_bytes()
            created = self.drive.create_file(prepared["destination_path"], payload)
            observed = self.drive.read_path(prepared["destination_path"])
            if observed != payload:
                raise ExecutorBlocked("Drive host readback differs from Bridge payload")
            observation = {"schema": self.bridge.OBSERVATION_SCHEMA, "provider": "GOOGLE_DRIVE",
                           "object_id": created["object_id"], "path": prepared["destination_path"],
                           "revision": created.get("revision")}
            op = root / "observation.json"
            op.write_text(json.dumps(observation, sort_keys=True, indent=2) + "\n", encoding="utf-8")
            readback_file = root / "readback.json"
            self.bridge.finalize(str(ip), str(op), str(self._write_temp(root, observed)),
                                 str(readback_file))
            readback_raw = readback_file.read_bytes()
            readback_path = related_effect_path(checkpoint_path, "verified-readback.json")
            self.store.put_once(readback_path, readback_raw)
            return readback_raw

    @staticmethod
    def _write_temp(root: Path, raw: bytes) -> Path:
        path = root / "drive-readback.bin"
        path.write_bytes(raw)
        return path
