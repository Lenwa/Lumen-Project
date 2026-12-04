"""Packaged Work entrypoint for the activated Lumen Chat->Work runtime.

Work owns authenticated external I/O.  This module owns Lumen composition.
The host never supplies Lumen semantic callbacks: external operations are
expressed as deterministic JSON requests under the invocation workspace.
During ordinary ingress the packaged process stays alive while Work services
those requests; fresh-process resume remains reserved for durable effect/recovery boundaries.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import shutil
import sys
import time
from pathlib import Path
from datetime import datetime, timezone
from typing import Any, Mapping

ROOT = Path(__file__).resolve().parents[2]
for _path in (ROOT / "vendor", ROOT / "vendor" / "lumen_tam_impl_v0_4_12"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from lumen_trigger_sidecar_v0_1.hashing import canonical_json
from lumen_trigger_sidecar_v0_1.ingress_binding import sha256_ref
from lumen_trigger_sidecar_v0_1.sidecar_store import SidecarStore

from coupling.durable_surface_config import load_durable_surface_config
from coupling.standing_history import build_standing_history_runtime
from coupling.standing_history.authoritative_resolver import resolve_authoritative_history
from coupling.standing_history.lineage import AdmissionAuthority

from .runtime_checkpoint import restore_runtime_workspace
from .transaction_paths import pending_effect_path, reconciled_checkpoint_path, related_effect_path
from .runner import ExecutorBlocked, READBACK_SCHEMA
from .work_host_adapter import (
    CURRENT_DURABLE_SURFACE_MAP_ID,
    WorkHostAdapter,
    _field,
    _live_runtime,
    resolve_map_locators,
)

REQUEST_SCHEMA = "LUMEN-WORK-HOST-REQUEST-1"
RESPONSE_SCHEMA = "LUMEN-WORK-HOST-RESPONSE-1"


def _json_bytes(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")


def _safe_id(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class _RequestDrive:
    """Data-only Work boundary backed by deterministic request/response files."""

    def __init__(self, workspace: Path, cycle_id: str = "runtime"):
        self.root = workspace / "host-io"
        self.requests = self.root / "requests"
        self.responses = self.root / "responses"
        self.payloads = self.root / "payloads"
        self.completed_writes = self.root / "completed-writes"
        self.state_path = self.root / "state.json"
        self.cycle_id = cycle_id
        for path in (self.requests, self.responses, self.payloads, self.completed_writes):
            path.mkdir(parents=True, exist_ok=True)
        if not self.state_path.exists():
            self.state_path.write_bytes(_json_bytes({"observation_generation": 0}))

    def _generation(self) -> int:
        try:
            value = json.loads(self.state_path.read_text(encoding="utf-8"))
            generation = value.get("observation_generation")
        except Exception as exc:
            raise ExecutorBlocked("host I/O state is unreadable") from exc
        if type(generation) is not int or generation < 0:
            raise ExecutorBlocked("host I/O observation generation is invalid")
        return generation

    def _bump_generation(self) -> None:
        generation = self._generation() + 1
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_bytes(_json_bytes({"observation_generation": generation}))
        os.replace(tmp, self.state_path)

    def _mutable_fields(self, fields: Mapping[str, Any]) -> dict[str, Any]:
        return {**dict(fields), "host_cycle": self.cycle_id, "observation_generation": self._generation()}

    def _request(self, operation: str, fields: Mapping[str, Any], payload: bytes | None = None) -> dict[str, Any]:
        identity = {"schema": REQUEST_SCHEMA, "operation": operation, **dict(fields)}
        if payload is not None:
            identity["payload_sha256"] = hashlib.sha256(payload).hexdigest()
            identity["payload_byte_length"] = len(payload)
        request_id = hashlib.sha256(canonical_json(identity).encode("utf-8")).hexdigest()
        request = {**identity, "request_id": request_id}
        if payload is not None:
            payload_path = self.payloads / f"{request_id}.bin"
            if payload_path.exists() and payload_path.read_bytes() != payload:
                raise ExecutorBlocked("host request payload path conflicts with exact bytes")
            if not payload_path.exists():
                payload_path.write_bytes(payload)
            request["payload_path"] = str(payload_path)
        request_path = self.requests / f"{request_id}.json"
        raw = _json_bytes(request)
        if request_path.exists() and request_path.read_bytes() != raw:
            raise ExecutorBlocked("host request identity was reused for different bytes")
        if not request_path.exists():
            request_path.write_bytes(raw)
        response_path = self.responses / f"{request_id}.json"
        if not response_path.exists():
            sys.stderr.write("LUMEN_HOST_REQUEST " + json.dumps({"request_path": str(request_path), "request": request},
                                                                  sort_keys=True, ensure_ascii=False) + "\n")
            sys.stderr.flush()
            while not response_path.exists():
                time.sleep(0.05)
        try:
            response = json.loads(response_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ExecutorBlocked("host response is not valid UTF-8 JSON") from exc
        if (response.get("schema") != RESPONSE_SCHEMA
                or response.get("request_id") != request_id
                or response.get("operation") != operation):
            raise ExecutorBlocked("host response identity does not match request")
        return response

    @staticmethod
    def _bytes(response: Mapping[str, Any]) -> bytes:
        if isinstance(response.get("content_b64"), str):
            try:
                return base64.b64decode(response["content_b64"], validate=True)
            except Exception as exc:
                raise ExecutorBlocked("host response content_b64 is malformed") from exc
        if isinstance(response.get("content_path"), str):
            path = Path(response["content_path"])
            if not path.is_file():
                raise ExecutorBlocked("host response content_path is unavailable")
            return path.read_bytes()
        raise ExecutorBlocked("host response contains no exact byte payload")

    def read_id(self, object_id: str) -> bytes:
        response = self._request("READ_EXACT_OBJECT", {"object_id": object_id})
        if response.get("status") != "OK" or response.get("object_id") != object_id:
            raise ExecutorBlocked("host exact-object read failed identity check")
        return self._bytes(response)

    def read_path(self, path: str) -> bytes | None:
        response = self._request("READ_EXACT_PATH", self._mutable_fields({"path": path}))
        if response.get("status") == "ABSENT":
            return None
        if response.get("status") != "OK" or response.get("path") != path:
            raise ExecutorBlocked("host exact-path read failed identity check")
        return self._bytes(response)

    def create_file(self, path: str, content: bytes) -> dict[str, Any]:
        content = bytes(content)
        logical = {"operation": "CREATE_EXACT_FILE_IF_ABSENT", "path": path,
                   "payload_sha256": hashlib.sha256(content).hexdigest(), "payload_byte_length": len(content)}
        completion_id = hashlib.sha256(canonical_json(logical).encode("utf-8")).hexdigest()
        completion_path = self.completed_writes / f"{completion_id}.json"
        if completion_path.exists():
            try:
                completed = json.loads(completion_path.read_text(encoding="utf-8"))
            except Exception as exc:
                raise ExecutorBlocked("completed host write record is unreadable") from exc
            if (completed.get("path") != path or completed.get("payload_sha256") != logical["payload_sha256"]
                    or not isinstance(completed.get("object_id"), str) or not completed["object_id"]):
                raise ExecutorBlocked("completed host write record conflicts with requested write")
            return {"object_id": completed["object_id"], "revision": completed.get("revision")}
        response = self._request("CREATE_EXACT_FILE_IF_ABSENT", {"path": path}, content)
        if response.get("status") != "CREATED" or response.get("path") != path:
            raise ExecutorBlocked("host create-if-absent did not return CREATED for exact path")
        object_id = response.get("object_id")
        if not isinstance(object_id, str) or not object_id:
            raise ExecutorBlocked("host create-if-absent returned no object identity")
        completed = {"path": path, "payload_sha256": logical["payload_sha256"],
                     "object_id": object_id, "revision": response.get("revision")}
        completion_path.write_bytes(_json_bytes(completed))
        self._bump_generation()
        return {"object_id": object_id, "revision": response.get("revision")}

    def list_paths(self, prefix: str) -> list[str]:
        response = self._request("LIST_EXACT_PREFIX_PATHS", self._mutable_fields({"prefix": prefix}))
        paths = response.get("paths")
        if (response.get("status") != "OK" or response.get("prefix") != prefix
                or not isinstance(paths, list) or any(not isinstance(x, str) for x in paths)):
            raise ExecutorBlocked("host prefix listing is malformed or mismatched")
        return sorted(paths)

    def list_objects(self, folder_id: str, folder_path: str) -> list[dict[str, Any]]:
        response = self._request("LIST_EXACT_FOLDER_OBJECTS", self._mutable_fields({"folder_id": folder_id, "folder_path": folder_path}))
        objects = response.get("objects")
        if (response.get("status") != "OK" or response.get("folder_id") != folder_id
                or response.get("folder_path") != folder_path or not isinstance(objects, list)):
            raise ExecutorBlocked("host folder object listing is malformed or mismatched")
        result = []
        for item in objects:
            if not isinstance(item, dict):
                raise ExecutorBlocked("host folder listing contains a non-object")
            required = {"object_id", "path", "mime_type"}
            if not required <= set(item) or not all(isinstance(item[k], str) and item[k] for k in required):
                raise ExecutorBlocked("host folder object identity is incomplete")
            if not item["path"].startswith(folder_path.rstrip("/") + "/"):
                raise ExecutorBlocked("host folder listing escaped exact folder path")
            result.append({k: item.get(k) for k in ("object_id", "path", "mime_type", "revision")})
        return result

    def read_object(self, object_id: str, expected_path: str) -> dict[str, Any]:
        response = self._request("READ_EXACT_OBJECT_WITH_METADATA", {"object_id": object_id, "expected_path": expected_path})
        if (response.get("status") != "OK" or response.get("object_id") != object_id
                or response.get("path") != expected_path):
            raise ExecutorBlocked("host exact object+metadata read failed identity check")
        return {"object_id": object_id, "path": expected_path, "revision": response.get("revision"),
                "mime_type": response.get("mime_type"), "raw": self._bytes(response)}

    def read_source(self, source_ref: str) -> bytes:
        response = self._request("READ_BOUND_SOURCE", {"source_ref": source_ref})
        if response.get("status") != "OK" or response.get("source_ref") != source_ref:
            raise ExecutorBlocked("host bound-source read failed identity check")
        return self._bytes(response)

    def observe_path(self, path: str) -> dict[str, Any]:
        response = self._request("OBSERVE_EXACT_PATH", self._mutable_fields({"path": path}))
        if response.get("status") == "ABSENT":
            return {"exists": False, "path": path}
        if response.get("status") != "OK" or response.get("path") != path:
            raise ExecutorBlocked("host path observation failed identity check")
        object_id = response.get("object_id")
        if not isinstance(object_id, str) or not object_id:
            raise ExecutorBlocked("host path observation returned no object identity")
        return {"exists": True, "path": path, "object_id": object_id,
                "revision": response.get("revision"), "raw": self._bytes(response)}


class _Resolver:
    def __init__(self, drive: _RequestDrive):
        self.drive = drive

    def resolve(self, source_ref: str) -> bytes:
        if isinstance(source_ref, str) and source_ref.startswith("/Google Drive/"):
            raw = self.drive.read_path(source_ref)
            if raw is None:
                raise KeyError(source_ref)
            return raw
        return self.drive.read_source(source_ref)


class _RuntimePort:
    def __init__(self, runtime: Any, identity: dict[str, Any], canonical_sidecar: Path):
        self.runtime = runtime
        self.identity = identity
        self.sidecar_store = runtime.sidecar_store
        self.ledgers = runtime.ledgers
        self.hopper = runtime.hopper
        self.destination = runtime.destination
        self._canonical_sidecar = canonical_sidecar

    def stage_ready(self, **kwargs):
        return self.runtime.stage_ready(**kwargs)

    def invoke(self, **kwargs):
        return self.runtime.invoke(**kwargs)

    def close(self):
        self.runtime.close()
        source = Path(self.sidecar_store.db_path)
        if source.resolve() != self._canonical_sidecar.resolve():
            self._canonical_sidecar.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, self._canonical_sidecar)


class _Composition:
    def __init__(self, drive: _RequestDrive, workspace: Path, map_text: str,
                 selected: dict[str, str], resolver: _Resolver, sidecar: SidecarStore,
                 locators: Mapping[str, str]):
        self.drive = drive
        self.workspace = workspace
        self.map_text = map_text
        self.selected = selected
        self.resolver = resolver
        self.sidecar = sidecar
        self.locators = dict(locators)
        self.config = load_durable_surface_config(ROOT / "config" / "durable_surface.json")
        self.grant = json.loads((ROOT / "config" / "standing_history_delegation.json").read_text(encoding="utf-8"))
        self.anchor_raw = (ROOT / "fixtures" / "history_journal_h10_snapshot.json").read_bytes()
        self.anchor = json.loads(self.anchor_raw.decode("utf-8"))
        self.admission_authority = AdmissionAuthority.from_hex_file(
            ROOT / "config" / "standing_history_admission.key",
            key_id=self.grant["history_admission_key_id"],
        )
        self.canonical_sidecar = workspace / "state" / "sidecar.sqlite"

    def publish_manifest(self, candidate_id: str, raw: bytes) -> str:
        digest = hashlib.sha256(raw).hexdigest()
        path = (self.config["transactions_root"].rstrip("/") + "/Pending/IngressManifests/"
                + _safe_id(candidate_id) + "-" + digest + ".json")
        prior = self.drive.read_path(path)
        if prior is None:
            self.drive.create_file(path, raw)
            prior = self.drive.read_path(path)
        if prior != raw:
            raise ExecutorBlocked("package-owned manifest publication failed exact readback")
        return path

    def refresh_history(self) -> dict[str, Any]:
        folder_path = self.config["journal_path"].rstrip("/")
        objects = self.drive.list_objects(self.locators["history_events_folder_id"], folder_path)
        descriptors = [{
            "durable_ref": {
                "schema": "LUMEN-DURABLE-OBJECT-REF-1", "provider": "GOOGLE_DRIVE",
                "object_id": item["object_id"], "path": item["path"], "revision": item.get("revision"),
            },
            "mime_type": item["mime_type"],
        } for item in objects]

        def fetch(ref: dict[str, Any]) -> dict[str, Any]:
            observed = self.drive.read_object(ref["object_id"], ref["path"])
            durable_ref = {
                "schema": "LUMEN-DURABLE-OBJECT-REF-1", "provider": "GOOGLE_DRIVE",
                "object_id": observed["object_id"], "path": observed["path"], "revision": observed.get("revision"),
            }
            return {"durable_ref": durable_ref, "raw": observed["raw"]}

        source_authority = {
            "operator_contract_id": self.locators["operator_contract_id"],
            "handoff_contract_id": self.locators["handoff_contract_id"],
            "durable_surface_map_id": self.locators["durable_surface_map_id"],
            "active_runtime": {
                "provider": "GOOGLE_DRIVE", "object_id": self.selected["drive_object_id"],
                "version": self.selected["version"],
            },
            "events_folder": {"provider": "GOOGLE_DRIVE", "object_id": self.locators["history_events_folder_id"],
                              "path": folder_path},
            "legacy_anchor": {"kind": "PACKAGE_PINNED_H10", "sequence": 10},
            "listing_complete": True,
        }
        result = resolve_authoritative_history(
            legacy_anchor_snapshot=self.anchor,
            drive_objects=descriptors,
            fetch_object=fetch,
            grant=self.grant,
            admission_authority=self.admission_authority,
            source_authority=source_authority,
            map_head=None,
            known_control_artifacts={},
        )
        head = result["derived_head"]
        return {"valid": result.get("validation_status") == "VALID", "authoritative": True,
                "independently_refreshed": True, "head_hash": head["event_hash"],
                "sequence": head["sequence"], "chain_digest": head["chain_digest"],
                "validator_snapshot": result["validator_snapshot"]}

    def open_runtime(self, transition_id: str, workspace_ref: str, expected_head: dict[str, Any],
                     readback: dict[str, Any] | None = None,
                     runtime_workspace_checkpoint: bytes | None = None):
        key = _safe_id(transition_id)[:16]
        session = self.workspace / "runtimes" / key
        if runtime_workspace_checkpoint is not None:
            if session.exists():
                shutil.rmtree(session)
            restored = restore_runtime_workspace(runtime_workspace_checkpoint, session)
            metadata = restored["metadata"]
            if metadata.get("transition_id") != transition_id or metadata.get("workspace_ref") != workspace_ref:
                raise ExecutorBlocked("restored package runtime workspace identity mismatch")
            active_sidecar = SidecarStore(restored["files"]["sidecar.sqlite"], evidence_resolver=self.resolver)
            active_sidecar.initialize()
            self.sidecar = active_sidecar
        else:
            session.mkdir(parents=True, exist_ok=True)
            active_sidecar = self.sidecar
        snapshot = session / "journal_snapshot.json"
        rb = session / "readback.json"
        intent = session / "write_intent.json"
        if runtime_workspace_checkpoint is None:
            history = self.refresh_history()
            if history.get("valid") is not True or history.get("head_hash") != expected_head.get("head_hash"):
                raise ExecutorBlocked("runtime construction did not reproduce expected authoritative HISTORY head")
            snapshot.write_bytes(_json_bytes(history["validator_snapshot"]))
        if readback is not None:
            rb.write_bytes(_json_bytes(readback))
        runtime = build_standing_history_runtime(
            sidecar_store=active_sidecar,
            tam_db_path=session / "tam.sqlite", hopper_db_path=session / "hopper.sqlite",
            journal_snapshot_path=snapshot, readback_evidence_path=rb, write_intent_path=intent,
        )
        identity = {"transition_id": transition_id, "workspace_ref": workspace_ref, "expected_head": expected_head}
        return _RuntimePort(runtime, identity, self.canonical_sidecar)

    def inspect_scope(self, **kwargs) -> dict[str, Any]:
        handoff_id = kwargs.get("handoff_id")
        transition_ids = kwargs.get("transition_ids") or ([] if kwargs.get("transition_id") is None else [kwargs["transition_id"]])
        pending_root = f"{self.config['transactions_root'].rstrip('/')}/Pending"
        pending_prefix = pending_root + "/"
        try:
            paths = self.drive.list_paths(pending_prefix)
        except FileNotFoundError:
            paths = []
        unresolved = []
        for path in paths:
            if not (path.startswith(pending_prefix + "checkpoint-" + str(handoff_id) + "-") and path.endswith(".json")
                    or path.startswith(pending_prefix + handoff_id + "/") and path.endswith("/checkpoint.json")):
                continue
            raw = self.drive.read_path(path)
            if raw is None:
                continue
            try:
                checkpoint = json.loads(raw.decode("utf-8"))
                transition_id = checkpoint["transition_id"]
            except Exception:
                unresolved.append(path)
                continue
            reconciled = reconciled_checkpoint_path(self.config['transactions_root'], handoff_id, transition_id)
            if self.drive.read_path(reconciled) is None:
                unresolved.append(path)
        terminals = True
        for transition_id in transition_ids:
            transition = self.sidecar.get_transition(transition_id)
            candidate_id = transition.get("candidate_id") if transition else None
            candidate = self.sidecar.get_candidate(candidate_id) if candidate_id else None
            if not candidate or candidate.get("status") != "CLOSED_ADMITTED":
                terminals = False
                break
        return {"unresolved_effects_empty": not unresolved,
                "writer_exclusion_verified": not unresolved,
                "hopper_empty": not unresolved and terminals,
                "children_terminal": terminals}

    def observe_effect(self, intent: dict[str, Any]) -> dict[str, Any]:
        observed = self.drive.observe_path(intent["destination_path"])
        if not observed.get("exists"):
            return {"schema": READBACK_SCHEMA, "authoritative_absence": True,
                    "destination_path": intent["destination_path"],
                    "transaction_ref": intent["transaction_ref"],
                    "journal_store": intent["durable_store"]}
        # Existing bytes without a persisted Bridge envelope are intentionally ambiguous.
        return {"ambiguous": True, "object_id": observed.get("object_id"),
                "path": intent["destination_path"]}

    def verify_final_history(self) -> bool:
        try:
            result = self.refresh_history()
        except Exception:
            return False
        return bool(result.get("valid") and result.get("authoritative") and result.get("independently_refreshed"))


class _ComposedDrive:
    """Expose only package-owned semantic methods to the legacy adapter seam."""
    def __init__(self, io: _RequestDrive, composition: _Composition):
        self.io, self.composition = io, composition
    def read_id(self, object_id): return self.io.read_id(object_id)
    def read_path(self, path): return self.io.read_path(path)
    def create_file(self, path, content): return self.io.create_file(path, content)
    def list_paths(self, prefix): return self.io.list_paths(prefix)
    def inspect_scope(self, **kwargs): return self.composition.inspect_scope(**kwargs)
    def refresh_history(self): return self.composition.refresh_history()
    def observe_effect(self, intent): return self.composition.observe_effect(intent)


def _invocation_clock(workspace: Path) -> datetime:
    """Return one stable binding clock for all fresh-process retries in this Work workspace."""
    state_dir = workspace / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    path = state_dir / "invocation-created-at.txt"
    if not path.exists():
        value = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        try:
            with path.open("x", encoding="utf-8") as stream:
                stream.write(value + "\n")
        except FileExistsError:
            pass
    try:
        raw = path.read_text(encoding="utf-8").strip()
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except Exception as exc:
        raise ExecutorBlocked("invocation binding clock is unreadable") from exc
    if value.tzinfo is None:
        raise ExecutorBlocked("invocation binding clock must be timezone-aware")
    return value


def _build_with_io(io: Any, workspace: Path, runtime_zip: Path | None = None,
                   map_id: str = CURRENT_DURABLE_SURFACE_MAP_ID) -> WorkHostAdapter:
    map_raw = io.read_id(map_id)
    map_text = map_raw.decode("utf-8", "strict")
    locators = resolve_map_locators(map_text)
    if locators["durable_surface_map_id"] != map_id:
        raise ExecutorBlocked("footer map locator differs from map self-identity")
    selected = _live_runtime(map_text)
    resolver = _Resolver(io)
    sidecar_path = workspace / "state" / "sidecar.sqlite"
    sidecar_path.parent.mkdir(parents=True, exist_ok=True)
    sidecar = SidecarStore(sidecar_path, evidence_resolver=resolver)
    sidecar.initialize()
    composition = _Composition(io, workspace, map_text, selected, resolver, sidecar, locators)
    drive = _ComposedDrive(io, composition)
    bridge = ROOT / "dependencies" / "drive_supervisor_bridge_v0_1.py"
    binding_clock = _invocation_clock(workspace)
    return WorkHostAdapter(
        drive=drive, package_root=ROOT,
        operator_contract_id=locators["operator_contract_id"],
        handoff_contract_id=locators["handoff_contract_id"],
        durable_surface_map_id=map_id,
        bridge_module_path=bridge,
        active_runtime_zip_id=selected["drive_object_id"],
        runtime_identity={}, sidecar_store=sidecar, evidence_resolver=resolver,
        publish_manifest=composition.publish_manifest, open_runtime=composition.open_runtime,
        verify_final_history=composition.verify_final_history,
        runtime_workspace=workspace,
        now=lambda: binding_clock,
    )


def _build(workspace: Path, map_id: str = CURRENT_DURABLE_SURFACE_MAP_ID) -> WorkHostAdapter:
    return _build_with_io(_RequestDrive(workspace), workspace, map_id=map_id)


def _prime_handoff_source_reads(io: _RequestDrive, handoff: Any) -> None:
    """Prime external source observations before runner verification.

    This performs no semantic validation.  It only lets the data-only host boundary
    suspend cleanly for source bytes that the runner will subsequently verify.
    Malformed shapes are deliberately ignored here so verify_handoff remains the
    sole semantic/shape judge.
    """
    if not isinstance(handoff, dict):
        return
    candidates = handoff.get("candidates")
    if not isinstance(candidates, list):
        return
    seen: set[str] = set()
    for candidate in candidates:
        if not isinstance(candidate, dict):
            continue
        inputs = candidate.get("evidence_binding_inputs")
        if not isinstance(inputs, dict):
            continue
        bindings = inputs.get("source_bindings")
        if not isinstance(bindings, list):
            continue
        for binding in bindings:
            if not isinstance(binding, dict):
                continue
            source_ref = binding.get("source_ref")
            if not isinstance(source_ref, str) or not source_ref or source_ref in seen:
                continue
            seen.add(source_ref)
            if source_ref.startswith("/Google Drive/"):
                io.read_path(source_ref)
            else:
                io.read_source(source_ref)


def _prepare_effect(host: WorkHostAdapter, checkpoint_path: str, workspace: Path) -> dict[str, Any]:
    checkpoint, intent = host.runner._load_checkpoint(checkpoint_path)
    marker_path = related_effect_path(checkpoint_path, "dispatch-started.json")
    if host.store.get(related_effect_path(checkpoint_path, "verified-readback.json")) is not None:
        raise ExecutorBlocked("Bridge readback is already persisted; resume the same child")
    if host.store.get(marker_path) is not None:
        # The existing marker proves only that a create may have started. Retry
        # the same sealed effect through the runner's existing absence gate.
        if host.runner.observe_effect is None:
            raise ExecutorBlocked("redispatch requires an authoritative exact-effect observer")
        absence = host.runner.observe_effect(intent)
        host.runner._verify_absence(intent, absence)
        prepared = _prepare_effect_for_finalize(host, checkpoint_path, workspace)
        marker_file = Path(prepared["marker"]["payload_path"])
        marker_raw = marker_file.read_bytes()
        sequence = {
            "status": "HOST_EFFECT_SEQUENCE_REQUIRED", "checkpoint_path": checkpoint_path,
            "effect_id": checkpoint["effect_id"],
            "marker": {**prepared["marker"], "sha256": hashlib.sha256(marker_raw).hexdigest(),
                       "byte_length": len(marker_raw),
                       "host_action": "READ_BACK_EXISTING_EXACT_FILE"},
            "bridge": prepared["bridge"],
            "verified_readback_path": related_effect_path(checkpoint_path, "verified-readback.json"),
        }
        return host.runner.redispatch_after_authoritative_absence(
            checkpoint_path, absence, dispatch=lambda _intent: sequence)
    checkpoint_raw = host.store.get(checkpoint_path)
    marker = {"checkpoint_sha256": sha256_ref(checkpoint_raw),
              "effect_id": checkpoint["effect_id"], "phase": "DISPATCH_MAY_HAVE_STARTED"}
    marker_raw = (json.dumps(marker, sort_keys=True) + "\n").encode("utf-8")
    effect_dir = workspace / "host-effects" / _safe_id(checkpoint["effect_id"])
    effect_dir.mkdir(parents=True, exist_ok=True)
    marker_file = effect_dir / "dispatch-started.json"
    marker_file.write_bytes(marker_raw)
    intent_raw = host.store.get(checkpoint["sealed_intent_ref"])
    if not isinstance(intent_raw, bytes) or sha256_ref(intent_raw) != checkpoint["sealed_intent_sha256"]:
        raise ExecutorBlocked("sealed effect bytes changed before Bridge preparation")
    intent_file = effect_dir / "sealed-intent.json"
    intent_file.write_bytes(intent_raw)
    prepared = host.bridge.prepare(str(intent_file), str(effect_dir / "bridge-prepared"))
    if prepared.get("status") != "HOST_WRITE_REQUIRED" or prepared.get("expected_object_absent") is not True:
        raise ExecutorBlocked("Supervisor Bridge did not produce the expected create-only host request")
    payload_path = Path(prepared["payload_path"])
    return {
        "status": "HOST_EFFECT_SEQUENCE_REQUIRED",
        "checkpoint_path": checkpoint_path,
        "effect_id": checkpoint["effect_id"],
        "marker": {"path": marker_path, "payload_path": str(marker_file),
                   "sha256": hashlib.sha256(marker_raw).hexdigest(), "byte_length": len(marker_raw),
                   "host_action": "CREATE_EXACT_FILE_IF_ABSENT_THEN_READ_BACK"},
        "bridge": {**prepared, "payload_path": str(payload_path)},
        "verified_readback_path": related_effect_path(checkpoint_path, "verified-readback.json"),
    }


def _finalize_effect(host: WorkHostAdapter, checkpoint_path: str, workspace: Path,
                     marker_readback_file: Path, event_readback_file: Path,
                     event_object_id: str, event_revision: str | None) -> dict[str, Any]:
    prepared = _prepare_effect_for_finalize(host, checkpoint_path, workspace)
    marker_expected = Path(prepared["marker"]["payload_path"]).read_bytes()
    if Path(marker_readback_file).read_bytes() != marker_expected:
        raise ExecutorBlocked("dispatch marker readback differs from package-emitted exact bytes")
    checkpoint, intent = host.runner._load_checkpoint(checkpoint_path)
    effect_dir = workspace / "host-effects" / _safe_id(checkpoint["effect_id"])
    observation = {"schema": host.bridge.OBSERVATION_SCHEMA, "provider": "GOOGLE_DRIVE",
                   "object_id": event_object_id, "path": intent["destination_path"],
                   "revision": event_revision}
    observation_path = effect_dir / "event-observation.json"
    observation_path.write_bytes(_json_bytes(observation))
    readback_file = effect_dir / "verified-readback.json"
    host.bridge.finalize(str(effect_dir / "sealed-intent.json"), str(observation_path),
                         str(Path(event_readback_file)), str(readback_file))
    readback_raw = readback_file.read_bytes()
    return {"status": "HOST_VERIFIED_READBACK_PERSIST_REQUIRED",
            "effect_id": checkpoint["effect_id"],
            "path": related_effect_path(checkpoint_path, "verified-readback.json"),
            "payload_path": str(readback_file), "sha256": hashlib.sha256(readback_raw).hexdigest(),
            "byte_length": len(readback_raw),
            "host_action": "CREATE_EXACT_FILE_IF_ABSENT_THEN_READ_BACK"}


def _prepare_effect_for_finalize(host: WorkHostAdapter, checkpoint_path: str, workspace: Path) -> dict[str, Any]:
    """Recreate local Bridge inputs after Work has already persisted the dispatch marker."""
    checkpoint, intent = host.runner._load_checkpoint(checkpoint_path)
    marker_path = related_effect_path(checkpoint_path, "dispatch-started.json")
    marker_raw = host.store.get(marker_path)
    if not isinstance(marker_raw, bytes):
        raise ExecutorBlocked("durable dispatch marker is missing before Bridge finalization")
    expected = {"checkpoint_sha256": sha256_ref(host.store.get(checkpoint_path)),
                "effect_id": checkpoint["effect_id"], "phase": "DISPATCH_MAY_HAVE_STARTED"}
    expected_raw = (json.dumps(expected, sort_keys=True) + "\n").encode("utf-8")
    if marker_raw != expected_raw:
        raise ExecutorBlocked("durable dispatch marker differs from exact checkpoint/effect identity")
    effect_dir = workspace / "host-effects" / _safe_id(checkpoint["effect_id"])
    effect_dir.mkdir(parents=True, exist_ok=True)
    marker_file = effect_dir / "dispatch-started.json"
    marker_file.write_bytes(expected_raw)
    intent_raw = host.store.get(checkpoint["sealed_intent_ref"])
    if not isinstance(intent_raw, bytes) or sha256_ref(intent_raw) != checkpoint["sealed_intent_sha256"]:
        raise ExecutorBlocked("sealed effect bytes changed before Bridge finalization")
    intent_file = effect_dir / "sealed-intent.json"
    intent_file.write_bytes(intent_raw)
    prepared = host.bridge.prepare(str(intent_file), str(effect_dir / "bridge-prepared"))
    return {"marker": {"path": marker_path, "payload_path": str(marker_file)}, "bridge": prepared}


def _emit(value: Mapping[str, Any]) -> None:
    sys.stdout.write(json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the packaged Lumen Chat->Work program")
    parser.add_argument("command", choices=("start", "resume", "recover", "status", "prepare-effect", "finalize-effect"))
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--handoff")
    parser.add_argument("--map-id", default=CURRENT_DURABLE_SURFACE_MAP_ID)
    parser.add_argument("--checkpoint-path")
    parser.add_argument("--handoff-id")
    parser.add_argument("--marker-readback-file")
    parser.add_argument("--event-readback-file")
    parser.add_argument("--event-object-id")
    parser.add_argument("--event-revision")
    args = parser.parse_args(argv)
    workspace = Path(args.workspace).resolve()
    workspace.mkdir(parents=True, exist_ok=True)
    try:
        cycle_parts = [args.command, args.handoff or "", args.checkpoint_path or "", args.handoff_id or ""]
        io = _RequestDrive(workspace, cycle_id="|".join(cycle_parts))
        if args.command in ("recover", "prepare-effect"):
            # Recovery authority must come from a fresh mutable observation,
            # even when an earlier process serviced the same exact request.
            io._bump_generation()
        host = _build_with_io(io, workspace, map_id=args.map_id)
        if args.command == "start":
            if not args.handoff:
                parser.error("start requires --handoff")
            frozen_bytes = Path(args.handoff).read_bytes()
            handoff = json.loads(frozen_bytes.decode('utf-8', 'strict'))
            _prime_handoff_source_reads(io, handoff)
            result = host.runner.start(handoff, frozen_bytes=frozen_bytes)
        elif args.command == "resume":
            if not args.checkpoint_path:
                parser.error("resume requires --checkpoint-path")
            result = host.runner.resume(args.checkpoint_path)
        elif args.command == "recover":
            if not args.handoff_id:
                parser.error("recover requires --handoff-id")
            result = host.runner.recover(args.handoff_id)
        elif args.command == "status":
            if not args.handoff_id:
                parser.error("status requires --handoff-id")
            result = host.runner.status(args.handoff_id)
        elif args.command == "prepare-effect":
            if not args.checkpoint_path:
                parser.error("prepare-effect requires --checkpoint-path")
            result = _prepare_effect(host, args.checkpoint_path, workspace)
        else:
            if not all((args.checkpoint_path, args.marker_readback_file, args.event_readback_file, args.event_object_id)):
                parser.error("finalize-effect requires checkpoint, marker/event readbacks, and event object ID")
            result = _finalize_effect(host, args.checkpoint_path, workspace,
                                      Path(args.marker_readback_file), Path(args.event_readback_file),
                                      args.event_object_id, args.event_revision)
        _emit(result)
        return 0
    except Exception:
        raise


if __name__ == "__main__":
    raise SystemExit(main())
