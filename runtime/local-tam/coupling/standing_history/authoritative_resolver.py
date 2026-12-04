"""Deterministic reconstruction of the mixed-provider authoritative HISTORY chain.

The package-pinned H10 snapshot is the immutable Library-backed activation
ancestry. Live post-H10 journal objects are fetched from the exact active Drive
events folder. Drive copies of H1-H10 are accepted only as byte-identical
migration mirrors and never replace the original Library identities.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Mapping, Sequence

from coupling.durable_store import (
    DurableObjectRef, DurableStoreRefError, DurableStoreTarget,
    PROVIDER_CHATGPT_LIBRARY, PROVIDER_GOOGLE_DRIVE, legacy_library_ref,
)
from .journal import (
    EVENT_V2_SCHEMA, LEGACY_EVENT_SCHEMA, SNAPSHOT_SCHEMA,
    canonical_event_bytes, validate_journal_snapshot, v3_event_filename,
)

RESULT_SCHEMA = "LUMEN-AUTHORITATIVE-HISTORY-SNAPSHOT-1"
SOURCE_AUTHORITY_FIELDS = {
    "operator_contract_id", "handoff_contract_id", "durable_surface_map_id",
    "active_runtime", "events_folder", "legacy_anchor", "listing_complete",
}


class HistoryResolutionRejected(RuntimeError):
    """HISTORY could not be reconstructed without guessing authority."""


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _need(condition: bool, message: str) -> None:
    if not condition:
        raise HistoryResolutionRejected(message)


def _ref(item: Mapping[str, Any]) -> DurableObjectRef:
    try:
        return DurableObjectRef.from_dict(item["durable_ref"])
    except (KeyError, TypeError, DurableStoreRefError) as exc:
        raise HistoryResolutionRejected("Drive listing contains a malformed durable object identity") from exc


def _validate_source_authority(source: Mapping[str, Any], grant: Mapping[str, Any]) -> tuple[DurableStoreTarget, int]:
    _need(isinstance(source, Mapping) and set(source) == SOURCE_AUTHORITY_FIELDS,
          "authoritative source binding shape mismatch")
    for key in ("operator_contract_id", "handoff_contract_id", "durable_surface_map_id"):
        _need(isinstance(source.get(key), str) and bool(source[key]), f"exact current {key} is missing")
    runtime = source.get("active_runtime")
    _need(isinstance(runtime, Mapping) and {"provider", "object_id", "version"} <= set(runtime),
          "active runtime identity is malformed")
    _need(runtime.get("provider") == PROVIDER_GOOGLE_DRIVE
          and all(isinstance(runtime.get(k), str) and runtime[k] for k in ("object_id", "version")),
          "active runtime durable identity is incomplete")
    folder = source.get("events_folder")
    _need(isinstance(folder, Mapping) and set(folder) == {"provider", "object_id", "path"},
          "authoritative HISTORY folder identity is malformed")
    target = DurableStoreTarget.from_dict(grant["destination"]["journal_store"])
    _need(folder.get("provider") == target.provider and folder.get("path") == target.root_path
          and isinstance(folder.get("object_id"), str) and folder["object_id"],
          "HISTORY listing is not from the exact active journal folder")
    anchor = source.get("legacy_anchor")
    _need(isinstance(anchor, Mapping) and anchor.get("kind") == "PACKAGE_PINNED_H10",
          "immutable H10 Library ancestry identity is missing")
    if "sequence" in anchor:
        _need(anchor.get("sequence") == 10, "immutable H10 Library ancestry sequence is invalid")
    _need(source.get("listing_complete") is True, "authoritative HISTORY listing is incomplete")
    activation_sequence = int(grant.get("pipeline_exclusivity_activation_sequence", 10))
    return target, activation_sequence


def resolve_authoritative_history(
    *,
    legacy_anchor_snapshot: dict[str, Any],
    drive_objects: Sequence[Mapping[str, Any]],
    fetch_object: Callable[[dict[str, Any]], Mapping[str, Any]],
    grant: dict[str, Any],
    admission_authority: Any,
    source_authority: dict[str, Any],
    map_head: dict[str, Any] | None = None,
    known_control_artifacts: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Build and validate the exact mixed Library-to-Drive validator snapshot.

    Each listed Drive descriptor has durable_ref and mime_type. Content is
    fetched by exact provider/object ID and checked against the ref's exact
    path before canonical event hash and raw file hash validation.
    """
    target, activation_sequence = _validate_source_authority(source_authority, grant)
    controls = dict(known_control_artifacts or {})
    try:
        anchor_state = validate_journal_snapshot(
            legacy_anchor_snapshot, grant, admission_authority=admission_authority,
        )
    except Exception as exc:
        raise HistoryResolutionRejected(f"pinned legacy HISTORY anchor is invalid: {exc}") from exc
    _need(anchor_state["journal_head_sequence"] == activation_sequence,
          "package-pinned Library anchor does not terminate at the activation sequence")
    _need(anchor_state["ignored_artifact_count"] == 0,
          "package-pinned Library anchor contains ignored artifacts")
    anchor_by_hash: dict[str, dict[str, Any]] = {}
    for record in legacy_anchor_snapshot["records"]:
        event_hash = record["event"]["event_hash"]
        _need(event_hash not in anchor_by_hash, "legacy activation anchor contains duplicate event hashes")
        anchor_by_hash[event_hash] = record

    seen_object_ids: set[str] = set()
    seen_paths: set[str] = set()
    drive_records: list[dict[str, Any]] = []
    discovered_hashes_by_sequence: dict[int, str] = {
        int(record["event"]["sequence"]): record["event"]["event_hash"]
        for record in legacy_anchor_snapshot["records"]
    }
    accounting = {
        "authoritative_chain_count": 0,
        "recognized_mirror_count": 0,
        "recognized_control_count": 0,
        "ignored_count": 0,
        "ambiguous_count": 0,
        "items": [],
    }

    ordered = sorted(drive_objects, key=lambda x: (
        str((x.get("durable_ref") or {}).get("path", "")),
        str((x.get("durable_ref") or {}).get("object_id", "")),
    ))
    listed_refs = [_ref(item) for item in ordered]
    _need(len({ref.object_id for ref in listed_refs}) == len(listed_refs)
          and len({ref.path for ref in listed_refs}) == len(listed_refs),
          "duplicate Drive object ID or path is ambiguous")
    for item, ref in zip(ordered, listed_refs):
        _need(ref.provider == PROVIDER_GOOGLE_DRIVE,
              "active journal listing contains a non-Drive durable object")
        _need(ref.path.startswith(target.root_path.rstrip("/") + "/"),
              "listed Drive object path escapes the authoritative journal folder")
        _need(ref.object_id not in seen_object_ids and ref.path not in seen_paths,
              "duplicate Drive object ID or path is ambiguous")
        seen_object_ids.add(ref.object_id)
        seen_paths.add(ref.path)
        try:
            fetched = fetch_object(ref.to_dict())
        except Exception as exc:
            raise HistoryResolutionRejected(f"listed Drive object cannot be fetched by exact ID: {ref.object_id}") from exc
        _need(isinstance(fetched, Mapping) and set(fetched) == {"durable_ref", "raw"},
              "Drive fetch response must bind metadata and bytes together")
        try:
            fetched_ref = DurableObjectRef.from_dict(fetched["durable_ref"])
        except (TypeError, DurableStoreRefError) as exc:
            raise HistoryResolutionRejected("Drive fetch returned malformed object metadata") from exc
        _need(fetched_ref.to_dict() == ref.to_dict(),
              "fetched Drive provider/object/path/revision differs from the listed identity")
        raw = fetched["raw"]
        _need(isinstance(raw, bytes), "Drive host returned non-byte object content")
        digest = _sha(raw)
        if ref.path in controls:
            _need(digest == controls[ref.path],
                  "recognized control artifact bytes differ from the pinned control hash")
            accounting["recognized_control_count"] += 1
            accounting["items"].append({
                "durable_ref": ref.to_dict(), "file_sha256": digest,
                "classification": "RECOGNIZED_CONTROL_ARTIFACT",
            })
            continue
        _need(item.get("mime_type") == "application/json",
              "unrecognized non-event object in authoritative HISTORY folder")
        try:
            event = json.loads(raw.decode("utf-8", "strict"))
        except Exception as exc:
            raise HistoryResolutionRejected("unrecognized or malformed JSON object in authoritative HISTORY folder") from exc
        _need(isinstance(event, dict) and (
            event.get("schema") in {LEGACY_EVENT_SCHEMA, EVENT_V2_SCHEMA}
            or set(event) == {"body", "lineage", "event_hash"}
        ), "unrecognized artifact in authoritative HISTORY folder")
        _need(isinstance(event, dict) and raw == canonical_event_bytes(event),
              "HISTORY event bytes are not canonical")

        if event.get("schema") in {LEGACY_EVENT_SCHEMA, EVENT_V2_SCHEMA}:
            event_hash = event.get("event_hash")
            anchor_record = anchor_by_hash.get(event_hash)
            _need(anchor_record is not None and anchor_record["event"] == event,
                  "unanchored legacy event or changed H1-H10 migration mirror")
            _need(ref.path.rsplit("/", 1)[-1] == anchor_record["event"].get("file_name"),
                  "legacy migration mirror filename differs from its exact anchored event")
            _need(digest == anchor_record["file_sha256"],
                  "legacy migration mirror object hash differs from the pinned Library object")
            accounting["recognized_mirror_count"] += 1
            accounting["items"].append({
                "durable_ref": ref.to_dict(), "file_sha256": digest,
                "event_hash": event_hash, "sequence": event["sequence"],
                "classification": "RECOGNIZED_NON_CHAIN_MIGRATION_MIRROR",
            })
            continue

        _need(set(event) == {"body", "lineage", "event_hash"},
              "unrecognized artifact in authoritative HISTORY folder")
        body = event.get("body")
        _need(isinstance(body, dict) and isinstance(body.get("sequence"), int)
              and body["sequence"] > activation_sequence,
              "post-activation event has invalid sequence/schema")
        sequence = body["sequence"]
        _need(sequence not in discovered_hashes_by_sequence,
              "duplicate or conflicting HISTORY sequence is ambiguous")
        _need(ref.path.rsplit("/", 1)[-1] == v3_event_filename(event),
              "Drive event filename does not match its sealed transition identity")
        discovered_hashes_by_sequence[sequence] = event["event_hash"]
        drive_records.append({
            "durable_ref": ref.to_dict(), "file_sha256": digest, "event": event,
        })
        accounting["items"].append({
            "durable_ref": ref.to_dict(), "file_sha256": digest,
            "event_hash": event["event_hash"], "sequence": sequence,
            "classification": "CANDIDATE_CHAIN_EVENT",
        })

    _need(bool(drive_records), "no post-activation Drive HISTORY events were enumerated")
    records = list(legacy_anchor_snapshot["records"]) + drive_records
    snapshot = {
        "schema": SNAPSHOT_SCHEMA, "journal_store": target.to_dict(),
        "baseline": legacy_anchor_snapshot["baseline"], "listing_complete": True,
        "reported_file_count": len(records), "records": records,
    }
    try:
        state = validate_journal_snapshot(
            snapshot, grant, admission_authority=admission_authority, require_active_store=True,
        )
    except Exception as exc:
        raise HistoryResolutionRejected(f"mixed-provider authoritative HISTORY validation failed: {exc}") from exc
    _need(state["ignored_artifact_count"] == 0,
          f"validator ignored artifacts in the reconstructed snapshot: {state['ignored_artifacts']}")
    _need(state["journal_head_sequence"] > activation_sequence,
          "no valid post-activation HISTORY descendant was linked")
    unlinked = [
        record["event"]["event_hash"] for record in drive_records
        if record["event"]["event_hash"] not in state["authoritative_event_hashes"]
    ]
    _need(not unlinked, f"enumerated Drive event(s) are not linked into the authoritative chain: {unlinked}")

    authoritative = []
    for record in records:
        event = record["event"]
        body = event.get("body", {}) if isinstance(event.get("body"), dict) else event
        sequence = body.get("sequence")
        event_hash = event.get("event_hash")
        if event_hash not in state["authoritative_event_hashes"]:
            continue
        if "durable_ref" in record:
            ref = DurableObjectRef.from_dict(record["durable_ref"])
        else:
            ref = legacy_library_ref(
                library_file_id=record["library_file_id"], library_path=record["library_path"],
            )
        authoritative.append({
            "sequence": sequence, "durable_ref": ref.to_dict(),
            "file_sha256": record["file_sha256"], "event_hash": event_hash,
            "predecessor_hash": body.get("parent", {}).get("sha256"),
            "provider": ref.provider,
        })
    authoritative.sort(key=lambda x: x["sequence"])
    _need([x["sequence"] for x in authoritative] == list(range(1, state["journal_head_sequence"] + 1)),
          "authoritative HISTORY chain has a missing or non-contiguous sequence")
    chain_hashes = {item["sequence"]: item["event_hash"] for item in authoritative}
    if map_head is None:
        map_status = "NO_CACHED_HEAD"
    else:
        _need(isinstance(map_head, dict) and set(map_head) == {"sequence", "event_hash"}
              and isinstance(map_head.get("sequence"), int),
              "cached map head identity is malformed")
        _need(chain_hashes.get(map_head["sequence"]) == map_head["event_hash"],
              "durable-surface map head points to no authoritative event")
        map_status = "CURRENT" if map_head == {
            "sequence": state["journal_head_sequence"], "event_hash": state["journal_head_hash"]
        } else "STALE_CACHE"
    accounting["authoritative_chain_count"] = len(authoritative)
    return {
        "schema": RESULT_SCHEMA, "validation_status": "VALID",
        "source_authority": dict(source_authority), "complete_sequence": authoritative,
        "validator_snapshot": snapshot, "validator_state": state,
        "derived_head": {
            "sequence": state["journal_head_sequence"], "event_hash": state["journal_head_hash"],
            "chain_digest": state["chain_digest"],
        },
        "map_head_status": map_status, "artifact_accounting": accounting,
        "ambiguity_accounting": {"ambiguous_count": 0, "unresolved_objects": []},
    }
