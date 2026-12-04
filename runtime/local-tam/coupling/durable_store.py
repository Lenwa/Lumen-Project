from __future__ import annotations

"""Provider-neutral durable artifact references for Lumen persistence boundaries.

This module deliberately separates *artifact identity* from *storage location*.
Cryptographic content identity remains SHA-256/event lineage.  A DurableObjectRef
only states where the exact bytes were observed or should be created.

Legacy ChatGPT Library descriptors remain readable so immutable predecessor
HISTORY can be reconstructed without rewriting historical events.
"""

from dataclasses import dataclass
from typing import Any, Mapping

DURABLE_REF_SCHEMA = "LUMEN-DURABLE-OBJECT-REF-1"
DURABLE_TARGET_SCHEMA = "LUMEN-DURABLE-STORE-TARGET-1"

PROVIDER_CHATGPT_LIBRARY = "CHATGPT_LIBRARY"
PROVIDER_GOOGLE_DRIVE = "GOOGLE_DRIVE"
PROVIDER_LOCAL_SQLITE = "LOCAL_SQLITE"
SUPPORTED_PROVIDERS = frozenset({PROVIDER_CHATGPT_LIBRARY, PROVIDER_GOOGLE_DRIVE, PROVIDER_LOCAL_SQLITE})


class DurableStoreRefError(ValueError):
    pass


def _nonempty(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DurableStoreRefError(f"{field} must be a non-empty string")
    return value


def _path(value: Any, field: str = "path") -> str:
    text = _nonempty(value, field)
    if not text.startswith("/"):
        raise DurableStoreRefError(f"{field} must be an absolute durable path")
    if "//" in text:
        raise DurableStoreRefError(f"{field} contains an empty path segment")
    return text.rstrip("/") or "/"


@dataclass(frozen=True)
class DurableStoreTarget:
    provider: str
    root_path: str
    schema: str = DURABLE_TARGET_SCHEMA

    def __post_init__(self):
        if self.schema != DURABLE_TARGET_SCHEMA:
            raise DurableStoreRefError("durable store target schema mismatch")
        if self.provider not in SUPPORTED_PROVIDERS:
            raise DurableStoreRefError("unsupported durable store provider")
        object.__setattr__(self, "root_path", _path(self.root_path, "root_path"))

    def to_dict(self) -> dict[str, str]:
        return {"schema": self.schema, "provider": self.provider, "root_path": self.root_path}

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "DurableStoreTarget":
        if not isinstance(value, Mapping) or set(value) != {"schema", "provider", "root_path"}:
            raise DurableStoreRefError("durable store target shape mismatch")
        return cls(schema=value["schema"], provider=value["provider"], root_path=value["root_path"])


@dataclass(frozen=True)
class DurableObjectRef:
    provider: str
    object_id: str
    path: str
    revision: str | int | None = None
    schema: str = DURABLE_REF_SCHEMA

    def __post_init__(self):
        if self.schema != DURABLE_REF_SCHEMA:
            raise DurableStoreRefError("durable object ref schema mismatch")
        if self.provider not in SUPPORTED_PROVIDERS:
            raise DurableStoreRefError("unsupported durable object provider")
        object.__setattr__(self, "object_id", _nonempty(self.object_id, "object_id"))
        object.__setattr__(self, "path", _path(self.path))
        if self.revision is not None and not isinstance(self.revision, (str, int)):
            raise DurableStoreRefError("revision must be string, integer, or null")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "provider": self.provider,
            "object_id": self.object_id,
            "path": self.path,
            "revision": self.revision,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "DurableObjectRef":
        if not isinstance(value, Mapping) or set(value) != {
            "schema", "provider", "object_id", "path", "revision"
        }:
            raise DurableStoreRefError("durable object ref shape mismatch")
        return cls(
            schema=value["schema"],
            provider=value["provider"],
            object_id=value["object_id"],
            path=value["path"],
            revision=value["revision"],
        )


def legacy_library_ref(*, library_file_id: str, library_path: str,
                       library_version: str | int | None = None) -> DurableObjectRef:
    return DurableObjectRef(
        provider=PROVIDER_CHATGPT_LIBRARY,
        object_id=library_file_id,
        path=library_path,
        revision=library_version,
    )


def durable_ref_from_record_descriptor(item: Mapping[str, Any]) -> DurableObjectRef:
    """Normalize legacy or provider-neutral HISTORY record descriptors.

    Legacy descriptor shape:
      {library_file_id, library_path, file_sha256, event}

    Durable descriptor shape:
      {durable_ref, file_sha256, event}
    """
    if not isinstance(item, Mapping):
        raise DurableStoreRefError("record descriptor must be an object")
    keys = set(item)
    if keys == {"library_file_id", "library_path", "file_sha256", "event"}:
        return legacy_library_ref(
            library_file_id=item["library_file_id"],
            library_path=item["library_path"],
        )
    if keys == {"durable_ref", "file_sha256", "event"}:
        return DurableObjectRef.from_dict(item["durable_ref"])
    raise DurableStoreRefError("HISTORY record storage descriptor shape mismatch")


def durable_record_descriptor(*, durable_ref: DurableObjectRef | Mapping[str, Any],
                              file_sha256: str, event: Mapping[str, Any]) -> dict[str, Any]:
    ref = durable_ref if isinstance(durable_ref, DurableObjectRef) else DurableObjectRef.from_dict(durable_ref)
    return {"durable_ref": ref.to_dict(), "file_sha256": file_sha256, "event": dict(event)}


def record_storage_path(item: Mapping[str, Any]) -> str:
    return durable_ref_from_record_descriptor(item).path


def record_storage_provider(item: Mapping[str, Any]) -> str:
    return durable_ref_from_record_descriptor(item).provider


def validate_ref_under_target(ref: DurableObjectRef, target: DurableStoreTarget) -> None:
    root = target.root_path.rstrip("/")
    if ref.provider != target.provider:
        raise DurableStoreRefError("durable object provider differs from active store target")
    if ref.path != root and not ref.path.startswith(root + "/"):
        raise DurableStoreRefError("durable object path escapes active store target")


def join_target_path(target: DurableStoreTarget, filename: str) -> str:
    name = _nonempty(filename, "filename")
    if "/" in name or name in {".", ".."}:
        raise DurableStoreRefError("filename must be a single path segment")
    return target.root_path.rstrip("/") + "/" + name
