"""Concrete Work connector adapter for authenticated Google Drive tools.

Work supplies callbacks bound to its authenticated Drive connector actions;
this module supplies exact path resolution, unique-object checks, create-once,
and independent byte readback. It contains no credentials or HTTP client.
"""
from __future__ import annotations

import hashlib
from typing import Any, Callable

from .runner import ExecutorBlocked

FOLDER_MIME = "application/vnd.google-apps.folder"


class GoogleDriveWorkCapabilities:
    def __init__(self, *, list_folder: Callable[[str], list[dict[str, Any]]],
                 metadata: Callable[[str], dict[str, Any]],
                 download: Callable[[str], bytes],
                 upload_new: Callable[[str, str, bytes], dict[str, Any]],
                 allowed_roots: tuple[str, ...],
                 inspect_scope: Callable[..., dict[str, Any]],
                 refresh_history: Callable[[], dict[str, Any]],
                 observe_effect: Callable[[dict[str, Any]], dict[str, Any]]):
        self._list_folder = list_folder
        self._metadata = metadata
        self._download = download
        self._upload_new = upload_new
        self._allowed_roots = tuple(x.rstrip("/") for x in allowed_roots)
        self._inspect_scope = inspect_scope
        self._refresh_history = refresh_history
        self._observe_effect = observe_effect

    @staticmethod
    def _parts(path: str) -> list[str]:
        if not isinstance(path, str) or not path.startswith("/Google Drive/") or ".." in path.split("/"):
            raise ExecutorBlocked("Drive path is not an absolute safe provider path")
        parts = path[len("/Google Drive/"):].split("/")
        if not parts or any(not p for p in parts):
            raise ExecutorBlocked("Drive path contains an empty component")
        return parts

    def _allowed(self, path: str) -> None:
        self._parts(path)
        if not any(path == root or path.startswith(root + "/") for root in self._allowed_roots):
            raise ExecutorBlocked("Work Drive adapter denied path outside explicit host roots")

    def _find_unique(self, folder_id: str, name: str) -> dict[str, Any] | None:
        matches = [x for x in self._list_folder(folder_id) if x.get("name") == name]
        if len(matches) > 1:
            raise ExecutorBlocked("Drive path is ambiguous because sibling names are duplicated")
        return matches[0] if matches else None

    def _folder_id(self, path: str, *, create_missing: bool = False) -> str:
        parts = self._parts(path)
        folder_id = "root"
        for name in parts:
            entry = self._find_unique(folder_id, name)
            if entry is None:
                raise FileNotFoundError(path)
            if entry.get("mime_type") != FOLDER_MIME:
                raise ExecutorBlocked("Drive path component is not a folder")
            folder_id = entry["id"]
        return folder_id

    def read_id(self, object_id: str) -> bytes:
        meta = self._metadata(object_id)
        if meta.get("id") != object_id:
            raise ExecutorBlocked("Drive metadata identity differs from requested object ID")
        return bytes(self._download(object_id))

    def read_path(self, path: str) -> bytes | None:
        self._allowed(path)
        parent, _, name = path.rpartition("/")
        folder_id = self._folder_id(parent)
        entry = self._find_unique(folder_id, name)
        if entry is None:
            return None
        if entry.get("mime_type") == FOLDER_MIME:
            raise ExecutorBlocked("expected a file but path resolves to a folder")
        meta = self._metadata(entry["id"])
        if meta.get("id") != entry["id"] or folder_id not in meta.get("parents", []):
            raise ExecutorBlocked("Drive object ID or parent identity changed during read")
        return bytes(self._download(entry["id"]))

    def create_file(self, path: str, content: bytes) -> dict[str, Any]:
        self._allowed(path)
        parent, _, name = path.rpartition("/")
        folder_id = self._folder_id(parent)
        prior = self._find_unique(folder_id, name)
        if prior is not None:
            raise ExecutorBlocked("Drive create-if-absent refused an existing destination")
        created = self._upload_new(folder_id, name, bytes(content))
        object_id = created.get("id")
        if not isinstance(object_id, str) or not object_id:
            raise ExecutorBlocked("Drive create returned no exact object ID")
        meta = self._metadata(object_id)
        if meta.get("id") != object_id or meta.get("name") != name or folder_id not in meta.get("parents", []):
            raise ExecutorBlocked("Drive created object metadata differs from requested destination")
        readback = bytes(self._download(object_id))
        if readback != content or hashlib.sha256(readback).digest() != hashlib.sha256(content).digest():
            raise ExecutorBlocked("Drive object bytes differ from exact requested payload")
        return {"object_id": object_id, "revision": meta.get("revision"),
                "sha256": hashlib.sha256(readback).hexdigest()}

    def list_paths(self, prefix: str) -> list[str]:
        self._allowed(prefix.rstrip("/"))
        result: list[str] = []
        def visit(folder_id: str, path: str) -> None:
            for item in sorted(self._list_folder(folder_id), key=lambda x: (str(x.get("name")), str(x.get("id")))):
                child = path + "/" + item["name"]
                result.append(child)
                if item.get("mime_type") == FOLDER_MIME:
                    visit(item["id"], child)
        folder_id = self._folder_id(prefix)
        visit(folder_id, prefix.rstrip("/"))
        return result

    def inspect_scope(self, **kwargs) -> dict[str, Any]:
        return self._inspect_scope(**kwargs)

    def refresh_history(self) -> dict[str, Any]:
        return self._refresh_history()

    def observe_effect(self, intent: dict[str, Any]) -> dict[str, Any]:
        return self._observe_effect(intent)
