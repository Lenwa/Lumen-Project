"""Deterministic semantic-payload serialization and digesting."""

import hashlib
import json
import math
from typing import Any, Mapping, Tuple


def _reject_non_finite(value: Any) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("non-finite floats are not permitted in semantic payloads")
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("semantic payload object keys must be strings")
            _reject_non_finite(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _reject_non_finite(item)


def canonical_json(value: Any) -> str:
    """RFC-8259 JSON with UTF-8, sorted keys, compact separators, and no NaN/Infinity."""
    _reject_non_finite(value)
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def canonical_payload_and_digest(payload: Mapping[str, Any]) -> Tuple[str, str]:
    if not isinstance(payload, Mapping):
        raise TypeError("semantic payload must be a mapping")
    encoded = canonical_json(payload)
    digest = "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    return encoded, digest
