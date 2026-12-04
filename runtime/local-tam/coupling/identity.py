import hashlib
import json


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def digest(value):
    raw = value if isinstance(value, bytes) else canonical_json(value).encode("utf-8")
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def stable_id(prefix, *parts):
    material = "\x1f".join(str(part) for part in parts).encode("utf-8")
    return f"{prefix}:" + hashlib.sha256(material).hexdigest()

