from __future__ import annotations

import json
import re
from functools import lru_cache
from pathlib import Path
from typing import Any


class StructuralSchemaError(ValueError):
    """Raised when persisted JSON fails a shipped structural schema contract."""


ROOT = Path(__file__).resolve().parents[1]

_SUPPORTED_SCHEMA_KEYS = {
    "$schema", "$id", "title", "type", "additionalProperties", "properties",
    "required", "enum", "const", "items", "minLength", "minimum", "pattern",
}

def _assert_supported_schema(schema: dict[str, Any], path: str = "$schema") -> None:
    unknown = sorted(set(schema) - _SUPPORTED_SCHEMA_KEYS)
    if unknown:
        raise StructuralSchemaError(f"{path}: unsupported schema keywords {unknown}")
    props = schema.get("properties", {})
    if props is not None:
        if not isinstance(props, dict):
            raise StructuralSchemaError(f"{path}.properties: must be object")
        for key, child in props.items():
            if not isinstance(child, dict):
                raise StructuralSchemaError(f"{path}.properties.{key}: must be schema object")
            _assert_supported_schema(child, f"{path}.properties.{key}")
    if "items" in schema:
        child = schema["items"]
        if not isinstance(child, dict):
            raise StructuralSchemaError(f"{path}.items: must be schema object")
        _assert_supported_schema(child, f"{path}.items")
    if "additionalProperties" in schema:
        additional = schema["additionalProperties"]
        # This validator intentionally implements only the boolean form.
        # JSON Schema also permits a nested schema here; accepting that form
        # without evaluating it would silently weaken future schema changes.
        if not isinstance(additional, bool):
            raise StructuralSchemaError(
                f"{path}.additionalProperties: schema-valued additionalProperties is unsupported"
            )


@lru_cache(maxsize=None)
def _load_schema(name: str) -> dict[str, Any]:
    path = ROOT / "schemas" / name
    data = json.loads(path.read_text())
    if not isinstance(data, dict):
        raise StructuralSchemaError(f"schema {name} is not an object")
    _assert_supported_schema(data)
    return data


def _matches_type(value: Any, expected: str) -> bool:
    if expected == "null":
        return value is None
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "object":
        return isinstance(value, dict)
    if expected == "array":
        return isinstance(value, list)
    if expected == "boolean":
        return isinstance(value, bool)
    raise StructuralSchemaError(f"unsupported structural schema type: {expected}")


def _validate(instance: Any, schema: dict[str, Any], path: str = "$") -> None:
    if "const" in schema and instance != schema["const"]:
        raise StructuralSchemaError(f"{path}: const mismatch")
    if "enum" in schema and instance not in schema["enum"]:
        raise StructuralSchemaError(f"{path}: value outside enum")

    if "type" in schema:
        expected = schema["type"]
        allowed = expected if isinstance(expected, list) else [expected]
        if not any(_matches_type(instance, t) for t in allowed):
            raise StructuralSchemaError(f"{path}: type mismatch")

    if isinstance(instance, str):
        if "minLength" in schema and len(instance) < int(schema["minLength"]):
            raise StructuralSchemaError(f"{path}: string shorter than minLength")
        if "pattern" in schema and re.search(schema["pattern"], instance) is None:
            raise StructuralSchemaError(f"{path}: pattern mismatch")

    if isinstance(instance, int) and not isinstance(instance, bool):
        if "minimum" in schema and instance < schema["minimum"]:
            raise StructuralSchemaError(f"{path}: below minimum")

    if isinstance(instance, list) and "items" in schema:
        item_schema = schema["items"]
        for i, item in enumerate(instance):
            _validate(item, item_schema, f"{path}[{i}]")

    if isinstance(instance, dict):
        required = set(schema.get("required", ()))
        missing = sorted(required - set(instance))
        if missing:
            raise StructuralSchemaError(f"{path}: missing required properties {missing}")
        properties = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            extra = sorted(set(instance) - set(properties))
            if extra:
                raise StructuralSchemaError(f"{path}: unexpected properties {extra}")
        for key, value in instance.items():
            child = properties.get(key)
            if child is not None:
                _validate(value, child, f"{path}.{key}")


def validate_authorization_record_structure(instance: dict[str, Any]) -> None:
    """Validate only the shipped AuthorizationRecord JSON structure.

    This function does not authenticate, re-adjudicate, reserve, consume, or
    otherwise alter authority. It is a deterministic preflight shape check
    against schemas/AuthorizationRecord.schema.json.
    """
    if not isinstance(instance, dict):
        raise StructuralSchemaError("AuthorizationRecord must be a JSON object")
    _validate(instance, _load_schema("AuthorizationRecord.schema.json"))
