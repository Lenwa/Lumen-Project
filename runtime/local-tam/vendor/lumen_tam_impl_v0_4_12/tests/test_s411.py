from __future__ import annotations

import pytest

from tam.schema_validation import StructuralSchemaError, _assert_supported_schema


def test_S411_S01_root_schema_valued_additional_properties_is_explicitly_unsupported():
    """A schema-valued AP cannot be accepted merely because its child keywords are supported."""
    with pytest.raises(StructuralSchemaError, match="schema-valued additionalProperties is unsupported"):
        _assert_supported_schema(
            {
                "type": "object",
                "properties": {},
                "additionalProperties": {"type": "string"},
            }
        )


def test_S411_S02_deep_schema_valued_additional_properties_cannot_hide_after_properties_and_items_recursion():
    """The same fail-closed rule holds at a deeper nested schema location."""
    schema = {
        "type": "object",
        "properties": {
            "outer": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": {"maxLength": 3},
                },
            }
        },
        "additionalProperties": False,
    }
    with pytest.raises(StructuralSchemaError, match=r"\.items\.additionalProperties: schema-valued"):
        _assert_supported_schema(schema)


def test_S411_S03_boolean_additional_properties_forms_remain_supported():
    """The narrow repair does not reject either JSON boolean AP form."""
    _assert_supported_schema(
        {"type": "object", "properties": {}, "additionalProperties": False}
    )
    _assert_supported_schema(
        {"type": "object", "properties": {}, "additionalProperties": True}
    )
