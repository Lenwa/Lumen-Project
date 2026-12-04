from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

import tam.schema_validation as schema_validation
from tam.bootstrap import load_bootstrap_config_version
from tam.ledgers import LedgerError, LocalLedgers
from tam.models import as_jsonable
from tests.helpers import auth


def _canon(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _bootstrap_row(version):
    cfg, digest = load_bootstrap_config_version(version)
    return version, digest, _canon(cfg)


def _make_v0410_predecessor_with_valid_authorization(path: Path):
    ar = auth("g411ga", "g411gt", "g411gx")
    db = sqlite3.connect(path)
    db.executescript(
        (Path(__file__).parents[1] / "schemas" / "sqlite_ledger_schema.v0.4.10.sql").read_text()
    )
    db.execute("INSERT OR REPLACE INTO schema_meta VALUES('lumen_tam_ledger','0.4.10')")
    db.execute(
        "INSERT OR REPLACE INTO trust_configuration VALUES(?,?,?,?)",
        ("runtime", *_bootstrap_row("0.4.10")),
    )
    text = _canon(as_jsonable(ar))
    digest = "sha256:" + hashlib.sha256(text.encode()).hexdigest()
    db.execute("INSERT INTO auth_records VALUES(?,?,?)", (ar.authorization_id, text, digest))
    db.execute(
        "INSERT INTO auth VALUES(?,?,?,?,?,?)",
        (ar.authorization_id, ar.transition_id, "ISSUED", None, 0, None),
    )
    db.commit()
    db.close()
    return ar, text, digest


def _write_temporary_authorization_schema(tmp_path: Path, additional_schema: dict):
    schema_root = tmp_path / "schema_root"
    schema_dir = schema_root / "schemas"
    schema_dir.mkdir(parents=True)
    shipped = json.loads(
        (Path(__file__).parents[1] / "schemas" / "AuthorizationRecord.schema.json").read_text()
    )
    shipped["properties"]["precondition_snapshot"]["additionalProperties"] = additional_schema
    (schema_dir / "AuthorizationRecord.schema.json").write_text(
        json.dumps(shipped, indent=2, sort_keys=True) + "\n"
    )
    return schema_root


def _assert_db_unchanged(path: Path, before: bytes):
    assert path.read_bytes() == before
    assert not Path(str(path) + "-wal").exists()
    assert not Path(str(path) + "-shm").exists()


def _assert_schema_variant_rejected_before_mutation(tmp_path, monkeypatch, additional_schema, name):
    path = tmp_path / name
    _make_v0410_predecessor_with_valid_authorization(path)
    before = path.read_bytes()
    schema_root = _write_temporary_authorization_schema(tmp_path / (name + "-schema"), additional_schema)

    monkeypatch.setattr(schema_validation, "ROOT", schema_root)
    schema_validation._load_schema.cache_clear()
    try:
        with pytest.raises(LedgerError, match="exact valid v0.4.7 authority record"):
            LocalLedgers(path, test_mode=False)
    finally:
        schema_validation._load_schema.cache_clear()

    _assert_db_unchanged(path, before)


def test_G411_G01_nested_unsupported_keyword_under_additional_properties_zero_mutation(
    tmp_path, monkeypatch
):
    """Temp Sol S410-03 counterexample: unsupported keyword cannot hide in a schema-valued AP."""
    _assert_schema_variant_rejected_before_mutation(
        tmp_path, monkeypatch, {"maxLength": 3}, "g411-g01.db"
    )


def test_G411_G02_schema_valued_additional_properties_rejected_even_with_supported_child_keyword(
    tmp_path, monkeypatch
):
    """The fix closes the schema-valued form itself, not merely the named maxLength example."""
    _assert_schema_variant_rejected_before_mutation(
        tmp_path, monkeypatch, {"type": "string"}, "g411-g02.db"
    )


def test_G411_G03_boolean_additional_properties_current_schema_migrates_and_preserves_authority(
    tmp_path,
):
    """Positive control: shipped boolean AP semantics remain supported and authority is untouched."""
    path = tmp_path / "g411-g03.db"
    ar, text, digest = _make_v0410_predecessor_with_valid_authorization(path)
    ledgers = LocalLedgers(path, test_mode=False)
    try:
        assert ledgers.db.execute(
            "SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'"
        ).fetchone() == ("0.4.12",)
        assert ledgers.db.execute(
            "SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'"
        ).fetchone() == _bootstrap_row("0.4.12")
        assert ledgers.db.execute(
            "SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?",
            (ar.authorization_id,),
        ).fetchone() == (text, digest)
        assert ledgers.authorization_record(ar.authorization_id) == ar
    finally:
        ledgers.db.close()
