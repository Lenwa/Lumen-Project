import sqlite3, json, threading, hashlib, re
from pathlib import Path
from dataclasses import replace
from contextlib import contextmanager
from .models import (GovernanceLifecycleRecord, AuthorizationRecord, AuditEvent, FinalityEvidence,
                     SemanticMigrationRecord, CapabilitySnapshot, RetrospectiveIntegrityEvidence, RevocationVerdict,
                     as_jsonable, authorization_from_jsonable, retrospective_evidence_from_jsonable, revocation_verdict_from_jsonable)
from .enums import AuthState, GovernanceState, SemanticEquivalence, EffectKind, EnforcementLevel, RetrospectiveDisposition
from .effect_identity import effect_scope_key
from .finality import proves_non_commit, proves_commit
from .capabilities import verify_capability_snapshot
from .trust import SystemUTCClock, parse_utc
from .bootstrap import load_sealed_bootstrap_config, load_bootstrap_config_version, BootstrapConfigError
from .schema_validation import validate_authorization_record_structure, StructuralSchemaError
from .retrospective import (
    DETERMINISTIC_REVOCATION_CLASSES,
    adjudicate_retrospective,
    forensic_binding_payload,
    validate_evidence,
    validate_verdict,
)

ALLOWED_LIFECYCLE = {
    None: {GovernanceState.ACTIVE_PENDING, GovernanceState.BLOCKED_STABLE, GovernanceState.BRANCHED, GovernanceState.QUARANTINED, GovernanceState.FAILED},
    GovernanceState.ACTIVE_PENDING: {GovernanceState.ACTIVE_PENDING, GovernanceState.BLOCKED_STABLE, GovernanceState.FAILED, GovernanceState.SUPERSEDED, GovernanceState.ABANDONED, GovernanceState.ARCHIVED_UNRESOLVED, GovernanceState.COMPLETE},
    GovernanceState.BLOCKED_STABLE: {GovernanceState.BLOCKED_STABLE, GovernanceState.ACTIVE_PENDING, GovernanceState.SUPERSEDED, GovernanceState.ABANDONED, GovernanceState.ARCHIVED_UNRESOLVED},
    GovernanceState.BRANCHED: {GovernanceState.BRANCHED, GovernanceState.SUPERSEDED, GovernanceState.ABANDONED, GovernanceState.ARCHIVED_UNRESOLVED},
    GovernanceState.QUARANTINED: {GovernanceState.QUARANTINED, GovernanceState.SUPERSEDED, GovernanceState.ABANDONED, GovernanceState.ARCHIVED_UNRESOLVED},
    GovernanceState.FAILED: {GovernanceState.ACTIVE_PENDING, GovernanceState.BLOCKED_STABLE, GovernanceState.SUPERSEDED, GovernanceState.ABANDONED, GovernanceState.ARCHIVED_UNRESOLVED},
    GovernanceState.COMPLETE: {GovernanceState.SUPERSEDED, GovernanceState.AUTHORITY_REVOKED},
    GovernanceState.SUPERSEDED: {GovernanceState.AUTHORITY_REVOKED}, GovernanceState.AUTHORITY_REVOKED:set(), GovernanceState.ABANDONED:set(), GovernanceState.ARCHIVED_UNRESOLVED:set(),
}

class LedgerError(RuntimeError): pass

def _canon(obj):
    return json.dumps(obj,sort_keys=True,separators=(',',':'),ensure_ascii=False)

def _digest_text(text):
    return 'sha256:'+hashlib.sha256(text.encode()).hexdigest()

class LocalLedgers:
    SCHEMA_VERSION = '0.4.12'
    def __init_subclass__(cls, **kwargs):
        raise TypeError('LocalLedgers is sealed and cannot be subclassed')
    EXPECTED_EXECUTION_LEASE_COLUMNS = (
        'lease_ref','authorization_id','reservation_epoch_ref','capability_snapshot_ref','capability_epoch',
        'destination_route','destination_instance_ref','destination_is_live','governed_subject','payload_identity',
        'semantic_effect_key','operation_payload_digest','precondition_digest','valid_until','lease_digest','claimed'
    )

    def __init__(self, db_path, *, trusted_issuers=None, trusted_finality_issuers=None, trusted_migration_issuers=None,
                 trusted_capability_issuers=None, test_mode=False, clock=None, provenance_root_public_keys=None):
        self.db_path=str(db_path); self._lock=threading.RLock(); self.test_mode=bool(test_mode)
        self._sealed_bootstrap_digest=None; self._provisioning_public_key_hex=None
        if self.test_mode:
            self.clock=clock or SystemUTCClock()
            self.trusted_issuers=frozenset(trusted_issuers or {'TAM_LOCAL'})
            self.trusted_finality_issuers=frozenset(trusted_finality_issuers or {'DESTINATION_FINALITY_LOCAL'})
            self.trusted_migration_issuers=frozenset(trusted_migration_issuers or {'TAM_MIGRATION_LOCAL'})
            default_caps={'TAM_CAPABILITY_AUDIT_LOCAL','TEST_CAPABILITY_AUTHORITY'}
            self.trusted_capability_issuers=frozenset(trusted_capability_issuers or default_caps)
            self.trusted_forensic_issuers=frozenset({'CANONICAL_FORENSIC_TEST'})
            self.allowed_provenance_root_issuers=frozenset({'PROVENANCE_ROOT_TEST'})
            root_keys=dict(provenance_root_public_keys or {})
            self.allowed_live_route_classes=frozenset({'HISTORY'})
        else:
            if any(x is not None for x in (trusted_issuers,trusted_finality_issuers,trusted_migration_issuers,trusted_capability_issuers,clock,provenance_root_public_keys)):
                raise LedgerError('non-test trust sets, clocks, and root keys come only from sealed bootstrap configuration')
            try:
                cfg,cfg_digest=load_sealed_bootstrap_config()
            except BootstrapConfigError as e:
                raise LedgerError(str(e)) from e
            self._sealed_bootstrap_digest=cfg_digest; self.clock=SystemUTCClock()
            self.trusted_issuers=frozenset(cfg['trusted_issuers'])
            self.trusted_finality_issuers=frozenset(cfg['trusted_finality_issuers'])
            self.trusted_migration_issuers=frozenset(cfg['trusted_migration_issuers'])
            self.trusted_capability_issuers=frozenset(cfg['trusted_capability_issuers'])
            self.trusted_forensic_issuers=frozenset(cfg['trusted_forensic_issuers'])
            self.allowed_provenance_root_issuers=frozenset(cfg['allowed_provenance_root_issuers'])
            root_keys={k:bytes.fromhex(v) for k,v in cfg['provenance_root_public_keys'].items()}
            self._provisioning_public_key_hex=cfg['provisioning_authority']['public_key_hex']
            self._provisioning_issuer_ref=cfg['provisioning_authority']['issuer_ref']
            self.allowed_live_route_classes=frozenset(cfg.get('allowed_live_route_classes',()))
        if not self.test_mode and 'TEST_CAPABILITY_AUTHORITY' in self.trusted_capability_issuers:
            raise LedgerError('test capability authority forbidden outside test mode')
        self.db=sqlite3.connect(self.db_path, isolation_level=None, check_same_thread=False, timeout=10)
        # The startup/migration failure boundary must be checked before any
        # durable connection setting or schema mutation is applied.
        self.db.execute('PRAGMA foreign_keys=ON')
        self._preflight_schema_upgrade()
        self.db.execute('PRAGMA journal_mode=WAL'); self.db.execute('PRAGMA synchronous=FULL')
        self._prepare_schema_upgrade()
        self._init()
        self._verify_schema_gate()
        self._bind_sealed_trust_configuration()
        self._bootstrap_provenance_root_verifiers(root_keys)

    def _schema_sql_path(self):
        return Path(__file__).resolve().parents[1] / 'schemas' / 'sqlite_ledger_schema.v0.4.12.sql'

    def _migration_v044_v045_path(self):
        return Path(__file__).resolve().parents[1] / 'schemas' / 'migrations' / 'sqlite_ledger_v0.4.4_to_v0.4.5.sql'

    def _migration_v045_v046_path(self):
        return Path(__file__).resolve().parents[1] / 'schemas' / 'migrations' / 'sqlite_ledger_v0.4.5_to_v0.4.6.sql'

    def _migration_v046_v047_path(self):
        return Path(__file__).resolve().parents[1] / 'schemas' / 'migrations' / 'sqlite_ledger_v0.4.6_to_v0.4.7.sql'

    def _migration_v047_v048_path(self):
        return Path(__file__).resolve().parents[1] / 'schemas' / 'migrations' / 'sqlite_ledger_v0.4.7_to_v0.4.8.sql'

    def _migration_v048_v049_path(self):
        return Path(__file__).resolve().parents[1] / 'schemas' / 'migrations' / 'sqlite_ledger_v0.4.8_to_v0.4.9.sql'

    def _schema_sql_path_for_version(self, version):
        return Path(__file__).resolve().parents[1] / 'schemas' / f'sqlite_ledger_schema.v{version}.sql'

    def _table_columns(self, table):
        return tuple(r[1] for r in self.db.execute(f'PRAGMA table_info({table})').fetchall())

    @staticmethod
    def _normalize_schema_sql(sql):
        text=' '.join((sql or '').replace('\n',' ').split()).strip().lower()
        text=re.sub(r'\s*([(),])\s*',r'\1',text)
        return text

    @classmethod
    def _schema_contract_fingerprint(cls, conn):
        rows=conn.execute("SELECT type,name,sql FROM sqlite_master WHERE type IN ('table','index','view','trigger') AND name NOT LIKE 'sqlite_%' ORDER BY type,name").fetchall()
        material=[(t,n,cls._normalize_schema_sql(sql)) for t,n,sql in rows]
        return _digest_text(_canon(material))

    def _expected_schema_fingerprint(self):
        mem=sqlite3.connect(':memory:')
        try:
            mem.executescript(self._schema_sql_path().read_text())
            return self._schema_contract_fingerprint(mem)
        finally:
            mem.close()

    def _legacy_authorization_count(self):
        exists=self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='auth_records'").fetchone()
        return int(self.db.execute('SELECT COUNT(*) FROM auth_records').fetchone()[0]) if exists else 0

    def _schema_version(self):
        meta_exists=self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_meta'").fetchone()
        if not meta_exists:
            return None
        row=self.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()
        return row[0] if row else None

    def _has_persistent_sqlite_state(self):
        """True unless this is a genuinely schema-empty SQLite database.

        Row counts are insufficient: an empty predecessor schema is still durable
        state and must not be silently adopted when its required identity is missing.
        """
        row=self.db.execute("SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' LIMIT 1").fetchone()
        if row:
            return True
        # Nondefault file-level identity is also durable state even without objects.
        if int(self.db.execute('PRAGMA user_version').fetchone()[0]) != 0:
            return True
        if int(self.db.execute('PRAGMA application_id').fetchone()[0]) != 0:
            return True
        return False

    def _expected_schema_fingerprint_for_version(self, version):
        path=self._schema_sql_path_for_version(version)
        if not path.exists():
            raise LedgerError(f'no pinned predecessor DDL for schema version {version}')
        mem=sqlite3.connect(':memory:')
        try:
            mem.executescript(path.read_text())
            return self._schema_contract_fingerprint(mem)
        finally:
            mem.close()

    def _validate_authorization_records_preflight(self, version):
        exists=self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='auth_records'").fetchone()
        if not exists:
            return
        rows=self.db.execute('SELECT authorization_id,record_json,record_digest FROM auth_records').fetchall()
        if version in ('0.4.5','0.4.6') and rows:
            raise LedgerError('pre-v0.4.7 AuthorizationRecords require governed reissue from authoritative decision evidence before startup')
        if version not in ('0.4.7','0.4.8','0.4.9','0.4.10','0.4.11','0.4.12'):
            return
        for authorization_id,text,digest in rows:
            try:
                if _digest_text(text) != digest:
                    raise ValueError('digest mismatch')
                data=json.loads(text)
                if data.get('schema_version') != '0.4.7':
                    raise ValueError('legacy record schema')
                # Structural validity is distinct from dataclass decoding. Enforce
                # the shipped v0.4.7 AuthorizationRecord JSON schema before any
                # migration mutation, without re-adjudicating authority.
                validate_authorization_record_structure(data)
                record=authorization_from_jsonable(data)
                if record.authorization_id != authorization_id:
                    raise ValueError('authorization id mismatch')
                if _canon(as_jsonable(record)) != text:
                    raise ValueError('noncanonical record serialization')
            except Exception as e:
                raise LedgerError('persisted AuthorizationRecord is not an exact valid v0.4.7 authority record; startup aborted before mutation') from e

    def _preflight_schema_upgrade(self):
        """Establish predecessor identity and integrity before any durable mutation."""
        version=self._schema_version()
        if version is None:
            if self._has_persistent_sqlite_state():
                raise LedgerError('persistent predecessor is missing required schema_meta identity; startup aborted before mutation')
            return
        supported={'0.4.5','0.4.6','0.4.7','0.4.8','0.4.9','0.4.10','0.4.11','0.4.12'}
        if version not in supported:
            if self._legacy_authorization_count():
                raise LedgerError('unknown predecessor schema with legacy AuthorizationRecords; governed reconciliation/reissue required before startup')
            raise LedgerError('unsupported predecessor schema version; startup aborted before mutation')
        # A supported version label is not sufficient authority to migrate: the
        # complete claimed predecessor DDL must match its pinned contract first.
        if self._schema_contract_fingerprint(self.db) != self._expected_schema_fingerprint_for_version(version):
            raise LedgerError('claimed predecessor schema DDL does not match pinned contract; startup aborted before mutation')
        self._validate_authorization_records_preflight(version)

    def _expected_persisted_trust_row(self, version):
        cfg,digest=load_bootstrap_config_version(version)
        return (cfg['config_version'],digest,_canon(cfg))

    def _validate_predecessor_trust_configuration(self, version):
        if self.test_mode:
            return
        row=self.db.execute("SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'").fetchone()
        if row != self._expected_persisted_trust_row(version):
            raise LedgerError('persisted predecessor trust configuration does not match the pinned migration source')

    def _write_current_trust_configuration_in_tx(self):
        if self.test_mode:
            return
        cfg,digest=load_sealed_bootstrap_config(); val=(cfg['config_version'],digest,_canon(cfg))
        self.db.execute("DELETE FROM trust_configuration WHERE config_id='runtime'")
        self.db.execute('INSERT INTO trust_configuration VALUES(?,?,?,?)',('runtime',*val))

    def _prepare_schema_upgrade(self):
        version=self._schema_version()
        lease_exists=self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='execution_leases'").fetchone()
        if lease_exists and self._table_columns('execution_leases')!=self.EXPECTED_EXECUTION_LEASE_COLUMNS:
            count=self.db.execute('SELECT COUNT(*) FROM execution_leases').fetchone()[0]
            if count: raise LedgerError('legacy execution lease schema has live rows; governed reconciliation required before startup')
            tables=[r[0] for r in self.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall()]
            if version is None and not self._has_persistent_sqlite_state():
                self.db.execute('PRAGMA foreign_keys=OFF')
                for t in tables: self.db.execute(f'DROP TABLE IF EXISTS {t}')
                self.db.execute('PRAGMA foreign_keys=ON')
                lease_exists=False; version=None
            else:
                self.db.executescript(self._migration_v044_v045_path().read_text())
                version='0.4.5'

        if version in ('0.4.5','0.4.6','0.4.7','0.4.8','0.4.9','0.4.10','0.4.11'):
            self._validate_predecessor_trust_configuration(version)
            self.db.execute('BEGIN IMMEDIATE')
            try:
                # Install only additive structural changes while the predecessor version is still authoritative.
                if version=='0.4.5':
                    self.db.execute('CREATE TABLE IF NOT EXISTS route_admissions(route_id TEXT NOT NULL, destination_instance_ref TEXT NOT NULL, source_ref TEXT NOT NULL, admitted INTEGER NOT NULL CHECK(admitted=1), record_digest TEXT NOT NULL, PRIMARY KEY(route_id,destination_instance_ref))')
                self.db.execute('CREATE TABLE IF NOT EXISTS retrospective_integrity_evidence(evidence_id TEXT PRIMARY KEY, challenged_transition_id TEXT NOT NULL, challenged_checkpoint_hash TEXT NOT NULL, record_json TEXT NOT NULL, record_digest TEXT NOT NULL)')
                self.db.execute('CREATE TABLE IF NOT EXISTS revocation_verdicts(verdict_id TEXT PRIMARY KEY, evidence_id TEXT NOT NULL, challenged_transition_id TEXT NOT NULL, disposition TEXT NOT NULL, record_json TEXT NOT NULL, record_digest TEXT NOT NULL, FOREIGN KEY(evidence_id) REFERENCES retrospective_integrity_evidence(evidence_id))')
                self._write_current_trust_configuration_in_tx()
                self.db.execute("UPDATE schema_meta SET schema_version='0.4.12' WHERE schema_name='lumen_tam_ledger'")
                self.db.execute('COMMIT')
            except Exception:
                self.db.execute('ROLLBACK'); raise

    def _init(self):
        self.db.executescript(self._schema_sql_path().read_text())
        row=self.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()
        if row and row[0]!=self.SCHEMA_VERSION: raise LedgerError('ledger schema version mismatch')
        if not row: self.db.execute('INSERT INTO schema_meta(schema_name,schema_version) VALUES(?,?)',('lumen_tam_ledger',self.SCHEMA_VERSION))

    def _verify_schema_gate(self):
        if self._table_columns('execution_leases')!=self.EXPECTED_EXECUTION_LEASE_COLUMNS:
            raise LedgerError('runtime execution lease schema does not match v0.4.12 contract')
        row=self.db.execute("SELECT schema_version FROM schema_meta WHERE schema_name='lumen_tam_ledger'").fetchone()
        if not row or row[0]!=self.SCHEMA_VERSION: raise LedgerError('startup schema gate failed')
        if self._schema_contract_fingerprint(self.db)!=self._expected_schema_fingerprint():
            raise LedgerError('startup schema constraint/index/FK fingerprint mismatch')

    @property
    def sealed_runtime_bound(self):
        return bool((not self.test_mode) and self._sealed_bootstrap_digest)

    def _bind_sealed_trust_configuration(self):
        if self.test_mode: return
        cfg,_=load_sealed_bootstrap_config(); text=_canon(cfg)
        with self._tx():
            row=self.db.execute("SELECT config_version,config_digest,config_json FROM trust_configuration WHERE config_id='runtime'").fetchone()
            val=(cfg['config_version'],self._sealed_bootstrap_digest,text)
            if row and row!=val: raise LedgerError('sealed trust configuration changed for existing store')
            if not row: self.db.execute('INSERT INTO trust_configuration VALUES(?,?,?,?)',('runtime',*val))

    @contextmanager
    def _tx(self):
        with self._lock:
            self.db.execute('BEGIN IMMEDIATE')
            try:
                yield; self.db.execute('COMMIT')
            except Exception:
                self.db.execute('ROLLBACK'); raise

    def close(self): self.db.close()

    def _insert_trusted_object(self, object_ref, *, object_kind, issuer_ref, payload):
        if not object_ref or not object_kind or not issuer_ref: raise LedgerError('trusted object identity required')
        trusted=(self.trusted_issuers | self.trusted_finality_issuers | self.trusted_migration_issuers |
                 self.trusted_capability_issuers | self.trusted_forensic_issuers)
        if issuer_ref not in trusted: raise LedgerError('untrusted trusted-object issuer')
        text=_canon(payload); digest=_digest_text(text)
        with self._tx():
            row=self.db.execute('SELECT object_kind,issuer_ref,payload_json,payload_digest FROM trusted_objects WHERE object_ref=?',(object_ref,)).fetchone()
            val=(object_kind,issuer_ref,text,digest)
            if row:
                if row!=val: raise LedgerError('trusted object changed')
                return
            self.db.execute('INSERT INTO trusted_objects VALUES(?,?,?,?,?)',(object_ref,*val))

    def register_trusted_object(self, object_ref, *, object_kind, issuer_ref, payload):
        if not self.test_mode:
            raise LedgerError('runtime trusted-object authority provisioning is sealed; use signed provisioning permit')
        return self._insert_trusted_object(object_ref,object_kind=object_kind,issuer_ref=issuer_ref,payload=payload)

    def _verify_provisioning_permit(self, permit, *, purpose, object_ref, object_kind, issuer_ref, payload_digest):
        if self.test_mode: return True
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
        if not isinstance(permit,dict): raise LedgerError('signed provisioning permit required')
        signature_hex=permit.get('signature_hex'); claim=permit.get('claim')
        if not signature_hex or not isinstance(claim,dict): raise LedgerError('malformed provisioning permit')
        expected={'purpose':purpose,'object_ref':object_ref,'object_kind':object_kind,'issuer_ref':issuer_ref,'payload_digest':payload_digest}
        if any(claim.get(k)!=v for k,v in expected.items()): raise LedgerError('provisioning permit claim mismatch')
        if claim.get('provisioning_issuer_ref')!=self._provisioning_issuer_ref: raise LedgerError('provisioning permit issuer mismatch')
        valid_until=claim.get('valid_until')
        if not valid_until or parse_utc(self.clock.now())>=parse_utc(valid_until): raise LedgerError('provisioning permit expired')
        material=_canon(claim).encode()
        try:
            Ed25519PublicKey.from_public_bytes(bytes.fromhex(self._provisioning_public_key_hex)).verify(bytes.fromhex(signature_hex),material)
        except Exception as e:
            raise LedgerError('provisioning permit signature invalid') from e
        return True

    def provision_trusted_object(self, object_ref, *, object_kind, issuer_ref, payload, permit):
        text=_canon(payload); digest=_digest_text(text)
        self._verify_provisioning_permit(permit,purpose='TRUSTED_OBJECT_PROVISION',object_ref=object_ref,object_kind=object_kind,issuer_ref=issuer_ref,payload_digest=digest)
        return self._insert_trusted_object(object_ref,object_kind=object_kind,issuer_ref=issuer_ref,payload=payload)

    def trusted_object(self, object_ref, *, object_kind=None, issuer_ref=None):
        row=self.db.execute('SELECT object_kind,issuer_ref,payload_json,payload_digest FROM trusted_objects WHERE object_ref=?',(object_ref,)).fetchone()
        if not row: raise LedgerError('trusted object not resolved')
        kind,issuer,text,digest=row
        if _digest_text(text)!=digest: raise LedgerError('trusted object integrity failure')
        if object_kind is not None and kind!=object_kind: raise LedgerError('trusted object kind mismatch')
        if issuer_ref is not None and issuer!=issuer_ref: raise LedgerError('trusted object issuer mismatch')
        return json.loads(text)

    # ----- Controlled authority/capability registries -----
    def register_decision_proof(self, proof_ref, *, issuer_ref, decision_event_digest, evidence_ref, created_at='now'):
        if issuer_ref not in self.trusted_issuers: raise LedgerError('untrusted decision-proof issuer')
        if not proof_ref or not decision_event_digest or not evidence_ref: raise LedgerError('decision proof must resolve to evidence and event digest')
        if self.test_mode and not self.db.execute('SELECT 1 FROM trusted_objects WHERE object_ref=?',(evidence_ref,)).fetchone():
            self.register_trusted_object(evidence_ref,object_kind='DECISION_EVIDENCE',issuer_ref=issuer_ref,payload={'decision_event_digest':decision_event_digest})
        evidence=self.trusted_object(evidence_ref,object_kind='DECISION_EVIDENCE',issuer_ref=issuer_ref)
        if evidence.get('decision_event_digest') != decision_event_digest: raise LedgerError('decision evidence must exactly bind event digest')
        with self._tx():
            existing=self.db.execute('SELECT issuer_ref,decision_event_digest,evidence_ref FROM decision_proofs WHERE proof_ref=?',(proof_ref,)).fetchone()
            val=(issuer_ref,decision_event_digest,evidence_ref)
            if existing:
                if existing!=val: raise LedgerError('decision proof changed')
                return
            by_event=self.db.execute('SELECT proof_ref FROM decision_proofs WHERE decision_event_digest=?',(decision_event_digest,)).fetchone()
            if by_event: raise LedgerError('same trusted decision event cannot be aliased under a fresh proof reference')
            self.db.execute('INSERT INTO decision_proofs VALUES(?,?,?,?,?)',(proof_ref,issuer_ref,decision_event_digest,evidence_ref,created_at))

    def register_authority_decision(self, decision_ref, authority_instance_ref, *, issuer_ref='TAM_LOCAL', decision_proof_ref=None, created_at='now', parent_decision_ref=None):
        if issuer_ref not in self.trusted_issuers: raise LedgerError('untrusted authority decision issuer')
        if not decision_proof_ref: raise LedgerError('trusted authority decision proof required')
        proof=self.db.execute('SELECT issuer_ref FROM decision_proofs WHERE proof_ref=?',(decision_proof_ref,)).fetchone()
        if not proof or proof[0]!=issuer_ref: raise LedgerError('decision proof is not resolved in trusted proof registry')
        with self._tx():
            existing=self.db.execute('SELECT authority_instance_ref,issuer_ref,decision_proof_ref FROM authority_decisions WHERE decision_ref=?',(decision_ref,)).fetchone()
            if existing:
                if existing!=(authority_instance_ref,issuer_ref,decision_proof_ref): raise LedgerError('authorization decision reissue changed authority instance, issuer, or proof')
                return
            proof_use=self.db.execute('SELECT decision_ref,authority_instance_ref FROM authority_decisions WHERE decision_proof_ref=?',(decision_proof_ref,)).fetchone()
            if proof_use and proof_use!=(decision_ref,authority_instance_ref): raise LedgerError('same trusted decision proof cannot mint fresh decision identity')
            by_instance=self.db.execute('SELECT decision_ref FROM authority_decisions WHERE authority_instance_ref=?',(authority_instance_ref,)).fetchone()
            if by_instance and by_instance[0]!=decision_ref: raise LedgerError('authority instance cannot represent two distinct decisions')
            self.db.execute('INSERT INTO authority_decisions VALUES(?,?,?,?,?,?)',(decision_ref,authority_instance_ref,issuer_ref,decision_proof_ref,created_at,parent_decision_ref))

    def register_capability_measurement(self, snapshot:CapabilitySnapshot, *, measurement_proof_ref, measurement_source_ref,
                                        attestation_kind='MEASURED_HOST_AUDIT', make_current=True):
        if snapshot.issuer_ref not in self.trusted_capability_issuers: raise LedgerError('untrusted capability issuer')
        if attestation_kind!='MEASURED_HOST_AUDIT': raise LedgerError('capability measurement must originate from measured host audit interface')
        if not measurement_proof_ref or not measurement_source_ref: raise LedgerError('capability measurement provenance required')
        if self.test_mode:
            if not self.db.execute('SELECT 1 FROM trusted_objects WHERE object_ref=?',(measurement_source_ref,)).fetchone():
                self.register_trusted_object(measurement_source_ref,object_kind='CAPABILITY_MEASUREMENT_SOURCE',issuer_ref=snapshot.issuer_ref,payload={'source_ref':measurement_source_ref,'measurement_kind':'test-measured-host-audit'})
            if not self.db.execute('SELECT 1 FROM trusted_objects WHERE object_ref=?',(measurement_proof_ref,)).fetchone():
                self.register_trusted_object(measurement_proof_ref,object_kind='CAPABILITY_MEASUREMENT_PROOF',issuer_ref=snapshot.issuer_ref,payload={'snapshot_ref':snapshot.snapshot_ref,'source_ref':measurement_source_ref})
        source=self.trusted_object(measurement_source_ref,object_kind='CAPABILITY_MEASUREMENT_SOURCE',issuer_ref=snapshot.issuer_ref)
        proof=self.trusted_object(measurement_proof_ref,object_kind='CAPABILITY_MEASUREMENT_PROOF',issuer_ref=snapshot.issuer_ref)
        if source.get('source_ref') != measurement_source_ref: raise LedgerError('capability measurement source must bind its exact identity')
        if proof.get('snapshot_ref') != snapshot.snapshot_ref or proof.get('source_ref') != measurement_source_ref:
            raise LedgerError('capability measurement proof must exactly bind snapshot and source')
        if not verify_capability_snapshot(snapshot,trusted_issuers=self.trusted_capability_issuers,now=self.clock.now()):
            raise LedgerError('capability snapshot invalid or stale at registration')
        record=_canon(as_jsonable(snapshot)); digest=_digest_text(record)
        with self._tx():
            existing=self.db.execute('SELECT snapshot_json,snapshot_digest,measurement_proof_ref,measurement_source_ref,attestation_kind FROM capability_measurements WHERE snapshot_ref=?',(snapshot.snapshot_ref,)).fetchone()
            val=(record,digest,measurement_proof_ref,measurement_source_ref,attestation_kind)
            if existing and existing!=val: raise LedgerError('capability measurement provenance is immutable for a snapshot')
            if make_current: self.db.execute('UPDATE capability_measurements SET is_current=0')
            if existing:
                self.db.execute('UPDATE capability_measurements SET is_current=? WHERE snapshot_ref=?',(1 if make_current else 0,snapshot.snapshot_ref))
            else:
                self.db.execute('INSERT INTO capability_measurements VALUES(?,?,?,?,?,?,?)',
                    (snapshot.snapshot_ref,record,digest,measurement_proof_ref,measurement_source_ref,attestation_kind,1 if make_current else 0))

    def current_capability_snapshot(self):
        row=self.db.execute('SELECT snapshot_json,snapshot_digest,attestation_kind FROM capability_measurements WHERE is_current=1 ORDER BY rowid DESC LIMIT 1').fetchone()
        if not row: raise LedgerError('no current measured capability snapshot')
        text,digest,kind=row
        if _digest_text(text)!=digest or kind!='MEASURED_HOST_AUDIT': raise LedgerError('capability measurement store integrity failure')
        prov=self.db.execute('SELECT measurement_proof_ref,measurement_source_ref FROM capability_measurements WHERE is_current=1 ORDER BY rowid DESC LIMIT 1').fetchone()
        if not prov: raise LedgerError('capability measurement provenance missing')
        self.trusted_object(prov[0],object_kind='CAPABILITY_MEASUREMENT_PROOF')
        self.trusted_object(prov[1],object_kind='CAPABILITY_MEASUREMENT_SOURCE')
        d=json.loads(text)
        d['enforcement_level']=EnforcementLevel(d['enforcement_level'])
        return CapabilitySnapshot(**d)

    # ----- Semantic lineage -----
    def register_semantic_migration(self, rec:SemanticMigrationRecord):
        if rec.issuer_ref not in self.trusted_migration_issuers: raise LedgerError('untrusted semantic migration issuer')
        if not rec.proof_ref: raise LedgerError('semantic migration proof required')
        if self.test_mode and not self.db.execute('SELECT 1 FROM trusted_objects WHERE object_ref=?',(rec.proof_ref,)).fetchone():
            self.register_trusted_object(rec.proof_ref,object_kind='SEMANTIC_MIGRATION_PROOF',issuer_ref=rec.issuer_ref,payload={'migration_ref':rec.migration_ref,'route_id':rec.route_id,'predecessor_version':rec.predecessor_version,'predecessor_effect_key':rec.predecessor_effect_key,'predecessor_semantic_identity_ref':rec.predecessor_semantic_identity_ref,'successor_version':rec.successor_version,'successor_effect_key':rec.successor_effect_key,'successor_semantic_identity_ref':rec.successor_semantic_identity_ref,'relation':rec.relation.value if hasattr(rec.relation,'value') else str(rec.relation)})
        proof=self.trusted_object(rec.proof_ref,object_kind='SEMANTIC_MIGRATION_PROOF',issuer_ref=rec.issuer_ref)
        expected={'migration_ref':rec.migration_ref,'route_id':rec.route_id,'predecessor_version':rec.predecessor_version,'predecessor_effect_key':rec.predecessor_effect_key,'predecessor_semantic_identity_ref':rec.predecessor_semantic_identity_ref,'successor_version':rec.successor_version,'successor_effect_key':rec.successor_effect_key,'successor_semantic_identity_ref':rec.successor_semantic_identity_ref,'relation':rec.relation.value if hasattr(rec.relation,'value') else str(rec.relation)}
        if any(proof.get(k)!=v for k,v in expected.items()): raise LedgerError('semantic migration proof must exactly bind full predecessor-to-successor claim')
        relation=rec.relation.value if hasattr(rec.relation,'value') else str(rec.relation)
        if relation==SemanticEquivalence.UNKNOWN.value: raise LedgerError('UNKNOWN semantic migration cannot authorize continuity')
        if relation==SemanticEquivalence.SEMANTICALLY_EQUIVALENT.value and rec.predecessor_semantic_identity_ref!=rec.successor_semantic_identity_ref:
            raise LedgerError('equivalent migration must preserve stable semantic identity')
        with self._tx():
            existing=self.db.execute('SELECT route_id,predecessor_version,predecessor_effect_key,predecessor_semantic_identity_ref,successor_version,successor_effect_key,successor_semantic_identity_ref,relation,issuer_ref,proof_ref FROM semantic_migrations WHERE migration_ref=?',(rec.migration_ref,)).fetchone()
            val=(rec.route_id,rec.predecessor_version,rec.predecessor_effect_key,rec.predecessor_semantic_identity_ref,rec.successor_version,rec.successor_effect_key,rec.successor_semantic_identity_ref,relation,rec.issuer_ref,rec.proof_ref)
            if existing:
                if existing!=val: raise LedgerError('semantic migration record changed')
                return
            self.db.execute('INSERT INTO semantic_migrations VALUES(?,?,?,?,?,?,?,?,?,?,?)',(rec.migration_ref,*val))

    def _migration_valid_for(self, migration_ref, route_id, version, key, semantic_identity_ref):
        if not migration_ref: return False
        row=self.db.execute('SELECT predecessor_version,predecessor_effect_key,predecessor_semantic_identity_ref,successor_version,successor_effect_key,successor_semantic_identity_ref,relation FROM semantic_migrations WHERE migration_ref=? AND route_id=?',(migration_ref,route_id)).fetchone()
        if not row: return False
        pv,pk,pi,sv,sk,si,rel=row
        if not (sv==version and sk==key and si==semantic_identity_ref and rel==SemanticEquivalence.SEMANTICALLY_EQUIVALENT.value): return False
        pred=self.db.execute('SELECT semantic_identity_ref,relation FROM semantic_aliases WHERE route_id=? AND canonical_effect_version=? AND semantic_effect_key=?',(route_id,pv,pk)).fetchone()
        return bool(pred and pred[0]==pi and pred[1]==SemanticEquivalence.SEMANTICALLY_EQUIVALENT.value and pi==si)

    def register_semantic_alias(self, route_id, canonical_effect_version, semantic_effect_key, semantic_identity_ref, *, relation=SemanticEquivalence.SEMANTICALLY_EQUIVALENT, predecessor_effect_key=None, migration_ref=None):
        relation=relation.value if hasattr(relation,'value') else str(relation)
        with self._tx():
            row=self.db.execute('SELECT semantic_identity_ref,relation,migration_ref FROM semantic_aliases WHERE route_id=? AND canonical_effect_version=? AND semantic_effect_key=?',(route_id,canonical_effect_version,semantic_effect_key)).fetchone()
            if row:
                if row!=(semantic_identity_ref,relation,migration_ref): raise LedgerError('semantic alias conflicts with existing identity')
                return
            prior_same_identity=self.db.execute('SELECT canonical_effect_version,semantic_effect_key FROM semantic_aliases WHERE route_id=? AND semantic_identity_ref=? ORDER BY rowid LIMIT 1',(route_id,semantic_identity_ref)).fetchone()
            if prior_same_identity and prior_same_identity!=(canonical_effect_version,semantic_effect_key):
                if not self._migration_valid_for(migration_ref,route_id,canonical_effect_version,semantic_effect_key,semantic_identity_ref):
                    raise LedgerError('cross-version semantic continuity requires full trusted predecessor-to-successor migration proof')
            self.db.execute('INSERT INTO semantic_aliases VALUES(?,?,?,?,?,?,?)',(route_id,canonical_effect_version,semantic_effect_key,semantic_identity_ref,relation,predecessor_effect_key,migration_ref))

    def semantic_identity_for_key(self, route_id, canonical_effect_version, semantic_effect_key):
        row=self.db.execute('SELECT semantic_identity_ref,relation FROM semantic_aliases WHERE route_id=? AND canonical_effect_version=? AND semantic_effect_key=?',(route_id,canonical_effect_version,semantic_effect_key)).fetchone()
        return row[0] if row and row[1]==SemanticEquivalence.SEMANTICALLY_EQUIVALENT.value else None

    # ----- Authorization/effect ledgers -----
    def _validate_authorization_ranges(self, a:AuthorizationRecord):
        if not isinstance(a.effect_budget,int) or isinstance(a.effect_budget,bool) or a.effect_budget < 1:
            raise LedgerError('effect_budget must be an integer >= 1')
        if not isinstance(a.compensation_budget,int) or isinstance(a.compensation_budget,bool) or a.compensation_budget < 0:
            raise LedgerError('compensation_budget must be an integer >= 0')
        if not isinstance(a.effects_consumed,int) or isinstance(a.effects_consumed,bool) or a.effects_consumed < 0 or a.effects_consumed > a.effect_budget:
            raise LedgerError('effects_consumed outside authorized budget')
        if not isinstance(a.compensation_depth,int) or isinstance(a.compensation_depth,bool) or a.compensation_depth < 0:
            raise LedgerError('compensation_depth must be >= 0')
        if not isinstance(a.max_compensation_depth,int) or isinstance(a.max_compensation_depth,bool) or a.max_compensation_depth < 0:
            raise LedgerError('max_compensation_depth must be >= 0')

    def _validate_compensation(self,a:AuthorizationRecord):
        if a.effect_kind!=EffectKind.COMPENSATION: return None
        if not a.compensation_target_ref: raise LedgerError('compensation target authorization required')
        parent=self.authorization_record(a.compensation_target_ref)
        parent_id=parent.authorization_id
        parent_root=parent.compensation_root_effect_ref
        parent_depth=parent.compensation_depth
        parent_max=parent.max_compensation_depth
        root=parent_root or parent_id; depth=int(parent_depth)+1; max_depth=min(int(a.max_compensation_depth),int(parent_max))
        if depth>max_depth: raise LedgerError('compensation depth exceeds bounded recovery policy')
        if a.compensation_root_effect_ref and a.compensation_root_effect_ref!=root: raise LedgerError('compensation root lineage mismatch')
        if a.compensation_parent_effect_ref and a.compensation_parent_effect_ref!=parent_id: raise LedgerError('compensation parent lineage mismatch')
        if a.compensation_depth not in (0,depth): raise LedgerError('compensation depth mismatch')
        if a.authorization_id in {root,parent_id}: raise LedgerError('compensation lineage cycle')
        budget=self.db.execute('SELECT total,allocated FROM recovery_budgets WHERE root_authorization_id=?',(root,)).fetchone()
        if not budget: raise LedgerError('root authorization has no consumable recovery budget')
        total,allocated=budget
        if allocated + a.effect_budget > total: raise LedgerError('compensation recovery budget exhausted or fan-out amplification attempted')
        return root,parent_id,depth,max_depth

    def _authorization_claim(self, a:AuthorizationRecord):
        return {
          'adjudication_id':a.adjudication_id,'destination':a.destination.value,'destination_instance_ref':a.destination_instance_ref,
          'governed_subject':a.governed_subject,'payload_identity':a.payload_identity,'operation_payload_digest':a.operation_payload_digest,
          'policy_id':a.policy_id,'policy_version':a.policy_version,'authority_basis_refs':list(a.authority_basis_refs),
          'precondition_snapshot':a.precondition_snapshot,'authorized_completion_criterion':a.authorized_completion_criterion,
          'effect_budget':a.effect_budget,'compensation_budget':a.compensation_budget,'authority_instance_ref':a.authority_instance_ref,
          'route_enforcement_snapshot':a.route_enforcement_snapshot.value,'effect_kind':a.effect_kind.value,
          'compensation_target_ref':a.compensation_target_ref,'dedupe_evidence_valid_until':a.dedupe_evidence_valid_until,
          'semantic_identity_ref':a.semantic_identity_ref,'capability_snapshot_ref':a.capability_snapshot_ref,
          'capability_epoch':a.capability_epoch,'durability_profile_version':a.durability_profile_version,
          'max_compensation_depth':a.max_compensation_depth,'expires_at':a.expires_at
        }

    def _validate_decision_claim_for_authorization(self, a:AuthorizationRecord):
        proof=self.db.execute('SELECT evidence_ref FROM decision_proofs WHERE proof_ref=?',(a.issuer_proof_ref,)).fetchone()
        if not proof: raise LedgerError('authorization decision proof is not resolved')
        evidence=self.trusted_object(proof[0],object_kind='DECISION_EVIDENCE',issuer_ref=a.issuer_ref)
        claim=evidence.get('authorization_claim'); claim_digest=evidence.get('authorization_claim_digest')
        if not isinstance(claim,dict) or not claim_digest or _digest_text(_canon(claim))!=claim_digest:
            raise LedgerError('decision evidence lacks an integrity-bound authorization claim')
        expected=self._authorization_claim(a)
        if claim!=expected: raise LedgerError('authorization broadens or changes trusted decision claim')
        return claim_digest

    def _ensure_test_decision_proof_in_tx(self, a:AuthorizationRecord):
        if self.db.execute('SELECT 1 FROM decision_proofs WHERE proof_ref=?',(a.issuer_proof_ref,)).fetchone(): return
        if not self.test_mode: raise LedgerError('authorization decision proof is not pre-resolved')
        event_digest='test-event:'+hashlib.sha256(a.issuer_proof_ref.encode()).hexdigest()
        evidence_ref='test-fixture:'+a.issuer_proof_ref
        if not self.db.execute('SELECT 1 FROM trusted_objects WHERE object_ref=?',(evidence_ref,)).fetchone():
            claim=self._authorization_claim(a); payload=_canon({'decision_event_digest':event_digest,'authorization_claim':claim,'authorization_claim_digest':_digest_text(_canon(claim))}); dig=_digest_text(payload)
            self.db.execute('INSERT INTO trusted_objects VALUES(?,?,?,?,?)',(evidence_ref,'DECISION_EVIDENCE',a.issuer_ref,payload,dig))
        self.db.execute('INSERT INTO decision_proofs VALUES(?,?,?,?,?)',(a.issuer_proof_ref,a.issuer_ref,event_digest,evidence_ref,a.issued_at or 'now'))

    def _register_authority_decision_in_tx(self, a:AuthorizationRecord):
        proof=self.db.execute('SELECT issuer_ref,evidence_ref FROM decision_proofs WHERE proof_ref=?',(a.issuer_proof_ref,)).fetchone()
        if not proof or proof[0]!=a.issuer_ref: raise LedgerError('decision proof is not resolved in trusted proof registry')
        evidence=self.db.execute('SELECT object_kind,issuer_ref,payload_json,payload_digest FROM trusted_objects WHERE object_ref=?',(proof[1],)).fetchone()
        if not evidence or evidence[0]!='DECISION_EVIDENCE' or evidence[1]!=a.issuer_ref or _digest_text(evidence[2])!=evidence[3]:
            raise LedgerError('decision evidence is not authoritative/resolved')
        self._validate_decision_claim_for_authorization(a)
        existing=self.db.execute('SELECT authority_instance_ref,issuer_ref,decision_proof_ref FROM authority_decisions WHERE decision_ref=?',(a.authority_decision_ref,)).fetchone()
        val=(a.authority_instance_ref,a.issuer_ref,a.issuer_proof_ref)
        if existing:
            if existing!=val: raise LedgerError('authorization decision reissue changed authority instance, issuer, or proof')
            return
        proof_use=self.db.execute('SELECT decision_ref,authority_instance_ref FROM authority_decisions WHERE decision_proof_ref=?',(a.issuer_proof_ref,)).fetchone()
        if proof_use and proof_use!=(a.authority_decision_ref,a.authority_instance_ref): raise LedgerError('same trusted decision proof cannot mint fresh decision identity')
        by_instance=self.db.execute('SELECT decision_ref FROM authority_decisions WHERE authority_instance_ref=?',(a.authority_instance_ref,)).fetchone()
        if by_instance and by_instance[0]!=a.authority_decision_ref: raise LedgerError('authority instance cannot represent two distinct decisions')
        self.db.execute('INSERT INTO authority_decisions VALUES(?,?,?,?,?,?)',(a.authority_decision_ref,a.authority_instance_ref,a.issuer_ref,a.issuer_proof_ref,a.issued_at,None))

    def _register_semantic_alias_in_tx(self, a:AuthorizationRecord):
        route_id=a.destination.value; relation=SemanticEquivalence.SEMANTICALLY_EQUIVALENT.value
        row=self.db.execute('SELECT semantic_identity_ref,relation,migration_ref FROM semantic_aliases WHERE route_id=? AND canonical_effect_version=? AND semantic_effect_key=?',(route_id,a.canonical_effect_version,a.semantic_effect_key)).fetchone()
        if row:
            if row!=(a.semantic_identity_ref,relation,a.semantic_migration_ref): raise LedgerError('semantic alias conflicts with existing identity')
            return
        prior=self.db.execute('SELECT canonical_effect_version,semantic_effect_key FROM semantic_aliases WHERE route_id=? AND semantic_identity_ref=? ORDER BY rowid LIMIT 1',(route_id,a.semantic_identity_ref)).fetchone()
        if prior and prior!=(a.canonical_effect_version,a.semantic_effect_key):
            if not self._migration_valid_for(a.semantic_migration_ref,route_id,a.canonical_effect_version,a.semantic_effect_key,a.semantic_identity_ref):
                raise LedgerError('cross-version semantic continuity requires full trusted predecessor-to-successor migration proof')
        self.db.execute('INSERT INTO semantic_aliases VALUES(?,?,?,?,?,?,?)',(route_id,a.canonical_effect_version,a.semantic_effect_key,a.semantic_identity_ref,relation,None,a.semantic_migration_ref))

    def issue_authorization(self, a:AuthorizationRecord):
        if a.schema_version!='0.4.7': raise LedgerError('authorization schema_version must be 0.4.7')
        if not a.destination_instance_ref: raise LedgerError('authorization must bind concrete destination instance')
        if a.issuer_ref not in self.trusted_issuers: raise LedgerError('untrusted authorization issuer')
        if not a.issuer_proof_ref: raise LedgerError('trusted authorization decision proof required')
        if not a.semantic_effect_key or not a.semantic_identity_ref or not a.authority_instance_ref or not a.authority_decision_ref:
            raise LedgerError('semantic key, semantic identity, authority instance, and authority decision are required')
        if not a.capability_snapshot_ref or not a.capability_epoch or not a.durability_profile_version:
            raise LedgerError('authorization must bind capability snapshot, epoch, and durability profile')
        self._validate_authorization_ranges(a)
        scope=effect_scope_key(a.authority_instance_ref,a.semantic_identity_ref)
        with self._tx():
            self._ensure_test_decision_proof_in_tx(a)
            self._register_authority_decision_in_tx(a)
            self._register_semantic_alias_in_tx(a)
            comp=self._validate_compensation(a)
            stored_a=a
            if comp:
                comp_root,comp_parent,comp_depth,comp_max=comp
                stored_a=replace(a,compensation_root_effect_ref=comp_root,compensation_parent_effect_ref=comp_parent,
                                 compensation_depth=comp_depth,max_compensation_depth=comp_max)
            record_json=_canon(as_jsonable(stored_a)); record_digest=_digest_text(record_json)
            existing=self.db.execute('SELECT budget,dedupe_evidence_valid_until FROM effects WHERE effect_scope_key=?',(scope,)).fetchone()
            if existing and existing[0]!=a.effect_budget: raise LedgerError('fresh authorization cannot reset semantic budget')
            self.db.execute('INSERT OR IGNORE INTO effects VALUES(?,?,?,?,?,?,?)',(scope,a.authority_instance_ref,a.semantic_identity_ref,a.effect_budget,0,0,a.dedupe_evidence_valid_until))
            self.db.execute('INSERT INTO auth_records VALUES(?,?,?)',(a.authorization_id,record_json,record_digest))
            self.db.execute('INSERT INTO auth VALUES(?,?,?,?,?,?)',(a.authorization_id,a.transition_id,a.auth_state.value,None,0,None))
            comp_root,comp_parent,comp_depth,comp_max=(comp if comp else (stored_a.compensation_root_effect_ref,stored_a.compensation_parent_effect_ref,stored_a.compensation_depth,stored_a.max_compensation_depth))
            if a.effect_kind==EffectKind.PRIMARY and a.compensation_budget>0:
                self.db.execute('INSERT OR IGNORE INTO recovery_budgets VALUES(?,?,0)',(a.authorization_id,a.compensation_budget))
            if comp:
                self.db.execute('INSERT INTO compensation_lineage VALUES(?,?,?,?,?)',(a.authorization_id,comp_root,comp_parent,comp_depth,comp_max))
                cur=self.db.execute('UPDATE recovery_budgets SET allocated=allocated+? WHERE root_authorization_id=? AND allocated+?<=total',(a.effect_budget,comp_root,a.effect_budget))
                if cur.rowcount!=1: raise LedgerError('compensation recovery budget allocation race/exhaustion')

    def authorization_record(self, authorization_id):
        row=self.db.execute('SELECT record_json,record_digest FROM auth_records WHERE authorization_id=?',(authorization_id,)).fetchone()
        if not row: raise LedgerError('unknown authorization record')
        text,digest=row
        if _digest_text(text)!=digest: raise LedgerError('authorization record integrity failure')
        rec=authorization_from_jsonable(json.loads(text))
        if rec.authorization_id!=authorization_id: raise LedgerError('authorization identity mismatch')
        return rec

    def authorization_record_digest(self, authorization_id):
        row=self.db.execute('SELECT record_digest FROM auth_records WHERE authorization_id=?',(authorization_id,)).fetchone(); return row[0] if row else None

    def _auth_state_row(self, authorization_id):
        return self.db.execute('SELECT transition_id,state,reservation_attempt,reservation_epoch_ref,reservation_seq FROM auth WHERE authorization_id=?',(authorization_id,)).fetchone()

    def reserve_effect(self, authorization_id, attempt_id):
        auth=self.authorization_record(authorization_id)
        if attempt_id!=auth.attempt_id: raise LedgerError('attempt identity mismatch')
        scope=effect_scope_key(auth.authority_instance_ref,auth.semantic_identity_ref)
        with self._tx():
            row=self._auth_state_row(authorization_id)
            if not row: raise LedgerError('unknown authorization')
            _,state,_,_,seq0=row
            if state not in (AuthState.ISSUED.value,AuthState.RELEASED.value): raise LedgerError('authorization not reservable')
            budget,consumed,reserved=self.db.execute('SELECT budget,consumed,reserved FROM effects WHERE effect_scope_key=?',(scope,)).fetchone()
            if consumed+reserved>=budget: raise LedgerError('semantic effect budget exhausted')
            cur=self.db.execute('UPDATE effects SET reserved=reserved+1 WHERE effect_scope_key=? AND consumed+reserved < budget',(scope,))
            if cur.rowcount!=1: raise LedgerError('semantic effect reservation race lost')
            seq=seq0+1
            material=f'{authorization_id}\x1f{seq}\x1f{attempt_id}'.encode(); epoch='resv:'+hashlib.sha256(material).hexdigest()
            self.db.execute('UPDATE auth SET state=?,reservation_attempt=?,reservation_seq=?,reservation_epoch_ref=? WHERE authorization_id=?',
              (AuthState.RESERVED.value,attempt_id,seq,epoch,authorization_id))
            return epoch

    def current_reservation_epoch(self, authorization_id):
        r=self.db.execute('SELECT reservation_epoch_ref FROM auth WHERE authorization_id=?',(authorization_id,)).fetchone(); return r[0] if r else None

    def mark_uncertain(self, authorization_id):
        with self._tx():
            cur=self.db.execute('UPDATE auth SET state=? WHERE authorization_id=? AND state=?',(AuthState.RESERVED_UNCERTAIN.value,authorization_id,AuthState.RESERVED.value))
            if cur.rowcount!=1: raise LedgerError('not reserved')

    def consume(self, authorization_id, finality_evidence:FinalityEvidence=None):
        auth=self.authorization_record(authorization_id)
        scope=effect_scope_key(auth.authority_instance_ref,auth.semantic_identity_ref)
        with self._tx():
            row=self._auth_state_row(authorization_id)
            if not row or row[1] not in (AuthState.RESERVED.value,AuthState.RESERVED_UNCERTAIN.value): raise LedgerError('not consumable')
            reservation_epoch=row[3]
            if finality_evidence is None:
                if not self.test_mode: raise LedgerError('positive finality evidence required')
            elif not proves_commit(finality_evidence,route_id=auth.destination.value,authority_instance_ref=auth.authority_instance_ref,
                    semantic_identity_ref=auth.semantic_identity_ref,reservation_epoch_ref=reservation_epoch,trusted_issuers=self.trusted_finality_issuers):
                raise LedgerError('authoritative positive finality not proven for this exact reservation epoch/context')
            cur=self.db.execute('UPDATE effects SET reserved=reserved-1, consumed=consumed+1 WHERE effect_scope_key=? AND reserved>0',(scope,))
            if cur.rowcount!=1: raise LedgerError('reservation missing')
            self.db.execute('UPDATE auth SET state=? WHERE authorization_id=?',(AuthState.CONSUMED.value,authorization_id))

    def release(self, authorization_id, finality_evidence:FinalityEvidence):
        auth=self.authorization_record(authorization_id)
        scope=effect_scope_key(auth.authority_instance_ref,auth.semantic_identity_ref)
        with self._tx():
            row=self._auth_state_row(authorization_id)
            if not row or row[1] not in (AuthState.RESERVED.value,AuthState.RESERVED_UNCERTAIN.value): raise LedgerError('not releasable')
            reservation_epoch=row[3]
            if not proves_non_commit(finality_evidence,route_id=auth.destination.value,authority_instance_ref=auth.authority_instance_ref,
              semantic_identity_ref=auth.semantic_identity_ref,reservation_epoch_ref=reservation_epoch,trusted_issuers=self.trusted_finality_issuers):
                raise LedgerError('authoritative negative finality not proven for this reservation epoch/context')
            cur=self.db.execute('UPDATE effects SET reserved=reserved-1 WHERE effect_scope_key=? AND reserved>0',(scope,))
            if cur.rowcount!=1: raise LedgerError('reservation missing')
            self.db.execute('UPDATE auth SET state=? WHERE authorization_id=?',(AuthState.RELEASED.value,authorization_id))

    def recovery_budget_state(self, root_authorization_id):
        return self.db.execute('SELECT total,allocated FROM recovery_budgets WHERE root_authorization_id=?',(root_authorization_id,)).fetchone()

    def effect_state(self, transition_or_scope):
        row=self.db.execute('SELECT authorization_id FROM auth WHERE transition_id=? ORDER BY rowid LIMIT 1',(transition_or_scope,)).fetchone()
        if row:
            auth=self.authorization_record(row[0]); scope=effect_scope_key(auth.authority_instance_ref,auth.semantic_identity_ref)
        else: scope=transition_or_scope
        return self.db.execute('SELECT budget,consumed,reserved FROM effects WHERE effect_scope_key=?',(scope,)).fetchone()
    def effect_scope_state(self, authority_instance_ref, semantic_identity_ref): return self.effect_state(effect_scope_key(authority_instance_ref,semantic_identity_ref))
    def auth_state(self, authorization_id):
        r=self.db.execute('SELECT state FROM auth WHERE authorization_id=?',(authorization_id,)).fetchone(); return r[0] if r else None

    # ----- Authoritative adjudication evidence manifests -----
    def _insert_adjudication_manifest(self, manifest):
        from .provenance import manifest_to_jsonable, manifest_digest
        if not manifest.adjudication_id or not manifest.adjudication_snapshot_ref: raise LedgerError('authoritative manifest requires adjudication identity and snapshot')
        payload=manifest_to_jsonable(manifest); text=_canon(payload); digest=manifest_digest(manifest)
        with self._tx():
            row=self.db.execute('SELECT adjudication_snapshot_ref,manifest_json,manifest_digest FROM adjudication_manifests WHERE adjudication_id=?',(manifest.adjudication_id,)).fetchone()
            val=(manifest.adjudication_snapshot_ref,text,digest)
            if row:
                if row!=val: raise LedgerError('authoritative adjudication manifest changed')
                return
            self.db.execute('INSERT INTO adjudication_manifests VALUES(?,?,?,?)',(manifest.adjudication_id,*val))

    def register_adjudication_manifest(self, manifest):
        if not self.test_mode:
            raise LedgerError('runtime adjudication-manifest authority provisioning is sealed; use signed provisioning permit')
        return self._insert_adjudication_manifest(manifest)

    def provision_adjudication_manifest(self, manifest, *, permit, issuer_ref='TAM_LOCAL'):
        from .provenance import manifest_to_jsonable, manifest_digest
        payload=manifest_to_jsonable(manifest); digest=manifest_digest(manifest)
        self._verify_provisioning_permit(permit,purpose='ADJUDICATION_MANIFEST_PROVISION',object_ref=manifest.adjudication_id,object_kind='ADJUDICATION_MANIFEST',issuer_ref=issuer_ref,payload_digest=digest)
        return self._insert_adjudication_manifest(manifest)

    def adjudication_manifest(self, adjudication_id):
        from .provenance import manifest_from_jsonable, manifest_digest
        row=self.db.execute('SELECT manifest_json,manifest_digest FROM adjudication_manifests WHERE adjudication_id=?',(adjudication_id,)).fetchone()
        if not row: raise LedgerError('authoritative adjudication manifest not found')
        manifest=manifest_from_jsonable(json.loads(row[0]))
        if manifest_digest(manifest)!=row[1]: raise LedgerError('authoritative adjudication manifest integrity failure')
        return manifest

    # ----- Sealed provenance roots / execution leases -----
    def _bootstrap_provenance_root_verifiers(self, mapping):
        """Initialization-only public verification keys. No runtime root-authority insertion path."""
        if not mapping: return
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
        from cryptography.hazmat.primitives import serialization
        with self._tx():
            for issuer_ref,key in mapping.items():
                if issuer_ref not in self.allowed_provenance_root_issuers:
                    raise LedgerError('provenance root issuer not permitted by sealed bootstrap policy')
                if isinstance(key,Ed25519PublicKey):
                    raw=key.public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw)
                elif isinstance(key,(bytes,bytearray)) and len(key)==32:
                    raw=bytes(key); Ed25519PublicKey.from_public_bytes(raw)
                else:
                    raise LedgerError('Ed25519 public verification key required')
                key_hex=raw.hex(); digest=_digest_text(key_hex)
                row=self.db.execute('SELECT public_key_hex,key_digest FROM provenance_root_verifiers WHERE issuer_ref=?',(issuer_ref,)).fetchone()
                if row and row!=(key_hex,digest): raise LedgerError('sealed provenance root verifier changed')
                if not row: self.db.execute('INSERT INTO provenance_root_verifiers VALUES(?,?,?)',(issuer_ref,key_hex,digest))

    def register_provenance_root_key(self, *args, **kwargs):
        raise LedgerError('runtime provenance-root authority provisioning is forbidden; use sealed bootstrap configuration')

    def verify_provenance_root_attestation(self, root_origin_ref, root_snapshot_id, attestation_ref):
        from .provenance import verify_root_attestation
        try:
            alg,issuer,_=attestation_ref.split(':',2)
        except Exception:
            return False
        if alg!='ed25519' or issuer not in self.allowed_provenance_root_issuers: return False
        row=self.db.execute('SELECT public_key_hex,key_digest FROM provenance_root_verifiers WHERE issuer_ref=?',(issuer,)).fetchone()
        if not row: return False
        key_hex,digest=row
        if _digest_text(key_hex)!=digest: raise LedgerError('provenance root verifier integrity failure')
        return verify_root_attestation(root_origin_ref,root_snapshot_id,attestation_ref,trusted_root_keys={issuer:bytes.fromhex(key_hex)})

    def provenance_root_keys(self):
        raise LedgerError('raw provenance verification/signing material is not exposed by the authoritative interface')

    # ----- Live-route admission registry -----
    def _insert_route_admission(self, route_id, destination_instance_ref, *, source_ref, admitted=True):
        if route_id not in self.allowed_live_route_classes: raise LedgerError('live route class is not permitted by sealed policy')
        if not destination_instance_ref or not source_ref or admitted is not True: raise LedgerError('live route admission must be explicit and positive')
        material=_canon({'route_id':route_id,'destination_instance_ref':destination_instance_ref,'source_ref':source_ref,'admitted':True})
        digest=_digest_text(material)
        with self._tx():
            row=self.db.execute('SELECT source_ref,admitted,record_digest FROM route_admissions WHERE route_id=? AND destination_instance_ref=?',(route_id,destination_instance_ref)).fetchone()
            val=(source_ref,1,digest)
            if row and row!=val: raise LedgerError('live route admission changed')
            if not row: self.db.execute('INSERT INTO route_admissions VALUES(?,?,?,?,?)',(route_id,destination_instance_ref,source_ref,1,digest))

    def register_route_admission(self, route_id, destination_instance_ref, *, source_ref='TEST_FENCE_ADMISSION'):
        if not self.test_mode: raise LedgerError('runtime live-route admission provisioning is sealed')
        return self._insert_route_admission(route_id,destination_instance_ref,source_ref=source_ref,admitted=True)

    def provision_route_admission(self, route_id, destination_instance_ref, *, source_ref, permit):
        payload={'route_id':route_id,'destination_instance_ref':destination_instance_ref,'source_ref':source_ref,'admitted':True}
        self._verify_provisioning_permit(permit,purpose='LIVE_ROUTE_ADMISSION_PROVISION',object_ref=f'{route_id}|{destination_instance_ref}',object_kind='LIVE_ROUTE_ADMISSION',issuer_ref=self._provisioning_issuer_ref,payload_digest=_digest_text(_canon(payload)))
        return self._insert_route_admission(route_id,destination_instance_ref,source_ref=source_ref,admitted=True)

    def live_route_admitted(self, route_id, destination_instance_ref):
        row=self.db.execute('SELECT source_ref,admitted,record_digest FROM route_admissions WHERE route_id=? AND destination_instance_ref=?',(route_id,destination_instance_ref)).fetchone()
        if not row: return False
        source_ref,admitted,digest=row
        material=_canon({'route_id':route_id,'destination_instance_ref':destination_instance_ref,'source_ref':source_ref,'admitted':bool(admitted)})
        return bool(admitted and _digest_text(material)==digest)

    def _execution_lease_material(self, authorization_id, reservation_epoch_ref, capability_snapshot_ref, capability_epoch,
                                  destination_route, destination_instance_ref, destination_is_live, governed_subject,
                                  payload_identity, semantic_effect_key, operation_payload_digest, precondition_digest, valid_until):
        return _canon({'authorization_id':authorization_id,'reservation_epoch_ref':reservation_epoch_ref,
                       'capability_snapshot_ref':capability_snapshot_ref,'capability_epoch':capability_epoch,
                       'destination_route':destination_route,'destination_instance_ref':destination_instance_ref,
                       'destination_is_live':bool(destination_is_live),'governed_subject':governed_subject,
                       'payload_identity':payload_identity,'semantic_effect_key':semantic_effect_key,
                       'operation_payload_digest':operation_payload_digest,'precondition_digest':precondition_digest,
                       'valid_until':valid_until})

    def mint_execution_lease(self, authorization_id, *, valid_until, destination_is_live, expected_preconditions):
        """Mint exactly one operation-bound lease for the current RESERVED reservation epoch."""
        now=self.clock.now(); auth=self.authorization_record(authorization_id)
        if not isinstance(destination_is_live,bool): raise LedgerError('execution lease liveness binding must be explicit bool')
        if not auth.operation_payload_digest or not isinstance(expected_preconditions,dict): raise LedgerError('execution lease operation/precondition binding required')
        if expected_preconditions != auth.precondition_snapshot: raise LedgerError('execution lease preconditions must exactly match authorization trusted snapshot')
        if destination_is_live and not self.live_route_admitted(auth.destination.value,auth.destination_instance_ref): raise LedgerError('live route lacks trusted fence/admission record')
        precondition_digest=_digest_text(_canon(auth.precondition_snapshot))
        with self._tx():
            row=self._auth_state_row(authorization_id)
            if not row or row[1]!=AuthState.RESERVED.value or not row[3]:
                raise LedgerError('execution lease requires current RESERVED authorization')
            reservation_epoch_ref=row[3]
            current=self.current_capability_snapshot()
            if (current.snapshot_ref,current.capability_epoch,current.durability_profile_version)!=(auth.capability_snapshot_ref,auth.capability_epoch,auth.durability_profile_version):
                raise LedgerError('execution lease capability does not match authorization binding')
            if not verify_capability_snapshot(current,trusted_issuers=self.trusted_capability_issuers,now=now):
                raise LedgerError('execution lease requires current valid measured capability')
            if auth.expires_at and parse_utc(now)>=parse_utc(auth.expires_at): raise LedgerError('authorization expired before lease issuance')
            if not valid_until or parse_utc(valid_until)<=parse_utc(now): raise LedgerError('execution lease deadline must be future')
            if parse_utc(valid_until)>parse_utc(current.valid_until): raise LedgerError('execution lease cannot outlive capability')
            if auth.expires_at and parse_utc(valid_until)>parse_utc(auth.expires_at): raise LedgerError('execution lease cannot outlive authorization')
            if not auth.semantic_effect_key: raise LedgerError('execution lease requires semantic effect identity')
            material=self._execution_lease_material(authorization_id,reservation_epoch_ref,current.snapshot_ref,current.capability_epoch,
                auth.destination.value,auth.destination_instance_ref,destination_is_live,auth.governed_subject,auth.payload_identity,
                auth.semantic_effect_key,auth.operation_payload_digest,precondition_digest,valid_until)
            lease_ref='lease:'+hashlib.sha256(material.encode()).hexdigest(); digest=_digest_text(material)
            try:
                self.db.execute('INSERT INTO execution_leases VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0)',
                    (lease_ref,authorization_id,reservation_epoch_ref,current.snapshot_ref,current.capability_epoch,auth.destination.value,
                     auth.destination_instance_ref,1 if destination_is_live else 0,auth.governed_subject,auth.payload_identity,auth.semantic_effect_key,
                     auth.operation_payload_digest,precondition_digest,valid_until,digest))
            except sqlite3.IntegrityError as e:
                raise LedgerError('one execution lease already exists for this reservation epoch') from e
            return lease_ref

    def _read_execution_lease(self, lease_ref):
        row=self.db.execute('SELECT authorization_id,reservation_epoch_ref,capability_snapshot_ref,capability_epoch,destination_route,destination_instance_ref,destination_is_live,governed_subject,payload_identity,semantic_effect_key,operation_payload_digest,precondition_digest,valid_until,lease_digest,claimed FROM execution_leases WHERE lease_ref=?',(lease_ref,)).fetchone()
        if not row: raise LedgerError('execution lease not found')
        aid,repoch,sref,epoch,droute,dref,dlive,subject,payload,semkey,paydig,predig,vu,digest,claimed=row
        material=self._execution_lease_material(aid,repoch,sref,epoch,droute,dref,bool(dlive),subject,payload,semkey,paydig,predig,vu)
        if _digest_text(material)!=digest or lease_ref!='lease:'+hashlib.sha256(material.encode()).hexdigest():
            raise LedgerError('execution lease integrity failure')
        return row

    def claim_execution_lease(self, lease_ref, *, actual_destination, actual_destination_instance_ref, actual_destination_is_live,
                              actual_subject, actual_payload_identity, actual_operation_payload_digest, actual_preconditions):
        """Atomic single-use admission at the destination mutation boundary using ledger-owned trusted time."""
        now=self.clock.now()
        if not isinstance(actual_destination_is_live,bool): raise LedgerError('mutation destination liveness unknown')
        if not isinstance(actual_preconditions,dict): raise LedgerError('mutation preconditions malformed')
        with self._tx():
            row=self._read_execution_lease(lease_ref)
            aid,repoch,sref,epoch,droute,dref,dlive,subject,payload,semkey,paydig,predig,vu,digest,claimed=row
            if claimed: raise LedgerError('execution lease already claimed')
            auth=self.authorization_record(aid)
            actual_route=getattr(actual_destination,'value',actual_destination)
            if actual_route!=droute or droute!=auth.destination.value: raise LedgerError('execution lease route mismatch at mutation boundary')
            if actual_destination_instance_ref!=dref or dref!=auth.destination_instance_ref: raise LedgerError('execution lease destination instance mismatch at mutation boundary')
            if bool(actual_destination_is_live)!=bool(dlive): raise LedgerError('execution lease destination liveness mismatch at mutation boundary')
            if actual_subject!=subject or subject!=auth.governed_subject: raise LedgerError('execution lease governed subject mismatch')
            if actual_payload_identity!=payload or payload!=auth.payload_identity: raise LedgerError('execution lease payload identity mismatch')
            if semkey!=auth.semantic_effect_key: raise LedgerError('execution lease semantic effect mismatch')
            if actual_operation_payload_digest!=paydig or paydig!=auth.operation_payload_digest: raise LedgerError('execution lease operation payload mismatch')
            if predig!=_digest_text(_canon(auth.precondition_snapshot)): raise LedgerError('execution lease is not bound to authorization precondition snapshot')
            if _digest_text(_canon(actual_preconditions))!=predig: raise LedgerError('execution lease precondition binding mismatch')
            if bool(dlive) and not self.live_route_admitted(droute,dref): raise LedgerError('live route admission missing at mutation boundary')
            state=self._auth_state_row(aid)
            if not state or state[1]!=AuthState.RESERVED.value or state[3]!=repoch: raise LedgerError('execution lease reservation epoch is stale')
            current=self.current_capability_snapshot()
            if (sref,epoch)!=(auth.capability_snapshot_ref,auth.capability_epoch): raise LedgerError('execution lease not bound to authorization capability')
            if (current.snapshot_ref,current.capability_epoch)!=(sref,epoch): raise LedgerError('execution lease capability is no longer current')
            if not verify_capability_snapshot(current,trusted_issuers=self.trusted_capability_issuers,now=now): raise LedgerError('execution lease capability invalid at mutation boundary')
            if auth.expires_at and parse_utc(now)>=parse_utc(auth.expires_at): raise LedgerError('authorization expired at mutation boundary')
            if parse_utc(now)>=parse_utc(vu): raise LedgerError('execution lease expired at mutation boundary')
            cur=self.db.execute('UPDATE execution_leases SET claimed=1 WHERE lease_ref=? AND claimed=0',(lease_ref,))
            if cur.rowcount!=1: raise LedgerError('execution lease claim race lost')
            return True

    def validate_execution_lease(self, lease_ref, **kwargs):
        try:
            row=self._read_execution_lease(lease_ref)
            return not bool(row[-1])
        except Exception:
            return False

    def consume_execution_lease(self, lease_ref):
        raise LedgerError('lease use is atomically claimed at mutation boundary; post-mutation consumption is forbidden')

    # ----- Retrospective canonical-authority evidence / verdicts -----
    def _require_trusted_forensic_binding(self, evidence:RetrospectiveIntegrityEvidence):
        if evidence.breach_class not in DETERMINISTIC_REVOCATION_CLASSES:
            return True
        expected=forensic_binding_payload(evidence)
        for ref in tuple(evidence.provenance_refs):
            row=self.db.execute('SELECT issuer_ref FROM trusted_objects WHERE object_ref=?',(ref,)).fetchone()
            if not row or row[0] not in self.trusted_forensic_issuers:
                continue
            try:
                payload=self.trusted_object(ref,object_kind='CANONICAL_FORENSIC_EVIDENCE_BINDING',issuer_ref=row[0])
            except LedgerError:
                continue
            if payload==expected:
                return True
        raise LedgerError('retrospective evidence is not exact-bound to a governed trusted forensic producer')

    def register_retrospective_integrity_evidence(self, evidence:RetrospectiveIntegrityEvidence):
        validate_evidence(evidence)
        self._require_trusted_forensic_binding(evidence)
        text=_canon(as_jsonable(evidence)); digest=_digest_text(text)
        with self._tx():
            row=self.db.execute('SELECT challenged_transition_id,challenged_checkpoint_hash,record_json,record_digest FROM retrospective_integrity_evidence WHERE evidence_id=?',(evidence.evidence_id,)).fetchone()
            val=(evidence.challenged_transition_id,evidence.challenged_checkpoint_hash,text,digest)
            if row:
                if row!=val: raise LedgerError('retrospective integrity evidence changed after registration')
                return
            self.db.execute('INSERT INTO retrospective_integrity_evidence VALUES(?,?,?,?,?)',(evidence.evidence_id,*val))

    def retrospective_integrity_evidence(self, evidence_id):
        row=self.db.execute('SELECT record_json,record_digest FROM retrospective_integrity_evidence WHERE evidence_id=?',(evidence_id,)).fetchone()
        if not row: raise LedgerError('retrospective integrity evidence not found')
        text,digest=row
        if _digest_text(text)!=digest: raise LedgerError('retrospective integrity evidence storage integrity failure')
        obj=retrospective_evidence_from_jsonable(json.loads(text)); validate_evidence(obj); self._require_trusted_forensic_binding(obj); return obj

    def record_revocation_verdict(self, verdict:RevocationVerdict):
        validate_verdict(verdict)
        evidence=self.retrospective_integrity_evidence(verdict.evidence_id)
        expected=adjudicate_retrospective(
            evidence,
            verdict_id=verdict.verdict_id,
            policy_id=verdict.policy_id,
            policy_version=verdict.policy_version,
            decided_at=verdict.decided_at,
        )
        if verdict != expected:
            raise LedgerError('revocation verdict must exactly equal TAM adjudication from the stored evidence')
        text=_canon(as_jsonable(verdict)); digest=_digest_text(text)
        with self._tx():
            row=self.db.execute('SELECT evidence_id,challenged_transition_id,disposition,record_json,record_digest FROM revocation_verdicts WHERE verdict_id=?',(verdict.verdict_id,)).fetchone()
            val=(verdict.evidence_id,verdict.challenged_transition_id,verdict.disposition.value,text,digest)
            if row:
                if row!=val: raise LedgerError('revocation verdict changed after registration')
                return
            self.db.execute('INSERT INTO revocation_verdicts VALUES(?,?,?,?,?,?)',(verdict.verdict_id,*val))

    def revocation_verdict(self, verdict_id):
        row=self.db.execute('SELECT record_json,record_digest FROM revocation_verdicts WHERE verdict_id=?',(verdict_id,)).fetchone()
        if not row: raise LedgerError('revocation verdict not found')
        text,digest=row
        if _digest_text(text)!=digest: raise LedgerError('revocation verdict storage integrity failure')
        obj=revocation_verdict_from_jsonable(json.loads(text)); validate_verdict(obj); return obj

    # ----- Lifecycle/audit -----
    def append_lifecycle(self, rec:GovernanceLifecycleRecord, *, simulate_crash_before_head_update=False):
        with self._tx():
            head=self.db.execute('SELECT seq,lifecycle_event_id,state FROM lifecycle_head WHERE transition_id=?',(rec.transition_id,)).fetchone()
            if head is None:
                if rec.lifecycle_seq!=1 or rec.prior_state_ref is not None: raise LedgerError('invalid lifecycle genesis')
                if rec.governance_state not in ALLOWED_LIFECYCLE[None]: raise LedgerError('illegal lifecycle genesis')
                self.db.execute('INSERT INTO lifecycle VALUES(?,?,?,?,?,?,?,?,?)',(rec.lifecycle_event_id,rec.transition_id,rec.lifecycle_seq,rec.governance_state.value,rec.prior_state_ref,rec.attempt_id,json.dumps(rec.reason_codes),rec.authority_ref,rec.effective_at))
                if simulate_crash_before_head_update: raise LedgerError('simulated crash before lifecycle head commit')
                self.db.execute('INSERT INTO lifecycle_head VALUES(?,?,?,?)',(rec.transition_id,rec.lifecycle_seq,rec.lifecycle_event_id,rec.governance_state.value)); return
            seq,prior_ref,prior_state_raw=head; prior_state=GovernanceState(prior_state_raw)
            if rec.lifecycle_seq!=seq+1 or rec.prior_state_ref!=prior_ref: raise LedgerError('stale lifecycle head')
            if rec.governance_state not in ALLOWED_LIFECYCLE.get(prior_state,set()): raise LedgerError(f'illegal lifecycle transition {prior_state}->{rec.governance_state}')
            if rec.governance_state==GovernanceState.AUTHORITY_REVOKED:
                if not rec.authority_ref:
                    raise LedgerError('AUTHORITY_REVOKED requires exact revocation verdict authority_ref')
                verdict=self.revocation_verdict(rec.authority_ref)
                if verdict.disposition!=RetrospectiveDisposition.RETROSPECTIVE_AUTHORITY_REVOCATION:
                    raise LedgerError('AUTHORITY_REVOKED requires a retrospective authority-revocation verdict')
                affected=(verdict.revocation_root_transition_id,)+tuple(verdict.affected_descendant_transition_ids)
                if rec.transition_id not in affected:
                    raise LedgerError('AUTHORITY_REVOKED transition is not the verdict root or an affected descendant')
            self.db.execute('INSERT INTO lifecycle VALUES(?,?,?,?,?,?,?,?,?)',(rec.lifecycle_event_id,rec.transition_id,rec.lifecycle_seq,rec.governance_state.value,rec.prior_state_ref,rec.attempt_id,json.dumps(rec.reason_codes),rec.authority_ref,rec.effective_at))
            if simulate_crash_before_head_update: raise LedgerError('simulated crash before lifecycle head commit')
            cur=self.db.execute('UPDATE lifecycle_head SET seq=?,lifecycle_event_id=?,state=? WHERE transition_id=? AND seq=? AND lifecycle_event_id=?',(rec.lifecycle_seq,rec.lifecycle_event_id,rec.governance_state.value,rec.transition_id,seq,prior_ref))
            if cur.rowcount!=1: raise LedgerError('lifecycle CAS failed')

    def lifecycle_head(self, transition_id): return self.db.execute('SELECT seq,lifecycle_event_id,state FROM lifecycle_head WHERE transition_id=?',(transition_id,)).fetchone()
    def rebuild_lifecycle_heads(self):
        with self._tx():
            self.db.execute('DELETE FROM lifecycle_head')
            rows=self.db.execute('SELECT l.transition_id,l.seq,l.lifecycle_event_id,l.state FROM lifecycle l JOIN (SELECT transition_id,MAX(seq) m FROM lifecycle GROUP BY transition_id) x ON l.transition_id=x.transition_id AND l.seq=x.m').fetchall()
            for row in rows: self.db.execute('INSERT INTO lifecycle_head VALUES(?,?,?,?)',row)

    def append_audit(self, event:AuditEvent):
        with self._tx():
            prev=self.db.execute('SELECT event_hash FROM audit ORDER BY rowid DESC LIMIT 1').fetchone(); prev_hash=prev[0] if prev else 'GENESIS'
            payload=json.dumps(event.event_payload,sort_keys=True,separators=(',',':'))
            material='\x1f'.join([prev_hash,event.audit_event_id,event.correlation_id,event.event_type,payload,event.recorded_at,event.lifecycle_event_id or ''])
            event_hash='sha256:'+hashlib.sha256(material.encode()).hexdigest()
            self.db.execute('INSERT INTO audit VALUES(?,?,?,?,?,?,?,?)',(event.audit_event_id,event.correlation_id,event.event_type,payload,event.recorded_at,event.lifecycle_event_id,prev_hash,event_hash))
    def verify_audit_chain(self):
        prev='GENESIS'
        for row in self.db.execute('SELECT audit_event_id,correlation_id,event_type,payload,recorded_at,lifecycle_event_id,prev_hash,event_hash FROM audit ORDER BY rowid'):
            aid,corr,etype,payload,recorded,life,stored_prev,stored_hash=row
            if stored_prev!=prev: return False
            material='\x1f'.join([prev,aid,corr,etype,payload,recorded,life or '']); expected='sha256:'+hashlib.sha256(material.encode()).hexdigest()
            if expected!=stored_hash: return False
            prev=stored_hash
        return True
