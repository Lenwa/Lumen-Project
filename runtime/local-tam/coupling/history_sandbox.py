"""Sandbox-only HISTORY adapter with a sealed, filesystem-verified destination binding."""

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
import threading

from openpyxl import load_workbook

from tam.adapters import AdapterError, mutation_payload_digest
from tam.enums import Destination, FinalityStatus
from tam.finality import committed, inconclusive, non_committed

from .identity import canonical_json, stable_id


def _absolute(path):
    return Path(os.path.abspath(os.fspath(path)))


def _identity(path):
    info = os.stat(path, follow_symlinks=False)
    return (int(info.st_dev), int(info.st_ino))


def _require_plain_path(root, target):
    """Reject aliases in the approved root and every existing target component."""
    root = _absolute(root)
    target = _absolute(target)
    try:
        relative = target.relative_to(root)
    except ValueError as exc:
        raise AdapterError("sandbox target is outside the approved root") from exc
    items = [root]
    items.extend(root.joinpath(*relative.parts[:index]) for index in range(1, len(relative.parts) + 1))
    for item in items:
        try:
            mode = os.lstat(item).st_mode
        except FileNotFoundError as exc:
            raise AdapterError("sandbox binding path does not exist") from exc
        if stat.S_ISLNK(mode):
            raise AdapterError("sandbox binding contains a symlink/alias")


@dataclass(frozen=True)
class SealedSandboxBinding:
    trusted_sandbox_root: Path
    trusted_root_identity: tuple
    requested_clone_path: Path
    resolved_clone_path: Path
    initial_file_identity: tuple
    authoritative_history_path: Path
    authoritative_history_identity: tuple
    source_fixture_path: Path
    source_fixture_identity: tuple
    source_sha256: str
    destination_instance_ref: str
    binding_digest: str

    @classmethod
    def create(cls, clone_path, *, trusted_sandbox_root, authoritative_history_path,
               source_fixture_path, source_sha256):
        root = _absolute(trusted_sandbox_root)
        requested = _absolute(clone_path)
        live = _absolute(authoritative_history_path)
        fixture = _absolute(source_fixture_path)
        _require_plain_path(root, requested)
        if stat.S_ISLNK(os.lstat(root).st_mode) or root.resolve(strict=True) != root:
            raise AdapterError("trusted sandbox root must be a real non-aliased directory")
        resolved = requested.resolve(strict=True)
        try:
            resolved.relative_to(root)
        except ValueError as exc:
            raise AdapterError("resolved sandbox target escapes the approved root") from exc
        if resolved != requested:
            raise AdapterError("requested sandbox path is not its canonical path")
        live_resolved = live.resolve(strict=True)
        fixture_resolved = fixture.resolve(strict=True)
        if os.path.samefile(resolved, live_resolved) or os.path.samefile(resolved, fixture_resolved):
            raise AdapterError("sandbox destination aliases a protected/source workbook")
        info = os.stat(resolved, follow_symlinks=False)
        if info.st_nlink != 1:
            raise AdapterError("hard-linked sandbox destinations are unsupported and fail closed")
        if not stat.S_ISREG(info.st_mode):
            raise AdapterError("sandbox destination must be a regular file")
        expected = source_sha256.removeprefix("sha256:")
        if len(expected) != 64 or any(ch not in "0123456789abcdef" for ch in expected):
            raise AdapterError("invalid pinned source SHA-256")
        if hashlib.sha256(fixture_resolved.read_bytes()).hexdigest() != expected:
            raise AdapterError("source fixture identity does not match the pinned source")
        root_id = _identity(root)
        file_id = _identity(resolved)
        live_id = _identity(live_resolved)
        fixture_id = _identity(fixture_resolved)
        destination_ref = stable_id("history-sandbox-instance", str(root), str(resolved), source_sha256)
        binding_digest = stable_id(
            "sandbox-binding", str(root), repr(root_id), str(resolved), str(live_resolved),
            str(fixture_resolved), source_sha256, destination_ref,
        )
        if hashlib.sha256(resolved.read_bytes()).hexdigest() != expected:
            workbook = load_workbook(resolved, read_only=True, data_only=False)
            try:
                if HistorySandboxAdapter.SHEET not in workbook.sheetnames:
                    raise AdapterError("existing sandbox clone lacks governed lineage")
                sheet = workbook[HistorySandboxAdapter.SHEET]
                records = []
                for row in sheet.iter_rows(min_row=2, values_only=True):
                    if row[0] and str(row[0]).startswith("COUPLING_EFFECT:"):
                        records.append(json.loads(row[3]))
                if not records or any(
                    item.get("source_sha256") != source_sha256 or
                    item.get("destination_instance_ref") != destination_ref or
                    item.get("sandbox_binding_digest") != binding_digest
                    for item in records
                ):
                    raise AdapterError("existing sandbox clone lacks exact sealed lineage")
            except (AdapterError, json.JSONDecodeError):
                raise
            except Exception as exc:
                raise AdapterError("existing sandbox clone lineage is unreadable") from exc
            finally:
                workbook.close()
        return cls(root, root_id, requested, resolved, file_id, live_resolved, live_id,
                   fixture_resolved, fixture_id, source_sha256, destination_ref, binding_digest)

    def attestation(self):
        return {
            "trusted_sandbox_root": str(self.trusted_sandbox_root),
            "trusted_root_identity": list(self.trusted_root_identity),
            "requested_clone_path": str(self.requested_clone_path),
            "resolved_clone_path": str(self.resolved_clone_path),
            "authoritative_history_path": str(self.authoritative_history_path),
            "authoritative_history_identity": list(self.authoritative_history_identity),
            "source_fixture_path": str(self.source_fixture_path),
            "source_fixture_identity": list(self.source_fixture_identity),
            "source_sha256": self.source_sha256,
            "destination_instance_ref": self.destination_instance_ref,
            "binding_digest": self.binding_digest,
        }


class HistorySandboxAdapter:
    SHEET = "ACCEPTANCE_CHECKS"
    _PROTECTED = {"_binding", "_current_file_identity", "_lease_authority"}

    def __init__(self, clone_path, *, trusted_sandbox_root, authoritative_history_path,
                 source_fixture_path, source_sha256):
        object.__setattr__(self, "_initializing", True)
        binding = SealedSandboxBinding.create(
            clone_path, trusted_sandbox_root=trusted_sandbox_root,
            authoritative_history_path=authoritative_history_path,
            source_fixture_path=source_fixture_path, source_sha256=source_sha256,
        )
        object.__setattr__(self, "_binding", binding)
        object.__setattr__(self, "_current_file_identity", binding.initial_file_identity)
        object.__setattr__(self, "_lease_authority", None)
        object.__setattr__(self, "_lock", threading.RLock())
        object.__setattr__(self, "_initializing", False)

    def __setattr__(self, name, value):
        if not getattr(self, "_initializing", False) and name in self._PROTECTED:
            raise AttributeError("sandbox binding is immutable outside the adapter")
        object.__setattr__(self, name, value)

    @staticmethod
    def _sha256(path):
        return "sha256:" + hashlib.sha256(Path(path).read_bytes()).hexdigest()

    @property
    def binding(self): return self._binding
    @property
    def clone_path(self): return self._binding.resolved_clone_path
    @property
    def source_sha256(self): return self._binding.source_sha256
    @property
    def destination(self): return Destination.HISTORY
    @property
    def destination_instance_ref(self): return self._binding.destination_instance_ref
    @property
    def is_live(self): return False
    @property
    def lease_authority(self): return self._lease_authority

    def _assert_sealed_binding(self):
        binding = self._binding
        if _identity(binding.trusted_sandbox_root) != binding.trusted_root_identity:
            raise AdapterError("trusted sandbox root identity changed")
        _require_plain_path(binding.trusted_sandbox_root, binding.requested_clone_path)
        resolved = binding.requested_clone_path.resolve(strict=True)
        if resolved != binding.resolved_clone_path:
            raise AdapterError("sandbox path was substituted or retargeted")
        try:
            resolved.relative_to(binding.trusted_sandbox_root)
        except ValueError as exc:
            raise AdapterError("sandbox target escaped the approved root") from exc
        if os.path.samefile(resolved, binding.authoritative_history_path) or os.path.samefile(resolved, binding.source_fixture_path):
            raise AdapterError("sandbox target aliases protected/source HISTORY")
        info = os.stat(resolved, follow_symlinks=False)
        if info.st_nlink != 1 or not stat.S_ISREG(info.st_mode):
            raise AdapterError("sandbox target alias class is unsupported")
        if _identity(resolved) != self._current_file_identity:
            raise AdapterError("sandbox file object identity changed after bootstrap")
        return True

    @contextmanager
    def transition_guard(self):
        """Serialize a bounded transition across threads/processes; unsupported hosts fail closed."""
        try:
            import fcntl
        except ImportError as exc:
            raise AdapterError("host lacks a reliable bounded transition lock primitive") from exc
        with self._lock:
            self._assert_sealed_binding()
            lock_path = self._binding.trusted_sandbox_root / ".lumen-coupling.lock"
            flags = os.O_CREAT | os.O_RDWR
            if hasattr(os, "O_NOFOLLOW"):
                flags |= os.O_NOFOLLOW
            descriptor = os.open(lock_path, flags, 0o600)
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX)
                self._assert_sealed_binding()
                yield
            finally:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_UN)
                finally:
                    os.close(descriptor)

    def binding_attestation(self):
        self._assert_sealed_binding()
        return self._binding.attestation()

    def _bind_governance_authority_once(self, ledgers):
        if self._lease_authority is not None and self._lease_authority is not ledgers:
            raise AdapterError("adapter already bound to another TAM ledger")
        records, _ = self._records()
        for effect_id, (envelope, _) in records.items():
            authorization_id = envelope.get("authorization_id")
            try:
                authorization = ledgers.authorization_record(authorization_id)
            except Exception as exc:
                raise AdapterError("sandbox clone contains an effect without TAM authority") from exc
            if (authorization.governed_subject != effect_id or
                    authorization.destination_instance_ref != self.destination_instance_ref or
                    authorization.payload_identity != envelope.get("payload_identity") or
                    authorization.transition_id != envelope.get("transition_id")):
                raise AdapterError("sandbox effect does not match its durable TAM authorization")
        consumed = set()
        for authorization_id, record_text, state in ledgers.db.execute(
            "SELECT r.authorization_id,r.record_json,a.state FROM auth_records r "
            "JOIN auth a ON a.authorization_id=r.authorization_id"
        ):
            record = json.loads(record_text)
            if (record.get("destination_instance_ref") == self.destination_instance_ref and state == "CONSUMED"):
                consumed.add(record.get("governed_subject"))
        if not consumed.issubset(set(records)):
            raise AdapterError("sandbox clone is missing a TAM-consumed effect; rollback/substitution rejected")
        object.__setattr__(self, "_lease_authority", ledgers)

    def _records(self):
        self._assert_sealed_binding()
        workbook = load_workbook(self.clone_path, read_only=True, data_only=False)
        try:
            if self.SHEET not in workbook.sheetnames:
                raise AdapterError("authoritative HISTORY acceptance sheet missing")
            sheet = workbook[self.SHEET]
            headers = [sheet.cell(1, col).value for col in range(1, 9)]
            expected = ["Check_ID", "Requirement", "Expected_Behavior", "Evidence_Location",
                        "Observed_Result", "Risk_or_Limitation", "Validated_On", "Result"]
            if headers != expected:
                raise AdapterError("authoritative HISTORY schema unresolved")
            result = {}
            for row in sheet.iter_rows(min_row=2, values_only=True):
                if row[0] and str(row[0]).startswith("COUPLING_EFFECT:"):
                    try:
                        envelope = json.loads(row[3])
                    except Exception as exc:
                        raise AdapterError("sandbox evidence row is malformed") from exc
                    result[str(row[0])] = (envelope, tuple(row))
            return result, sheet.max_row
        finally:
            workbook.close()

    def read_preconditions(self, subject):
        records, max_row = self._records()
        return {"clone_sha256": self._sha256(self.clone_path), "source_sha256": self.source_sha256,
                "sheet": self.SHEET, "max_row": max_row, "effect_absent": subject not in records,
                "sandbox_binding_digest": self._binding.binding_digest}

    def conditional_write(self, subject, payload_identity, value, *, expected_preconditions, execution_lease_ref=None):
        with self._lock:
            self._assert_sealed_binding()
            records, _ = self._records()
            existing = records.get(subject)
            if existing:
                if existing[0].get("value") == value and existing[0].get("payload_identity") == payload_identity:
                    return existing[0]["transaction_ref"]
                raise AdapterError("stable effect identity conflicts with existing destination state")
            current = self.read_preconditions(subject)
            if current != dict(expected_preconditions):
                raise AdapterError("destination precondition/CAS mismatch")
            if self._lease_authority is None or not execution_lease_ref:
                raise AdapterError("governed sandbox mutation requires TAM execution lease")
            self._lease_authority.claim_execution_lease(
                execution_lease_ref, actual_destination=Destination.HISTORY,
                actual_destination_instance_ref=self.destination_instance_ref,
                actual_destination_is_live=False, actual_subject=subject,
                actual_payload_identity=payload_identity,
                actual_operation_payload_digest=mutation_payload_digest(value),
                actual_preconditions=current,
            )
            tx = "history-sandbox-tx:" + subject.split(":", 1)[-1]
            envelope = {
                "authorization_id": value["authorization_id"], "attempt_id": value["attempt_id"],
                "destination_instance_ref": self.destination_instance_ref, "effect_id": subject,
                "payload_identity": payload_identity, "precondition_digest": value["precondition_digest"],
                "provenance_ref": value["provenance_ref"], "transaction_ref": tx,
                "source_sha256": self.source_sha256, "sandbox_binding_digest": self._binding.binding_digest,
                "transition_id": value["transition_id"], "value": value,
            }
            workbook = load_workbook(self.clone_path)
            sheet = workbook[self.SHEET]
            sheet.append([
                subject, f"Sandbox-only inert Coupling transition {value['transition_id']}",
                "One TAM-governed inert acceptance record; no live/canonical/native effect",
                canonical_json(envelope), "Committed and read back on the sealed HISTORY clone",
                "IMPLEMENTATION CANDIDATE ONLY; LIVE HISTORY HOLD", value["recorded_at"], "Pass",
            ])
            fd, temp_name = tempfile.mkstemp(prefix=".history-sandbox-", suffix=".xlsx", dir=self.clone_path.parent)
            os.close(fd)
            try:
                workbook.save(temp_name)
                with open(temp_name, "rb") as handle:
                    os.fsync(handle.fileno())
                self._assert_sealed_binding()
                os.replace(temp_name, self.clone_path)
                object.__setattr__(self, "_current_file_identity", _identity(self.clone_path))
            finally:
                workbook.close()
                if os.path.exists(temp_name): os.unlink(temp_name)
            return tx

    def read(self, subject):
        records, _ = self._records()
        found = records.get(subject)
        if not found:
            return None
        envelope = found[0]
        if envelope.get("destination_instance_ref") != self.destination_instance_ref or \
                envelope.get("sandbox_binding_digest") != self._binding.binding_digest:
            raise AdapterError("sandbox destination record is not bound to this sealed instance")
        return envelope["payload_identity"], envelope["value"], envelope["transaction_ref"]

    def committed_receipt(self, subject, expected_value, *, route_id, authority_instance_ref,
                          semantic_identity_ref, reservation_epoch_ref, issuer_ref, transaction_ref=None):
        observed = self.read(subject)
        if not observed or observed[1] != expected_value:
            return inconclusive(route_id, f"sandbox-no-commit:{subject}", authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
                issuer_ref=issuer_ref, observation_ref=f"sandbox-readback-miss:{subject}")
        tx = observed[2]
        return committed(route_id, f"sandbox-commit:{tx}", authority_instance_ref=authority_instance_ref,
            semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
            destination_transaction_ref=tx, issuer_ref=issuer_ref, observation_ref=f"sandbox-row:{subject}:{tx}")

    def finality(self, subject, expected_value, *, route_id, authority_instance_ref, semantic_identity_ref,
                 reservation_epoch_ref, issuer_ref):
        observed = self.read(subject)
        if observed and observed[1] == expected_value:
            return committed(route_id, f"sandbox-readback:{subject}", authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
                destination_transaction_ref=observed[2], issuer_ref=issuer_ref,
                observation_ref=f"sandbox-row:{subject}:{observed[2]}")
        if observed is None:
            return non_committed(route_id, f"sandbox-authoritative-absence:{subject}", authoritative=True,
                authority_instance_ref=authority_instance_ref, semantic_identity_ref=semantic_identity_ref,
                reservation_epoch_ref=reservation_epoch_ref, issuer_ref=issuer_ref,
                observation_ref=f"sandbox-absence:{subject}:{self._sha256(self.clone_path)}")
        return inconclusive(route_id, f"sandbox-conflict:{subject}", authority_instance_ref=authority_instance_ref,
            semantic_identity_ref=semantic_identity_ref, reservation_epoch_ref=reservation_epoch_ref,
            issuer_ref=issuer_ref, observation_ref=f"sandbox-conflict:{subject}")

    def verify_finality_evidence(self, evidence, *, subject, expected_value):
        observed = self.read(subject)
        if evidence.route_id != Destination.HISTORY.value:
            return False
        if evidence.finality_status == FinalityStatus.COMMITTED:
            return bool(observed and observed[1] == expected_value and
                        evidence.destination_transaction_ref == observed[2] and
                        evidence.observation_ref == f"sandbox-row:{subject}:{observed[2]}")
        if evidence.finality_status == FinalityStatus.NON_COMMITTED:
            return observed is None and evidence.observation_ref.startswith(f"sandbox-absence:{subject}:")
        return False
