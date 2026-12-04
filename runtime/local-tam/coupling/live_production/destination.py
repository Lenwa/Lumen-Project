from __future__ import annotations
from contextlib import contextmanager
import json, threading
from pathlib import Path

from tam.adapters import AdapterError, mutation_payload_digest
from tam.enums import Destination, FinalityStatus
from tam.finality import committed, non_committed, inconclusive
from coupling.atomic_files import atomic_write_once_exact


class ExternalWriteRequired(AdapterError):
    """Raised only after a TAM execution lease is claimed and an exact external write intent is durably emitted."""


class SupervisedLibraryHistoryDestination:
    """Live HISTORY boundary whose mutation primitive is an explicit external Library CAS transaction.

    This object never edits an XLSX or calls a network/provider API. It validates exact pre-image evidence,
    claims the TAM execution lease, emits one immutable write intent, and then stops. A supervisor executes
    the exact Library transaction separately and supplies independently materialized readback evidence.
    """
    _PROTECTED = {"_lease_authority", "_binding"}

    def __init__(self, *, library_file_id: str, library_path: str, preimage_evidence_path,
                 readback_evidence_path, write_intent_path):
        object.__setattr__(self, "_initializing", True)
        binding = {
            "route_kind": "SUPERVISED_LIBRARY_HISTORY",
            "library_file_id": str(library_file_id),
            "library_path": str(library_path),
            "destination_instance_ref": f"HISTORY:library:{library_file_id}",
            "live": True,
            "mutation_mode": "EXTERNAL_SUPERVISED_CAS_ONLY",
        }
        object.__setattr__(self, "_binding", binding)
        object.__setattr__(self, "_lease_authority", None)
        object.__setattr__(self, "_preimage_path", Path(preimage_evidence_path))
        object.__setattr__(self, "_readback_path", Path(readback_evidence_path))
        object.__setattr__(self, "_intent_path", Path(write_intent_path))
        object.__setattr__(self, "_lock", threading.RLock())
        object.__setattr__(self, "_initializing", False)

    def __setattr__(self, name, value):
        if not getattr(self, "_initializing", False) and name in self._PROTECTED:
            raise AttributeError("live destination governance/binding is immutable")
        object.__setattr__(self, name, value)

    @property
    def destination(self):
        return Destination.HISTORY

    @property
    def destination_instance_ref(self):
        return self._binding["destination_instance_ref"]

    @property
    def is_live(self):
        return True

    @property
    def lease_authority(self):
        return self._lease_authority

    @property
    def governed_mode(self):
        return self._lease_authority is not None

    def binding_attestation(self):
        return dict(self._binding)

    @contextmanager
    def transition_guard(self):
        with self._lock:
            yield

    def _bind_governance_authority_once(self, ledgers):
        existing = self._lease_authority
        if existing is not None and existing is not ledgers:
            raise AdapterError("live HISTORY destination already bound to another TAM ledger")
        if existing is None:
            object.__setattr__(self, "_lease_authority", ledgers)

    def _load_json(self, path, *, required=True):
        if not path.exists():
            if required:
                raise AdapterError(f"required supervised evidence missing: {path.name}")
            return None
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise AdapterError(f"supervised evidence malformed: {path.name}") from exc

    def _verify_common_identity(self, evidence):
        if evidence.get("library_file_id") != self._binding["library_file_id"]:
            raise AdapterError("Library HISTORY stable identity mismatch")
        if evidence.get("library_path") != self._binding["library_path"]:
            raise AdapterError("Library HISTORY path mismatch")
        if not isinstance(evidence.get("current_version"), int):
            raise AdapterError("Library HISTORY version evidence missing")
        sha = evidence.get("sha256")
        if not isinstance(sha, str) or len(sha) != 64:
            raise AdapterError("Library HISTORY SHA-256 evidence malformed")

    def read_preconditions(self, subject):
        evidence = self._load_json(self._preimage_path)
        self._verify_common_identity(evidence)
        effects = evidence.get("effects") or {}
        return {
            "library_file_id": evidence["library_file_id"],
            "library_path": evidence["library_path"],
            "library_version": evidence["current_version"],
            "library_sha256": evidence["sha256"],
            "history_internal_version": evidence.get("history_internal_version"),
            "acceptance_sheet": evidence.get("acceptance_sheet"),
            "acceptance_max_row": int(evidence.get("acceptance_max_row", 0)),
            "effect_absent": subject not in effects,
        }

    def conditional_write(self, subject, payload_identity, value, *, expected_preconditions,
                          execution_lease_ref=None):
        with self._lock:
            current = self.read_preconditions(subject)
            if current != dict(expected_preconditions):
                raise AdapterError("live HISTORY precondition/CAS evidence mismatch")
            if not current.get("effect_absent"):
                existing = self.read(subject)
                if existing and existing[0] == payload_identity and existing[1] == value:
                    return existing[2]
                raise AdapterError("stable effect identity already exists with conflicting state")
            if self._lease_authority is None or not execution_lease_ref:
                raise AdapterError("supervised live HISTORY mutation requires TAM execution lease")
            self._lease_authority.claim_execution_lease(
                execution_lease_ref,
                actual_destination=Destination.HISTORY,
                actual_destination_instance_ref=self.destination_instance_ref,
                actual_destination_is_live=True,
                actual_subject=subject,
                actual_payload_identity=payload_identity,
                actual_operation_payload_digest=mutation_payload_digest(value),
                actual_preconditions=current,
            )
            tx = "history-live-library-tx:" + subject.split(":", 1)[-1]
            intent = {
                "intent_version": "0.3-production-supervised",
                "library_file_id": self._binding["library_file_id"],
                "library_path": self._binding["library_path"],
                "expected_current_version": current["library_version"],
                "expected_preimage_sha256": current["library_sha256"],
                "destination_instance_ref": self.destination_instance_ref,
                "effect_id": subject,
                "payload_identity": payload_identity,
                "transaction_ref": tx,
                "value": value,
                "expected_preconditions": current,
                "execution_lease_ref": execution_lease_ref,
            }
            if self._intent_path.exists():
                existing = self._load_json(self._intent_path)
                if existing != intent:
                    raise AdapterError("external write intent conflicts with replay")
            else:
                atomic_write_once_exact(
                    self._intent_path,
                    (json.dumps(intent, sort_keys=True, indent=2) + "\n").encode("utf-8"),
                    conflict_error=AdapterError,
                )
            raise ExternalWriteRequired("TAM-authorized supervised Library write intent emitted")

    def _readback(self):
        evidence = self._load_json(self._readback_path, required=False)
        if evidence is None:
            return None
        self._verify_common_identity(evidence)
        return evidence

    def read(self, subject):
        evidence = self._readback()
        if evidence is None:
            return None
        item = (evidence.get("effects") or {}).get(subject)
        if not item:
            return None
        if item.get("destination_instance_ref") != self.destination_instance_ref:
            raise AdapterError("readback effect destination binding mismatch")
        return item.get("payload_identity"), item.get("value"), item.get("transaction_ref")

    def committed_receipt(self, subject, expected_value, *, route_id, authority_instance_ref,
                          semantic_identity_ref, reservation_epoch_ref, issuer_ref,
                          transaction_ref=None):
        observed = self.read(subject)
        if not observed or observed[1] != expected_value:
            return inconclusive(route_id, f"live-no-commit:{subject}",
                authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref,
                reservation_epoch_ref=reservation_epoch_ref,
                issuer_ref=issuer_ref,
                observation_ref=f"live-readback-miss:{subject}")
        tx = observed[2]
        return committed(route_id, f"live-commit:{tx}",
            authority_instance_ref=authority_instance_ref,
            semantic_identity_ref=semantic_identity_ref,
            reservation_epoch_ref=reservation_epoch_ref,
            destination_transaction_ref=tx, issuer_ref=issuer_ref,
            observation_ref=f"live-library-row:{subject}:{tx}")

    def finality(self, subject, expected_value, *, route_id, authority_instance_ref,
                 semantic_identity_ref, reservation_epoch_ref, issuer_ref):
        evidence = self._readback()
        if evidence is None:
            return inconclusive(route_id, f"live-no-readback:{subject}",
                authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref,
                reservation_epoch_ref=reservation_epoch_ref,
                issuer_ref=issuer_ref, observation_ref=f"live-readback-unavailable:{subject}")
        observed = self.read(subject)
        if observed and observed[1] == expected_value:
            return committed(route_id, f"live-readback:{subject}",
                authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref,
                reservation_epoch_ref=reservation_epoch_ref,
                destination_transaction_ref=observed[2], issuer_ref=issuer_ref,
                observation_ref=f"live-library-row:{subject}:{observed[2]}")
        if evidence.get("authoritative_absence") is True:
            return non_committed(route_id, f"live-authoritative-absence:{subject}", authoritative=True,
                authority_instance_ref=authority_instance_ref,
                semantic_identity_ref=semantic_identity_ref,
                reservation_epoch_ref=reservation_epoch_ref,
                issuer_ref=issuer_ref, observation_ref=f"live-library-absence:{subject}:{evidence['sha256']}")
        return inconclusive(route_id, f"live-conflict:{subject}",
            authority_instance_ref=authority_instance_ref,
            semantic_identity_ref=semantic_identity_ref,
            reservation_epoch_ref=reservation_epoch_ref,
            issuer_ref=issuer_ref, observation_ref=f"live-library-conflict:{subject}")

    def verify_finality_evidence(self, evidence, *, subject, expected_value):
        if evidence.route_id != Destination.HISTORY.value:
            return False
        observed = self.read(subject)
        if evidence.finality_status == FinalityStatus.COMMITTED:
            return bool(observed and observed[1] == expected_value and
                        evidence.destination_transaction_ref == observed[2] and
                        evidence.observation_ref == f"live-library-row:{subject}:{observed[2]}")
        if evidence.finality_status == FinalityStatus.NON_COMMITTED:
            rb = self._readback()
            return bool(rb and rb.get("authoritative_absence") is True and observed is None and
                        evidence.observation_ref == f"live-library-absence:{subject}:{rb['sha256']}")
        return False
