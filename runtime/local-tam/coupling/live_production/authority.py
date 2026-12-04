from __future__ import annotations

from dataclasses import asdict
from datetime import timedelta
import hashlib
import json
from pathlib import Path
from typing import Any

from tam.bootstrap import SEALED_BOOTSTRAP_SHA256
from tam.capabilities import DEFAULT_CAPABILITY_ISSUER, make_capability_snapshot
from tam.enums import Destination, EnforcementLevel
from tam.models import AuthorizationRecord, EvidenceSetManifest, as_jsonable
from tam.provenance import fingerprint_set_digest, manifest_digest, manifest_to_jsonable
from tam.trust import TrustError, iso_utc, parse_utc, require_canonical_utc

from coupling.identity import digest, stable_id
from coupling.atomic_files import atomic_write_once_exact


SIGNED_RESPONSE_SCHEMA = "LUMEN-TAM-SIGNED-AUTHORITY-RESPONSES-1"
REQUEST_SCHEMA = "LUMEN-TAM-AUTHORITY-REQUEST-BUNDLE-1"
INTEGRATION_SCHEMA = "LUMEN-COUPLING-PRODUCTION-LIVE-AUTHORITY-STATE-1"
EXPECTED_ON_SWITCH_CONTRACT_SHA256 = "eaa216abdfed332b57696586f9063b1167cee4c33f8c1da5d212d42974d68627"
EXPECTED_ON_SWITCH_CONTRACT_PATH = "dependencies/Lumen_Unified_Supervised_ON-Switch_Execution_Prompt_v1.6.docx"


class AuthorityInputRequired(RuntimeError):
    """A first-class protocol pause awaiting independently signed authority input."""

    def __init__(self, stage: str, request_path: Path):
        self.stage = stage
        self.request_path = Path(request_path)
        super().__init__(f"{stage} required: {self.request_path}")


class AuthorityBundleRejected(RuntimeError):
    pass


def _canon(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _pretty(value: Any) -> str:
    return json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def _sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha_file(path: Path) -> str:
    return _sha_bytes(path.read_bytes())


def _sha_canon(value: Any) -> str:
    return "sha256:" + _sha_bytes(_canon(value).encode("utf-8"))


def _write_once_exact(path: Path, value: Any) -> str:
    text = _pretty(value)
    atomic_write_once_exact(path, text.encode("utf-8"), conflict_error=AuthorityBundleRejected)
    return _sha_file(path)


def _load_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8-sig"))
    except Exception as exc:
        raise AuthorityBundleRejected(f"authority artifact malformed: {path.name}") from exc
    if not isinstance(value, dict):
        raise AuthorityBundleRejected(f"authority artifact must be an object: {path.name}")
    return value


def _index_exact_signed_permits(permits: Any, expected_claims: list[dict[str, Any]]) -> dict[tuple[str, str], dict[str, Any]]:
    """Validate literal signed-permit cardinality and claim universe before ledger use.

    Dict/set collapsing is forbidden: duplicates, extras, malformed entries, and claim
    substitutions are rejected even when one valid permit for each expected key exists.
    """
    if not isinstance(permits, list) or len(permits) != len(expected_claims):
        raise AuthorityBundleRejected(
            f"R2 must contain exactly {len(expected_claims)} signed provisioning permits"
        )
    expected: dict[tuple[str, str], str] = {}
    for claim in expected_claims:
        key = (str(claim.get("purpose")), str(claim.get("object_ref")))
        if key in expected:
            raise AuthorityBundleRejected("frozen R2 request contains duplicate permit keys")
        expected[key] = _canon(claim)
    actual: dict[tuple[str, str], dict[str, Any]] = {}
    for permit in permits:
        if not isinstance(permit, dict) or not isinstance(permit.get("claim"), dict):
            raise AuthorityBundleRejected("R2 signed permit entry is malformed")
        claim = permit["claim"]
        key = (str(claim.get("purpose")), str(claim.get("object_ref")))
        if key in actual:
            raise AuthorityBundleRejected("R2 contains duplicate signed permit keys")
        if key not in expected or _canon(claim) != expected[key]:
            raise AuthorityBundleRejected("R2 signed permit claim universe differs from frozen request")
        actual[key] = permit
    if set(actual) != set(expected):
        raise AuthorityBundleRejected("R2 signed permit claim universe differs from frozen request")
    return actual


def _dt_plus(value: str, *, hours: int) -> str:
    return iso_utc(parse_utc(value) + timedelta(hours=hours))


def _authorization_claim(a: AuthorizationRecord) -> dict[str, Any]:
    """Exact v0.4.12 decision-evidence claim surface.

    This deliberately mirrors LocalLedgers._authorization_claim and is checked
    against that pinned implementation before any R2 request is emitted.
    """
    return {
        "adjudication_id": a.adjudication_id,
        "destination": a.destination.value,
        "destination_instance_ref": a.destination_instance_ref,
        "governed_subject": a.governed_subject,
        "payload_identity": a.payload_identity,
        "operation_payload_digest": a.operation_payload_digest,
        "policy_id": a.policy_id,
        "policy_version": a.policy_version,
        "authority_basis_refs": list(a.authority_basis_refs),
        "precondition_snapshot": a.precondition_snapshot,
        "authorized_completion_criterion": a.authorized_completion_criterion,
        "effect_budget": a.effect_budget,
        "compensation_budget": a.compensation_budget,
        "authority_instance_ref": a.authority_instance_ref,
        "route_enforcement_snapshot": a.route_enforcement_snapshot.value,
        "effect_kind": a.effect_kind.value,
        "compensation_target_ref": a.compensation_target_ref,
        "dedupe_evidence_valid_until": a.dedupe_evidence_valid_until,
        "semantic_identity_ref": a.semantic_identity_ref,
        "capability_snapshot_ref": a.capability_snapshot_ref,
        "capability_epoch": a.capability_epoch,
        "durability_profile_version": a.durability_profile_version,
        "max_compensation_depth": a.max_compensation_depth,
        "expires_at": a.expires_at,
    }


class ProductionAuthorityCoordinator:
    """Two-round exact-scope authority handoff for one Sidecar transition.

    The coordinator never signs, never creates a trust root, and never treats an
    earlier permit as reusable.  It emits deterministic R1/R2 requests and only
    provisions v0.4.12 after independently signed responses exactly match those
    frozen requests.
    """

    def __init__(self, *, ledgers, authority_dir, invocation_binding: dict[str, Any]):
        if getattr(ledgers, "test_mode", True):
            raise AuthorityBundleRejected("production live integration requires LocalLedgers(test_mode=False)")
        if getattr(ledgers, "SCHEMA_VERSION", None) != "0.4.12":
            raise AuthorityBundleRejected("production live integration requires TAM v0.4.12")
        if not ledgers.sealed_runtime_bound:
            raise AuthorityBundleRejected("TAM runtime is not bound to sealed production bootstrap")
        self.ledgers = ledgers
        self.authority_dir = Path(authority_dir)
        self.authority_dir.mkdir(parents=True, exist_ok=True)
        self.invocation_binding = dict(invocation_binding)
        self._validate_invocation_binding()

        root = Path(__file__).resolve().parents[2]
        profile_path = root / "vendor" / "lumen_tam_impl_v0_4_12" / "PRODUCTION_AUTHORITY_PUBLIC_BINDING.json"
        self.public_profile = _load_json(profile_path)
        if self.public_profile.get("tam_version") != "0.4.12":
            raise AuthorityBundleRejected("production authority public profile version mismatch")
        if self.public_profile.get("bootstrap_sha256") != SEALED_BOOTSTRAP_SHA256:
            raise AuthorityBundleRejected("production authority public profile/bootstrap mismatch")

        self.r1_request_path = self.authority_dir / "authority_request_r1.json"
        self.r1_response_path = self.authority_dir / "signed_r1.json"
        self.r2_request_path = self.authority_dir / "authority_request_r2.json"
        self.r2_response_path = self.authority_dir / "signed_r2.json"
        self.state_path = self.authority_dir / "authority_state.json"

    def _validate_invocation_binding(self):
        required = {
            "schema", "contract_sha256", "invocation_ref", "invocation_issued_at",
            "candidate_postimage_sha256", "candidate_effect_row",
            "history_library_file_id", "history_library_path", "history_expected_version",
            "history_preimage_sha256", "canonical_target", "current_library_version",
            "current_sha256", "user_authorized_exact_supervised_transition",
            "autonomous_background_authorized", "current_canonical_mutation_authorized",
            "native_memory_mutation_authorized", "parallel_concurrent_writer_claimed_safe",
        }
        missing = sorted(required - set(self.invocation_binding))
        if missing:
            raise AuthorityBundleRejected("invocation binding missing fields: " + ", ".join(missing))
        if self.invocation_binding["schema"] != "LUMEN-ON-SWITCH-INVOCATION-BINDING-1":
            raise AuthorityBundleRejected("invocation binding schema mismatch")
        try:
            require_canonical_utc(self.invocation_binding["invocation_issued_at"], "invocation_issued_at")
        except TrustError as exc:
            raise AuthorityBundleRejected(str(exc)) from exc
        for key in ("contract_sha256", "candidate_postimage_sha256", "history_preimage_sha256", "current_sha256"):
            value = str(self.invocation_binding[key])
            value = value.split(":", 1)[-1]
            if len(value) != 64 or any(c not in "0123456789abcdef" for c in value.lower()):
                raise AuthorityBundleRejected(f"{key} is not a SHA-256")
        provided_contract = str(self.invocation_binding["contract_sha256"]).split(":", 1)[-1].lower()
        package_root = Path(__file__).resolve().parents[2]
        contract_path = package_root / EXPECTED_ON_SWITCH_CONTRACT_PATH
        if not contract_path.is_file():
            raise AuthorityBundleRejected("exact v1.6 ON-switch contract dependency is missing")
        packaged_contract = _sha_file(contract_path)
        if packaged_contract != EXPECTED_ON_SWITCH_CONTRACT_SHA256:
            raise AuthorityBundleRejected("packaged v1.6 ON-switch contract identity mismatch")
        if provided_contract != EXPECTED_ON_SWITCH_CONTRACT_SHA256:
            raise AuthorityBundleRejected("invocation is not bound to the exact v1.6 ON-switch contract SHA-256")
        if self.invocation_binding["user_authorized_exact_supervised_transition"] is not True:
            raise AuthorityBundleRejected("exact supervised invocation authority is absent")
        if self.invocation_binding["autonomous_background_authorized"] is not False:
            raise AuthorityBundleRejected("autonomous/background authority is forbidden")
        if self.invocation_binding["current_canonical_mutation_authorized"] is not False:
            raise AuthorityBundleRejected("CURRENT/canonical authority is forbidden")
        if self.invocation_binding["native_memory_mutation_authorized"] is not False:
            raise AuthorityBundleRejected("native-memory authority is forbidden")
        if self.invocation_binding["parallel_concurrent_writer_claimed_safe"] is not False:
            raise AuthorityBundleRejected("parallel-writer safety may not be claimed")

    def assert_destination_binding(self, destination, preconditions: dict[str, Any]):
        att = destination.binding_attestation()
        expected = self.invocation_binding
        checks = (
            att.get("library_file_id") == expected["history_library_file_id"],
            att.get("library_path") == expected["history_library_path"],
            preconditions.get("library_file_id") == expected["history_library_file_id"],
            preconditions.get("library_path") == expected["history_library_path"],
            preconditions.get("library_version") == int(expected["history_expected_version"]),
            preconditions.get("library_sha256") == str(expected["history_preimage_sha256"]).split(":", 1)[-1],
        )
        if not all(checks):
            raise AuthorityBundleRejected("invocation binding does not match authoritative HISTORY preconditions")

    def _run_id(self, transition_id: str) -> str:
        return "on-switch-" + hashlib.sha256((transition_id + "|" + self.invocation_binding["invocation_ref"]).encode()).hexdigest()[:24]

    def _root_material(self, *, transition_id, effect_id, payload_identity, preconditions):
        return {
            "schema": "LUMEN-ON-SWITCH-PRODUCTION-LIVE-ROOT-1",
            "run_id": self._run_id(transition_id),
            "tam_version": "0.4.12",
            "route_class": "HISTORY",
            "destination_instance_ref": f"HISTORY:library:{self.invocation_binding['history_library_file_id']}",
            "contract_sha256": str(self.invocation_binding["contract_sha256"]).split(":", 1)[-1],
            "invocation_ref": self.invocation_binding["invocation_ref"],
            "invocation_issued_at": self.invocation_binding["invocation_issued_at"],
            "authoritative_history": {
                "library_stable_id": self.invocation_binding["history_library_file_id"],
                "library_path": self.invocation_binding["history_library_path"],
                "expected_library_version": int(self.invocation_binding["history_expected_version"]),
                "expected_preimage_sha256": str(self.invocation_binding["history_preimage_sha256"]).split(":", 1)[-1],
                "candidate_postimage_sha256": str(self.invocation_binding["candidate_postimage_sha256"]).split(":", 1)[-1],
                "candidate_effect_row": self.invocation_binding["candidate_effect_row"],
                "transition_id": transition_id,
                "effect_id": effect_id,
                "payload_identity": payload_identity,
                "precondition_digest": digest(preconditions),
            },
            "protected_surface_snapshot": {
                "canonical_target": self.invocation_binding["canonical_target"],
                "current_library_version": int(self.invocation_binding["current_library_version"]),
                "current_sha256": str(self.invocation_binding["current_sha256"]).split(":", 1)[-1],
            },
            "authorization_scope": {
                "user_authorized_exact_supervised_transition": True,
                "effect_budget": 1,
                "autonomous_background_authorized": False,
                "current_canonical_mutation_authorized": False,
                "native_memory_mutation_authorized": False,
                "parallel_concurrent_writer_claimed_safe": False,
            },
        }

    def ensure_r1(self, *, transition_id, effect_id, payload_identity, preconditions) -> dict[str, Any]:
        self.assert_destination_preconditions_only(preconditions)
        root_material = self._root_material(
            transition_id=transition_id, effect_id=effect_id,
            payload_identity=payload_identity, preconditions=preconditions,
        )
        run_id = root_material["run_id"]
        root_origin_ref = "root:" + run_id
        root_snapshot_id = _sha_canon(root_material)
        issuer = self.public_profile["provenance_root_authority"]["issuer_ref"]
        request = {
            "schema": REQUEST_SCHEMA,
            "stage": "ON_SWITCH_PROVENANCE_ROOT_R1",
            "target_tam_version": "0.4.12",
            "sealed_bootstrap_sha256": SEALED_BOOTSTRAP_SHA256,
            "public_profile_sha256": self.public_profile["public_profile_sha256"],
            "autonomous_background_authorized": False,
            "provenance_roots": [{
                "issuer_ref": issuer,
                "root_origin_ref": root_origin_ref,
                "root_snapshot_id": root_snapshot_id,
            }],
            "provisioning_claims": [],
            "root_material": root_material,
            "scope_note": (
                "R1 attests only the exact provenance root for one serialized invocation-bound "
                "supervised transition. It grants no write authority by itself and no standing, "
                "CURRENT/canonical, native-memory, autonomous/background, wildcard, or concurrent-writer authority."
            ),
        }
        request_sha = _write_once_exact(self.r1_request_path, request)
        if not self.r1_response_path.exists():
            raise AuthorityInputRequired("SIGNED_PROVENANCE_ROOT_R1", self.r1_request_path)
        response = _load_json(self.r1_response_path)
        if response.get("schema") != SIGNED_RESPONSE_SCHEMA or response.get("request_bundle_sha256") != request_sha:
            raise AuthorityBundleRejected("R1 signed response is not bound to the frozen R1 request")
        if response.get("provisioning_permits") not in ([], None):
            raise AuthorityBundleRejected("R1 response may not contain provisioning permits")
        attestations = response.get("provenance_attestations")
        if not isinstance(attestations, list) or len(attestations) != 1:
            raise AuthorityBundleRejected("R1 response must contain exactly one provenance attestation")
        att = attestations[0]
        expected_att = {
            "issuer_ref": issuer,
            "root_origin_ref": root_origin_ref,
            "root_snapshot_id": root_snapshot_id,
        }
        if any(att.get(k) != v for k, v in expected_att.items()) or not att.get("attestation_ref"):
            raise AuthorityBundleRejected("R1 provenance attestation scope mismatch")
        if not self.ledgers.verify_provenance_root_attestation(root_origin_ref, root_snapshot_id, att["attestation_ref"]):
            raise AuthorityBundleRejected("R1 provenance signature failed sealed-root verification")
        return {
            "request": request,
            "request_sha256": request_sha,
            "response": response,
            "response_sha256": _sha_file(self.r1_response_path),
            "attestation": att,
            "root_material": root_material,
        }

    def assert_destination_preconditions_only(self, preconditions):
        expected = self.invocation_binding
        if preconditions.get("library_file_id") != expected["history_library_file_id"]:
            raise AuthorityBundleRejected("HISTORY stable identity drift")
        if preconditions.get("library_path") != expected["history_library_path"]:
            raise AuthorityBundleRejected("HISTORY path drift")
        if preconditions.get("library_version") != int(expected["history_expected_version"]):
            raise AuthorityBundleRejected("HISTORY version drift")
        if preconditions.get("library_sha256") != str(expected["history_preimage_sha256"]).split(":", 1)[-1]:
            raise AuthorityBundleRejected("HISTORY preimage drift")

    def build_capability_snapshot(self, transition_id: str, created_at: str):
        run_id = self._run_id(transition_id)
        return make_capability_snapshot(
            capability_epoch=f"cap:{run_id}:1",
            enforcement_level=EnforcementLevel.MEDIATED,
            trusted_core_occluded=False,
            destination_occluded=False,
            ledger_failure_domain_ok=False,
            semantic_equivalence_defined=True,
            destination_effect_survival_until=_dt_plus(created_at, hours=18),
            durability_profile_version="supervised-library-cas-production-v1",
            measured_at=created_at,
            valid_until=_dt_plus(created_at, hours=24),
            issuer_ref=DEFAULT_CAPABILITY_ISSUER,
            safety_margin_seconds=1,
        )

    def build_manifest(self, *, adjudication, evidence, payload_digest):
        evidence_fingerprint = digest(evidence.to_dict())
        return EvidenceSetManifest(
            manifest_id=stable_id("manifest", adjudication.adjudication_id),
            expected_contribution_ids=(evidence.evidence_id,),
            expected_set_digest=fingerprint_set_digest((evidence_fingerprint,)),
            expected_count=1,
            completeness_required=True,
            snapshot_ref=payload_digest,
            expected_contribution_fingerprints=(evidence_fingerprint,),
            adjudication_snapshot_ref=digest(as_jsonable(adjudication)),
            adjudication_id=adjudication.adjudication_id,
        )

    def build_authorization(self, *, handoff, evidence, route, adjudication, intent, capability_snapshot, r1_attestation):
        from tam.adapters import mutation_payload_digest
        from tam.effect_identity import canonical_semantic_effect_key, canonical_semantic_identity_ref
        from tam.enums import EffectKind

        transition_id = handoff.transition_id
        effect_id = intent["effect_id"]
        value = intent["value"]
        semantic_key = canonical_semantic_effect_key(
            Destination.HISTORY, effect_id, "SET", {"value": value}, version="1")
        semantic_ref = canonical_semantic_identity_ref(
            Destination.HISTORY, effect_id, "SET", {"value": value})
        authorization = AuthorizationRecord(
            authorization_id=stable_id("auth", transition_id),
            transition_id=transition_id,
            attempt_id=stable_id("attempt", transition_id),
            adjudication_id=adjudication.adjudication_id,
            destination=Destination.HISTORY,
            destination_instance_ref=f"HISTORY:library:{self.invocation_binding['history_library_file_id']}",
            governed_subject=effect_id,
            payload_identity=handoff.payload_digest,
            operation_payload_digest=mutation_payload_digest(value),
            policy_id=adjudication.policy_id,
            policy_version=adjudication.policy_version,
            # Production authorization is invocation-bound.  Gate H must verify
            # these exact five refs: the inherited adjudication/evidence/route chain
            # plus the contemporaneous invocation and exact execution-contract hash.
            authority_basis_refs=(
                adjudication.adjudication_id,
                evidence.evidence_id,
                route.route_decision_id,
                self.invocation_binding["invocation_ref"],
                "contract:" + str(self.invocation_binding["contract_sha256"]).split(":", 1)[-1],
            ),
            precondition_snapshot=intent["preconditions"],
            authorized_completion_criterion=adjudication.authorized_completion_criterion,
            effect_budget=1,
            issued_at=handoff.created_at,
            expires_at=_dt_plus(handoff.created_at, hours=12),
            compensation_budget=0,
            semantic_effect_key=semantic_key,
            canonical_effect_version="1",
            authority_instance_ref=stable_id("authority-instance", transition_id),
            issuer_ref="TAM_LOCAL",
            issuer_proof_ref=stable_id("decision-proof", transition_id),
            route_enforcement_snapshot=EnforcementLevel.MEDIATED,
            effect_kind=EffectKind.PRIMARY,
            dedupe_evidence_valid_until=_dt_plus(handoff.created_at, hours=20),
            semantic_identity_ref=semantic_ref,
            authority_decision_ref=stable_id("authority-decision", transition_id),
            capability_snapshot_ref=capability_snapshot.snapshot_ref,
            capability_epoch=capability_snapshot.capability_epoch,
            durability_profile_version=capability_snapshot.durability_profile_version,
            max_compensation_depth=1,
            schema_version="0.4.7",
        )
        pinned_claim = self.ledgers._authorization_claim(authorization)
        local_claim = _authorization_claim(authorization)
        if local_claim != pinned_claim:
            raise AuthorityBundleRejected("integration authorization-claim schema drifted from pinned TAM v0.4.12")
        return authorization

    def ensure_r2(self, *, handoff, evidence, route, adjudication, intent, r1):
        transition_id = handoff.transition_id
        run_id = self._run_id(transition_id)
        cap = self.build_capability_snapshot(transition_id, handoff.created_at)
        manifest = self.build_manifest(adjudication=adjudication, evidence=evidence, payload_digest=handoff.payload_digest)
        auth = self.build_authorization(
            handoff=handoff, evidence=evidence, route=route, adjudication=adjudication,
            intent=intent, capability_snapshot=cap, r1_attestation=r1["attestation"],
        )
        claim = _authorization_claim(auth)
        decision_event_digest = _sha_canon({
            "transition_id": transition_id,
            "adjudication_id": adjudication.adjudication_id,
            "adjudication_digest": digest(as_jsonable(adjudication)),
            "route_decision_id": route.route_decision_id,
            "evidence_id": evidence.evidence_id,
            "payload_digest": handoff.payload_digest,
            "r1_attestation_ref": r1["attestation"]["attestation_ref"],
            "contract_sha256": str(self.invocation_binding["contract_sha256"]).split(":", 1)[-1],
            "invocation_ref": self.invocation_binding["invocation_ref"],
        })
        decision_evidence_ref = f"decision-evidence:{run_id}"
        decision_evidence = {
            "decision_event_digest": decision_event_digest,
            "authorization_claim": claim,
            "authorization_claim_digest": _sha_canon(claim),
        }
        cap_source_ref = f"cap-source:{run_id}"
        cap_proof_ref = f"cap-proof:{run_id}"
        cap_source = {
            "source_ref": cap_source_ref,
            "measurement_kind": "supervised-manual-current-host-audit",
            "asserted_properties": [
                "MEDIATED",
                "no_trusted_core_occlusion_claim",
                "no_destination_occlusion_claim",
                "no_failure_domain_separation_claim",
                "invocation_bound_supervised_history_only",
            ],
            "contract_sha256": str(self.invocation_binding["contract_sha256"]).split(":", 1)[-1],
            "invocation_ref": self.invocation_binding["invocation_ref"],
        }
        cap_proof = {
            "snapshot_ref": cap.snapshot_ref,
            "source_ref": cap_source_ref,
        }
        route_source_ref = f"route-admission:{run_id}"
        route_payload = {
            "route_id": "HISTORY",
            "destination_instance_ref": auth.destination_instance_ref,
            "source_ref": route_source_ref,
            "admitted": True,
        }
        permit_valid_until = _dt_plus(handoff.created_at, hours=24)
        provisioning_issuer = self.public_profile["provisioning_authority"]["issuer_ref"]
        objects = [
            (cap_source_ref, "CAPABILITY_MEASUREMENT_SOURCE", DEFAULT_CAPABILITY_ISSUER, cap_source, "TRUSTED_OBJECT_PROVISION"),
            (cap_proof_ref, "CAPABILITY_MEASUREMENT_PROOF", DEFAULT_CAPABILITY_ISSUER, cap_proof, "TRUSTED_OBJECT_PROVISION"),
            (decision_evidence_ref, "DECISION_EVIDENCE", "TAM_LOCAL", decision_evidence, "TRUSTED_OBJECT_PROVISION"),
        ]
        claims = []
        for object_ref, object_kind, issuer_ref, payload, purpose in objects:
            claims.append({
                "purpose": purpose,
                "object_ref": object_ref,
                "object_kind": object_kind,
                "issuer_ref": issuer_ref,
                "payload_digest": _sha_canon(payload),
                "provisioning_issuer_ref": provisioning_issuer,
                "valid_until": permit_valid_until,
            })
        claims.append({
            "purpose": "ADJUDICATION_MANIFEST_PROVISION",
            "object_ref": manifest.adjudication_id,
            "object_kind": "ADJUDICATION_MANIFEST",
            "issuer_ref": "TAM_LOCAL",
            "payload_digest": manifest_digest(manifest),
            "provisioning_issuer_ref": provisioning_issuer,
            "valid_until": permit_valid_until,
        })
        claims.append({
            "purpose": "LIVE_ROUTE_ADMISSION_PROVISION",
            "object_ref": f"HISTORY|{auth.destination_instance_ref}",
            "object_kind": "LIVE_ROUTE_ADMISSION",
            "issuer_ref": provisioning_issuer,
            "payload_digest": _sha_canon(route_payload),
            "provisioning_issuer_ref": provisioning_issuer,
            "valid_until": permit_valid_until,
        })
        request = {
            "schema": REQUEST_SCHEMA,
            "stage": "ON_SWITCH_PROVISIONING_PERMITS_R2",
            "target_tam_version": "0.4.12",
            "sealed_bootstrap_sha256": SEALED_BOOTSTRAP_SHA256,
            "public_profile_sha256": self.public_profile["public_profile_sha256"],
            "autonomous_background_authorized": False,
            "provenance_roots": [],
            "provisioning_claims": claims,
            "r1_attestation_ref": r1["attestation"]["attestation_ref"],
            "r1_request_bundle_sha256": r1["request_sha256"],
            "r1_signed_response_sha256": r1["response_sha256"],
            "authoritative_history_binding": {
                "library_file_id": self.invocation_binding["history_library_file_id"],
                "library_path": self.invocation_binding["history_library_path"],
                "expected_library_version": int(self.invocation_binding["history_expected_version"]),
                "expected_preimage_sha256": str(self.invocation_binding["history_preimage_sha256"]).split(":", 1)[-1],
                "candidate_postimage_sha256": str(self.invocation_binding["candidate_postimage_sha256"]).split(":", 1)[-1],
                "effect_id": intent["effect_id"],
                "contract_sha256": str(self.invocation_binding["contract_sha256"]).split(":", 1)[-1],
                "invocation_ref": self.invocation_binding["invocation_ref"],
            },
            "scope_note": (
                "R2 signs exactly five permits for the same serialized invocation-bound supervised transition. "
                "No wildcard, standing, CURRENT/canonical, native-memory, autonomous/background, or concurrent-writer authority."
            ),
        }
        request_sha = _write_once_exact(self.r2_request_path, request)
        state = {
            "schema": INTEGRATION_SCHEMA,
            "transition_id": transition_id,
            "run_id": run_id,
            "r1_request_sha256": r1["request_sha256"],
            "r1_response_sha256": r1["response_sha256"],
            "r2_request_sha256": request_sha,
            "capability_snapshot": as_jsonable(cap),
            "capability_source_ref": cap_source_ref,
            "capability_source": cap_source,
            "capability_proof_ref": cap_proof_ref,
            "capability_proof": cap_proof,
            "decision_evidence_ref": decision_evidence_ref,
            "decision_evidence": decision_evidence,
            "decision_event_digest": decision_event_digest,
            "adjudication_manifest": manifest_to_jsonable(manifest),
            "route_source_ref": route_source_ref,
            "route_payload": route_payload,
            "authorization_record": as_jsonable(auth),
            "invocation_binding": self.invocation_binding,
        }
        _write_once_exact(self.state_path, state)
        if not self.r2_response_path.exists():
            raise AuthorityInputRequired("SIGNED_PROVISIONING_PERMITS_R2", self.r2_request_path)
        response = _load_json(self.r2_response_path)
        if response.get("schema") != SIGNED_RESPONSE_SCHEMA or response.get("request_bundle_sha256") != request_sha:
            raise AuthorityBundleRejected("R2 signed response is not bound to the frozen R2 request")
        if response.get("provenance_attestations") not in ([], None):
            raise AuthorityBundleRejected("R2 response may not introduce new provenance roots")
        permits = response.get("provisioning_permits")
        permit_by_key = _index_exact_signed_permits(permits, claims)

        self.ledgers.provision_trusted_object(
            cap_source_ref, object_kind="CAPABILITY_MEASUREMENT_SOURCE",
            issuer_ref=DEFAULT_CAPABILITY_ISSUER, payload=cap_source,
            permit=permit_by_key[("TRUSTED_OBJECT_PROVISION", cap_source_ref)],
        )
        self.ledgers.provision_trusted_object(
            cap_proof_ref, object_kind="CAPABILITY_MEASUREMENT_PROOF",
            issuer_ref=DEFAULT_CAPABILITY_ISSUER, payload=cap_proof,
            permit=permit_by_key[("TRUSTED_OBJECT_PROVISION", cap_proof_ref)],
        )
        self.ledgers.register_capability_measurement(
            cap, measurement_proof_ref=cap_proof_ref, measurement_source_ref=cap_source_ref,
        )
        self.ledgers.provision_trusted_object(
            decision_evidence_ref, object_kind="DECISION_EVIDENCE", issuer_ref="TAM_LOCAL",
            payload=decision_evidence, permit=permit_by_key[("TRUSTED_OBJECT_PROVISION", decision_evidence_ref)],
        )
        self.ledgers.provision_adjudication_manifest(
            manifest, permit=permit_by_key[("ADJUDICATION_MANIFEST_PROVISION", manifest.adjudication_id)], issuer_ref="TAM_LOCAL",
        )
        route_object_ref = f"HISTORY|{auth.destination_instance_ref}"
        self.ledgers.provision_route_admission(
            "HISTORY", auth.destination_instance_ref, source_ref=route_source_ref,
            permit=permit_by_key[("LIVE_ROUTE_ADMISSION_PROVISION", route_object_ref)],
        )
        self.ledgers.register_decision_proof(
            auth.issuer_proof_ref, issuer_ref="TAM_LOCAL",
            decision_event_digest=decision_event_digest,
            evidence_ref=decision_evidence_ref,
            created_at=handoff.created_at,
        )
        if self.ledgers.current_capability_snapshot().snapshot_ref != cap.snapshot_ref:
            raise AuthorityBundleRejected("provisioned capability snapshot did not become current")
        if not self.ledgers.live_route_admitted("HISTORY", auth.destination_instance_ref):
            raise AuthorityBundleRejected("exact live HISTORY route admission was not installed")
        if manifest_digest(self.ledgers.adjudication_manifest(manifest.adjudication_id)) != manifest_digest(manifest):
            raise AuthorityBundleRejected("adjudication manifest verification failed after provisioning")
        return {
            "authorization": auth,
            "capability_snapshot": cap,
            "manifest": manifest,
            "r2_request": request,
            "r2_request_sha256": request_sha,
            "r2_response_sha256": _sha_file(self.r2_response_path),
        }
