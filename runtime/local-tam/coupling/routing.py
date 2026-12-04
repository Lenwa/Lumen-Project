from dataclasses import dataclass
from pathlib import Path

from .identity import stable_id
from .wire import RouteDecision


class RouteRejected(RuntimeError):
    def __init__(self, decision):
        super().__init__(decision.serialize())
        self.decision = decision


@dataclass(frozen=True)
class SealedSandboxRoute:
    clone_path: Path
    source_sha256: str
    destination_instance_ref: str
    binding_digest: str
    trusted_sandbox_root: Path
    allowed_route: str = "HISTORY_SANDBOX"

    @classmethod
    def from_adapter(cls, adapter):
        binding = adapter.binding
        return cls(binding.resolved_clone_path, binding.source_sha256,
                   binding.destination_instance_ref, binding.binding_digest,
                   binding.trusted_sandbox_root)


class RouteClassifier:
    POLICY_ID = "LUMEN_COUPLING_HISTORY_SANDBOX_ROUTE_v0.1.1"

    def __init__(self, sealed_route):
        if type(sealed_route) is not SealedSandboxRoute:
            raise TypeError("route classifier requires exact sealed sandbox route")
        self.sealed_route = sealed_route

    def assert_destination(self, destination):
        attestation = destination.binding_attestation()
        expected = self.sealed_route
        if (Path(attestation["resolved_clone_path"]) != expected.clone_path or
                Path(attestation["trusted_sandbox_root"]) != expected.trusted_sandbox_root or
                attestation["source_sha256"] != expected.source_sha256 or
                attestation["destination_instance_ref"] != expected.destination_instance_ref or
                attestation["binding_digest"] != expected.binding_digest):
            raise RouteRejected(RouteDecision(
                route_decision_id="route:binding-mismatch", transition_id="BOOTSTRAP",
                requested_hint="", classified_route="BLOCKED",
                destination_instance_ref=expected.destination_instance_ref,
                policy_id=self.POLICY_ID, disposition="REJECT",
                reason_codes=["SEALED_DESTINATION_BINDING_MISMATCH"],
            ))
        return True

    def classify(self, handoff):
        requested = handoff.payload.get("coupling_route")
        allowed_shape = (
            requested == self.sealed_route.allowed_route
            and handoff.payload.get("requested_action") == "INERT_ACCEPTANCE_CHECK"
            and handoff.transition_kind == "CONTINUITY_ADMIT"
        )
        disposition = "ROUTE_HISTORY" if allowed_shape else "REJECT"
        reasons = ["SANDBOX_ROUTE_REDERIVED", "SEALED_DESTINATION_BINDING_VERIFIED"] if allowed_shape else ["ROUTE_NOT_ALLOWED"]
        decision = RouteDecision(
            route_decision_id=stable_id("route", handoff.transition_id),
            transition_id=handoff.transition_id,
            requested_hint=str(handoff.payload.get("coupling_route", "")),
            classified_route="HISTORY_SANDBOX" if allowed_shape else "BLOCKED",
            destination_instance_ref=self.sealed_route.destination_instance_ref,
            policy_id=self.POLICY_ID, disposition=disposition, reason_codes=reasons,
        )
        if not allowed_shape:
            raise RouteRejected(decision)
        return decision
