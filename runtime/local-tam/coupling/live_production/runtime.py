from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from coupling.dispatcher import InvocationDispatcher
from coupling.gate import HandoffRejected
from tam.ledgers import LocalLedgers

from .destination import SupervisedLibraryHistoryDestination
from .orchestrator import ProductionSupervisedLiveCouplingOrchestrator
from .policy import SupervisedLiveHistoryPolicy
from .routing import SealedLiveHistoryRoute, SupervisedLiveRouteClassifier


class ProductionSupervisedInvocationDispatcher(InvocationDispatcher):
    """Bounded initial/resume dispatcher plus explicit immutable-transition replay probe."""

    def replay_completed_transition(self, transition_id: str) -> dict[str, Any]:
        """Submit the exact persisted immutable transition to the same Sidecar handoff gate.

        A completed transition is expected to fail closed at the Sidecar boundary because
        its producer lifecycle is no longer dispatch eligible.  No identity is injected,
        reminted, or reconstructed.
        """
        row = self.sidecar_store.get_transition(transition_id)
        if row is None:
            raise KeyError(transition_id)
        try:
            result = self.orchestrator.process(row)
        except HandoffRejected as exc:
            after = self.sidecar_store.get_transition(transition_id)
            if after != row:
                raise RuntimeError("replay probe mutated immutable Sidecar transition")
            return {
                "status": "REPLAY_REJECTED_AT_SIDECAR_BOUNDARY",
                "transition_id": transition_id,
                "reason": str(exc),
            }
        raise RuntimeError(
            "completed-transition replay unexpectedly passed the Sidecar handoff boundary: " + repr(result)
        )


@dataclass
class ProductionSupervisedLiveRuntime:
    sidecar_store: Any
    ledgers: LocalLedgers
    destination: SupervisedLibraryHistoryDestination
    orchestrator: ProductionSupervisedLiveCouplingOrchestrator
    dispatcher: ProductionSupervisedInvocationDispatcher

    def invoke(self, *, limit: int = 10, fault=None):
        return self.dispatcher.invoke(limit=limit, fault=fault)

    def replay_completed_transition(self, transition_id: str):
        return self.dispatcher.replay_completed_transition(transition_id)

    def close(self):
        self.ledgers.close()


def build_production_supervised_live_runtime(
    *,
    sidecar_store,
    tam_db_path,
    authority_dir,
    invocation_binding: dict[str, Any],
    preimage_evidence_path,
    readback_evidence_path,
    write_intent_path,
):
    """Assemble the exact production-supervised HISTORY successor without mutation authority.

    Construction creates only local control-plane state.  It cannot sign authority,
    cannot perform the external Library CAS, and cannot target CURRENT/native memory.
    """
    destination = SupervisedLibraryHistoryDestination(
        library_file_id=invocation_binding["history_library_file_id"],
        library_path=invocation_binding["history_library_path"],
        preimage_evidence_path=preimage_evidence_path,
        readback_evidence_path=readback_evidence_path,
        write_intent_path=write_intent_path,
    )
    sealed_route = SealedLiveHistoryRoute.from_destination(destination)
    classifier = SupervisedLiveRouteClassifier(sealed_route)
    policy = SupervisedLiveHistoryPolicy()
    ledgers = LocalLedgers(Path(tam_db_path), test_mode=False)
    orchestrator = ProductionSupervisedLiveCouplingOrchestrator(
        sidecar_store,
        ledgers,
        destination,
        classifier,
        policy,
        authority_dir=authority_dir,
        invocation_binding=invocation_binding,
    )
    dispatcher = ProductionSupervisedInvocationDispatcher(sidecar_store, orchestrator)
    return ProductionSupervisedLiveRuntime(
        sidecar_store=sidecar_store,
        ledgers=ledgers,
        destination=destination,
        orchestrator=orchestrator,
        dispatcher=dispatcher,
    )
