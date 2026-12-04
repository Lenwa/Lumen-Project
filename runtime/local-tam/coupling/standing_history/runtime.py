from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from tam.ledgers import LocalLedgers

from .authority import DelegatedHistoryAuthorityCoordinator
from .dispatcher import StandingHistoryHopperDispatcher
from .hopper import HistoryHopper
from .journal import AppendOnlyHistoryJournalDestination
from .lineage import AdmissionAuthority, LineageError
from .orchestrator import StandingHistoryCouplingOrchestrator
from .policy import StandingHistoryPolicy
from .routing import SealedStandingHistoryRoute, StandingHistoryRouteClassifier


@dataclass
class StandingHistoryRuntime:
    sidecar_store: Any
    ledgers: LocalLedgers
    destination: AppendOnlyHistoryJournalDestination
    orchestrator: StandingHistoryCouplingOrchestrator
    dispatcher: StandingHistoryHopperDispatcher
    hopper: HistoryHopper

    def stage_ready(self, *, limit: int = 10):
        return self.dispatcher.stage_ready(limit=limit)

    def invoke(self, *, limit: int = 10, fault=None):
        """Stage a bounded ready snapshot, then admit at most its FIFO head."""
        return self.dispatcher.invoke(limit=limit, fault=fault)

    def replay_completed_transition(self, transition_id: str):
        return self.dispatcher.replay_completed_transition(transition_id)

    def close(self):
        self.ledgers.close()


def build_standing_history_runtime(
    *,
    sidecar_store,
    tam_db_path,
    journal_snapshot_path,
    readback_evidence_path,
    write_intent_path,
    grant_path=None,
    admission_key_path=None,
    hopper_db_path=None,
    journal_state_provider=None,
):
    """Build the v0.3.3 single-writer pipeline-exclusive HISTORY runtime.

    H10 is the cryptographically pinned activation boundary. Every post-H10 event
    must carry one authenticated T0 -> Sidecar -> Coupling -> TAM lineage. CURRENT,
    native memory, workbook replacement, background autonomy, and concurrent writers
    remain outside this runtime.
    """
    ledgers = LocalLedgers(Path(tam_db_path), test_mode=False)
    sidecar_path = getattr(sidecar_store, "db_path", None)
    resolved_tam_path = Path(tam_db_path).resolve()
    resolved_hopper_path = (
        Path(hopper_db_path).resolve()
        if hopper_db_path is not None
        else resolved_tam_path.with_name(resolved_tam_path.stem + ".history-hopper.sqlite3")
    )
    if resolved_hopper_path in {resolved_tam_path, Path(sidecar_path).resolve() if sidecar_path else None}:
        ledgers.close()
        raise ValueError("HISTORY hopper requires its own SQLite database")
    hopper = HistoryHopper(resolved_hopper_path)
    authority = DelegatedHistoryAuthorityCoordinator(ledgers=ledgers, grant_path=grant_path)
    root = Path(__file__).resolve().parents[2]
    key_path = Path(admission_key_path) if admission_key_path else root / "config" / "standing_history_admission.key"
    try:
        lineage_authority = AdmissionAuthority.from_hex_file(
            key_path,
            key_id=authority.grant["history_admission_key_id"],
        )
    except LineageError:
        ledgers.close()
        raise
    destination = AppendOnlyHistoryJournalDestination(
        grant=authority.grant,
        snapshot_path=journal_snapshot_path,
        readback_path=readback_evidence_path,
        write_intent_path=write_intent_path,
        lineage_authority=lineage_authority,
        state_provider=journal_state_provider,
    )
    sealed_route = SealedStandingHistoryRoute.from_destination(destination, authority.grant)
    classifier = StandingHistoryRouteClassifier(sealed_route, authority.grant)
    policy = StandingHistoryPolicy(authority.grant)
    orchestrator = StandingHistoryCouplingOrchestrator(
        sidecar_store, ledgers, destination, classifier, policy,
        grant_path=grant_path, lineage_authority=lineage_authority)
    dispatcher = StandingHistoryHopperDispatcher(sidecar_store, orchestrator, hopper)
    return StandingHistoryRuntime(
        sidecar_store=sidecar_store,
        ledgers=ledgers,
        destination=destination,
        orchestrator=orchestrator,
        dispatcher=dispatcher,
        hopper=hopper,
    )
