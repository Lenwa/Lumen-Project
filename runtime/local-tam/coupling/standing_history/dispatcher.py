"""Stage adjudicated candidates and admit one FIFO head at a time."""

from coupling.gate import RowHandoffRejected
from coupling.live_production.runtime import ProductionSupervisedInvocationDispatcher


class HopperIdentityMismatch(RuntimeError):
    """A persisted hopper row no longer matches its immutable Sidecar transition."""


class StandingHistoryHopperDispatcher(ProductionSupervisedInvocationDispatcher):
    def __init__(self, sidecar_store, orchestrator, hopper):
        super().__init__(sidecar_store, orchestrator)
        self.hopper = hopper

    def stage_ready(self, *, limit=10):
        if limit < 1 or limit > 100:
            raise ValueError("bounded staging limit must be 1..100")
        staged = []
        rows = self.sidecar_store.list_ready_outbox(limit=limit)
        for row in rows:
            try:
                prepared = self.orchestrator.prepare_through_adjudication(row)
            except RowHandoffRejected as exc:
                self._quarantine_row_rejection(row, exc)
                continue
            handoff = prepared.handoff
            staged.append(self.hopper.stage(
                transition_id=handoff.transition_id,
                candidate_id=handoff.candidate_id,
                adjudication_id=prepared.adjudication.adjudication_id,
            ))
        return staged

    def invoke(self, *, limit=10, fault=None):
        self.stage_ready(limit=limit)
        queued = self.hopper.peek_next()
        if queued is None:
            return []

        outbox_row = self.sidecar_store.get_transition(queued["transition_id"])
        if outbox_row is None:
            raise HopperIdentityMismatch("queued transition is absent from immutable Sidecar state")
        prepared = self.orchestrator.prepare_through_adjudication(outbox_row, fault=fault)
        handoff = prepared.handoff
        observed_identity = (
            handoff.transition_id,
            handoff.candidate_id,
            prepared.adjudication.adjudication_id,
        )
        queued_identity = (
            queued["transition_id"],
            queued["candidate_id"],
            queued["adjudication_id"],
        )
        if observed_identity != queued_identity:
            raise HopperIdentityMismatch("queued identity differs from revalidated Sidecar adjudication")

        result = self.orchestrator.admit_prepared(prepared, fault=fault)
        if result.get("status") == "COMPLETED":
            self.hopper.mark_done(queued["transition_id"])
        return [result]
