import sqlite3

from .gate import RowHandoffRejected


class DispatchInfrastructureUnavailable(RuntimeError):
    """Transient or physical dispatch infrastructure prevented durable progress."""


class QuarantinePersistenceUnavailable(DispatchInfrastructureUnavailable):
    """A row-local rejection could not be durably quarantined before T0."""


class InvocationDispatcher:
    """Processes a bounded READY snapshot and stops; no loop, timer, or daemon.

    Row-local handoff rejection is quarantined immutably before T0 so one poison
    transition cannot death-loop a bounded supervisor invocation. System/package
    rejection and unexpected exceptions still propagate and stop the supervisor.
    If quarantine itself cannot be durably persisted, the invocation aborts with a
    distinct infrastructure error rather than pretending that quarantine succeeded.
    """

    def __init__(self, sidecar_store, orchestrator):
        self.sidecar_store = sidecar_store
        self.orchestrator = orchestrator

    def _quarantine_row_rejection(self, row, exc):
        transition_id = row.get("transition_id") if isinstance(row, dict) else None
        if not isinstance(transition_id, str) or not transition_id:
            raise exc
        try:
            existing = self.sidecar_store.get_ingress_block(transition_id)
            if existing is None:
                existing = self.sidecar_store.record_ingress_block(
                    transition_id,
                    reason="BINDING_INVALID",
                    details={
                        "stage": "DISPATCH_HANDOFF_PRE_T0",
                        "error_type": type(exc).__name__,
                        "error": str(exc),
                    },
                )
        except (sqlite3.Error, OSError) as infra:
            raise QuarantinePersistenceUnavailable(
                f"durable quarantine unavailable for {transition_id}"
            ) from infra
        return {
            "status": "QUARANTINED_AT_HANDOFF",
            "transition_id": transition_id,
            "reason": str(exc),
            "ingress_block_reason": existing["reason"],
        }

    def invoke(self, *, limit=10, fault=None):
        if limit < 1 or limit > 100:
            raise ValueError("bounded invocation limit must be 1..100")
        rows = self.sidecar_store.list_ready_outbox(limit=limit)
        results = []
        for index, row in enumerate(rows):
            try:
                result = self.orchestrator.process(
                    row, fault=fault if index == 0 else None
                )
            except RowHandoffRejected as exc:
                result = self._quarantine_row_rejection(row, exc)
            results.append(result)
        return results
