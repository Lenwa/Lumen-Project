"""Invocation-bound lifecycle service with non-bypass Trigger-egress binding."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping, Optional

from .contracts import AdmitOutcome, BoundNomination, NominationOutcome, PreflightResult
from .enums import PreflightKind, TriggerClass
from .ingress_binding import IngressBindingRequiredError
from .models import DEFAULT_CANDIDATE_TTL_SECONDS
from .sidecar_store import SidecarStore


class SidecarService:
    def __init__(self, store: SidecarStore, *, candidate_ttl_seconds: int = DEFAULT_CANDIDATE_TTL_SECONDS):
        self.store = store
        self.candidate_ttl_seconds = candidate_ttl_seconds

    def process_preflight(
        self,
        trigger_class: TriggerClass,
        result: PreflightResult,
        *,
        source_ref: Optional[str] = None,
        observed_at: Optional[datetime] = None,
    ) -> NominationOutcome:
        if not isinstance(result, PreflightResult) or not isinstance(result.kind, PreflightKind):
            raise TypeError("malformed semantic preflight")
        if result.kind is PreflightKind.NO_CANDIDATE:
            self.store.record_no_candidate(
                trigger_class,
                source_ref=source_ref,
                metadata=result.metadata,
                observed_at=observed_at,
            )
            return NominationOutcome("NO_CANDIDATE", None, None)
        if result.kind is not PreflightKind.NOMINATE or result.draft is None:
            raise ValueError("semantic preflight must be exactly NO_CANDIDATE or NOMINATE with draft")
        if result.draft.trigger_class is not trigger_class:
            raise ValueError("preflight trigger provenance does not match nomination draft")
        raise IngressBindingRequiredError(
            "NOMINATE produces NominationDraft only; bind evidence before Sidecar submission"
        )

    def submit_bound_nomination(
        self,
        bound: BoundNomination,
        *,
        observed_at: Optional[datetime] = None,
    ) -> NominationOutcome:
        return self.store.nominate_bound(
            bound,
            ttl_seconds=self.candidate_ttl_seconds,
            nominated_at=observed_at,
        )

    def admit(
        self,
        candidate_id: str,
        semantic_payload: Mapping[str, Any],
        *,
        destination_hint: str,
    ) -> AdmitOutcome:
        return self.store.admit(candidate_id, semantic_payload, destination_hint=destination_hint)

    def run_due_lifecycle(self, *, effective_now: Optional[datetime] = None) -> Mapping[str, Any]:
        expired = self.store.expire_due(effective_now=effective_now)
        reviewable = self.store.list_reviewable(effective_now=effective_now)
        ready = self.store.list_ready_outbox(effective_now=effective_now)
        return {"expired_candidate_ids": expired, "reviewable": reviewable, "ready_outbox": ready}
