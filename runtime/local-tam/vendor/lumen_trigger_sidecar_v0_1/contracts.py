"""Typed runtime-supplied contracts; semantic review and evidence authority stay separate."""

from dataclasses import dataclass, field
from typing import Any, Mapping, Optional

from .enums import DownstreamResult, PreflightKind, TriggerClass
from .ingress_binding import BoundNomination, NominationDraft


@dataclass(frozen=True)
class CandidatePacket:
    """Internal Sidecar packet derived only from a verified BoundNomination.

    Callers may construct this Python object, but no public production nomination
    API accepts it directly in v0.1.2.
    """
    candidate_id: str
    semantic_identity: str
    source_ref: str
    source_hash: str
    trigger_class: TriggerClass
    evidence_summary: str
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PreflightResult:
    kind: PreflightKind
    draft: Optional[NominationDraft] = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.kind, PreflightKind):
            raise TypeError("preflight kind must be PreflightKind")
        if self.draft is not None and not isinstance(self.draft, NominationDraft):
            raise TypeError("preflight NOMINATE output must be NominationDraft")
        if self.kind is PreflightKind.NOMINATE and self.draft is None:
            raise ValueError("NOMINATE requires a NominationDraft")
        if self.kind is PreflightKind.NO_CANDIDATE and self.draft is not None:
            raise ValueError("NO_CANDIDATE cannot carry a nomination draft")

    @classmethod
    def no_candidate(cls, metadata: Optional[Mapping[str, Any]] = None) -> "PreflightResult":
        return cls(PreflightKind.NO_CANDIDATE, metadata=metadata or {})

    @classmethod
    def nominate(cls, draft: NominationDraft) -> "PreflightResult":
        return cls(PreflightKind.NOMINATE, draft=draft)


@dataclass(frozen=True)
class Receipt:
    transition_id: str
    payload_digest: str
    downstream_result: DownstreamResult
    receipt_ref: str
    observed_at: str


@dataclass(frozen=True)
class NominationOutcome:
    result: str
    candidate_id: Optional[str]
    semantic_identity: Optional[str]
    prior_disposition: Optional[str] = None


@dataclass(frozen=True)
class AdmitOutcome:
    transition_id: str
    payload_digest: str
    reused: bool

    @property
    def duplicate(self) -> bool:
        return self.reused


@dataclass(frozen=True)
class ReceiptOutcome:
    transition_id: str
    candidate_status: str
    idempotent_replay: bool


__all__ = [
    "AdmitOutcome", "BoundNomination", "CandidatePacket", "NominationDraft",
    "NominationOutcome", "PreflightResult", "Receipt", "ReceiptOutcome",
]
