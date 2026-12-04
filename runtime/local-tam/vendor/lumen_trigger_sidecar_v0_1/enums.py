"""Closed vocabulary for the v0.1 workflow contract."""

from enum import Enum


class StringEnum(str, Enum):
    def __str__(self) -> str:
        return self.value


class TriggerClass(StringEnum):
    SPONTANEOUS = "SPONTANEOUS"
    USER_REQUESTED = "USER_REQUESTED"
    INVOCATION_BOUND = "INVOCATION_BOUND"
    TURN_GATED = "TURN_GATED"
    SESSION_BOUNDARY = "SESSION_BOUNDARY"
    THREAD_CLOSE = "THREAD_CLOSE"
    SCHEDULED = "SCHEDULED"
    REPLAY = "REPLAY"
    PLATFORM_EXTERNAL = "PLATFORM_EXTERNAL"


class TriggerResult(StringEnum):
    NO_CANDIDATE = "NO_CANDIDATE"
    NOMINATED = "NOMINATED"
    DUPLICATE = "DUPLICATE"
    RECONSIDERED = "RECONSIDERED"


class PreflightKind(StringEnum):
    NO_CANDIDATE = "NO_CANDIDATE"
    NOMINATE = "NOMINATE"


class CandidateStatus(StringEnum):
    ACTIVE = "ACTIVE"
    DEFERRED = "DEFERRED"
    ADMIT_PENDING = "ADMIT_PENDING"
    ADMIT_BLOCKED = "ADMIT_BLOCKED"
    CLOSED_ADMITTED = "CLOSED_ADMITTED"


class FinalDisposition(StringEnum):
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    SUPERSEDED = "SUPERSEDED"


class TransitionKind(StringEnum):
    CONTINUITY_ADMIT = "CONTINUITY_ADMIT"


class DeliveryState(StringEnum):
    READY = "READY"
    RETRY_WAIT = "RETRY_WAIT"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    BLOCKED = "BLOCKED"
    FAILED_STABLE = "FAILED_STABLE"


class DownstreamResult(StringEnum):
    COMPLETED = "COMPLETED"
    BLOCKED = "BLOCKED"
    FAILED_STABLE = "FAILED_STABLE"
