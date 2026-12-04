"""Policy and schema identity constants for Lumen Trigger + Sidecar v0.1.2."""

SCHEMA_NAME = "lumen_trigger_sidecar"
SCHEMA_VERSION = "v0.1.2"
IMPLEMENTATION_VERSION = "0.1.2"
DEFAULT_CANDIDATE_TTL_SECONDS = 7 * 24 * 60 * 60
MAX_DEFER_COUNT = 1


class SidecarError(RuntimeError):
    """Base failure type."""


class SchemaMismatchError(SidecarError):
    """Database schema identity does not match this implementation."""


class InvalidTransitionError(SidecarError):
    """Requested candidate lifecycle transition is forbidden."""


class CandidateExpiredError(InvalidTransitionError):
    """The candidate expired and was closed as EXPIRED before disposition."""


class DuplicateSemanticIdentityError(SidecarError):
    """An ordinary nomination attempted to resurrect a terminal identity."""


class ReceiptMismatchError(SidecarError):
    """A downstream receipt failed transition or payload identity checks."""


class ImmutableTransitionConflictError(SidecarError):
    """A retry tried to change the meaning of an issued transition."""


class InjectedFailure(SidecarError):
    """Test-only fault injected at a transaction boundary."""


class IngressBlockedError(SidecarError):
    """A verified nomination became invalid before authenticated T0 ingress."""
