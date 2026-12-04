from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime, timezone

class TrustError(ValueError):
    pass

class SystemUTCClock:
    def now(self) -> datetime:
        return datetime.now(timezone.utc)

@dataclass
class FixedUTCClock:
    instant: datetime
    def now(self) -> datetime:
        if self.instant.tzinfo is None:
            return self.instant.replace(tzinfo=timezone.utc)
        return self.instant.astimezone(timezone.utc)
    def set(self, instant: datetime):
        self.instant = instant
    def advance(self, delta):
        self.instant = self.now() + delta

def parse_utc(value) -> datetime:
    """Compatibility parser for previously sealed timestamps.

    Existing predecessor artifacts may contain ``Z``, explicit offsets, or legacy
    naive values. New authoritative serialization must use ``iso_utc``.
    """
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value)
        if text.endswith('Z'):
            text = text[:-1] + '+00:00'
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise TrustError('invalid timestamp') from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)

def iso_utc(dt: datetime) -> str:
    """Canonical authoritative timestamp: UTC, six fractional digits, ``Z``."""
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise TrustError('canonical timestamps require a timezone-aware datetime')
    return dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')

def canonical_utc(value) -> str:
    return iso_utc(parse_utc(value))

def require_canonical_utc(value, field: str = 'timestamp') -> str:
    if not isinstance(value, str) or not value:
        raise TrustError(f'{field} must be a canonical UTC timestamp')
    canonical = canonical_utc(value)
    if canonical != value:
        raise TrustError(f'{field} must use canonical UTC form YYYY-MM-DDTHH:MM:SS.ffffffZ')
    return value
