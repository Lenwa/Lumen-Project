"""Shared controller UTC from time.windows.com; no system clock changes."""
from dataclasses import dataclass, asdict
from datetime import datetime, timezone, timedelta
import os
import socket
import struct
import threading
import time

TIME_SERVER = 'time.windows.com'
REFRESH_SECONDS = 300
NTP_EPOCH = 2208988800
NTP_ERA = 2**32


def fetch_ntp_utc():
    """Read one matched, synchronized NTP reply without setting the OS clock.

    A random transmit field binds the reply to this request. Standard NTP is
    not cryptographic server authentication; VERIFIED_SYNC means a valid time
    sample was received from the configured peer.
    """
    request = bytearray(48)
    request[0] = 0x23  # NTP v4 client
    request[40:48] = os.urandom(8)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as connection:
        connection.settimeout(2)
        connection.connect((TIME_SERVER, 123))
        started = time.monotonic()
        connection.send(request)
        response = connection.recv(512)
        elapsed = time.monotonic() - started
    if (len(response) < 48 or response[0] >> 6 == 3
            or (response[0] >> 3) & 7 not in (3, 4)
            or response[0] & 7 != 4 or not 1 <= response[1] <= 15
            or response[24:32] != request[40:48]
            or response[32:40] == bytes(8) or response[40:48] == bytes(8)):
        raise ValueError('Invalid, unsynchronized or unrelated time-server reply')
    receive_seconds, receive_fraction, transmit_seconds, transmit_fraction = struct.unpack('!IIII', response[32:48])
    received = receive_seconds + receive_fraction / NTP_ERA
    transmitted = transmit_seconds + transmit_fraction / NTP_ERA
    if transmitted < received:
        transmitted += NTP_ERA  # The 32-bit seconds field can wrap during a reply.
    server_delay = transmitted - received
    if elapsed < 0 or server_delay > elapsed + .001:
        raise ValueError('Invalid time-server delay')
    unix_time = transmitted - NTP_EPOCH + max(0, elapsed - server_delay) / 2
    # Resolve the NTP era using the host's approximate date (within 68 years).
    approximate = datetime.now(timezone.utc).timestamp()
    unix_time += round((approximate - unix_time) / NTP_ERA) * NTP_ERA
    return datetime.fromtimestamp(unix_time, timezone.utc)


class NetworkTime:
    """Refresh at most once per five minutes; advance cached UTC monotonically."""
    def __init__(self, query=None, monotonic=None, fallback=None):
        self.query = query or fetch_ntp_utc
        self.monotonic = monotonic or time.monotonic
        self.fallback = fallback or (lambda: datetime.now(timezone.utc))
        self._next_query = 0
        self._anchor = None
        self._anchor_tick = None
        self._synchronized = False

    def read(self):
        if self.monotonic() >= self._next_query:
            try:
                value = self.query()
                if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
                    raise ValueError('Network time must be timezone-aware')
                self._anchor = value.astimezone(timezone.utc)
                self._anchor_tick = self.monotonic()
                self._synchronized = True
            except (OSError, ValueError):
                self._synchronized = False
            self._next_query = self.monotonic() + REFRESH_SECONDS
        if self._anchor is not None:
            return self._anchor + timedelta(seconds=self.monotonic() - self._anchor_tick)
        return self.fallback()

    def health(self):
        return 'VERIFIED_SYNC' if self._synchronized else 'UNVERIFIED_SYNC'


@dataclass(frozen=True)
class Stamp:
    recorded_at: str
    clock_id: str
    sync_status: str

    def as_dict(self):
        return asdict(self)


class HostClock:
    def __init__(self, reader=None, health=None, clock_id='windows-host-utc'):
        self.reader = reader or (lambda: datetime.now(timezone.utc))
        self.health = health or (lambda: 'UNVERIFIED_SYNC')
        self.clock_id = clock_id
        self._last = None
        self._lock = threading.Lock()

    def sample(self):
        with self._lock:
            value = self.reader()
            if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
                raise ValueError('Clock must return aware UTC-convertible time')
            value = value.astimezone(timezone.utc)
            try:
                health = self.health()
            except Exception:
                health = 'UNVERIFIED_SYNC'
            if health not in ('VERIFIED_SYNC', 'UNVERIFIED_SYNC'):
                health = 'UNVERIFIED_SYNC'
            if self._last is not None and value < self._last:
                health = 'CLOCK_ROLLBACK'
            self._last = value
            return Stamp(value.isoformat(timespec='microseconds'), self.clock_id, health)

    def now(self):
        return datetime.fromisoformat(self.sample().recorded_at)


_network_time = NetworkTime()
default_clock = HostClock(reader=_network_time.read, health=_network_time.health,
                          clock_id='lumen-shared-utc')
