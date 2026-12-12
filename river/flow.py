"""Flow-control primitives: credits, degradation, adaptive chunking.

Finalised API (Slice A):

``CreditWindow(initial=0)``
    ``.available`` -> int credits currently held (never negative).
    ``.try_consume(n=1)`` -> bool, consume iff enough credit is held.
    ``.grant(n)`` -> add ``n`` credits and wake waiters.
    ``async .wait()`` -> return once at least one credit is available
    (does not consume).
    ``async .acquire(n=1)`` -> wait for and consume ``n`` credits.
    Invariant: the window never goes negative, so a sender that consumes
    one credit per DATA frame never sends DATA without credit.

``QualityLevel``
    IntEnum, FULL=0, HALF=1, QUARTER=2, EIGHTH=3, with ``.divisor``
    giving the sampling divisor [1, 2, 4, 8][level].

``DegradationController(initial_level=0)``
    ``.level`` (int 0..3, 0 = full quality), ``.divisor``.
    ``.observe(queue_depth, capacity)`` -> new level: one step worse
    (level + 1) when depth > 75% of capacity, one step better when
    depth < 25%, otherwise unchanged; clamped to 0..3. Exactly 75% or
    25% changes nothing.
    ``.should_send(seq)`` -> True iff ``seq % divisor == 0``.
    ``.set_level(level)`` -> clamp to 0..3 and set (network-facing, so
    an out-of-range peer request degrades to the nearest valid level).

``AdaptiveChunker(min_size=256, max_size=65536, initial_size=None)``
    ``.size`` current chunk size, always within [min_size, max_size].
    Initial size is 4096 clamped into that range unless given.
    ``.observe(rtt_ms, queued_bytes)`` -> new size: doubles when the
    queue is empty and rtt <= 50 ms, shrinks under queue pressure
    (halved when queued >= 4x size, else reduced by a quarter) or when
    rtt >= 200 ms with an empty queue, otherwise holds.
    ``.chunk(data)`` -> list[bytes] split at the current size.
"""

from __future__ import annotations

import asyncio
import enum
from collections import deque

SAMPLING_DIVISORS = (1, 2, 4, 8)
MIN_LEVEL = 0
MAX_LEVEL = 3


class CreditWindow:
    """A credit balance gating DATA frames (1 credit = 1 DATA frame)."""

    def __init__(self, initial: int = 0) -> None:
        if not isinstance(initial, int) or isinstance(initial, bool) or initial < 0:
            raise ValueError(f"initial credits must be a non-negative int: {initial!r}")
        self._available = initial
        self._waiters: deque[asyncio.Future[None]] = deque()
        self.total_granted = initial
        self.total_consumed = 0

    @property
    def available(self) -> int:
        return self._available

    @staticmethod
    def _validate_n(n: int, *, allow_zero: bool) -> None:
        if not isinstance(n, int) or isinstance(n, bool):
            raise ValueError(f"credit count must be an int: {n!r}")
        if n < 0 or (n == 0 and not allow_zero):
            raise ValueError(f"credit count must be positive: {n!r}")

    def try_consume(self, n: int = 1) -> bool:
        """Consume ``n`` credits iff available; never goes negative."""
        self._validate_n(n, allow_zero=False)
        if self._available < n:
            return False
        self._available -= n
        self.total_consumed += n
        return True

    def grant(self, n: int) -> None:
        """Add ``n`` credits and wake any waiters."""
        self._validate_n(n, allow_zero=True)
        if n == 0:
            return
        self._available += n
        self.total_granted += n
        # Wake everyone; waiters re-check and re-queue if another waiter
        # consumed the credit first. Futures complete in queue order, so
        # the longest-waiting acquirer is scheduled first.
        waiters, self._waiters = self._waiters, deque()
        for fut in waiters:
            if not fut.done():
                fut.set_result(None)

    async def _wait_for(self, n: int) -> None:
        while self._available < n:
            fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._waiters.append(fut)
            try:
                await fut
            finally:
                try:
                    self._waiters.remove(fut)
                except ValueError:
                    pass  # grant() already drained the queue

    async def wait(self) -> None:
        """Wait until at least one credit is available (no consumption)."""
        await self._wait_for(1)

    async def acquire(self, n: int = 1) -> None:
        """Wait until ``n`` credits are available, then consume them."""
        self._validate_n(n, allow_zero=False)
        await self._wait_for(n)
        # No await between the check in _wait_for returning and here, so
        # the balance cannot have changed underneath us.
        consumed = self.try_consume(n)
        assert consumed, "credit vanished between wait and consume"


class QualityLevel(enum.IntEnum):
    """Degradation levels; higher is worse (more samples dropped)."""

    FULL = 0
    HALF = 1
    QUARTER = 2
    EIGHTH = 3

    @property
    def divisor(self) -> int:
        return SAMPLING_DIVISORS[int(self)]


def clamp_level(level: int) -> int:
    return max(MIN_LEVEL, min(MAX_LEVEL, int(level)))


class DegradationController:
    """Steps quality down under queue pressure, back up when it drains.

    Quality is a sampling rate (toy codec): at level L only every
    ``divisor``-th sample is sent, the rest are dropped by the sender.
    Dropping resolution keeps the connection and its latency alive
    instead of letting an unbounded queue grow.
    """

    HIGH_WATER = 0.75
    LOW_WATER = 0.25

    def __init__(self, initial_level: int = 0) -> None:
        if not MIN_LEVEL <= int(initial_level) <= MAX_LEVEL:
            raise ValueError(f"initial_level out of range 0..3: {initial_level!r}")
        self._level = int(initial_level)

    @property
    def level(self) -> int:
        return self._level

    @property
    def quality_level(self) -> QualityLevel:
        return QualityLevel(self._level)

    @property
    def divisor(self) -> int:
        return SAMPLING_DIVISORS[self._level]

    def set_level(self, level: int) -> int:
        """Set the level, clamped to 0..3; returns the new level."""
        self._level = clamp_level(level)
        return self._level

    def observe(self, queue_depth: float, capacity: float) -> int:
        """React to queue occupancy; at most one step per observation."""
        if capacity <= 0:
            raise ValueError(f"capacity must be positive: {capacity!r}")
        if queue_depth < 0:
            raise ValueError(f"queue_depth must be non-negative: {queue_depth!r}")
        ratio = queue_depth / capacity
        if ratio > self.HIGH_WATER:
            self._level = clamp_level(self._level + 1)
        elif ratio < self.LOW_WATER:
            self._level = clamp_level(self._level - 1)
        return self._level

    def should_send(self, seq: int) -> bool:
        """True iff sample ``seq`` survives the current sampling rate."""
        if seq < 0:
            raise ValueError(f"seq must be non-negative: {seq!r}")
        return seq % self.divisor == 0


class AdaptiveChunker:
    """Chunk size that grows on a fast, empty path and shrinks under load."""

    LOW_RTT_MS = 50.0
    HIGH_RTT_MS = 200.0
    DEFAULT_INITIAL = 4096

    def __init__(
        self,
        min_size: int = 256,
        max_size: int = 65536,
        initial_size: int | None = None,
    ) -> None:
        if min_size <= 0:
            raise ValueError(f"min_size must be positive: {min_size!r}")
        if max_size < min_size:
            raise ValueError(f"max_size {max_size!r} < min_size {min_size!r}")
        self.min_size = min_size
        self.max_size = max_size
        start = self.DEFAULT_INITIAL if initial_size is None else initial_size
        self._size = self._clamp(start)

    def _clamp(self, size: int) -> int:
        return max(self.min_size, min(self.max_size, int(size)))

    @property
    def size(self) -> int:
        return self._size

    def observe(self, rtt_ms: float, queued_bytes: int) -> int:
        """Adapt to an RTT / queue observation; returns the new size."""
        if rtt_ms < 0:
            raise ValueError(f"rtt_ms must be non-negative: {rtt_ms!r}")
        if queued_bytes < 0:
            raise ValueError(f"queued_bytes must be non-negative: {queued_bytes!r}")
        if queued_bytes > 0:
            # Queue pressure: shrink, harder the deeper the queue is
            # relative to one chunk.
            if queued_bytes >= 4 * self._size:
                self._size = self._clamp(self._size // 2)
            else:
                self._size = self._clamp(self._size * 3 // 4)
        elif rtt_ms <= self.LOW_RTT_MS:
            self._size = self._clamp(self._size * 2)
        elif rtt_ms >= self.HIGH_RTT_MS:
            self._size = self._clamp(self._size * 3 // 4)
        # else: moderate RTT, empty queue -> hold.
        return self._size

    def chunk(self, data: bytes) -> list[bytes]:
        """Split ``data`` into pieces of at most ``self.size`` bytes."""
        data = bytes(data)
        return [data[i : i + self._size] for i in range(0, len(data), self._size)]


__all__ = [
    "SAMPLING_DIVISORS",
    "MIN_LEVEL",
    "MAX_LEVEL",
    "CreditWindow",
    "QualityLevel",
    "DegradationController",
    "AdaptiveChunker",
    "clamp_level",
]
