"""Tributary merging: fair interleaving of named input streams.

Finalised API (Slice A)::

    merger = TributaryMerger({"sensors": 3.0, "logs": 1.0})
    merger.add("sensors", asyncio.Queue())
    merger.add("logs", some_async_iterable)   # pumped into a queue
    name, item = await merger.next()

``add(name, queue, weight=None)``: ``queue`` is an ``asyncio.Queue`` or
any async iterable (async iterables are pumped by a background task
started lazily inside the running loop). The weight comes from the
constructor dict unless ``weight`` is given here; unknown names default
to weight 1.0. Re-adding a name raises ``ValueError``.

Scheduling is smooth weighted round-robin over the tributaries that
currently hold items: each pick adds every eligible tributary's weight
to its running score, takes the highest score (ties broken by insertion
order), and subtracts the total eligible weight from the winner. Over
time picks are proportional to weights, and no non-empty tributary
starves: a tributary with weight ``w`` among total weight ``W`` is
served at least once in any window of roughly ``W / w`` picks (exactly
bounded, since its score grows by ``w`` on every pick it loses).

``async next()`` waits until some tributary yields an item.
``close(name)`` / ``close_all()`` mark tributaries finished; once every
tributary is finished and drained, ``next()`` raises
``StopAsyncIteration`` (so the merger itself is an async iterator).
Plain queues are never finished until closed. ``.picks`` reports how
many items each tributary has contributed.
"""

from __future__ import annotations

import asyncio
import math
from collections import deque
from typing import Any

_END = object()  # sentinel pushed by async-iterable pumps at exhaustion


class _Tributary:
    __slots__ = ("name", "weight", "queue", "pending", "score", "finished", "pump")

    def __init__(self, name: str, weight: float, queue: asyncio.Queue) -> None:
        self.name = name
        self.weight = weight
        self.queue = queue
        self.pending: deque = deque()  # items already pulled from the queue
        self.score = 0.0
        self.finished = False
        self.pump: asyncio.Task | None = None

    def has_item(self) -> bool:
        return bool(self.pending) or not self.queue.empty()

    def pop(self) -> Any:
        if self.pending:
            return self.pending.popleft()
        return self.queue.get_nowait()


class TributaryMerger:
    """Weighted-fair merging of named queues / async iterables."""

    def __init__(self, weights: dict[str, float] | None = None) -> None:
        self._weights: dict[str, float] = {}
        for name, weight in (weights or {}).items():
            self._weights[name] = self._validate_weight(name, weight)
        self._tributaries: dict[str, _Tributary] = {}
        self._picks: dict[str, int] = {}

    @staticmethod
    def _validate_weight(name: str, weight: float) -> float:
        weight = float(weight)
        if not math.isfinite(weight) or weight <= 0:
            raise ValueError(f"weight for {name!r} must be positive: {weight!r}")
        return weight

    @property
    def names(self) -> list[str]:
        return list(self._tributaries)

    @property
    def weights(self) -> dict[str, float]:
        return {t.name: t.weight for t in self._tributaries.values()}

    @property
    def picks(self) -> dict[str, int]:
        return dict(self._picks)

    def add(self, name: str, queue: Any, weight: float | None = None) -> None:
        """Add a tributary: an ``asyncio.Queue`` or an async iterable."""
        if name in self._tributaries:
            raise ValueError(f"duplicate tributary {name!r}")
        if weight is None:
            weight = self._weights.get(name, 1.0)
        weight = self._validate_weight(name, weight)
        if isinstance(queue, asyncio.Queue):
            tributary = _Tributary(name, weight, queue)
        elif hasattr(queue, "__aiter__"):
            tributary = _Tributary(name, weight, asyncio.Queue())
            tributary.pump = self._start_pump(tributary, queue)
        else:
            raise TypeError(
                f"tributary {name!r} must be an asyncio.Queue or async "
                f"iterable, got {type(queue).__name__}"
            )
        self._tributaries[name] = tributary
        self._picks[name] = 0

    def _start_pump(self, tributary: _Tributary, iterable: Any) -> asyncio.Task:
        async def pump() -> None:
            try:
                async for item in iterable:
                    tributary.queue.put_nowait(item)
            finally:
                tributary.queue.put_nowait(_END)

        # Requires a running loop; add() of an async iterable is therefore
        # an in-loop operation (queues may be added from anywhere).
        return asyncio.get_running_loop().create_task(pump())

    def close(self, name: str) -> None:
        """Mark a tributary finished; its queued items still drain."""
        self._tributaries[name].finished = True

    def close_all(self) -> None:
        for tributary in self._tributaries.values():
            tributary.finished = True

    def _drain_end_sentinels(self) -> None:
        for t in self._tributaries.values():
            while t.pending and t.pending[0] is _END:
                t.pending.popleft()
                t.finished = True
            while not t.queue.empty():
                # Peek without losing ordering: pull into pending, stop
                # at the first real item.
                item = t.queue.get_nowait()
                if item is _END:
                    t.finished = True
                    break
                t.pending.append(item)
                break

    def _eligible(self) -> list[_Tributary]:
        self._drain_end_sentinels()
        return [t for t in self._tributaries.values() if t.has_item()]

    def _pick(self, eligible: list[_Tributary]) -> _Tributary:
        total = sum(t.weight for t in eligible)
        best: _Tributary | None = None
        for t in eligible:  # insertion order breaks ties deterministically
            t.score += t.weight
            if best is None or t.score > best.score:
                best = t
        assert best is not None
        best.score -= total
        return best

    async def _wait_for_item(self) -> None:
        """Block until at least one tributary queue yields an item.

        Items pulled while waiting are buffered in ``pending`` so the
        weighted pick still decides who is served first; a cancelled
        getter that nevertheless consumed an item has it buffered too,
        so nothing is lost.
        """
        waiters = {
            asyncio.ensure_future(t.queue.get()): t
            for t in self._tributaries.values()
            if not t.finished
        }
        if not waiters:
            raise StopAsyncIteration
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in waiters:
                if not task.done():
                    task.cancel()
        # Let cancellations settle, then buffer every item a getter
        # managed to consume (including one that raced its cancellation)
        # so nothing pulled from a queue is ever lost.
        await asyncio.gather(*waiters, return_exceptions=True)
        for task, tributary in waiters.items():
            if task.done() and not task.cancelled() and task.exception() is None:
                item = task.result()
                if item is _END:
                    tributary.finished = True
                else:
                    tributary.pending.append(item)

    async def next(self) -> tuple[str, Any]:
        """Return ``(name, item)`` for the next fairly-chosen item.

        Raises ``RuntimeError`` with no tributaries, and
        ``StopAsyncIteration`` once all tributaries are finished and
        drained.
        """
        if not self._tributaries:
            raise RuntimeError("TributaryMerger has no tributaries")
        while True:
            eligible = self._eligible()
            if eligible:
                winner = self._pick(eligible)
                item = winner.pop()
                self._picks[winner.name] += 1
                return winner.name, item
            if all(t.finished for t in self._tributaries.values()):
                raise StopAsyncIteration
            await self._wait_for_item()

    def __aiter__(self) -> TributaryMerger:
        return self

    async def __anext__(self) -> tuple[str, Any]:
        return await self.next()


__all__ = ["TributaryMerger"]
