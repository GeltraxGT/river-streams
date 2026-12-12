"""Deterministic in-process benchmark for River Streams (Slice B).

Compares two strategies for live data under overload:

* ``naive`` -- push every produced frame into an unbounded queue; the
  consumer drains it as fast as it can.  Nothing is dropped, but queue
  memory and delivery latency grow without bound while the producer
  outruns the consumer.
* ``river`` -- credit-based flow control plus quality degradation,
  mirroring the rules in ``CONTRACT.md`` / ``SPEC.md``: the sender may
  only send a DATA frame while it holds a credit (1 credit = 1 frame),
  the receiver returns a credit per consumed frame, and a degradation
  controller drops resolution (sampling divisor 1/2/4/8) as the queue
  fills.  Queue memory is bounded by the credit window; the cost is
  dropped/degraded samples.

This is a *simulation*, deliberately self-contained: it does not import
the ``river`` core package (Slice A, developed in parallel), so the
credit window and degradation controller are re-implemented locally in
miniature with the same rules.  Time is measured in simulated ticks,
not wall-clock time; latency figures are in ticks and are labelled as
such everywhere they appear.  There is no randomness: producer and
consumer rates are deterministic functions of the tick number, so every
run produces identical results.

Run it with::

    python3 -m bench.benchmark

which prints a summary table and writes ``bench/results.json``.
Standard library only.
"""

from __future__ import annotations

import json
from collections import deque
from pathlib import Path

# ---------------------------------------------------------------------------
# Simulation parameters (also recorded in results.json)
# ---------------------------------------------------------------------------

PAYLOAD_BYTES = 1024          # bytes per DATA frame payload in the simulation
CREDIT_WINDOW = 64            # initial credits; bounds River's queue (frames)
HEADER_BYTES = 21             # wire header size per SPEC.md (2+1+1+4+8+1+4)

SCHEMA_VERSION = 1

# Degradation ladder from the contract: quality levels 0..3 (0 = best),
# sampling divisors [1, 2, 4, 8].
SAMPLING_DIVISORS = (1, 2, 4, 8)
DEGRADE_ABOVE = 0.75          # step down when depth > 75% of capacity
RECOVER_BELOW = 0.25          # step up when depth < 25% of capacity


# ---------------------------------------------------------------------------
# Local simulation primitives (mirroring CONTRACT.md; no river-core import)
# ---------------------------------------------------------------------------

class CreditWindow:
    """1 credit = permission to send 1 DATA frame.  Never negative."""

    def __init__(self, initial: int) -> None:
        if initial < 0:
            raise ValueError("initial credits must be >= 0")
        self.available = initial

    def try_consume(self, n: int = 1) -> bool:
        if self.available >= n:
            self.available -= n
            return True
        return False

    def grant(self, n: int) -> None:
        if n < 0:
            raise ValueError("cannot grant a negative number of credits")
        self.available += n


class DegradationController:
    """Quality ladder 0..3 with hysteresis, one step per observation."""

    def __init__(self) -> None:
        self.level = 0

    @property
    def divisor(self) -> int:
        return SAMPLING_DIVISORS[self.level]

    def observe(self, queue_depth: int, capacity: int) -> None:
        if capacity <= 0:
            return
        ratio = queue_depth / capacity
        if ratio > DEGRADE_ABOVE and self.level < len(SAMPLING_DIVISORS) - 1:
            self.level += 1
        elif ratio < RECOVER_BELOW and self.level > 0:
            self.level -= 1

    def should_send(self, seq: int) -> bool:
        return seq % self.divisor == 0


# ---------------------------------------------------------------------------
# Workloads: deterministic producer/consumer rates as a function of tick
# ---------------------------------------------------------------------------

def _slow_consumer_rates(tick: int) -> tuple[int, int]:
    """Producer 4 frames/tick, consumer 1 frame/tick, sustained overload."""
    return 4, 1


def _burst_rates(tick: int) -> tuple[int, int]:
    """Baseline producer 1/tick vs consumer 2/tick, with a 100-tick burst
    at 20 frames/tick starting at tick 200."""
    producer = 20 if 200 <= tick < 300 else 1
    return producer, 2


WORKLOADS = {
    "slow_consumer": {
        "description": (
            "Sustained overload: producer 4 frames/tick, "
            "consumer 1 frame/tick."
        ),
        "ticks": 2000,
        "rates": _slow_consumer_rates,
    },
    "burst": {
        "description": (
            "Baseline producer 1 frame/tick, consumer 2 frames/tick, "
            "plus a burst of 20 frames/tick for ticks 200..299."
        ),
        "ticks": 2000,
        "rates": _burst_rates,
    },
}

STRATEGIES = ("naive", "river")


# ---------------------------------------------------------------------------
# Simulation core
# ---------------------------------------------------------------------------

def _percentile(sorted_values: list[int], pct: int) -> int:
    """Nearest-rank percentile of an already-sorted list (0 if empty)."""
    if not sorted_values:
        return 0
    rank = max(1, -(-len(sorted_values) * pct // 100))  # ceil(pct% of n)
    return sorted_values[min(rank, len(sorted_values)) - 1]


def simulate(workload: str, strategy: str, ticks: int | None = None,
             payload_bytes: int = PAYLOAD_BYTES,
             credit_window: int = CREDIT_WINDOW) -> dict:
    """Run one workload under one strategy; return its metrics dict.

    Tick order: (1) River's degradation controller observes the queue,
    (2) the producer attempts this tick's frames, (3) the consumer
    consumes up to its rate, returning one credit per frame (River).

    A live sample that degradation filters out, or that cannot be sent
    for lack of credit, is counted as dropped -- live data is not
    buffered upstream to be sent stale later.  That is the protocol's
    stated trade: bounded queue and latency, at the cost of samples.
    """
    if workload not in WORKLOADS:
        raise ValueError(f"unknown workload: {workload!r}")
    if strategy not in STRATEGIES:
        raise ValueError(f"unknown strategy: {strategy!r}")
    spec = WORKLOADS[workload]
    total_ticks = spec["ticks"] if ticks is None else ticks
    rates = spec["rates"]

    queue: deque[int] = deque()       # enqueue tick of each queued frame
    credits = CreditWindow(credit_window)
    controller = DegradationController()

    produced = 0
    delivered = 0
    dropped_degraded = 0              # filtered by the sampling divisor
    dropped_credit_blocked = 0        # passed degradation, but no credit
    peak_queue_frames = 0
    latencies: list[int] = []         # in simulated ticks

    seq = 0
    for tick in range(total_ticks):
        producer_rate, consumer_rate = rates(tick)

        if strategy == "river":
            controller.observe(len(queue), credit_window)

        for _ in range(producer_rate):
            produced += 1
            if strategy == "river":
                if not controller.should_send(seq):
                    dropped_degraded += 1
                    seq += 1
                    continue
                if not credits.try_consume():
                    dropped_credit_blocked += 1
                    seq += 1
                    continue
            queue.append(tick)
            seq += 1

        if len(queue) > peak_queue_frames:
            peak_queue_frames = len(queue)

        for _ in range(min(consumer_rate, len(queue))):
            enqueued_at = queue.popleft()
            delivered += 1
            latencies.append(tick - enqueued_at)
            if strategy == "river":
                credits.grant(1)

    latencies.sort()
    return {
        "strategy": strategy,
        "ticks": total_ticks,
        "produced": produced,
        "delivered": delivered,
        "dropped_degraded": dropped_degraded,
        "dropped_credit_blocked": dropped_credit_blocked,
        "dropped_total": dropped_degraded + dropped_credit_blocked,
        "queued_at_end": len(queue),
        "peak_queue_frames": peak_queue_frames,
        # Payload bytes held in the queue at its peak.  On the wire each
        # frame additionally carries a HEADER_BYTES header; the payload
        # figure is the memory bound the credit window controls.
        "peak_queue_bytes": peak_queue_frames * payload_bytes,
        "peak_queue_wire_bytes": peak_queue_frames * (payload_bytes + HEADER_BYTES),
        "latency_ticks": {
            "p50": _percentile(latencies, 50),
            "p95": _percentile(latencies, 95),
            "max": latencies[-1] if latencies else 0,
        },
    }


def run_all(ticks: int | None = None) -> dict:
    """Run every workload x strategy and return the full results dict."""
    workloads = {}
    for name, spec in WORKLOADS.items():
        workloads[name] = {
            "description": spec["description"],
            "ticks": spec["ticks"] if ticks is None else ticks,
            "results": {
                strategy: simulate(name, strategy, ticks=ticks)
                for strategy in STRATEGIES
            },
        }
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_by": "python3 -m bench.benchmark",
        "simulation": {
            "kind": "deterministic in-process tick simulation",
            "latency_unit": "simulated ticks (not wall-clock time)",
            "payload_bytes_per_frame": PAYLOAD_BYTES,
            "header_bytes_per_frame": HEADER_BYTES,
            "credit_window_frames": CREDIT_WINDOW,
            "sampling_divisors": list(SAMPLING_DIVISORS),
            "degrade_above_fraction": DEGRADE_ABOVE,
            "recover_below_fraction": RECOVER_BELOW,
            "note": (
                "River primitives are re-implemented locally in bench/ "
                "mirroring CONTRACT.md; the river core package is not "
                "imported. No randomness: rates are functions of tick."
            ),
        },
        "workloads": workloads,
    }


def _format_table(results: dict) -> str:
    lines = [
        "River Streams benchmark (deterministic simulation; "
        "latency in simulated ticks)",
        f"payload={PAYLOAD_BYTES} B/frame, credit window={CREDIT_WINDOW} frames",
        "",
        f"{'workload':<16}{'strategy':<9}{'produced':>9}{'delivered':>10}"
        f"{'dropped':>9}{'peak queue':>12}{'peak bytes':>12}"
        f"{'p50 ticks':>10}{'p95 ticks':>10}",
    ]
    for name, workload in results["workloads"].items():
        for strategy in STRATEGIES:
            r = workload["results"][strategy]
            lines.append(
                f"{name:<16}{strategy:<9}{r['produced']:>9}{r['delivered']:>10}"
                f"{r['dropped_total']:>9}{r['peak_queue_frames']:>12}"
                f"{r['peak_queue_bytes']:>12}"
                f"{r['latency_ticks']['p50']:>10}{r['latency_ticks']['p95']:>10}"
            )
    return "\n".join(lines)


def main() -> int:
    results = run_all()
    out_path = Path(__file__).resolve().parent / "results.json"
    out_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(_format_table(results))
    print(f"\nwrote {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
