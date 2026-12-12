"""River Streams command line interface (Slice C).

Standalone simulation: this module deliberately does NOT import the Slice A
protocol modules (frames/flow/merge/peer), which are built in parallel. It
mirrors the contract rules locally so `river demo` works in any checkout:

- Credits: 1 credit = 1 DATA frame; the producer never sends without credit,
  and the consumer returns one credit per frame drained.
- Degradation: quality levels 0..3, sampling divisors [1, 2, 4, 8]; one step
  worse when queue depth > 75% of capacity, one step better when < 25%;
  a frame is sent iff seq % divisor == 0. Sampled-out frames count as
  dropped/degraded and consume no credit.
- Tributary merge: smooth weighted round-robin over three tributaries
  (North 3 : East 2 : West 1), so no tributary starves.

Exit codes: 0 success, 2 usage error (argparse), 1 runtime/unavailable error.
"""

from __future__ import annotations

import argparse
import sys
from collections import deque

DIVISORS = [1, 2, 4, 8]
QUALITY_NAMES = ["full", "half", "quarter", "eighth"]
TRIBUTARIES = [("north", 3), ("east", 2), ("west", 1)]


class DegradationController:
    """Local mirror of the contract's degradation ladder (see module docstring)."""

    def __init__(self) -> None:
        self.level = 0

    @property
    def divisor(self) -> int:
        return DIVISORS[self.level]

    def observe(self, queue_depth: int, capacity: int) -> int:
        if queue_depth > capacity * 0.75 and self.level < 3:
            self.level += 1
        elif queue_depth < capacity * 0.25 and self.level > 0:
            self.level -= 1
        return self.level

    def should_send(self, seq: int) -> bool:
        return seq % self.divisor == 0


class TributaryMerger:
    """Smooth weighted round-robin over named tributaries (no starvation)."""

    def __init__(self, weights: list[tuple[str, int]]) -> None:
        self._weights = dict(weights)
        self._current = {name: 0 for name, _ in weights}
        self._seq = {name: 0 for name, _ in weights}

    def next(self) -> tuple[str, int]:
        total = sum(self._weights.values())
        best = None
        for name, weight in self._weights.items():
            self._current[name] += weight
            if best is None or self._current[name] > self._current[best]:
                best = name
        self._current[best] -= total
        seq = self._seq[best]
        self._seq[best] += 1
        return best, seq


def run_demo(ticks: int, capacity: int, consumer_speed: int,
             produce_per_tick: int, burst: int, out=None) -> dict:
    """In-process producer/consumer simulation; prints a per-tick summary."""
    out = out if out is not None else sys.stdout
    queue: deque[tuple[str, int]] = deque()
    credits = capacity  # 1 credit = 1 frame; queue can never exceed capacity
    degradation = DegradationController()
    merger = TributaryMerger(TRIBUTARIES)
    delivered = dropped = blocked = peak_queue = 0
    per_tributary = {name: 0 for name, _ in TRIBUTARIES}

    def produce_attempt() -> None:
        nonlocal credits, dropped, blocked, peak_queue
        name, seq = merger.next()
        if not degradation.should_send(seq):
            dropped += 1  # degraded away; consumes no credit
            return
        if credits <= 0:
            blocked += 1  # producer waits for credit (this slot is lost in sim)
            return
        credits -= 1
        queue.append((name, seq))
        peak_queue = max(peak_queue, len(queue))

    print("River Streams demo — in-process simulation (not a network connection)",
          file=out)
    print(f"ticks={ticks} capacity={capacity} consumer_speed={consumer_speed}/tick "
          f"produce={produce_per_tick}/tick burst={burst} "
          f"tributaries=north:3,east:2,west:1", file=out)
    print(f"{'tick':>4} {'queue':>9} {'quality':>16} {'credits':>7} "
          f"{'delivered':>9} {'dropped':>7} {'blocked':>7}", file=out)

    for tick in range(1, ticks + 1):
        attempts = produce_per_tick + (burst if tick == ticks // 2 + 1 else 0)
        for _ in range(attempts):
            produce_attempt()
        # Observe at peak depth (after producing, before draining): one
        # degradation step per tick, per the contract ladder.
        degradation.observe(len(queue), capacity)
        for _ in range(min(consumer_speed, len(queue))):
            name, _seq = queue.popleft()
            delivered += 1
            per_tributary[name] += 1
            credits += 1  # consumer returns the credit
        if tick % 10 == 0 or tick == 1 or tick == ticks:
            print(f"{tick:>4} {len(queue):>4}/{capacity:<4} "
                  f"L{degradation.level} {QUALITY_NAMES[degradation.level]:>7} "
                  f"(÷{degradation.divisor}) {credits:>7} "
                  f"{delivered:>9} {dropped:>7} {blocked:>7}", file=out)

    print(f"summary: delivered={delivered} dropped_degraded={dropped} "
          f"blocked_on_credit={blocked} peak_queue={peak_queue}/{capacity} "
          f"final_quality_level={degradation.level} "
          f"(divisor ÷{degradation.divisor}) "
          f"per_tributary_delivered={per_tributary}", file=out)
    return {
        "delivered": delivered, "dropped_degraded": dropped,
        "blocked_on_credit": blocked, "peak_queue": peak_queue,
        "capacity": capacity, "final_quality_level": degradation.level,
        "per_tributary_delivered": per_tributary,
    }


def _run_bench(argv: list[str]) -> int:
    """Delegate to bench.benchmark (Slice B) if present; honest message if not."""
    try:
        import bench.benchmark as benchmark  # optional, built in parallel (Slice B)
    except ImportError:
        print("river bench: bench.benchmark is not available in this checkout "
              "(Slice B provides it); nothing was run.", file=sys.stderr)
        return 1
    main = getattr(benchmark, "main", None)
    if callable(main):
        result = main(argv) if _accepts_argv(main) else main()
        return int(result) if isinstance(result, int) else 0
    import runpy
    runpy.run_module("bench.benchmark", run_name="__main__")
    return 0


def _accepts_argv(func) -> bool:
    import inspect
    try:
        return len(inspect.signature(func).parameters) >= 1
    except (TypeError, ValueError):
        return False


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="river",
        description="River Streams: backpressure-native streaming "
                    "(research example, localhost, toy codecs).")
    sub = parser.add_subparsers(dest="command", metavar="command")

    demo = sub.add_parser(
        "demo", help="run an in-process producer/consumer simulation printout")
    demo.add_argument("--ticks", type=int, default=60,
                      help="simulation ticks (default: 60)")
    demo.add_argument("--capacity", type=int, default=12,
                      help="receiver queue capacity in frames (default: 12)")
    demo.add_argument("--consumer-speed", type=int, default=4,
                      help="frames the consumer drains per tick (default: 4)")
    demo.add_argument("--produce-per-tick", type=int, default=5,
                      help="producer attempts per tick (default: 5)")
    demo.add_argument("--burst", type=int, default=30,
                      help="extra frames injected mid-run (default: 30; 0 = none)")

    sub.add_parser(
        "bench", help="run the benchmark (delegates to bench.benchmark if present)")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args, extras = parser.parse_known_args(argv)
    if args.command is None:
        parser.print_help(sys.stderr)
        return 2
    if args.command == "demo":
        if extras:
            parser.error(f"unrecognized arguments: {' '.join(extras)}")  # exits 2
        for name in ("ticks", "capacity", "produce_per_tick"):
            if getattr(args, name) < 1:
                parser.error(f"--{name.replace('_', '-')} must be >= 1")  # exits 2
        if args.consumer_speed < 0 or args.burst < 0:
            parser.error("--consumer-speed and --burst must be >= 0")  # exits 2
        try:
            run_demo(args.ticks, args.capacity, args.consumer_speed,
                     args.produce_per_tick, args.burst)
        except Exception as exc:  # runtime error -> exit 1, no traceback dump
            print(f"river demo: error: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.command == "bench":
        try:
            return _run_bench(extras)
        except Exception as exc:
            print(f"river bench: error: {exc}", file=sys.stderr)
            return 1
    parser.print_help(sys.stderr)  # unreachable: argparse rejects unknown commands
    return 2


if __name__ == "__main__":
    sys.exit(main())
