# River Streams — build contract (binding)

Backpressure-native streaming protocol: flow control, quality degradation
(drop resolution, not the connection), tributary merging and adaptive
chunking as first-class protocol primitives for live data.
Python stdlib only (asyncio). Honest limits: localhost, toy codecs
(quality = sampling rate). Research example, not a standards proposal.

## Owner confirmation
"I confirm you may go ahead in all ten connections clones despite the execution-risk check: write and run code, PRs, merge, benchmarks, deploy Pages" (2026-12-12)

## Wire format (Slice A owns)
Frame: 2-byte magic "RV", version u8=1, type u8, stream_id u32 BE,
seq u64 BE, quality u8, payload_len u32 BE, payload bytes.
Types: HELLO=1, DATA=2, CREDIT=3, QUALITY=4, BYE=5, PING=6, PONG=7.
CREDIT payload: u32 BE additional credits (1 credit = 1 DATA frame).
QUALITY payload: u8 requested quality level.
DATA payload: opaque bytes (sample payload in demos/benchmarks).

## Core API (Slice A: river/frames.py, river/flow.py, river/merge.py, river/peer.py)
- `Frame(type, stream_id, seq, quality, payload)` dataclass; `encode() -> bytes`;
  `Frame.decode(data) -> (Frame, bytes_consumed)` raising `FrameError` on
  bad magic/version/truncation. Constants HELLO/DATA/CREDIT/QUALITY/BYE/PING/PONG.
- `CreditWindow(initial)`: `.available`, `.try_consume(n=1) -> bool`,
  `.grant(n)`, `.wait()` async wait until credit available.
  Invariant: never negative; sender never sends DATA without credit.
- `QualityLevel`: levels 0..3, sampling divisors [1,2,4,8];
  `DegradationController`: `.level`, `.divisor`, `.observe(queue_depth, capacity)`
  steps down (worse quality) when depth > 75% capacity, steps up when < 25%,
  one step per observation, clamped 0..3. `.should_send(seq) -> bool`
  True iff seq % divisor == 0.
- `AdaptiveChunker(min_size=256, max_size=65536)`: `.size`, `.observe(rtt_ms, queued_bytes)`
  grows size when queue empty and rtt low, shrinks under queue pressure;
  clamped [min,max]. `.chunk(data) -> list[bytes]`.
- `TributaryMerger(weights: dict[str,float])`: async fair merging of named
  async iterables / queues; weighted round-robin, no starvation: every
  non-empty tributary is served within a bounded number of picks.
  API: `.add(name, queue)`, `async .next() -> (name, item)`.
- `RiverServer` / `RiverClient` (river/peer.py): asyncio TCP.
  Server: `async serve(host, port, handler)`; handler receives frames.
  Client: `async connect`, `async send_data(stream_id, payload)` respecting
  credits + degradation, `grant_credits(n)`, `set_quality(level)`, stats dict
  with sent/dropped_degraded/credits_waited.
  Exact signatures are Slice A's to finalise; document them in module docstrings.

## Slice B: SPEC.md + benchmark
- `SPEC.md`: RFC-style (abstract, terminology, wire format diagrams, credit
  flow, degradation ladder, tributary merging fairness, adaptive chunking,
  security considerations, honest limits).
- `bench/benchmark.py`: deterministic in-process simulation, naive push
  (unbounded queue) vs River (credits + degradation) under slow-consumer and
  burst workloads. Metrics: delivered, dropped/degraded, p50/p95 latency
  (simulated ticks labelled as such), peak queue memory bound (bytes).
  Writes `bench/results.json`. Runnable: `python3 -m bench.benchmark`.
- `tests/test_benchmark.py`: small deterministic run asserts River peak queue
  bounded and naive unbounded growth; results schema.

## Slice C: demo + CLI
- `web/index.html`, `web/river.css`, `web/river.js`: river visual (canvas),
  dam controls (consumer speed slider, burst button, tributary toggles),
  quality indicator, queue depth, dropped/degraded counters. Vanilla JS,
  no external resources, loading state, keyboard accessible, reduced-motion.
  Simulation in JS mirroring protocol rules; labelled simulation.
- `river/cli.py` + `bin/river`: `river demo` (in-process producer/consumer
  printout), `river bench` (delegates to bench), exit codes 0/2/1.
- `tests/test_web_contract.py`, `tests/test_cli.py`.

## Integration (coordinator)
README with real benchmark table, screenshots/GIF from running demo,
Pages deploy + live 200, fresh-clone tests, CI green final main.

## Rules
Real PRs/issues only, no backdating. PRs merge only after green CI
(Python 3.10 + 3.12 unittest). Never read/print/commit credentials.
GeltraxGT only; never touch Geltrax69.
