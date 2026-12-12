# River Streams

**Backpressure-native streaming: drop resolution, not the connection.**

What if flow control, quality degradation, tributary merging and adaptive
chunking were first-class protocol primitives instead of application
afterthoughts? River Streams is a small production-style example: a binary
wire protocol (asyncio, Python stdlib only), an RFC-style [SPEC.md](SPEC.md),
a deterministic benchmark against naive push, and an interactive demo.

![Demo: dam closed, quality degraded to level 3](docs/screenshots/demo-degraded.png)
![Burst under a slow consumer](docs/screenshots/demo-burst.gif)

**Live demo:** https://geltraxgt.github.io/river-streams/ (labelled in-browser
simulation mirroring the protocol rules — not a live network connection)

## The ideas

- **Credits, not buffers.** The receiver grants credits (1 credit = 1 DATA
  frame). The sender never sends without credit, so queue memory is bounded
  by the credit window by construction — not by hope.
- **Degrade quality, keep the connection.** When queue depth crosses 75% of
  capacity, quality steps down a ladder (sampling divisors 1/2/4/8); below
  25% it steps back up, one step per observation. A slow consumer gets a
  lower-resolution stream, not a disconnect and not a stale backlog.
- **Tributaries merge fairly.** Multiple producers merge with smooth weighted
  round-robin: weights are honoured and no tributary starves — every
  non-empty tributary is served within a bounded number of picks.
- **Adaptive chunking.** Chunk size grows when the path is idle and fast,
  shrinks under queue pressure, clamped 256 B – 64 KiB.

## Benchmark vs naive push

Deterministic in-process simulation (`python3 -m bench.benchmark`), 2000
ticks, 1024 B payloads, 64-frame credit window. Latency is in **simulated
ticks**, labelled as such in `bench/results.json`.

| workload | strategy | produced | delivered | dropped/degraded | peak queue | peak bytes | p50 | p95 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| slow consumer (4 vs 1/tick) | naive | 8000 | 2000 | 0 | 6001 | 6,145,024 | 750 | 1425 |
| slow consumer | **river** | 8000 | 2000 | 5951 | **53** | **54,272** | **32** | **48** |
| burst | naive | 3900 | 3800 | 0 | 1802 | 1,845,248 | 450 | 855 |
| burst | **river** | 3900 | 2138 | 1762 | **64** | **65,536** | **0** | **31** |

Reading it honestly: under sustained overload River delivers the same 2000
frames the consumer can actually take, with peak queue 53 vs 6001 frames and
p95 latency 48 vs 1425 ticks. The cost is 5951 degraded samples instead of
6000 stale frames still sitting in a queue. In burst, River caps the queue
at the credit window and p95 at 31 ticks, at the cost of dropping burst
samples naive eventually delivers late. That trade — freshness and bounded
memory over completeness — is the protocol's whole point, and it is wrong
for data that must not be sampled away.

## Quickstart

```bash
python3 -m unittest discover -s tests -v   # 83 tests
python3 -m bench.benchmark                 # writes bench/results.json
./bin/river demo                           # in-process producer/consumer
./bin/river bench                          # same benchmark via CLI
```

```python
import asyncio
from river import RiverServer, RiverClient, DATA

async def main():
    received = []
    server = await RiverServer(
        handler=lambda frame, conn: frame.type == DATA and received.append(frame.payload),
        initial_credits=16).serve("127.0.0.1", 0)
    client = await RiverClient().connect("127.0.0.1", server.port)
    await client.send_data(1, b"hello river")
    await asyncio.sleep(0.1)
    print(received, client.stats)
    await client.close(); await server.close()

asyncio.run(main())
```

## Layout

- `river/frames.py` — 21-byte-header wire format, HELLO/DATA/CREDIT/QUALITY/BYE/PING/PONG
- `river/flow.py` — `CreditWindow`, `DegradationController`, `AdaptiveChunker`
- `river/merge.py` — `TributaryMerger` (smooth weighted round-robin)
- `river/peer.py` — asyncio TCP `RiverServer` / `RiverClient`
- `river/cli.py`, `bin/river` — `demo` / `bench` CLI
- `bench/benchmark.py` — deterministic naive-vs-River simulation
- `web/` — interactive dam-controls demo (simulation)
- `SPEC.md` — RFC-style specification; `CONTRACT.md` — build contract

## Honest limits

Localhost research example, not a standards proposal. Toy codec: "quality"
is sampling rate, not a real media ladder. Credits are frame-denominated,
not byte-denominated. No auth, no encryption, no congestion control across
the network path, head-of-line blocking within a stream, single
implementation, benchmark is a tick simulation — it proves the queue/latency
shape, not internet performance. For production streaming today, look at
QUIC, WebRTC and reactive-streams libraries; River is the readable model of
one idea: **when the consumer slows down, drop resolution, not the
connection.**

## What it could become

Byte-denominated credits and per-stream windows; real codec ladders
(resolution/bitrate) negotiated in HELLO; degradation signals propagated
upstream through tributary trees; a second implementation (Go/Rust) against
the SPEC; River as the live-data layer under the other Crazy Concepts demos.

MIT licence. Part of the Crazy Concepts / out-of-box connections series.
