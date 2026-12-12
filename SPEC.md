# River Streams Protocol

```
River Streams Working Note                                    December 2026
Category: Research example (not a standards proposal)
```

## Abstract

River Streams is a backpressure-native streaming protocol for live data.
Flow control, quality degradation, tributary merging, and adaptive
chunking are first-class protocol primitives rather than application
afterthoughts. A sender may only transmit a data frame while it holds a
credit granted by the receiver, so the receiver's queue is bounded by
construction. When the queue nevertheless fills, the sender drops
*resolution* (it samples the stream more coarsely) instead of dropping
the connection or buffering stale data without bound. Multiple named
streams ("tributaries") can be merged with weighted fairness so no
tributary starves, and chunk size adapts to queue pressure and round-trip
time.

This document specifies the wire format and the protocol rules. It is a
research example built for localhost experimentation with toy codecs
(quality = sampling rate); Section 11 states its honest limits plainly.

## 1. Requirements language

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT",
"SHOULD", "SHOULD NOT", "RECOMMENDED", "MAY", and "OPTIONAL" in this
document are to be interpreted as described in RFC 2119.

## 2. Terminology

- **Frame**: the unit of transmission on the wire (Section 4).
- **Stream**: a logical sequence of DATA frames sharing a `stream_id`
  within one connection.
- **Tributary**: a named input stream feeding a merger (Section 8).
- **Producer / sender**: the endpoint that originates DATA frames.
- **Consumer / receiver**: the endpoint that consumes DATA frames and
  grants credits.
- **Credit**: permission to send exactly one DATA frame (Section 5).
- **Quality level**: an integer 0..3; 0 is best. Higher levels sample
  the source more coarsely (Section 6).
- **Degradation**: deliberately not sending some samples in order to
  protect queue bounds and latency. Degraded samples are gone; they are
  not retransmitted.
- **Backpressure**: the receiver's ability to slow or shed sender load
  through credits and quality requests.

## 3. Design goals and non-goals

Goals:

1. **Bounded queues by construction.** Receiver memory held for a stream
   is bounded by the credit window, not by sender behaviour.
2. **Drop resolution, not the connection.** Under overload the stream
   gets coarser but stays live and current, rather than delivering
   ever-staler data or disconnecting.
3. **Fair merging.** Several tributaries sharing one consumer are served
   in weighted proportion, with a bounded wait for every non-empty
   tributary.
4. **Adaptivity.** Chunk size reacts to queue pressure and RTT instead
   of being fixed at configuration time.

Non-goals: reliability beyond the underlying transport, retransmission,
ordering across streams, congestion control for shared networks,
authentication, encryption, and interoperability with any existing
standard. See Sections 10 and 11.

## 4. Wire format

Every frame is a fixed 21-byte header followed by a variable-length
payload. All multi-byte integers are big-endian (network byte order).

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      'R'      |      'V'      |    version    |     type      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        stream_id (u32)                        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                        seq (u64)                              +
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|    quality    |            payload_len (u32)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+                               +
|                                                               |
+                        payload ...                            +
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Field         | Size    | Meaning                                             |
|---------------|---------|-----------------------------------------------------|
| magic         | 2 bytes | ASCII `"RV"` (0x52 0x56).                           |
| version       | u8      | Protocol version. This document defines version 1.  |
| type          | u8      | Frame type (table below).                           |
| stream_id     | u32 BE  | Logical stream within the connection.               |
| seq           | u64 BE  | Per-stream sequence number (DATA); see below.       |
| quality       | u8      | Quality level 0..3 at which a DATA frame was sent.  |
| payload_len   | u32 BE  | Payload length in bytes, excluding the header.      |
| payload       | bytes   | `payload_len` bytes; format depends on type.        |

A receiver MUST reject (treat as a protocol error) a frame with bad
magic, an unsupported version, or a truncated header/payload. A receiver
MUST validate `payload_len` against a configured maximum before
allocating a buffer of that size (Section 10).

### 4.1 Frame types

| Type    | Value | Direction       | Payload                                   |
|---------|-------|-----------------|-------------------------------------------|
| HELLO   | 1     | either, first   | none defined in v1; send empty            |
| DATA    | 2     | producer → consumer | opaque bytes                          |
| CREDIT  | 3     | consumer → producer | u32 BE: additional credits granted    |
| QUALITY | 4     | consumer → producer | u8: requested quality level 0..3      |
| BYE     | 5     | either          | none defined in v1; send empty            |
| PING    | 6     | either          | none defined in v1; send empty            |
| PONG    | 7     | either          | none defined in v1; send empty            |

Semantics:

- **HELLO** opens a connection. It SHOULD be the first frame each side
  sends. Version negotiation beyond the header `version` byte is not
  defined in v1.
- **DATA** carries one sample (or one chunk; Section 9) of a stream.
  `seq` MUST increase monotonically per stream for frames the producer
  *considers*, including samples later dropped by degradation, so the
  consumer can observe gaps and infer the effective sampling rate.
  `quality` records the level in force when the frame was sent.
  Payload content is opaque to the protocol.
- **CREDIT** grants the producer additional DATA frames (Section 5).
  The payload is exactly 4 bytes. Credits are cumulative and are not
  tied to a stream in v1: `stream_id` SHOULD be 0 and MUST be ignored
  by the producer. (Per-stream credit accounting is future work.)
- **QUALITY** asks the producer to adopt the given quality level
  (Section 6). The payload is exactly 1 byte. A producer SHOULD honour
  the request promptly but MAY apply its own degradation controller as
  a floor (i.e. degrade further under local queue pressure).
- **BYE** announces an orderly close. After sending BYE an endpoint
  MUST NOT send further DATA; it MAY still read until the peer closes.
- **PING** requests a **PONG** reply, for liveness and RTT estimation
  (which feeds adaptive chunking, Section 9). A receiver MUST reply to
  PING with PONG.

For non-DATA frames, `seq` and `quality` carry no meaning in v1;
senders SHOULD set them to 0 and receivers MUST ignore them.

## 5. Credit flow

Flow control is receiver-driven and denominated in frames:

1. The producer starts with an initial credit balance agreed at
   connection setup (implementation-defined; the benchmark in `bench/`
   uses 64). Before that agreement the balance is zero: a producer MUST
   NOT send DATA without credit.
2. Sending one DATA frame consumes exactly one credit, regardless of
   payload size. The credit balance MUST never go negative.
3. The consumer grants credits with CREDIT frames, typically one credit
   per DATA frame consumed, keeping the window roughly constant. It MAY
   grant more (growing the window) or fewer/none (shrinking it, down to
   a full stop) according to its capacity.
4. Control frames (HELLO, CREDIT, QUALITY, BYE, PING, PONG) do not
   consume credits; otherwise a stopped producer could never be told to
   resume or to degrade.

Consequences:

- **Queue bound.** At any moment, DATA frames sent but not yet consumed
  number at most the total credits granted minus those returned, i.e.
  the window size. The consumer's queue is therefore bounded in frames
  no matter how fast the producer generates samples.
- **Bytes, honestly.** The bound is in *frames*, not bytes. Byte memory
  is bounded only if payload size is also bounded (a configured maximum
  payload, and the chunker's maximum in Section 9). With a window of
  `W` frames and maximum payload `P`, queued payload bytes are at most
  `W × P`, plus `W × 21` bytes of header.
- **A stopped producer is not a dead one.** If credits run out, the
  producer waits (or, for live data, sheds samples per Section 6). The
  consumer resumes the flow simply by granting more credits; no
  renegotiation is needed.
- **Waiting is visible.** Implementations SHOULD expose statistics such
  as frames sent, samples dropped by degradation, and time spent
  waiting for credit, so backpressure is observable rather than silent.

## 6. Degradation ladder

Credits bound the queue but do not reduce the *offered* load: a producer
generating 4 samples per tick into a consumer that takes 1 will spend
most of its time credit-blocked, and whichever sample eventually gets
through may be old. Degradation addresses the offered load directly by
sampling the source more coarsely as pressure rises.

| Level | Sampling divisor | Samples sent        | Relative rate |
|-------|------------------|---------------------|---------------|
| 0     | 1                | every sample        | 1             |
| 1     | 2                | `seq % 2 == 0`      | 1/2           |
| 2     | 4                | `seq % 4 == 0`      | 1/4           |
| 3     | 8                | `seq % 8 == 0`      | 1/8           |

Rules:

- A producer at level `L` with divisor `d` sends a sample iff
  `seq % d == 0`. Samples not sent are counted as dropped/degraded;
  they are not queued for later.
- The controller observes queue depth relative to capacity. When depth
  exceeds 75% of capacity it steps down one level (worse quality); when
  depth falls below 25% it steps up one level (better quality). The
  level is clamped to 0..3.
- **One step per observation**, and the 75%/25% gap (hysteresis), keep
  the level from oscillating wildly on every sample: quality changes at
  feedback speed, not sample speed.
- The consumer may also drive quality explicitly with QUALITY frames
  (Section 4.1), e.g. because its display or downstream sink got
  slower. The two mechanisms compose: effective quality is the worse
  of the requested level and the controller's level.
- Because `seq` counts considered samples (Section 4.1), the consumer
  sees sequence gaps proportional to the divisor and can reconstruct
  the effective rate without extra signalling.

The trade is explicit: under sustained overload the consumer receives a
coarser but *current* stream with bounded latency, instead of a
full-resolution stream that is increasingly stale. For data where every
sample matters (file transfer, transactions) this protocol is the wrong
tool; see Section 11.

## 7. Connection lifecycle

1. Transport connects (TCP in the reference implementation).
2. Each side sends HELLO.
3. The consumer grants initial credits (CREDIT). Only then may DATA
   flow.
4. DATA, CREDIT, QUALITY, PING/PONG flow as above. Either side MAY
   send BYE to close orderly; a transport close without BYE is an
   abrupt close and any queued frames are simply lost (live data is not
   replayed).

## 8. Tributary merging and fairness

A consumer often has several input streams — tributaries — competing
for one processing slot. Naively draining whichever tributary is ready
first lets a fast tributary starve a slow but important one. River
merges tributaries by **weighted round-robin**:

- Each tributary is registered under a name with a positive weight
  `w_i`. Weights express relative share, not absolute rate: weights
  2:1 mean the first tributary is served about twice as often as the
  second while both are backlogged.
- The merger repeatedly picks the next tributary in weighted round-robin
  order, skipping tributaries that are currently empty, and yields one
  item from the picked tributary. Skipping empties makes the merger
  work-conserving: the consumer never idles while any tributary has
  data.
- **No starvation / bounded wait.** While a tributary is non-empty, it
  is served at least once within a bounded number of picks — bounded by
  the total quantum of one round (the sum of the per-tributary quanta
  derived from the weights). A quiet tributary therefore cannot be
  delayed indefinitely by a loud one; its worst-case wait is one round.
- **Long-run share.** While all tributaries are continuously backlogged,
  tributary `i` receives approximately `w_i / Σw` of picks. When some
  tributaries are empty their share is redistributed among the rest
  (work conservation), and the proportions reassert themselves when
  they refill.
- Fairness is per item, not per byte. If tributary items differ greatly
  in size, byte-level fairness requires weights chosen with item sizes
  in mind, or the chunker (Section 9) to normalise sizes first.

## 9. Adaptive chunking

DATA payloads are chunks of a byte stream or batches of samples. Chunk
size trades overhead against latency: large chunks amortise the 21-byte
header and per-frame processing, but a large chunk takes longer to fill
and longer to drain, and — because credits are per frame (Section 5) —
a large chunk also moves more bytes per credit.

The chunker adapts between a minimum of 256 bytes and a maximum of
65536 bytes:

- When the queue is empty and round-trip time is low, the chunk size
  **grows**: the path is keeping up, so batch more per frame.
- Under queue pressure (queued bytes growing), the chunk size
  **shrinks**: smaller frames drain sooner, degrade more granularly,
  and reduce the bytes a single credit can push into the queue.
- The size is always clamped to [256, 65536]. Changes are gradual (the
  implementation steps the size rather than jumping to a bound), so the
  system does not oscillate between extremes on transient readings.
- Chunking MUST NOT reorder data within a stream, and `seq` still
  counts DATA frames as sent; consumers that need sample-level gaps
  should keep one sample per frame or encode sample indices in the
  payload.

Interaction with degradation: chunking changes *frame* size, degradation
changes *sample* rate. They are orthogonal knobs — one protects byte
queues and latency, the other protects sample-rate overload — and both
may be active at once.

## 10. Security considerations

River Streams v1 provides **no authentication, no confidentiality, and
no integrity protection**. The `"RV"` magic is a framing check, not a
credential. Deployments MUST assume any peer that can connect can send
any frame. In particular:

- **Payload-length abuse.** `payload_len` is attacker-controlled. A
  receiver MUST enforce a maximum payload size and MUST NOT allocate
  `payload_len` bytes on trust; otherwise a single header can force a
  multi-gigabyte allocation. Truncated payloads MUST be treated as
  protocol errors, not waited on forever (apply a read timeout).
- **Credit exhaustion / stalling.** A consumer that never grants
  credits stalls the producer indefinitely; a producer that ignores
  credits can overrun the consumer's queue. Receivers MUST enforce the
  window (drop or disconnect a producer that sends DATA beyond its
  credits) rather than trusting it, if the bound in Section 5 is to
  mean anything against a buggy or hostile peer.
- **Quality and control spoofing.** QUALITY, CREDIT, and BYE frames are
  unauthenticated: on a shared connection, anything that can inject
  frames can degrade, stall, or close the stream. There is no defence
  in v1 beyond transport-level access control.
- **Sequence manipulation.** `seq` gaps are interpreted as degradation;
  a peer can fabricate gaps or replay old sequence numbers. Consumers
  MUST NOT treat `seq` as proof of freshness or authenticity.
- **Resource bounds.** Implementations SHOULD bound the number of
  streams, tributaries, and queued frames per connection, and apply
  timeouts to idle connections (PING/PONG can detect dead peers but do
  not authenticate them).
- **Transport security.** If River ever leaves localhost, it needs to
  run over an authenticated, encrypted transport (e.g. TLS) with peer
  authorisation decided by the application. That is future work, not a
  v1 property.

## 11. Honest limits

- **Localhost research example.** The reference implementation targets
  loopback experimentation. Nothing here has been validated over a WAN,
  under packet loss, or against competing traffic; there is no
  congestion control comparable to TCP's, and running River's credits
  on top of TCP means two flow-control loops interact in ways this
  document does not analyse.
- **Toy codecs.** "Quality" is a sampling divisor, not a real codec.
  Real media degradation (resolution, bitrate, frame rate) is
  content-aware and far more complex; the ladder here only demonstrates
  the control loop.
- **Lossy by design.** Degraded samples are unrecoverable. Any use that
  needs every byte must not use degradation — and probably should not
  use River.
- **Frame-denominated credits.** The queue bound is in frames; byte
  bounds depend on maximum payload discipline (Sections 5 and 9).
- **Head-of-line blocking.** One TCP connection carries all streams; a
  large frame or a stalled stream delays others at the transport layer
  even though credits and merging are fair at the protocol layer.
- **Benchmarks are simulations.** The numbers in `bench/results.json`
  come from a deterministic in-process tick simulation (latency in
  simulated ticks, not wall-clock time), comparing naive unbounded
  push against credits + degradation. They demonstrate the queue/latency
  trade-off; they are not measurements of network throughput.
- **Not a standard.** This is a working note for a small open-source
  experiment. Frame layouts and rules may change without compatibility
  promises; the version byte exists to detect mismatch, not to promise
  negotiation.

## 12. Invariants (summary)

An implementation conforming to this document maintains:

1. No DATA frame is sent without a credit; the credit balance never
   goes negative.
2. Queued DATA frames at the consumer never exceed the credit window
   (against a conforming producer; Section 10 for hostile ones).
3. Quality level stays within 0..3, changes by at most one step per
   controller observation, and samples are sent iff `seq % divisor == 0`
   at the level in force.
4. `seq` increases monotonically per stream over considered samples,
   including degraded ones.
5. Every non-empty tributary is served within one weighted round of
   picks.
6. Chunk size stays within [256, 65536] bytes.

## 13. References

- RFC 2119, "Key words for use in RFCs to Indicate Requirement Levels".
- `CONTRACT.md` in this repository: the binding build contract this
  specification was written against (wire layout, API surface, slices).
- `bench/benchmark.py` and `bench/results.json`: the deterministic
  simulation and its recorded results.
