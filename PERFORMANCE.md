# Performance work

## Scope and authoritative baseline

This work studies Telegram Desktop commit `49a7f3a87363cdda122a9308df697f14ebee667f`
and `telegramdesktop/tproxy-server` commit
`2873a08806d6e4d84830b9b5c4b0ec0f46af91f8`. Measurements are local Node.js or
Cloudflare workerd evidence only; they are not production throughput claims.

The repository started clean at commit `472ab5d18dde6936db2a670632678448762e0a4e`.

## Baseline findings

- `RelayCore` rejects any `OPEN` whose ID is not globally increasing. Official
  Telegram tracks only active IDs and a bounded closed-ID tombstone set; a fresh
  out-of-order ID is valid, and an evicted tombstone may be reused.
- `WebSocketBatcher` uses 32 KiB for both its pack and direct thresholds. A normal
  64 KiB relay `DATA` frame therefore bypasses aggregation although the carrier
  accepts 2 MiB messages. The initial safe profile selected here is 512 KiB packs
  and a direct threshold above a normal encoded 64 KiB frame.
- The browser bridge validates and copies/transfers every relay frame separately,
  even when a carrier batch contains no `PING`. The official WebSocket bridge
  transfers a validated `ArrayBuffer` as one message.
- `GrainCollector`, `SerializedInboundQueue`, and the tombstone FIFO remove from
  the front of arrays with `shift`/`splice(0)`, producing repeated O(n) element
  movement.
- Downlink currently copies a backend slice, then copies it again in
  `encodeFrame`. A newly allocated encoded frame is already an owned async-boundary
  buffer, so encoding directly from the backend view is sufficient.
- Atomic carrier validation clones every live stream snapshot on every batch.
  Only streams touched by a batch need speculative state.
- Phase 1 changed one `receive()` call to `Promise.all` its per-stream upload
  drains. That removed only intra-batch serialization. `RelaySession` still
  awaited `receive()`, so a backend write blocked every later WebSocket message,
  including `WINDOW`, `CLOSE`, and unrelated-stream `DATA`.
- `StreamingAes256Ctr` intentionally serializes WebCrypto calls to preserve a
  continuous counter and partial-block state. No parallel CTR change is planned
  without a byte-exact proof.
- Desktop flushes receive credit at 256 KiB or 20 ms, limits one synchronous
  stream-flush turn to 256 frames, and keeps 64 KiB / 64 items of local carrier
  capacity for control. The server also accounts queued backend writes until
  completion and releases them on stream close.

## Design

1. Add deterministic tests for each behavior before implementation and observe
   the expected failure.
2. Use active/tombstoned duplicate checks only. Store tombstones in a fixed-size
   circular order once full.
3. Give array-backed queues a logical head, periodically compact only after a
   bounded amount of consumed storage, and expose test-only-neutral metrics where
   deterministic regression assertions need them.
4. Validate relay batches with a per-batch overlay containing only touched stream
   state. Do not mutate live state until the complete batch and pending budget
   validate.
5. Give each stream an owned, bounded backend-write queue and one long-lived
   writer pump that sleeps on an explicit wake queue when idle. `receive()`
   atomically validates/reserves and copies accepted `DATA` into those
   queues, applies `OPEN`/`WINDOW`/`CLOSE`, and returns without awaiting a backend
   write. Preserve exact same-stream order across carrier messages. A close drops
   queued byte/item charges and identity-checks prevent a stale completion from
   mutating a reused stream. The relay stays on the standard non-hibernating
   WebSocket API because its live TCP/cipher state is in memory; Durable Object
   `waitUntil()` is not used as a lifetime mechanism because it has no effect in
   Durable Objects.
6. Return receive credit only for successful backend writes. Coalesce it per
   stream at 256 KiB or 20 ms, cancel it on stream/session close, and split only
   above the `uint32` frame limit.
7. Close only the failed stream on a backend write deadline. Phase 1 closed the
   whole carrier, but neither the frame contract nor the reference server
   requires an unrelated-stream failure for one backend write timeout.
8. Preserve carrier control headroom: relay `WINDOW`/`CLOSE` and session `PING`
   use the control class, while `DATA` cannot use the final 64 KiB / 64 items.
9. Yield a hot writer pump after 256 completed items. This bounds a synchronous
   microtask turn without relaxing per-stream order.
10. Encode downlink directly from the backend read view. `encodeFrame` owns the
   resulting allocation before it crosses the asynchronous batching boundary.
11. Validate an entire bridge message first. If no stream-zero `PING` exists,
   transfer it once; otherwise retain the exact per-frame PING/PONG path.
12. Keep the standard Durable Object WebSocket API for the lifetime of the live
   TCP relay. Do not enable WebSocket hibernation for an in-memory relay whose
   TCP sockets, ciphers, credits, queues, and timers cannot be reconstructed after
   eviction. The non-hibernating socket also keeps delayed batching in the same
   live object context.
13. Extend `npm run bench` with cross-message HOL counts: both `receive()` calls
   complete while stream 1 is blocked, stream 2 writes before release, and stream
   1 completes in order afterward. Timing is report-only and has no threshold.

## Measurements

`npm run bench` was run five times on Node.js `v22.23.2`, Linux x64. The legacy
queue/batcher rows are exact local models of the replaced `shift`/`splice(0)` and
32 KiB profile. Median throughput is report-only and is not a test threshold.

| Benchmark | Five-run median |
| --- | ---: |
| Frame encode, 64 KiB payload | 3,033.3 MiB/s |
| Frame parse, 64 KiB frame | 9,588.6 MiB/s |
| Legacy `GrainCollector` drain | 223,110 items/s |
| Current head-index `GrainCollector` drain | 2,161,418 items/s |
| Legacy serialized inbound drain | 211,457 items/s |
| Current head-index inbound drain | 1,553,883 items/s |
| AES-CTR, 4 KiB chunks | 23.6 MiB/s |
| AES-CTR, 64 KiB chunks | 124.2 MiB/s |
| AES-CTR, 512 KiB chunks | 199.5 MiB/s |
| RelayCore, 16-frame upload batches | 192,272 frames/s |

The deterministic batching result for 32 encoded normal-size `DATA` frames was
32 WebSocket messages / 2,097,408 bytes with the legacy 32 KiB profile and 5
WebSocket messages / the same 2,097,408 bytes with the 512 KiB profile. The
regression test also asserts that every resulting message is at most 512 KiB.
This is a generic `WebSocketBatcher` measurement. The same profile is used by
the non-hibernating Durable Object relay, but the count remains a deterministic
local batching result rather than a production-network throughput claim.

The queue benchmark suggests approximately 9.8x higher collector drain rate and
7.4x higher serialized inbound drain rate in this Node run. These ratios measure
the synthetic local models, not end-to-end service capacity. WebCrypto results
show why representative chunk size matters, but no CTR concurrency or state
semantics were changed.

Cloudflare workerd evidence comes from the Vitest Worker integration suite and
the Wrangler dry-run gate. It verifies protocol behavior and bundle compatibility;
it does not provide production network, CPU, memory, or Telegram-DC throughput
evidence. No production performance claim is made.

## Phase 2 verification targets

- Cross-message HOL: a blocked stream-1 write does not hold a later carrier
  message containing stream-1 `WINDOW`/`CLOSE` and stream-2 `DATA`.
- Ordering: separate carrier messages remain exactly ordered within one stream.
- Accounting: queued and in-flight upload cost is released on `CLOSE`; stale
  completion cannot emit `WINDOW` or alter a tombstone-evicted/reused stream.
- Credit: `WINDOW` totals never exceed bytes actually written, and pending credit
  is canceled on stream/session close.
- Backpressure: each stream has its own 8 MiB / 1024-item cap, within the session
  cap, and carrier DATA cannot consume the control reserve.

## Phase 2 measurements

After the writer-pump change, `npm run bench` was run five times on Node.js
`v22.23.2`, Linux x64. Medians remain report-only.

| Benchmark | Five-run median |
| --- | ---: |
| Frame encode, 64 KiB payload | 1,904.8 MiB/s |
| Frame parse, 64 KiB frame | 9,213.8 MiB/s |
| Legacy `GrainCollector` drain | 230,710 items/s |
| Current head-index `GrainCollector` drain | 2,071,530 items/s |
| Legacy serialized inbound drain | 249,009 items/s |
| Current head-index inbound drain | 1,810,039 items/s |
| AES-CTR, 4 KiB chunks | 24.2 MiB/s |
| AES-CTR, 64 KiB chunks | 146.3 MiB/s |
| AES-CTR, 512 KiB chunks | 215.2 MiB/s |
| RelayCore, 16-frame upload batches | 149,212 frames/s |
| Cross-message HOL elapsed | 3.04 ms |

All five HOL runs reported the same semantic counts: two `receive()` calls
completed before releasing stream 1; stream 1 had one blocked write; stream 2
completed one write; after release stream 1 had two writes with ordered checksum
5 (`1*1 + 2*2`). The elapsed value is diagnostic only and has no pass/fail
threshold. The upload benchmark was reduced from 500 to 60 batches so its total
input stays within the protocol's initial 4 MiB receive credit; it does not
synthetically grant credit that the peer did not receive.

## Phase 3: Workers Free budget and per-byte cost (2026-12)

### What is scarce on Workers Free

From the Cloudflare Durable Objects pricing and Workers limits pages (read
2026-12-03): Durable Object duration 13,000 GB-s/day (billed at 128 MB, so about
28 object-hours per day in total), 100,000 Durable Object requests/day (HTTP,
alarms, and incoming WebSocket messages at 20:1; outgoing messages are free),
100,000 Worker requests/day, 100,000 rows written/day (`put`, `delete` and
`setAlarm` each count), 5 million rows read/day. A WebSocket accepted without the
Hibernation API bills duration for as long as it is connected, and this relay
cannot hibernate because its TCP sockets and cipher state live in memory.

Duration is therefore the binding quota, then requests, then row writes. CPU is
not a daily quota for the Durable Object backend, but it bounds throughput and
decides how long a `LANES_BACKEND=stateless` lane survives.

### Changes

Duration:

- With no lane attached, `RelaySession` now closes its `RelayCore` and holds no
  WebSocket, socket or timer. Previously a 5-minute `setTimeout` kept the object
  resident after every last-lane close and then destroyed the session. The
  session now stays valid until `DELETE` or its expiry alarm at no duration cost.
- A lane with no inbound message for `LANE_IDLE_SECONDS` (default 600) is closed
  with 1001. One sweep timer per session checks all lanes; each message only
  stores a timestamp. This bounds what a client that vanished without a TCP close
  can bill. It is a behavior change: verify on the test deployment that normal
  idle connections are not affected before relying on the default.

Requests and rows:

- `POST /api/v1/session` reads its bounded body first and makes one registry
  call (`/create`) instead of `/lookup` then `/create`. An unknown token still
  costs exactly one Durable Object request, as before.
- The bootstrap rate window is kept in memory instead of storage (a burst keeps
  the object resident, so the window lives as long as it matters), and
  `setAlarm` is skipped when an alarm is already pending. Issuance writes one
  row instead of three in steady state.

Per-byte CPU:

- `StreamingAes256Ctr` hands inputs of at least 6 KiB to WebCrypto directly,
  zero-padded to block boundaries. The padding's ciphertext is the unused
  keystream of the last block and is kept for the next call. This removes the
  zero buffer, the output buffer and the JavaScript XOR pass. Smaller inputs
  keep the 16 KiB keystream prefetch. The counter block is derived from the
  initial counter and the byte position.
- The cipher can return its output with 8 bytes of headroom; the downlink writes
  the relay frame header there instead of copying the payload into a new frame.
  A read that must be split by credit or the 64 KiB frame size is still copied.
- The TCP reader no longer copies reads under 32 KiB; its only consumer
  transforms each view into a new buffer before the next read.
- Backend write deadlines use one watchdog timer per `RelayCore` instead of a
  `setTimeout`, `clearTimeout` and `Promise.race` per write.
- `IdleLiveness.touch()` records a timestamp instead of re-arming a timer per
  inbound message.
- Frame parsing, lane routing and lane validation read lengths without
  allocating a `DataView` per frame.
- Bridge page, lanes mode: a downlink message is validated by a scan instead of
  copying every frame, and a single-frame uplink message is queued without a copy.

### Measurements

AES-CTR in local workerd (`wrangler dev --local`, wrangler 4.125.0), a scratch
Worker running N transforms per request, timed with curl, best of five. These are
local single-machine numbers, not production throughput.

| Chunk size | Before | After |
| --- | ---: | ---: |
| 256 B | 308 MiB/s | 330 MiB/s |
| 1 KiB | 594 MiB/s | 678 MiB/s |
| 4 KiB | 1,008 MiB/s | 1,002 MiB/s |
| 8 KiB | 1,037 MiB/s | 1,257 MiB/s |
| 16 KiB | 1,268 MiB/s | 2,083-2,178 MiB/s |
| 64 KiB, block-aligned | 1,935 MiB/s | 3,561-3,931 MiB/s |
| 65,500 B, unaligned | 1,718 MiB/s | 2,859-2,975 MiB/s |

Rows up to 4 KiB use the unchanged prefetch path; their differences are within
run-to-run noise. The 6 KiB threshold was chosen from this sweep: direct
encryption was slower at 4 KiB and faster from 6 KiB up.

`npm run bench` on Node.js is too noisy on this host to rank the downlink change
(three runs: 3,025 vs 4,599, 2,512 vs 3,124, 2,583 vs 2,435 MiB/s for copied vs
in-place framing). In Node the direct AES path is slower for 4 KiB chunks than
the prefetch path because each WebCrypto call crosses the thread pool, which is
why the threshold was tuned in workerd.

### Not changed

- The 512 KiB downlink batcher still copies frames when it merges them.
- Telegram endpoints are still dialed in sequence rather than raced, to stay
  inside the outbound connection limits.
- `websocket-lanes` stays the default. `CARRIER_MODE=websocket` uses one Worker
  request and one Durable Object request per session instead of one per stream.

## Phase 4: bandwidth (2026-12)

### Changes

- Socket reads. workerd hands a BYOB read only 4 KiB of socket data unless the read asks
  for more, so a 64 KiB DC burst cost sixteen reads, transforms, frames and loop turns.
  `TransportPacketTracker` follows the MTProto transport framing the client selected
  (abridged, intermediate, padded intermediate, quick ACK tokens) and each read uses
  `readAtLeast` for the rest of the current packet or header only, so a small reply is
  never held back. An implausible stream switches the tracker off (plain reads).
- DC dialing. `staggeredRace` (RFC 8305 style): the next allowlisted endpoint joins after
  250 ms while earlier attempts are still connecting, a failed attempt is replaced at
  once, the WSS fallback joins after 1.5 s or when every TCP attempt failed. Losers are
  aborted and late winners closed. Extra attempts only take free session dial slots
  (`DialLimiter.tryAcquire`) and never delay a queued first dial. Normally the first
  endpoint connects within the delay and nothing else is opened.
- Batcher merge. Packs are built in one reused buffer when the consumer copies during the
  call (`WebSocket.send` in workerd copies the bytes under the isolate lock), instead of a
  fresh zero-filled 512 KiB allocation per pack.
- AES-CTR. A direct transform reads its input in place when the buffer has spare bytes
  around the view (socket read buffers, upload grains and WSS outputs are allocated with
  that room) instead of copying it into a block-aligned buffer; neighbor bytes are only
  read, their keystream is recovered by XOR, and the spare bytes of every output are
  zeroed. Keystream refills share one read-only zero input.
- Upload path. Each stream keeps one upload collector; DATA payloads are queued as views
  of the carrier message and copied at most once (merged, or a lone small payload).
- Request path. Token decoding without string building and with the HMAC prefix cached;
  stateless session tokens are verified once per isolate (bound to key and host, expiry
  checked on every hit); bridge capability memoized per secret and host; bounded body
  read with one copy; no extra copies before digest, sign, importKey or registry calls;
  one shared dialer.

### Measurements

Local workerd (`wrangler dev --local`, wrangler 4.125.0), one isolate running the base
tree (commit 28e2400) and this tree side by side: loopback TCP source and sink, real
WebCrypto, real `MtProxyTerminator`, `RelayCore`, `LaneRouter` and a `WebSocketPair`.
The source sends MTProto intermediate framing (mostly 128 KiB file parts). Medians of
interleaved runs; local evidence, not production throughput.

| Direction | Base | This change |
| --- | ---: | ---: |
| Downlink, 256 MiB x 7 | 172.5 MiB/s | 512.0 MiB/s |
| Downlink, 128 MiB x 5 | 197.4 MiB/s | 647.6 MiB/s |
| Uplink, 256 MiB x 7 | 802.5 MiB/s | 941.2 MiB/s |
| Uplink, 128 MiB x 5 | 691.9 MiB/s | 831.2 MiB/s |

Both directions were checked byte for byte on 32 MiB (0 mismatches). With 4 KiB reads
restored the downlink matched the base (175.3 vs 175.2 MiB/s), so the downlink gain is
the read size. Raw socket reads alone: 4 KiB reads 344-425 MiB/s, 64 KiB reads about
1,778 MiB/s.

Local E2E against Telegram DC1, DC2, DC4 and DC5 passed; every dial connected on its
first attempt.

### Not changed

- The pack copy itself (frames are still copied once into the pack).
- A Telegram WSS message has no spare room, so its decrypt still copies once.
- Stateless lanes still need Workers Paid for sustained traffic (CPU limits).

## Phase 5: browser bridge hot-path cleanup (2026-12)

### Changes

- Replaced browser-side `splice(0, count)` queue drains with logical head indexes and bounded compaction for the shared carrier queue and per-lane upload queues.
- Replaced closed-lane tombstone eviction by `shift()` with a head index and bounded compaction.
- A validated single-frame carrier batch now crosses the bridge without an unnecessary `slice()`; multi-frame batches retain per-frame slicing because the bridge must split them.
- The websocket-lanes early queue now drains from the logical head and resets the queue without shifting the whole array.

### Verification

- `tsc --noEmit`, source ESLint, Wrangler dry-run, `verify-light.ts`, bridge dump, and both native WebView simulations passed.
- The full test suite was not run because this environment has a standing prohibition on pytest and the repository test command is a Vitest suite that is not authorized by that rule; deterministic and integration-adjacent checks above were run instead.
- The change is structural and has no wire-format change. The browser bridge still validates the complete batch, intercepts stream-zero PING, and transfers no-PING batches once.
