# Feed Recovery: Scope and Build Guide (Python, v2.5)

A small, reliable market-data feed that targets three failures:
messages get lost, a late joiner needs a snapshot, and a slow reader must not stall everyone else.
You deliver one implementation, one set of numbers from controlled runs, and one writeup:
**what broke, why, the fix, the recovery time.**

---

## 1. Scope

### In scope

- **Publisher**: one toy order book, sending one sequenced diff per tick over **unicast UDP**, one datagram per diff. It keeps a ring buffer of recent diffs for retransmit, serves snapshots, and takes a new epoch every time the process starts.
- **Subscribers** (100): each keeps its own book and detects gaps and reordering. A small gap is fixed by retransmit; a gap that is too wide, or a new epoch, means taking a snapshot.
- **Snapshot cache**: a separate process. It merges simultaneous requests into one upstream fetch, holds one snapshot for the publisher's *current* epoch, and serves it for a set time (the TTL).
- **Slow-reader isolation on the reliable (TCP) recovery path**: one client that stops reading must not hold up the responses to the other 99.
- **Checker**: compares book hashes and records time-to-consistent for each fault. It also runs one **divergence alert**, which fires when a book diverges while the process is still up.
- **Harness**: runs each scenario N times and writes the raw results to disk.
- **Writeup**: one page.

### Out of scope (keep this list in the README and stick to it)

- Matching engine, message bus or broker, chaos framework, ITCH parser
- **Multicast**, multiple hosts, publisher failover, persistence, TLS or auth
- Any link to the crypto dashboard, any UI, Docker or k8s
- A second language

---

## 2. Feed source: synthetic, seeded

Every measured run uses a **seeded generator**:

- A fixed mid price, with a grid of **1,000 price levels per side** created at startup.
- Each tick changes 1–10 levels, **only within the top 20 levels per side**. The deep levels never change after startup. That keeps the snapshot realistically large, and it gives the corruption test somewhere to hide (trap 7).
- The same seed gives the same book, so a failed run replays exactly.

**Generator rules** (`FeedGenerator(seed, *, depth=1000, top=20)`; `depth` and `top` are keyword-only):

- **Own random source.** Each generator owns a `random.Random(seed)` instance. Never use the module-level `random` functions or a generator shared between instances (for example a `ClassVar`): other code, or another generator, would advance or reset its sequence.
- **Replay holds on one CPython version.** Python guarantees only that `random()` repeats its sequence across versions for the same seed; `randint`, `choice` and `sample` may change. Record the CPython version with every run (§11).
- **Fixed center.** `mid = int(depth * math.e)`, set once in `__init__` and never moved. The factor `e` has no market meaning: it is a multiplier above 2 that keeps the lowest bid, `mid - depth`, positive for any `depth >= 1`. `mid` is the grid's center, not the market mid between best bid and best ask, which moves as levels are deleted.
- **Grid.** Distance `d` runs from 1 to `depth`. The bid is at `mid - d` and the ask at `mid + d`, so no level sits at `mid` and every bid is below every ask. "Top 20" means distances 1 to `top`, whether or not those levels currently hold quantity.
- **`seed_book(book)`** fills the caller's empty `OrderBook` through `set_level`, with quantities from 1 to `MAX_QTY` (1,000), and returns `None`. The generator never stores a book.
- **`next_diff()`** returns a `Diff` of 1 to `min(MAX_CHANGES, 2 * top)` **distinct** levels (1 to 10 at the default `top`), each within distances 1 to `top`, with `new_qty` from 0 to `MAX_QTY`. A diff never names the same level twice. It does not apply the diff; the caller does. It carries no epoch or seq (§5).
- **Known limitation.** With quantities uniform over 0 to 1,000, about 1 change in 1,000 is a delete, so the book stays nearly full and a delete of an already-missing level almost never comes from the generator. The M0 unit tests cover every `set_level` case directly.

**Do not plug a live exchange feed into the measured path.** Its own gaps, reconnects, and changing message rate would blur your recovery numbers.

**Optional, after M10** (none of these change the recovery measurements):

- Record a real L2 depth stream once, replay it at a fixed tick rate, and convert decimal prices and quantities to integer ticks when loading.
- **A more realistic generator**: deletes at a realistic rate, and quantities that depend on distance from `mid`. Measured books often have average quantity peaking a few levels away from the best price rather than growing with distance (Bouchaud, Mézard and Potters, 2002, on Paris Bourse stocks). Quantities stay positive integers from the generator's own `random.Random`, so message and snapshot sizes do not change.
- **A moving price**: the grid and the top-20 window follow a changing center. This replaces the fixed-mid rule above, breaks the deep-level test, and removes the guarantee that deep levels stay untouched, which trap 7 depends on. Runs must stay repeatable from the seed.
- A matching engine stays out of scope (§1) for all three.

---

## 3. Transport

| Channel | Transport | Why |
|---|---|---|
| Diff stream | **Unicast UDP**, one datagram per diff | This is what live market-data feeds use (ITCH, MDP, and the feed in the exchange talk): the sender never waits for the reader, losses become holes in the sequence, and datagrams can arrive out of order |
| Control session | TCP, subscriber → publisher | `Subscribe(udp_port)` → `Hello(epoch, head_seq)`. The publisher learns where to send. A closed session tells the subscriber the publisher has died |
| Retransmit | TCP request/response → publisher | The process that still has the message resends it |
| Snapshot | TCP, subscriber → snapcache → publisher | The same shape as an exchange snapshot server (for example, Glimpse) |
| Reports | TCP → checker | |

- **Loss injection** happens in the publisher's **dropper**. It leaves out whole datagrams, holds a datagram back for one tick (reordering), or sends one twice (duplication), all from a seeded random generator. It never drops TCP segments: the kernel would resend them, and its retransmission timer (often about 200 ms) would replace your own recovery time.
- **Multicast is out of scope.** Unicast to 100 addresses exercises the same protocol.

### Where a slow reader can and cannot stall things

- **On the UDP stream, it cannot.** `sendto` never waits for the reader. If a subscriber stops reading, its kernel buffer fills and the kernel drops its datagrams, so the other 99 are unaffected **by construction**. Even a naive fan-out loop with a queue per subscriber never fills those queues: the code draining each queue is a `sendto`, and that call never blocks on the reader. In the writeup, the healthy 99's live-stream p99 during a stuck stream reader is a **control** that confirms this. It is not a result, and no queue earns credit for it.
- **On the TCP recovery path, it can.** The snapcache sends one finished snapshot to every client waiting for it. If that broadcast awaits each client's `drain()` in turn, one client that has stopped reading holds back the snapshot for every other client in a restart storm. This is the slow-consumer problem of a reliable bus, at the layer where it actually happens. The broken version and its fix are in M7.

---

## 4. Process layout

```
           +----------------- publisher -----------------+
 tick ---> | book -> diff -> ring                        |
           |   fan-out -> dropper -> UDP sendto ---------+--> subscriber 1..100 (UDP)
           |  control server (TCP)  <--------------------+--- subs: Subscribe / Hello
           |  retransmit server (TCP, reads ring) <------+--- subs (gap)
           |  snapshot server (TCP, Semaphore(1)) <-- snapcache <-- subs (snapshot)
           +---------------------------------------------+
  publisher (epoch, seq, hash) ---> checker <--- subfleets (per-tick batches)
  harness: starts and kills processes, injects faults, collects results
```

```
feed-recovery/
  feed/
    book.py       # Side, LevelChange, Diff, OrderBook: apply, incremental hash
    gen.py        # seeded FeedGenerator; imports book.py, never the other way round
    wire.py       # struct codecs
    net.py        # read_frame: the one TCP frame reader
    pub.py        # tick loop, ring, UDP fan-out, control/retransmit/snapshot servers
    sub.py        # pure state machine + asyncio I/O shell
    cache.py      # snapcache
    checker.py    # consistency + alert
    hist.py       # log-linear histogram
    fault.py      # dropper (drop/reorder/dup), stuck readers, corruption
    config.py     # parameters + startup invariant checks
  cmd/            # publisher, subfleet, snapcache, checker, harness
  tests/
  results/<date>-<host>/
  GUIDE.md
  ARCHITECTURE.md # open design questions and milestone status only
  WRITEUP.md
```

Run the 100 subscribers as asyncio tasks spread over **about 4** `subfleet` **processes**, so that one garbage-collector pause doesn't move every subscriber's tail at once.

---

## 5. Fixed design choices

- **Book**: integer prices (in ticks) and integer quantities. **No floats.**
- **Sides**: `Side(IntEnum)` with `BID = 0` and `ASK = 1`, packed as `B`, plus module-level aliases `BID` and `ASK`. Not `bool`: it saves no bytes, `True` is unclear at a call site, and `?` packing turns any truthy value into 1.
- **Diffs set absolute values**: `(side, price, new_qty)`, where `qty = 0` deletes the level. Applying the same diff twice is harmless; applying an older diff after a newer one is still wrong.
- **Diff types** (`@dataclass(frozen=True, slots=True)`): `LevelChange(side: Side, price: int, new_qty: int)` and `Diff(changes: tuple[LevelChange, ...])`. `frozen` only blocks assigning to fields (it is shallow), so `changes` is a tuple, not a list: a list inside a frozen dataclass can still be appended to. A `Diff` holds only market changes; the publisher adds `epoch`, `seq` and `sched_ns` when it encodes the datagram (§6). `apply(diff)` calls `set_level` for each change in order.
- **Every tick sends a datagram**, even when the diff is empty, so ticks double as heartbeats.
- **Epoch** = the publisher's start time in nanoseconds. It only increases across restarts. Sequence numbers start again at 1 in each epoch.
- **Incremental book hash**: `H = Σ h(side, price, qty) mod 2^64`, where `h` is an 8-byte `blake2b` digest of active book state `(side, price, qty)` packed with a pre-compiled `struct.Struct('<Bqq')`. **Never hash the incoming diff stream**, so snapshot-loaded books and diff-replayed books always converge to the exact same hash. On each change, wrap with `& 0xFFFFFFFFFFFFFFFF`: `(H - old_h + new_h) & 0xFFFFFFFFFFFFFFFF`. This costs O(number of changes) per tick and needs no sorting. Rehashing 2,000 levels every tick in 25 subscribers per process would not fit in 10 ms. Avoid full recomputes on the per-tick hot path; run a full recompute on snapshot load, every 100 ticks at runtime (the self-check below), and after every diff in M0 unit tests.
- **One choke point.** The book has a single `set_level(side, price, qty)` that updates the stored level and the running hash together, handling all four cases cleanly:
  - New level (`old_qty == 0`, `new_qty > 0`): insert the level, add `h(new)`.
  - Updated level (`old_qty > 0`, `new_qty > 0`): if `old_qty == new_qty`, return early (strict no-op for idempotency); otherwise update the level, subtract `h(old)` and add `h(new)`.
  - Deleted level (`old_qty > 0`, `new_qty == 0`): delete the level, subtract `h(old)`.
  - Delete of a missing level (`old_qty == 0`, `new_qty == 0`): return early (strict no-op).

  **Validate before any state changes.** `set_level` raises `ValueError`, with a separate message for each, for a side that is not a `Side` member or a plain `int` equal to one (rejecting `bool` and `float`, which compare equal to 0 or 1), and for a price or quantity that is not exactly an `int` or is negative. It computes both level hashes **before** writing `_levels`, so a value that `<Bqq` cannot pack (above `2^63 - 1`) raises `struct.error` with the book untouched; no explicit upper-bound check is needed, since no caller produces such values. `apply(diff)` checks every change before applying any, so a diff is applied whole or not at all. A rejected call must leave the levels and the hash untouched.

  Do not make `set_level` branchless. On CPython 3.14, a toy benchmark (about 50% positive inputs) measured a conditional `blake2b` at 219 ns per item with branches against 467 ns branchless, because the branchless form hashes even when the result is discarded. This says nothing about compiled languages.

  **Book type.** `OrderBook` is a `@dataclass(slots=True)` whose fields `_levels: dict[tuple[int, int], int]` and `hash: int` are declared with `field(..., init=False)` (`default_factory=dict` for `_levels`), so `OrderBook()` takes no arguments and nothing can be passed in that bypasses `set_level`. `slots` turns a typo such as `book.hsah = ...` into an `AttributeError`. `hash` is a plain public attribute: an integer is immutable, so reading it cannot change the book, and an accidental overwrite shows up in the full recompute. `full_hash()` recomputes from the stored levels, starting from 0, and changes nothing. Name it for what it does: a name like `get_hash` would suggest a cheap read.

  Nothing else should touch level storage: funnel snapshot loading, diff apply, and ghost-level injection through `set_level`, and expose `_levels` externally only through a read-only `levels` property that returns `types.MappingProxyType(self._levels)`. The proxy does not copy the dictionary; the property has no setter, so `book.levels = ...` raises `AttributeError`, and writes through the proxy raise `TypeError`. Note that `MappingProxyType` only blocks accidental external writes through the public view. Python code can still mutate `_levels` directly, which is why the 100-tick full recompute and the M0 unit test exist to detect any bypass. There must be **no** `await` **inside** `set_level`: in asyncio, two statements with no `await` between them can't be interleaved. If you use real threads or the free-threaded build, this needs a lock. Snapshot copies and report reads happen between ticks, so they never see a half-updated book.
- **Self-check.** Every 100 ticks each book does a full recompute and compares it with the running hash. A mismatch is counted as a book-integrity error, separate from a divergence from the publisher.
- **Zero-reserialization ring buffer (`pub.py`).** Pack each tick's UDP Diff datagram once into immutable `bytes` and store that reference in a fixed-size circular array (`seq % ring_depth`), rather than raw diff objects or padded `bytearray` strides. Because `ResendResp` embeds raw self-delimiting Diff datagrams inside one outer TCP frame (see §6), `ResendReq` responses stream those exact pre-packed bytes unchanged without re-encoding. After the ring wraps, slot `seq % ring_depth` holds a newer diff, so the lookup checks the seq stored with each slot and answers `GONE` when it does not match the requested seq.
- **Bucketed hash / IBLT (optional extension to M8).** Split each side into 32 price-range buckets, keep a running hash per bucket (updated the same way: `H_b = (H_b + h(new) - h(old)) & 0xFFFFFFFFFFFFFFFF`), and define the top hash as the combination of the 64 bucket hashes. Reports still carry only the 8-byte top hash. On a mismatch, the checker requests that subscriber's 64 bucket hashes and compares them with the publisher's, so the alert names the price range that differs ("bid levels 4,500–4,531") instead of just "book differs". Going further, a Merkle tree of buckets or an Invertible Bloom Lookup Table (IBLT) can narrow divergence to exact price levels without sending the full book. However, an IBLT fails to decode if the number of differing levels exceeds its capacity, so it must fall back to bucketed/Merkle comparison or a full snapshot diff when peeling fails. Bucket hashes and IBLTs from the publisher and a subscriber are compared only at the same seq; data from different seqs differ legitimately. Plain Bloom filters are not used on the hot path because false positives break exact-match verification.
- **Keep the hash out of the wire format.** Detecting divergence stays the checker's job.
- **Snapshots** are copied synchronously between ticks, inside the publisher's event loop, so they always match an exact seq.

### Parameters (`config.py` checks the invariants at startup and refuses to run if any fail)

| Parameter | Start | Invariant / note |
|---|---|---|
| Tick interval | 10 ms | 1 ms is a stretch goal in CPython |
| Cache TTL | 2 s | |
| MaxGap | `ceil(1.5 × TTL / tick)` = 300 | **Must be > TTL / tick**, or every cached snapshot leads to another snapshot request (trap 2) |
| Ring depth | 10,000 | **Must be ≥ 2 × MaxGap** |
| Retransmit timeout | 50 ms | one retry, then snapshot |
| Snapshot timeout | 500 ms | |
| Max diff entries | 10 | **Datagram ≤ 1,200 bytes** (the encoder asserts this) |
| Snapshot cost | 20 ms, `Semaphore(1)` | one request at a time, like a real exchange snapshot server |
| Recovery socket buffers | `SO_SNDBUF` / `SO_RCVBUF` 4 KiB, write-buffer high mark 4 KiB | **Must add up to less than snapshot size** (~34 KB) so a stuck client blocks `drain()`. Linux doubles the value you set; record what `getsockopt` reports |
| Recovery writer deadline | 250 ms | how long a stuck recovery client gets before it is cut off |
| Report cadence | every tick | one batch per subfleet per tick |

---

## 6. Wire format

Little-endian. Build each layout once with `struct.Struct('<...')`.

**UDP datagram** (no length prefix; the datagram boundary is the frame):

```
Diff       = type:u8 epoch:u64 seq:u64 sched_ns:i64 n:u16 { side:u8 price:i64 qty:i64 } * n
```

Each Diff is self-delimiting: `27 + 17 * n` bytes (type 1 + epoch 8 + seq 8 + sched_ns 8 + n 2, plus n entries of side 1 + price 8 + qty 8).

**TCP frames** (`frame = len:u32 | type:u8 | body`, where `len` is the byte length of type + body):

```
Subscribe  = udp_port:u16
Hello      = epoch:u64 head_seq:u64
ResendReq  = epoch:u64 from:u64 to:u64
ResendResp = status:u8 (OK | GONE | WRONG_EPOCH) count:u32, then `count` raw Diff datagrams (concatenated, no per-diff len prefix)
SnapReq    = min_epoch:u64          # highest epoch this client has seen on the stream, else 0
Snapshot   = epoch:u64 seq:u64 n:u32 { side:u8 price:i64 qty:i64 } * n
Report     = fleet_id:u16 ts_ns:i64 k:u16 { sub_id:u16 state:u8 epoch:u64 seq:u64 hash:u64 } * k
PubReport  = ts_ns:i64 epoch:u64 seq:u64 hash:u64
Cut        = reason:u8
```

Because `ResendResp` carries the total byte length in its outer TCP `len:u32` header and each embedded Diff is self-delimiting (`27 + 17 * n` bytes), the publisher stores raw UDP Diff bytes in the ring buffer and writes them directly into `ResendResp` with zero re-serialization. The decoder reads `count` sequential Diff payloads and verifies that the cursor lands on the exact end of the outer TCP frame.

`sched_ns` is the time the tick **was scheduled** to fire. A stalled publisher therefore shows up in the latency numbers instead of being hidden (coordinated omission).

### What each message is for

The layouts above say what the bytes are. This table says who sends each message, when, and what the receiver does with it.

| Message | From → to | When | What it means / what the receiver does |
|---|---|---|---|
| `Diff` | publisher → each subscriber (UDP) | every tick | "Update #`seq` of run #`epoch`: these levels changed." One tick's changes (1–10 levels). The subscriber applies it if `seq == expected`, buffers it if it is ahead, drops it if it is a duplicate (§7) |
| `Subscribe` | subscriber → publisher control server | once, right after connecting | "Send my diffs to this UDP port." Opens the control session |
| `Hello` | publisher → subscriber | in reply to `Subscribe` | "I am run #`epoch`; my latest seq is `head_seq`." Tells the subscriber where the stream is. If this session closes later, the publisher has died |
| `ResendReq` | subscriber → publisher retransmit server | a small gap is found (`advance()` step 4) | "Resend seqs `from`..`to` (inclusive) of epoch `epoch`." At most one outstanding per subscriber |
| `ResendResp` | publisher → subscriber | in reply to `ResendReq` | `OK` + the missing Diffs, byte-for-byte as they went out on UDP (straight from the ring); `GONE` = the ring has overwritten them; `WRONG_EPOCH` = the publisher restarted. `GONE` and `WRONG_EPOCH` carry `count = 0`. The subscriber adds OK diffs to `pending`; on GONE/WRONG_EPOCH it retries once, then asks for a snapshot |
| `SnapReq` | subscriber → snapcache (→ publisher) | at start, after a gap wider than MaxGap, or on a new epoch | "Send me the whole book, from epoch `min_epoch` or newer." `min_epoch` stops the cache serving a snapshot from a run the subscriber already knows is dead |
| `Snapshot` | publisher → snapcache → subscriber | in reply to `SnapReq` | The complete book at exactly (`epoch`, `seq`). The subscriber replaces its book with it and continues from `seq + 1`. Every level listed has `qty > 0`, and no `(side, price)` appears twice |
| `Report` | each subfleet → checker | every tick, one batch per subfleet | "Here is where each of my subscribers is." One entry per subscriber: `sub_id`, its `state` (INIT, SYNCING, LIVE, RECOVERING), the `epoch` and `seq` it has applied up to, and its book `hash` at that seq |
| `PubReport` | publisher → checker | every tick | The reference: the publisher's own book `hash` at (`epoch`, `seq`). The checker compares every subscriber's `hash` against this at the **same** seq. Equal means that copy is correct; different means it has diverged (M8 alert). It also gives time-to-consistent after a fault (§11) |
| `Cut` | snapcache or publisher recovery server → a client | just before forcibly closing a client that stopped reading (M7) | "You are too slow; I am hanging up." Not a normal goodbye. The client resyncs from INIT. `reason` codes are not defined yet; any `u8` decodes |

### Codec rules settled in M1

- **Frame vs datagram.** `MAX_DATAGRAM = 1200` applies only to the UDP `Diff`. A TCP frame is `len:u32` + payload, and `1 <= len <= MAX_FRAME = 65_536`: big enough for the largest legitimate frame (a 300-diff `ResendResp` of 300 × 197 B ≈ 59 KB) while a corrupt `len` is rejected before any read. Because of this cap, the publisher must refuse a `ResendReq` wider than MaxGap.
- **Encoders return the whole frame; decoders take the payload.** Every TCP encoder returns `len` + payload. The reader does `readexactly(4)`, `frame_length()`, `readexactly(len)`, then hands only the payload (type + body) to the decoder.
- **Only `WireError` leaves a decoder.** Size is checked before unpacking: fixed-size messages need exactly their size; counted messages need at least their header, then exactly header + entries. `struct.error`, `IndexError` and enum `ValueError` never escape.
- **Enum codes:** `ResendStatus` OK = 0, GONE = 1, WRONG_EPOCH = 2. `SubState` INIT = 0, SYNCING = 1, LIVE = 2, RECOVERING = 3.
- `from`/`to` are named `first`/`last` in code (`from` is a Python keyword). `first > last` is rejected. `Subscribe` with `udp_port = 0` is rejected: nothing can receive datagrams on port 0.

---

## 7. Subscriber state machine

Write it as a **pure, synchronous function** (Sans-I/O), `step(sub, event) -> actions`, with zero `await` expressions, no sockets, and no clock. Restrict all `await` yields strictly to the outer asyncio I/O shell loop so every state transition is atomic on single-threaded asyncio without locks.

"Pure" here means no I/O, no clock and no `await`: the same state and event always give the same result. It does **not** mean "never mutates". `step` changes `sub` and its book in place and returns only the actions. Returning a new state would copy a 2,000-level book on every datagram, about 100 copies a second for each of 25 books per process. Sans-I/O libraries such as `h11` mutate their state object in the same way.

State carried: `epoch`, `expected` (the next seq to apply), `pending: dict[seq → diff]`, `outstanding_resend` (at most one), and `retries`.

`advance()`, called after anything is added to `pending` (also strictly synchronous, zero `await`):

1. While `expected` is in `pending`: apply that diff, then `expected += 1`.
2. If `pending` is empty, go to **LIVE**.
3. Otherwise there is a hole. If `max(pending) - expected > MaxGap`, request a snapshot and go to **SYNCING**.
4. Otherwise, if no resend is outstanding, request a resend of `[expected, min(pending) - 1]` and go to **RECOVERING**.

| State      | Event                                         | Action → next state                                                                                                                                                                    |
| ---------- | --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| INIT       | start                                         | `SnapReq(min_epoch = highest seen or 0)` → SYNCING                                                                                                                                     |
| SYNCING    | Diff                                          | add to `pending`, keyed by (epoch, seq)                                                                                                                                                |
| SYNCING    | Snapshot (E, S)                               | if `pending` has an epoch > E: discard the snapshot and request again with `min_epoch` set. Otherwise adopt E, replace the book with the snapshot's levels (levels the snapshot lacks must not survive), set `expected = S+1`, drop pending ≤ S, then `advance()` |
| LIVE       | Diff with a newer epoch                       | add to `pending`, `SnapReq(min_epoch = new)` → SYNCING                                                                                                                                 |
| LIVE       | seq < expected                                | duplicate → drop it                                                                                                                                                                    |
| LIVE       | seq == expected                               | apply it, `expected += 1`                                                                                                                                                              |
| LIVE       | seq > expected                                | add to `pending`, `advance()`                                                                                                                                                          |
| RECOVERING | Diff (same epoch)                             | drop it if seq < expected; otherwise add to `pending` and `advance()`. **A late live datagram can fill the hole before the resend arrives.**                                           |
| RECOVERING | ResendResp OK                                 | add its diffs ≥ expected to `pending`, clear `outstanding_resend`, `advance()`. **Go LIVE only once** `pending` **has drained, meaning everything is contiguous.**                     |
| RECOVERING | GONE / WRONG_EPOCH / timeout                  | retry once, then snapshot → SYNCING                                                                                                                                                    |
| any        | control session closed, or 3 ticks of silence | → INIT                                                                                                                                                                                 |

A resend response that arrives after a live datagram has already filled the hole contains only duplicates. They are dropped; that is expected.

---

## 8. Snapshot cache rules

- The cache holds **one TCP session to the publisher**. It learns the current epoch from `Hello`.
- **When that session dies, throw away the cached snapshot**, then reconnect. The new `Hello` brings the new epoch.
- It stores **one** snapshot: the one for the publisher's current epoch. It serves that snapshot only if it is younger than the TTL **and** its epoch is ≥ the request's `min_epoch`. Otherwise it fetches a new one, sharing a single in-progress fetch (a future) among everyone waiting.
- **The client adopts whatever epoch the snapshot carries.** Requests never ask for a particular old epoch.
- Requests that arrive while the cache is disconnected wait for the reconnect, up to the snapshot timeout.
- Count upstream fetches per epoch. That count is the headline number for the restart storm.
- Broadcast to waiting clients by `put_nowait` into each client's own writer task, never by awaiting each client in turn (see M7).

---

## 9. Milestones

**For each fault, build and measure the broken version before you fix it.**

| # | Build | Done when |
|---|---|---|
| M0 | `book`: generator, apply, incremental hash | After 100k diffs, the incremental hash equals a full recompute at every step; same-seed determinism and different-seed divergence tests pass; direct external writes via the read-only view raise `TypeError`, and a test mutating `_levels` directly is caught by full recompute |
| M1 | `wire` codecs | Round-trip tests pass. Hypothesis property tests on every decoder pass. Truncated input, oversized input, trailing bytes, and a wrong `count` raise clean errors. The encoder rejects datagrams over 1,200 bytes |
| M2 | Publisher + 1 subscriber: control session + UDP stream, no faults | Hashes match for a 60 s run |
| M3 | Checker + per-tick reports; scale to 100 subscribers | Baseline run: every subscriber is consistent every tick. Save the baseline latency histogram. Unplanned gaps (any not caused by the dropper) = 0 |
| M4 | Dropper (drop / reorder / dup), `pending` buffer, ring, retransmit | 1% random loss, a 50-datagram burst, and reorder-by-one all recover **without any snapshot**. A test shows a late live datagram filling a hole before its resend lands |
| M5 | Snapshot, epoch, MaxGap; publisher kill/restart **without the cache** | A 400-datagram burst recovers via snapshot. Restart: upstream snapshot fetches ≈ 100. Record time-to-consistent and how far the tick loop slips |
| M6 | `snapcache` with session-based invalidation | Same restart: **1 upstream fetch per epoch**. A test shows a cached snapshot from the dead epoch is never served once the session has dropped |
| M7 | Slow reader on the recovery path. **Broken:** the snapcache broadcast does `write` + `await drain()` for each waiter in turn, with one stuck client among 100 during a restart storm. **Fixed:** the broadcast does `put_nowait` into per-client writer tasks; a writer past its deadline cuts its client | Broken: the healthy 99's time-to-consistent jumps. Fixed: it matches the storm with no stuck client, and the stuck client is cut and later resyncs. **Control:** a stuck *stream* reader leaves the healthy 99's live p99 at baseline |
| M8 | Divergence alert | A subscriber with an injected ghost level stays LIVE with its seq advancing; the alert fires within K reports while its liveness check stays green |
| M9 | Harness: every scenario × N = 30, raw CSV per run | One command reproduces every number |
| M10 | Writeup | §13 |

Rough pace: one milestone every 2–4 evenings, so about 4–5 weeks part-time.

### M2: what you are building

**In one sentence:** the publisher changes its book every 10 ms and sends each change as one UDP `Diff`; one subscriber gets a starting copy of the book, applies every `Diff`, and its book hash equals the publisher's at the same seq for 60 s.

**Why M2 already needs a snapshot.** The generator fills 1,000 levels per side at startup, and the deep levels never change after that (§2). No `Diff` ever mentions them, so a subscriber that starts from an empty book and only applies diffs can never match. Only a `Snapshot` carries the whole book. (Letting the subscriber run its own `FeedGenerator` with the same seed only works if it joins at seq 0, and it ties the subscriber to the generator; rejected.) M2's snapshot server is the minimum: no `Semaphore(1)`, no 20 ms cost and no cache. M5 adds the cost and M6 the cache.

**One run, step by step:**

1. **Publisher starts.** It builds `Config` (which checks the invariants), sets `epoch = time.time_ns()`, seeds its book from the generator, sets `seq = 0`, opens the control and snapshot servers, and starts the tick loop. It ticks even with no subscribers.
2. **Subscriber opens its UDP socket** on port 0, so the OS picks a free port, and reads back which port it got.
3. **Subscriber connects to the control server** and sends `Subscribe(udp_port)`. The publisher adds `(host, udp_port)` to its send list and answers `Hello(epoch, head_seq)`. Diffs start arriving from the next tick.
4. **`step(Start)`** returns "send a SnapReq" and moves the subscriber to SYNCING. Diffs that arrive while it waits are kept in `pending`.
5. **The snapshot server** reads the `SnapReq`, copies the book with its `(epoch, seq)` with no `await` in between, sends the `Snapshot` and closes the connection.
6. **`step(Snapshot S)`** builds a fresh book from the snapshot, sets `expected = S + 1`, drops pending diffs with seq ≤ S, and applies the rest in order. Pending is now empty → LIVE.
7. **LIVE:** each `Diff` with `seq == expected` is applied. One run is thousands of repeats of this step.

**Why Subscribe comes before SnapReq.** The publisher answers `Hello` at `head_seq` H, and every diff after H goes to the new address. The snapshot is taken later, at some S ≥ H, so every diff from S + 1 on is either in `pending` already or on its way. Ask for the snapshot first and the diffs sent between the snapshot and the `Subscribe` reach no one: a hole that M2 cannot fill.

**Files and functions:**

| File | Name | What it is for |
|---|---|---|
| `config.py` | `Config` (frozen dataclass) | Every §5 parameter in one place, with the "Start" column as defaults, plus host and ports. Tests build small configs from it |
| `config.py` | `Config.__post_init__` → `ConfigError(ValueError)` | Refuses to build a config that breaks an invariant: `max_gap > ttl / tick`, `ring_depth >= 2 * max_gap`, `27 + 17 * max_diff_entries <= MAX_DATAGRAM`, tick > 0. The message names the broken rule. Checking at construction means an invalid config can't exist at all (trap 2) |
| `net.py` | `read_frame(reader) -> bytes` | Reads one TCP frame: `readexactly(4)` → `frame_length()` → `readexactly(len)`, and returns the payload for a decoder. Both sides use it for every TCP message, so the framing rule from M1 lives in one place. A closed connection raises `asyncio.IncompleteReadError` |
| `pub.py` | `Publisher` (class) | Holds the publisher's state: `config`, `epoch`, `seq`, `book`, `gen`, the set of subscriber addresses, the UDP transport, `missed_ticks`, and `checkpoints` |
| `pub.py` | `Publisher.tick(sched_ns)` | One tick, synchronous: `gen.next_diff()` → `book.apply` → `seq += 1` → `encode_diff(epoch, seq, sched_ns, diff)` → `sendto` every subscriber. Every 100 seqs it stores `checkpoints[seq] = book.hash`. No `await` inside, so a snapshot can never see half a tick |
| `pub.py` | `Publisher.run(stop)` | The tick loop. Tick `k` is due at `start + k × interval` on the monotonic clock, and `sched_ns = start_wall_ns + k × interval` (§6, §11). Sleeping a fixed interval each time would add every oversleep and every tick's own run time to the schedule, so the feed would slowly fall behind. A tick that runs one interval or more late still runs (no seq is ever skipped) and adds 1 to `missed_ticks` |
| `pub.py` | `Publisher.handle_control(reader, writer)` | Reads `Subscribe`, adds `(peer host, udp_port)` to the send list, and writes `Hello(epoch, seq)` with no `await` between those two steps, so `head_seq` is exactly the last seq the subscriber will not receive. It then waits for the connection to close (`await reader.read()` returns `b""`) and removes the address. While the session is open, each side knows the other is alive |
| `pub.py` | `Publisher.snapshot_frame() -> bytes` | `encode_snapshot(epoch, seq, book.levels)`. A separate method so tests can call it without a socket |
| `pub.py` | `Publisher.handle_snapshot(reader, writer)` | Reads `SnapReq`, writes `snapshot_frame()`, drains, closes. M2 ignores `min_epoch`, since only one epoch exists until M5 |
| `pub.py` | `Publisher.start()` | Opens the UDP sending endpoint (`create_datagram_endpoint`) and both TCP servers (`asyncio.start_server`) |
| `sub.py` | `Sub` (dataclass) | The subscriber's state: `state: SubState`, `epoch`, `expected`, `pending: dict[int, DiffMsg]`, `book`, `highest_epoch`, counters (`duplicates`, `unplanned_gaps`, `integrity_errors`) and `checkpoints` |
| `sub.py` | Events `Start`, `GotDiff(msg)`, `GotSnapshot(msg)`, `SessionClosed`; action `SendSnapReq(min_epoch)` | Small frozen dataclasses. Events are what happened to the subscriber; actions are what the I/O shell must now do. M4 adds `SendResendReq` and more |
| `sub.py` | `step(sub, event) -> list[Action]` | The whole decision logic, Sans-I/O (§7): no socket, no clock, no `await`. It changes `sub` in place and returns the actions. INIT + `Start` → `SendSnapReq`, SYNCING. SYNCING + `GotDiff` → store in `pending`. SYNCING + `GotSnapshot` → load, then `advance`. LIVE + `GotDiff`: seq < expected → count a duplicate, drop; seq == expected → apply; seq > expected → count an unplanned gap, store it, `SendSnapReq`, SYNCING. Any + `SessionClosed` → INIT |
| `sub.py` | `_apply(sub, msg)` | The one place a diff is applied: `book.apply(msg.diff)`, `expected += 1`. Every 100 seqs: compare `book.full_hash()` with `book.hash` (the §5 self-check; a mismatch adds to `integrity_errors`) and store `checkpoints[seq] = book.hash` |
| `sub.py` | `_load_snapshot(sub, msg)` | Builds a **new** `OrderBook` and fills it through `set_level`, so no level from the old book survives (§7). Sets `epoch` and `expected = seq + 1`, and drops pending seqs ≤ the snapshot's seq |
| `sub.py` | `advance(sub)` | §7 steps 1–2: while `expected` is in `pending`, pop it and `_apply`; when `pending` is empty, go LIVE. In M2 a hole that remains means a snapshot (`SendSnapReq`, SYNCING); M4 adds the resend branch (steps 3–4) |
| `sub.py` | `DiffProtocol(asyncio.DatagramProtocol)` | `datagram_received` decodes the datagram (on a `WireError`, count it and drop it), calls `step(GotDiff)` and passes the actions to the shell. The callback is synchronous, so each `step` runs whole |
| `sub.py` | `Subscriber.run(stop)` | The I/O shell: binds UDP, sends `Subscribe`, reads `Hello`, feeds `Start`, then waits until the control session closes or `stop` is set, and feeds `SessionClosed` |
| `sub.py` | `Subscriber.fetch_snapshot(min_epoch)` | Started as a task when `step` returns `SendSnapReq`, because a synchronous callback can't `await`. It connects to the snapshot server, sends `SnapReq`, reads and decodes the `Snapshot`, then feeds `GotSnapshot` |

**How "hashes match for 60 s" is checked before the checker exists (M3).** Both sides record `checkpoints[seq] = book.hash` every 100 seqs. A loopback test, `tests/test_m2_loopback.py`, runs one publisher and one subscriber in one event loop over real `127.0.0.1` sockets for `M2_SECONDS` (default 2; set it to 60 for the proof). It then stops the tick loop, waits until the subscriber has applied the last seq, and asserts:

- the final hashes are equal, and so is every checkpoint seq both sides recorded;
- the subscriber is LIVE, with `unplanned_gaps == 0` and `integrity_errors == 0`.

It also prints `missed_ticks`.

**Out of scope for M2:** the ring and retransmit (M4), the dropper (M4), epochs changing and `min_epoch` (M5), the snapshot cost and `Semaphore` (M5), the cache (M6), `Report`/`PubReport` and the checker (M3), and the `cmd/` entry points and subfleet processes (M3).

---

## 10. Scenarios

| Scenario | Fault | Broken baseline | Fixed | Headline |
|---|---|---|---|---|
| Loss | 1% random; 50-burst; reorder; dup; 400-burst | snapshot on every gap | retransmit for small gaps, snapshot for wide ones | time-to-consistent distribution |
| Restart storm | kill + restart the publisher; 100 clients, no reconnect jitter | no cache | snapcache | upstream fetches; time-to-consistent |
| Recovery-path slow reader | 1 of 100 stops reading its snapshot connection during the storm | serial `await drain()` broadcast | per-client writers + deadline cut | healthy 99 time-to-consistent p99 |
| Stream slow reader (control) | 1 subscriber stops reading UDP for 10 s | — | — | healthy 99 live p99 (unchanged by construction); the stuck one's recovery time |
| Divergence | ghost level in one book | liveness check only | hash-based alert | time-to-alert |

---

## 11. Measurement rules

- **Time-to-consistent**: from the fault to the first report in which the subscriber's hash equals the publisher's hash at that seq **and** the subscriber is at most 1 seq behind. The fault time is:
  - Loss: the `sched_ns` of the first dropped datagram
  - Restart storm and recovery-path slow reader: the moment the harness kills the publisher
  - Stream slow reader: the moment the reader resumes
  - Divergence: the injection time (report time-to-alert)
- **Floors, stated explicitly**:
  - Detection: you can't notice a lost datagram before the next one arrives, so the floor is 1 tick.
  - Reporting: reports go out once per tick, which adds up to 1 more tick.
  - At 10 ms ticks, nothing can measure below about 10–20 ms. Show how this changes at a faster tick.
- **Two numbers that are never merged**:
  - Per-message apply time: from datagram decoded to book updated, using `time.perf_counter_ns()`.
  - Time-to-consistent: across processes, using `time.time_ns()` on one host, so one kernel clock.
- **Distributions, not averages**: p50, p99, p99.9, max, and N. Write your own log-linear histogram.
- **Tick loop**: sleep until `start + k × interval`. Count the ticks you miss.
- **Unplanned loss**: count gaps the dropper didn't cause (real kernel drops) and report them separately.
- **Say the machine**: CPU model, cores, kernel, CPython version, uvloop yes or no, free-threaded or not, date, WSL2 or not, and the socket buffer sizes `getsockopt` actually returned. Pick one host and never mix numbers from different hosts.
- Log garbage-collection pauses through `gc.callbacks`, and record whether you used `gc.freeze()`.

---

## 12. Traps

1. **The built-in** `hash()` **is randomized for each process.** Use `blake2b`.
2. **TTL, MaxGap, and ring depth are linked.** A snapshot up to TTL old leaves a gap of up to TTL / tick diffs. If MaxGap is below that, the subscriber asks for another snapshot. If the ring is shallower than MaxGap, the resend comes back GONE and the subscriber again asks for a snapshot. Both are loops, so `config.py` refuses to start rather than let you find them in the data.
3. **The retransmit server gets stampeded next.** After a restart, 100 clients each ask for up to about 200 diffs at once. Measure it.
4. **The cache must not serve a dead epoch.** Clients that saw the restart as silence send `min_epoch = 0` and might get the old snapshot if the cache hasn't noticed the dropped session yet. The state machine recovers (newer epoch on the stream → snapshot again with `min_epoch`). Count how often this race happens instead of hiding it.
5. `writer.write()` **never blocks.** It buffers in memory without limit until `await drain()`. Set `transport.set_write_buffer_limits(...)` on the recovery path so that backpressure actually reaches your code.
6. **Loopback TCP buffers are megabytes.** A stuck recovery client blocks `drain()` only if the snapshot is larger than both kernel buffers plus the write-buffer high mark combined. The small buffers and the 1,000-level book are a deliberate scale-down; list them under threats to validity. They are not needed on the UDP stream.
7. **Corruption can heal itself.** Absolute diffs overwrite a damaged level the next time that level changes. Put the ghost level deep in the book (beyond the top 20), where diffs never reach.
8. **Reconnect jitter hides the storm.** Leave it out of the measured run, and mention it in the writeup as a second defence.
9. **Many concurrent sleeps cost nothing in asyncio.** `Semaphore(1)` on the snapshot server is what makes the stampede visible.
10. **One event loop and one garbage collector per process.** That is why the fleet is split into 4 processes.
11. **UDP reorders and duplicates datagrams.** It rarely does so on loopback, so inject both. Without injection, the `pending` buffer and duplicate handling never run.
12. **A stuck reader must *stop reading***, for example by waiting on an `asyncio.Event`. A task that busy-loops blocks its whole event loop, which is a different failure.
13. **Subscriber receive buffers can overflow.** A garbage-collection pause in a subfleet can cause real kernel drops. That is why you count unplanned loss.
14. **A running hash is only as good as its choke point.** If any code path changes a level without going through `set_level`, the hash describes the old book and the checker sees a match on a wrong book. Order doesn't matter (hash first or level first fails the same way); funnelling every change through one method does. `MappingProxyType` blocks accidental external writes through the public view, while the M0 test and the 100-tick full recompute catch any direct bypass on `_levels`.

---

## 13. Writeup outline (one page plus figures)

1. **Setup**: host, configuration table with the invariants, date, N, runtime details, actual socket buffer sizes.
2. **For each scenario**: what broke (with the number from the broken version), why, the fix, and the recovery time as a distribution. One plot each.
3. **Per-message apply time**, in its own section and labelled as a different boundary.
4. **Threats to validity**: single host, unicast instead of multicast, injected loss, artificial snapshot cost, small recovery-socket buffers, WSL2 or burstable CPU, CPython.
5. **The three sentences**, all from the same run:
   - *Jane Street*: Lossy UDP fan-out with retransmit from the process that still has the message. In a restart storm of 100 clients, the snapcache let 1 request reach the publisher. The alert watches the book hash, not the process.
   - *Jump*: On `<machine>`, one stuck consumer on the reliable snapshot path. With a serial broadcast, the healthy 99's time-to-consistent p99 was X; with per-client writers and a cut it was X′, against Y with no stuck client. On the UDP stream, a stuck reader can't slow the sender, so the live p99 is shown only as a control.
   - *Citadel Securities*: Time-to-consistent-book after a gap was p99 Z ms on `<host>`, `<date>`, with a stated floor of 1–2 ticks. Per-message apply time is W µs, which is a separate boundary.

**If asked "why Python":** the claims are about protocol behaviour: recovery time, request merging, and isolating a slow consumer. CPython makes absolute latency worse, but it doesn't change those results. Per-message time stays labelled as Python-on-this-host.

---

## 14. Tests that stay green

- Unit: book (including incremental vs full hash, same-seed determinism, different-seed divergence, read-only view `TypeError`, a test that fails if anything other than `set_level` writes `_levels`, and out-of-range side, price and quantity leaving the book unchanged), generator (every diff has 1–10 distinct levels within distances 1 to `top`), codecs, histogram, config invariants. If you build buckets: after a ghost-level injection, the differing bucket reported is the one containing the ghost price.
- Hypothesis property tests: decoders, plus random event streams fed to `step()`. **Property:** with any interleaving of drop, reorder, dup, and resend, a subscriber that reaches LIVE has a hash equal to the publisher's at that seq.
- Scripted state-machine cases: gap, dup, reorder that fills a hole, resend after the hole was already filled, epoch change during RECOVERING, GONE, timeout, snapshot older than the buffered epoch, control session lost during SYNCING.
- Cache: merging of simultaneous requests, invalidation on session loss, `min_epoch` floor, broadcast with one stuck client.
- One in-process integration test over loopback (publisher + 3 subscribers + cache).
- A harness smoke run (N = 1) before each commit.
- `mypy --strict` or strict `pyright`; `@dataclass(slots=True)` for messages and state.

---

## Changes from v2.4 (v2.5)

- §9: "M2: what you are building": why M2 needs a snapshot, the order of one run, why Subscribe comes before SnapReq, the purpose of every M2 file and function, how the 60 s hash match is checked before the checker exists, and what stays out of M2.
- §7: `step(sub, event) -> actions` changes `sub` and its book in place; "pure" means no I/O, no clock and no `await`. This settles the ARCHITECTURE question "Pure `step` and the book".
- §4: `net.py` holds `read_frame`, shared by every TCP reader.

## Changes from v2.3 (v2.4)

- §6: a table of what each message is for (sender, receiver, when, and what the receiver does), and the codec rules settled in M1: `MAX_FRAME = 65_536`, encoders return whole frames while decoders take payloads, only `WireError` leaves a decoder, the `ResendStatus` and `SubState` codes, and `first`/`last` for `from`/`to`.

## Changes from v2.2 (v2.3)

- Moved every settled decision from `ARCHITECTURE.md` into the guide; that file now holds only open questions and milestone status (§4).
- §2: generator rules (own `random.Random`, replay tied to one CPython version, `mid = int(depth * math.e)`, the grid, `seed_book` and `next_diff` contracts, **distinct levels per diff**, the rare-delete limitation) and the optional post-M10 realism items (realistic quantities and delete rate, moving price).
- §4: the generator moved to `feed/gen.py`, which imports `feed/book.py`; the book never imports the generator, so subscribers, codecs and the checker load no simulation code.
- §5: `Side(IntEnum)` over `bool`; frozen `LevelChange` and `Diff` types with a tuple of changes and no epoch or seq; `set_level` type-checks side, price and quantity (rejecting `bool` and `float`) and computes both hashes before writing, so oversized values fail with the book untouched; `apply` validates the whole diff before applying any change; branchless `set_level` rejected with the benchmark; `OrderBook` dataclass fields with `init=False`, plain public `hash`, and the `levels` property; ring lookup checks the stored seq; bucket and IBLT comparisons only at the same seq.
- §7: a snapshot replaces the book, so levels missing from it do not survive.
- §14: unit tests for out-of-range input and for the generator's diff shape.

## Changes from v2.1 (v2.2)

- Clarified that `MappingProxyType` only blocks writes through the public view; direct `_levels` mutation is caught by the M0 test and the 100-tick full recompute (§5, §9, §12 trap 14, §14).
- Resolved the full-recompute wording conflict in §5: it runs on snapshot load, every 100 ticks at runtime, and after every diff in M0 tests, never on the per-tick hot path.
- Added the IBLT capacity/peeling-failure fallback requirement (bucketed/Merkle or full snapshot diff) in §5.
- Defined the exact wire boundary for `ResendResp` in §6: `count` concatenated raw self-delimiting UDP Diff datagrams (`27 + 17 * n` bytes each, no per-diff length prefix) inside one outer TCP `len:u32` frame, confirming ring-buffer bytes can be sent unchanged.

## Changes from v2 (v2.1)

- Folded in the CPython implementation micro-decisions: active-state hashing with a pre-compiled `struct.Struct('<Bqq')`, `& 0xFFFFFFFFFFFFFFFF` wrapping, and the `old_qty == new_qty` no-op (§5); read-only `MappingProxyType` choke-point enforcement and explicit 4-case `set_level` rules (§5, §9); pre-serialized immutable `bytes` in the publisher ring buffer (§5); and an explicit zero-`await` Sans-I/O boundary for `step()` and `advance()` (§7).
- Noted IBLT alongside bucketed/Merkle hashing as an optional M8 divergence-localization extension, and why plain Bloom filters stay off the hot path.
- Added `ARCHITECTURE.md` to the repo layout (§4) and fixed the swapped numbering of traps 13 and 14 (§12).

## Changes from v1

- The diff stream moved from TCP to unicast UDP. Loss is injected by leaving out whole datagrams; reordering and duplication are added.
- The slow-reader stall moved to the TCP recovery path (the snapcache broadcast). On UDP it can't happen, so the live-stream p99 became a control.
- Cache: invalidated when the publisher session drops; stores one snapshot for the current epoch; uses a `min_epoch` floor instead of matching the client's old epoch.
- State machine: a `pending` buffer keyed by seq. Live datagrams can fill holes, and the subscriber goes LIVE only when everything is contiguous.
- `ResendResp` and `Snapshot` carry counts. Reports go out every tick, and that floor is stated.
- MaxGap is derived from TTL / tick and checked against ring depth at startup.
- The book hash is incremental, and the book is 1,000 levels deep with only the top 20 changing.
