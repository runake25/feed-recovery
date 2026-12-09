# Feed Recovery: Scope and Build Guide (Python, v3)

A small, reliable market-data feed that targets three failures:
messages get lost, a late joiner needs a snapshot, and a slow reader must not stall everyone else.
You deliver one implementation, one set of numbers from controlled runs, and one writeup:
**what broke, why, the fix, the recovery time.**

This file is the spec and holds every settled decision. `ARCHITECTURE.md` holds only open questions and milestone status. Git holds the history.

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

**Generator rules** (`FeedGenerator(seed_id, *, depth=1000, top=20)`; `depth` and `top` are keyword-only):

- **Own random source.** Each generator owns a `random.Random(seed_id)` instance. Never use the module-level `random` functions or a generator shared between instances (for example a `ClassVar`): other code, or another generator, would advance or reset its sequence.
- **One random source for both methods.** `seed_book` and `next_diff` draw from the same `random.Random`, so the diff sequence depends on `seed_book` having run first. Anything that replays a publisher's diffs (a test's reference generator, for example) must call `seed_book` before the first `next_diff`.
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
    config.py     # Config + startup invariant checks
  cmd/            # publisher, subfleet, snapcache, checker, harness
  tests/
  results/<date>-<host>/
  GUIDE.md        # this file: the spec
  ARCHITECTURE.md # open design questions and milestone status only
  WRITEUP.md
```

The book never imports the generator, so subscribers, codecs and the checker load no simulation code.

Run the 100 subscribers as asyncio tasks spread over **about 4** `subfleet` **processes** (about 25 per process), so that one garbage-collector pause doesn't move every subscriber's tail at once.

---

## 5. Fixed design choices

### Book

- **Integer prices (in ticks) and integer quantities. No floats.**
- **Sides**: `Side(IntEnum)` with `BID = 0` and `ASK = 1`, packed as `B`, plus module-level aliases `BID` and `ASK`. Not `bool`: it saves no bytes, `True` is unclear at a call site, and `?` packing turns any truthy value into 1.
- **Diffs set absolute values**: `(side, price, new_qty)`, where `qty = 0` deletes the level. Applying the same diff twice is harmless; applying an older diff after a newer one is still wrong.
- **Diff types** (`@dataclass(frozen=True, slots=True)`): `LevelChange(side: Side, price: int, new_qty: int)` and `Diff(changes: tuple[LevelChange, ...])`. `frozen` only blocks assigning to fields (it is shallow), so `changes` is a tuple, not a list: a list inside a frozen dataclass can still be appended to. A `Diff` holds only market changes; the publisher adds `epoch`, `seq` and `sched_ns` when it encodes the datagram (§6).
- **Incremental book hash**: `H = Σ h(side, price, qty) mod 2^64`, where `h` is an 8-byte `blake2b` digest of active book state `(side, price, qty)` packed with a pre-compiled `struct.Struct('<Bqq')`. **Never hash the incoming diff stream**, so snapshot-loaded books and diff-replayed books always converge to the exact same hash. On each change, wrap with `& 0xFFFFFFFFFFFFFFFF`: `(H - old_h + new_h) & 0xFFFFFFFFFFFFFFFF`. This costs O(number of changes) per diff and needs no sorting. A full recompute runs only on snapshot load, in the self-check (below), and after every diff in M0 unit tests, never on the per-diff hot path.
- **One choke point.** The book has a single `set_level(side, price, qty)` that updates the stored level and the running hash together, handling all four cases:
  - New level (`old_qty == 0`, `new_qty > 0`): insert the level, add `h(new)`.
  - Updated level (`old_qty > 0`, `new_qty > 0`): if `old_qty == new_qty`, return early (strict no-op for idempotency); otherwise update the level, subtract `h(old)` and add `h(new)`.
  - Deleted level (`old_qty > 0`, `new_qty == 0`): delete the level, subtract `h(old)`.
  - Delete of a missing level (`old_qty == 0`, `new_qty == 0`): return early (strict no-op).

  **Validate before any state changes.** `set_level` raises `ValueError`, with a separate message for each, for a side that is not a `Side` member or a plain `int` equal to one (rejecting `bool` and `float`, which compare equal to 0 or 1), and for a price or quantity that is not exactly an `int` or is negative. It computes both level hashes **before** writing `_levels`, so a value that `<Bqq` cannot pack (above `2^63 - 1`) raises `struct.error` with the book untouched; no explicit upper-bound check is needed, since no caller produces such values. `apply(diff)` checks every change before applying any, so a diff is applied whole or not at all. A rejected call leaves the levels and the hash untouched.

  Do not make `set_level` branchless. On CPython 3.14, a toy benchmark (about 50% positive inputs) measured a conditional `blake2b` at 219 ns per item with branches against 467 ns branchless, because the branchless form hashes even when the result is discarded. This says nothing about compiled languages.
- **Book type.** `OrderBook` is a `@dataclass(slots=True)` whose fields `_levels: dict[tuple[int, int], int]` and `hash: int` are declared with `field(..., init=False)` (`default_factory=dict` for `_levels`), so `OrderBook()` takes no arguments and nothing can be passed in that bypasses `set_level`. `slots` turns a typo such as `book.hsah = ...` into an `AttributeError`. `hash` is a plain public attribute: an integer is immutable, so reading it cannot change the book, and an accidental overwrite shows up in the full recompute. `full_hash()` recomputes from the stored levels, starting from 0, and changes nothing. Name it for what it does: a name like `get_hash` would suggest a cheap read.
- **Read-only view.** Nothing else touches level storage: snapshot loading, diff apply, and ghost-level injection all go through `set_level`, and `_levels` is exposed only through a read-only `levels` property that returns `types.MappingProxyType(self._levels)`. The proxy does not copy the dictionary; the property has no setter, so `book.levels = ...` raises `AttributeError`, and writes through the proxy raise `TypeError`. `MappingProxyType` only blocks accidental writes through the public view. Python code can still mutate `_levels` directly, which is why the self-check and the M0 unit test exist.
- **No `await` inside `set_level`.** In asyncio, two statements with no `await` between them can't be interleaved. With real threads or the free-threaded build, this would need a lock. Snapshot copies and report reads happen between ticks, so they never see a half-updated book.
- **`OrderBook.apply` is the shared ledger.** `apply(diff)` calls `set_level` for each change in order and knows nothing about seqs, epochs or subscribers. The publisher calls it in `tick`; the subscriber wraps it in `_apply`, which adds the subscriber's own bookkeeping (§7). Keeping the book "prices only" lets both sides, snapshot loading and the M0 tests share one well-tested piece.

### Self-check

Every `checkpoint_interval` (100) seqs, each subscriber's book does a full recompute (`full_hash()`) and compares it with the running `hash`. A mismatch is counted as a book-integrity error, separate from a divergence from the publisher. It catches any code path that changed `_levels` without going through `set_level` (trap 14).

A full recompute of a 2,000-level book costs about 1 ms. From M3 on, the self-check is **staggered by subscriber**: subscriber `sub_id` runs it when `seq % checkpoint_interval == sub_id % checkpoint_interval`, so a subfleet process runs at most one recompute per tick, in the idle time between ticks (trap 15, §9 "M3: self-check stagger"). In M2, with one subscriber, it runs at `seq % checkpoint_interval == 0`.

### Publisher

- **Every tick sends a datagram**, even when the diff is empty, so ticks double as heartbeats.
- **Epoch** = the publisher's start time in nanoseconds (`time.time_ns()`). It only increases across restarts. Sequence numbers start again at 1 in each epoch. `(epoch, seq)` names one book state: "run X, after update N".
- **`seq` is the last seq sent.** It starts at 0, and `tick` increments it after applying the diff and before encoding, so the first datagram carries seq 1, and `Hello(epoch, seq)` and `snapshot_frame()` both describe the book as of exactly `seq`.
- **Snapshots** are copied synchronously between ticks, inside the publisher's event loop, so they always match an exact seq.
- **Zero-reserialization ring buffer (`pub.py`, M4).** Pack each tick's UDP Diff datagram once into immutable `bytes` and store that reference in a fixed-size circular array (`seq % ring_depth`), rather than raw diff objects or padded `bytearray` strides. Because `ResendResp` embeds raw self-delimiting Diff datagrams inside one outer TCP frame (§6), `ResendReq` responses stream those exact pre-packed bytes unchanged without re-encoding. After the ring wraps, slot `seq % ring_depth` holds a newer diff, so the lookup checks the seq stored with each slot and answers `GONE` when it does not match the requested seq.

### Divergence detection

- **Keep the hash out of the wire format.** Detecting divergence stays the checker's job.
- **Bucketed hash / IBLT (optional extension to M8).** Split each side into 32 price-range buckets, keep a running hash per bucket (updated the same way: `H_b = (H_b + h(new) - h(old)) & 0xFFFFFFFFFFFFFFFF`), and define the top hash as the combination of the 64 bucket hashes. Reports still carry only the 8-byte top hash. On a mismatch, the checker requests that subscriber's 64 bucket hashes and compares them with the publisher's, so the alert names the price range that differs ("bid levels 4,500–4,531") instead of just "book differs". Going further, a Merkle tree of buckets or an Invertible Bloom Lookup Table (IBLT) can narrow divergence to exact price levels without sending the full book. An IBLT fails to decode if the number of differing levels exceeds its capacity, so it must fall back to bucketed/Merkle comparison or a full snapshot diff when peeling fails. Bucket hashes and IBLTs from the publisher and a subscriber are compared only at the same seq; data from different seqs differ legitimately. Plain Bloom filters are not used on the hot path because false positives break exact-match verification.

### Parameters (`feed/config.py`)

`Config` is a `@dataclass(frozen=True, slots=True)` holding every number below, with these defaults. Tests build small configs from it. `Publisher` and every `Sub` take the **same** `Config` object, so values both sides depend on (such as `checkpoint_interval`) cannot drift apart.

**Units.** Every duration is an `int` in **nanoseconds**, and its field name ends in `_ns`, so a reader in another file knows the unit from the name alone. Nanoseconds match `time.time_ns()` and `time.monotonic_ns()` with no conversion, and keep every value an integer. Mixing units silently disables invariants: 2 s in seconds over 10 ms in milliseconds gives `2 / 10 = 0.2`, and `max_gap > 0.2` can never fail.

| Field | Default | Meaning / invariant |
|---|---|---|
| `tick_ns` | `10_000_000` (10 ms) | Tick interval. **Must be > 0** (checked first: the next check divides by it). 1 ms is a stretch goal in CPython |
| `cache_ttl_ns` | `2_000_000_000` (2 s) | Snapcache TTL |
| `max_gap` | `300` | **Must be > `cache_ttl_ns // tick_ns`** (200), or every cached snapshot leads to another snapshot request (trap 2). A plain field, not derived: tests must be able to build a config that breaks the rule. The default 300 = 1.5 × 200 is the headroom; the check is the rule |
| `ring_depth` | `10_000` | **Must be ≥ 2 × `max_gap`** |
| `retransmit_timeout_ns` | `50_000_000` (50 ms) | One retry, then snapshot |
| `snapshot_timeout_ns` | `500_000_000` (500 ms) | |
| `max_diff_entries` | `10` | **`27 + 17 × max_diff_entries` must be ≤ `MAX_DATAGRAM`** (1,200, imported from `wire.py`). The encoder also asserts this |
| `snapshot_cost_ns` | `20_000_000` (20 ms) | Artificial snapshot cost under `Semaphore(1)` (M5): one request at a time, like a real exchange snapshot server |
| `recovery_socket_buffer` | `4096` (bytes) | Used for `SO_SNDBUF`, `SO_RCVBUF` and the write-buffer high mark on the recovery path. **Their sum must be less than the snapshot size** (~34 KB) so a stuck client blocks `drain()`. Linux doubles the value you set; record what `getsockopt` reports |
| `recovery_writer_deadline_ns` | `250_000_000` (250 ms) | How long a stuck recovery client gets before it is cut off |
| `report_cadence` | `1` | A count of ticks, not a time: one report batch per subfleet every this many ticks |
| `checkpoint_interval` | `100` | A count of seqs. Publisher and subscriber record `checkpoints[seq] = book.hash` when `seq % checkpoint_interval == 0`; the self-check uses the same interval |
| `host` | `"127.0.0.1"` | |
| `control_port`, `snapshot_port` | `0` | `0` means "the OS picks a free port", which tests need. The retransmit server (M4) adds its own port field |

**Invariant checks.** `__post_init__` refuses to build a config that breaks a rule, so an invalid config can't exist at all. It checks, in this order: `tick_ns > 0`; `max_gap > cache_ttl_ns // tick_ns`; `ring_depth >= 2 * max_gap`; `27 + 17 * max_diff_entries <= MAX_DATAGRAM`. Every failure raises `ConfigError(ValueError)` with a message that names the broken rule and the value it got. One error type means a caller or test writes `except ConfigError` once and catches every bad config.

### Measured costs (CPython 3.14, WSL2, this host)

| Operation | Cost |
|---|---|
| `gen.next_diff()` | 3.9 µs |
| `book.apply(diff)` | 6.5 µs |
| `encode_diff` | 0.5 µs |
| one loopback `sendto` | 1.1 µs |
| `book.full_hash()` (2,000 levels) | ~1 ms |
| `tick` with 100 subscribers | ~120 µs, about 1.2% of the 10 ms budget |

`tick` needs no optimisation: 100 `sendto` syscalls at about 1 µs each set a floor near 100 µs in any Python, and the headline numbers are recovery times in milliseconds. The publisher's checkpoint stores the running `book.hash`; it never calls `full_hash()` in `tick`.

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

`sched_ns` is the time the tick **was scheduled** to fire, not when it actually ran. A stalled publisher therefore shows up in the latency numbers instead of being hidden (coordinated omission).

A 2,000-level `Snapshot` is `20 + 17 × 2000` = 34,020 bytes, under `MAX_FRAME`.

### What each message is for

| Message | From → to | When | What it means / what the receiver does |
|---|---|---|---|
| `Diff` | publisher → each subscriber (UDP) | every tick | "Update #`seq` of run #`epoch`: these levels changed." One tick's changes (1–10 levels). The subscriber applies it if `seq == expected`, buffers it if it is ahead, drops it if it is a duplicate (§7) |
| `Subscribe` | subscriber → publisher control server | once, right after connecting | "Send my diffs to this UDP port." Opens the control session |
| `Hello` | publisher → subscriber | in reply to `Subscribe` | "I am run #`epoch`; my latest seq is `head_seq`." Tells the subscriber where the stream is. If this session closes later, the publisher has died |
| `ResendReq` | subscriber → publisher retransmit server | a small gap is found (`advance()` step 4) | "Resend seqs `from`..`to` (inclusive) of epoch `epoch`." At most one outstanding per subscriber |
| `ResendResp` | publisher → subscriber | in reply to `ResendReq` | `OK` + the missing Diffs, byte-for-byte as they went out on UDP (straight from the ring); `GONE` = the ring has overwritten them; `WRONG_EPOCH` = the publisher restarted. `GONE` and `WRONG_EPOCH` carry `count = 0`. The subscriber adds OK diffs to `pending`; on GONE/WRONG_EPOCH it retries once, then asks for a snapshot |
| `SnapReq` | subscriber → snapcache (→ publisher) | at start, after a gap wider than MaxGap, or on a new epoch | "Send me the whole book, from epoch `min_epoch` or newer." `min_epoch` stops the cache serving a snapshot from a run the subscriber already knows is dead |
| `Snapshot` | publisher → snapcache → subscriber | in reply to `SnapReq` | The complete book at exactly (`epoch`, `seq`). The subscriber replaces its book with it and continues from `seq + 1`. Every level listed has `qty > 0`, and no `(side, price)` appears twice |
| `Report` | each subfleet → checker | every `report_cadence` ticks, one batch per subfleet | "Here is where each of my subscribers is." One entry per subscriber: `sub_id`, its `state` (INIT, SYNCING, LIVE, RECOVERING), the `epoch` and `seq` it has applied up to, and its book `hash` at that seq |
| `PubReport` | publisher → checker | every tick | The reference: the publisher's own book `hash` at (`epoch`, `seq`). The checker compares every subscriber's `hash` against this at the **same** seq. Equal means that copy is correct; different means it has diverged (M8 alert). It also gives time-to-consistent after a fault (§11) |
| `Cut` | snapcache or publisher recovery server → a client | just before forcibly closing a client that stopped reading (M7) | "You are too slow; I am hanging up." Not a normal goodbye. The client resyncs from INIT. `reason` codes are not defined yet; any `u8` decodes |

### Codec rules

- **Frame vs datagram.** `MAX_DATAGRAM = 1200` applies only to the UDP `Diff`. A TCP frame is `len:u32` + payload, and `1 <= len <= MAX_FRAME = 65_536`: big enough for the largest legitimate frame (a 300-diff `ResendResp` of 300 × 197 B ≈ 59 KB) while a corrupt `len` is rejected before any read. Because of this cap, the publisher must refuse a `ResendReq` wider than MaxGap.
- **Encoders return the whole frame; decoders take the payload.** Every TCP encoder returns `len` + payload. The reader (`net.read_frame`) reads the 4-byte length, checks it with `frame_length()`, reads exactly that many bytes, and hands only the payload (type + body) to the decoder.
- **Only `WireError` leaves a decoder.** Size is checked before unpacking: fixed-size messages need exactly their size; counted messages need at least their header, then exactly header + entries. `struct.error`, `IndexError` and enum `ValueError` never escape.
- **Enum codes:** `ResendStatus` OK = 0, GONE = 1, WRONG_EPOCH = 2. `SubState` INIT = 0, SYNCING = 1, LIVE = 2, RECOVERING = 3.
- `from`/`to` are named `first`/`last` in code (`from` is a Python keyword). `first > last` is rejected. `Subscribe` with `udp_port = 0` is rejected: nothing can receive datagrams on port 0.

---

## 7. Subscriber state machine

Write it as a **pure, synchronous function** (Sans-I/O), `step(sub, event) -> list[Action]`, with zero `await` expressions, no sockets, and no clock. All `await`s live in the outer asyncio I/O shell, so every state transition is atomic on single-threaded asyncio without locks.

"Pure" here means no I/O, no clock and no `await`: the same state and event always give the same result. It does **not** mean "never mutates". `step` changes `sub` and its book in place and returns only the actions. Returning a new state would copy a 2,000-level book on every datagram, about 100 copies a second for each of 25 books per process. Sans-I/O libraries such as `h11` mutate their state object in the same way.

### Types (`feed/sub.py`)

- **`Sub`**, `@dataclass(slots=True)`, **not frozen** (`step` changes it): `config: Config` (required, first), `epoch`, `highest_epoch`, `state: SubState = SubState.INIT`, `expected` (the next seq to apply), `pending: dict[int, DiffMsg]` (diffs that arrived early, keyed by seq), `book: OrderBook`, the counters `duplicates`, `unplanned_gaps`, `integrity_errors`, and `checkpoints: dict[int, int]`. Mutable defaults (`pending`, `book`, `checkpoints`) use `field(default_factory=...)`, so no two subscribers share one object. M4 adds `outstanding_resend` (at most one) and `retries`; M3 adds `sub_id`.
- **Events** (what happened to the subscriber) and **actions** (what the I/O shell must do now) are `@dataclass(frozen=True, slots=True)` classes: events `Start`, `GotDiff(msg: DiffMsg)`, `GotSnapshot(msg: SnapshotMsg)`, `SessionClosed`; action `SendSnapReq(min_epoch: int)`. Type aliases `type Event = Start | GotDiff | GotSnapshot | SessionClosed` and `type Action = SendSnapReq` make `step` fully typed and let `match` on the event be checked. M4 extends `Action` with `SendResendReq`.
- `_apply`, `_load_snapshot`, `advance` and `step` are **module-level functions that take `sub` first**, not methods. The `Subscriber` class is the I/O shell (§9 step 6): it owns a `Sub`, turns network input into events, calls `step`, and carries out the returned actions.

### Helpers

- **`_apply(sub, msg)`**: the one place a diff is applied. `sub.book.apply(msg.diff)`; then, if `msg.seq` is a checkpoint seq, the self-check (`book.full_hash()` vs `book.hash`; a mismatch adds 1 to `integrity_errors`) and `checkpoints[msg.seq] = book.hash`; then `expected += 1`. Precondition: `msg.seq == sub.expected`. It has exactly two callers, which both check that first: `step` (LIVE, in-order diff) and `advance` (draining `pending`).
- **`_load_snapshot(sub, msg)`**: builds a **new** `OrderBook`, fills it through `set_level` for each level in the snapshot, and makes it `sub.book`, so no level from the old book survives. Sets `epoch` from the snapshot, `highest_epoch = max(highest_epoch, epoch)`, and `expected = seq + 1`. Drops every pending seq ≤ the snapshot's seq, without deleting from the dict while iterating it (loop over a copy of the keys, or build a new dict). Does not change `state`.
- **`advance(sub)`**, called after anything is added to `pending` (also strictly synchronous, zero `await`):
  1. While `expected` is in `pending`: pop that diff and `_apply` it.
  2. If `pending` is empty, go to **LIVE**.
  3. Otherwise there is a hole. If `max(pending) - expected > MaxGap`, request a snapshot and go to **SYNCING**.
  4. Otherwise, if no resend is outstanding, request a resend of `[expected, min(pending) - 1]` and go to **RECOVERING**.

  In M2, any hole left after step 1 means a snapshot (`SendSnapReq`, SYNCING); M4 adds steps 3–4.

### Transitions

| State      | Event                                         | Action → next state                                                                                                                                                                    |
| ---------- | --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| INIT       | start                                         | `SnapReq(min_epoch = highest seen or 0)` → SYNCING                                                                                                                                     |
| SYNCING    | Diff                                          | add to `pending`                                                                                                                                                                       |
| SYNCING    | Snapshot (E, S)                               | if `pending` holds a diff with an epoch > E: discard the snapshot and request again with `min_epoch` set. Otherwise `_load_snapshot`, then `advance()` |
| LIVE       | Diff with a newer epoch                       | add to `pending`, `SnapReq(min_epoch = new)` → SYNCING                                                                                                                                 |
| LIVE       | seq < expected                                | duplicate → count it, drop it                                                                                                                                                          |
| LIVE       | seq == expected                               | `_apply` it                                                                                                                                                                            |
| LIVE       | seq > expected                                | add to `pending`, `advance()` (in M2: count an unplanned gap, `SendSnapReq` → SYNCING)                                                                                                 |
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
| M3 | Checker + per-tick reports; scale to 100 subscribers in about 4 subfleets; stagger the self-check by `sub_id` | Baseline run: every subscriber is consistent every tick. Save the baseline latency histogram. Unplanned gaps (any not caused by the dropper) = 0. No subfleet runs more than one full recompute per tick |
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

**Why M2 already needs a snapshot.** The generator fills 1,000 levels per side at startup, and the deep levels never change after that (§2). No `Diff` ever mentions them, so a subscriber that starts from an empty book and only applies diffs can never match. Only a `Snapshot` carries the whole book. (Letting the subscriber run its own `FeedGenerator` with the same seed only works if it joins at seq 0, and it ties the subscriber to the generator; rejected.) M2's snapshot server is the minimum: no `Semaphore(1)`, no snapshot cost and no cache. M5 adds the cost and M6 the cache.

**One run, step by step:**

1. **Publisher starts.** It builds `Config` (which checks the invariants), sets `epoch = time.time_ns()`, seeds its book from the generator, sets `seq = 0`, opens the control and snapshot servers, and starts the tick loop. It ticks even with no subscribers.
2. **Subscriber opens its UDP socket** on port 0, so the OS picks a free port, and reads back which port it got.
3. **Subscriber connects to the control server** and sends `Subscribe(udp_port)`. The publisher adds `(host, udp_port)` to its send list and answers `Hello(epoch, head_seq)`. Diffs start arriving from the next tick.
4. **`step(Start)`** returns `SendSnapReq` and moves the subscriber to SYNCING. Diffs that arrive while it waits are kept in `pending`.
5. **The snapshot server** reads the `SnapReq`, copies the book with its `(epoch, seq)` with no `await` in between, sends the `Snapshot` and closes the connection.
6. **`step(GotSnapshot)`** loads the snapshot (`expected = S + 1`, pending ≤ S dropped), then `advance` applies the rest of `pending` in order. Pending is now empty → LIVE.
7. **LIVE:** each `Diff` with `seq == expected` is applied. One run is thousands of repeats of this step.

**Why Subscribe comes before SnapReq.** The publisher answers `Hello` at `head_seq` H, and every diff after H goes to the new address. The snapshot is taken later, at some S ≥ H, so every diff from S + 1 on is either in `pending` already or on its way. Ask for the snapshot first and the diffs sent between the snapshot and the `Subscribe` reach no one: a hole that M2 cannot fill.

**Build order.** Steps 1–4 are pure code with no sockets; steps 5–7 are the socket half. Run the tests after each step.

**Step 1: `feed/config.py`: `Config`, `ConfigError`.** One place for every number in §5, so no magic numbers hide in `pub.py`, and a config that would loop forever (trap 2) can't be built. Fields, defaults, units and invariant order: §5 "Parameters".

**Step 2: `feed/net.py`: `async read_frame(reader: asyncio.StreamReader) -> bytes`.** Every TCP message on both sides arrives through this one function, so the framing rule from M1 lives in one place: `readexactly(FRAME_LENGTH.size)` → `frame_length(header)` → `readexactly(length)` → return the payload for a decoder.
- `readexactly`, not `read`: TCP is a byte stream, so a 4-byte header can arrive in pieces; `read(4)` returns whatever has arrived (possibly 2 bytes), while `readexactly(4)` waits for all 4. Message boundaries come from the length prefix, not from the read call.
- A bad length raises `WireError` before any payload is read.
- A connection closed mid-frame raises `asyncio.IncompleteReadError`. Let it propagate: half a frame is useless, and the error is the "peer hung up" signal that `handle_control` (subscriber left) and the subscriber (publisher died) act on. Don't name a local variable `frame_length`: assigning to that name anywhere in the function makes it local everywhere in the function, and the call to the imported function fails with `UnboundLocalError`.

**Step 3: `feed/pub.py`, pure part.**

| Name | What it is for |
|---|---|
| `Publisher(config: Config, seed_id: int)` | Holds the publisher's state: `config`; `epoch = time.time_ns()`; `seq = 0` (last seq sent); `gen = FeedGenerator(seed_id)`; `book`, seeded in `__init__` with `gen.seed_book(book)` so it holds 2,000 levels before the first tick; `subscribers: set[tuple[str, int]]` (each subscriber's `(host, udp_port)`; a set, because addresses are added and removed and must never get two sends); `transport: asyncio.DatagramTransport | None` (`None` until `start()`); `missed_ticks: int`; `checkpoints: dict[int, int]` (seq → hash). `seed_id` is a parameter so a test can build `FeedGenerator(seed_id)` with the same value side by side |
| `tick(sched_ns: int) -> None` | One tick, synchronous: `gen.next_diff()` → `book.apply` → `seq += 1` → `encode_diff(epoch, seq, sched_ns, diff)` → `transport.sendto` to every address → if `seq % checkpoint_interval == 0`, `checkpoints[seq] = book.hash`. Raises `RuntimeError` if `transport` is `None`: a tick before `start()` is a bug, not a case to skip. Zero subscribers is a normal case: the send loop runs zero times. No `await` inside, so a snapshot can never see half a tick |
| `snapshot_frame() -> bytes` | `encode_snapshot(epoch, seq, book.levels)`: the whole book as one frame. A separate method so tests can call it without a socket |

**Step 4: `feed/sub.py`, pure part.** `Sub`, the events, the action, `_apply`, `_load_snapshot`, `advance` and `step`, as specified in §7. M2's part of `step`:
- INIT + `Start` → `[SendSnapReq(highest_epoch)]`, SYNCING.
- SYNCING + `GotDiff` → store in `pending`, apply nothing.
- SYNCING + `GotSnapshot` → `_load_snapshot`, then `advance`.
- LIVE + `GotDiff`: seq < expected → `duplicates += 1`, drop; seq == expected → `_apply`; seq > expected → `unplanned_gaps += 1`, store it, `SendSnapReq`, SYNCING.
- Any + `SessionClosed` → INIT.

**Step 5: `feed/pub.py` with sockets.**

| Name | What it is for |
|---|---|
| `Publisher.start()` | Opens the UDP sending endpoint (`loop.create_datagram_endpoint`) into `transport`, and both TCP servers (`asyncio.start_server`). With port 0, read the real port back from `server.sockets[0].getsockname()[1]` |
| `Publisher.run(stop: asyncio.Event)` | The tick loop. Tick `k` is due at `start + k × tick_ns` on the monotonic clock, and `sched_ns = start_wall_ns + k × tick_ns` (§6, §11). Sleeping a fixed interval each time would add every oversleep and every tick's own run time to the schedule, so the feed would slowly fall behind. A tick that runs one interval or more late still runs (no seq is ever skipped) and adds 1 to `missed_ticks` |
| `Publisher.handle_control(reader, writer)` | Reads `Subscribe`, adds `(peer host, udp_port)` to `subscribers` (peer host from `writer.get_extra_info("peername")`), and writes `Hello(epoch, seq)` with no `await` between those two steps, so `head_seq` is exactly the last seq the subscriber will not receive. It then waits for the connection to close (`await reader.read()` returns `b""`) and removes the address. While the session is open, each side knows the other is alive |
| `Publisher.handle_snapshot(reader, writer)` | Reads `SnapReq`, writes `snapshot_frame()`, drains, closes. M2 ignores `min_epoch`, since only one epoch exists until M5 |

**Step 6: `feed/sub.py`, I/O shell.** The only subscriber code that touches sockets: it turns network events into `step` events and carries out the actions `step` returns.

| Name | What it is for |
|---|---|
| `DiffProtocol(asyncio.DatagramProtocol)` | `datagram_received` decodes the datagram (on a `WireError`, count it and drop it), calls `step(GotDiff)` and passes the actions to the shell. The callback is synchronous, so each `step` runs whole |
| `Subscriber.run(stop)` | Binds UDP, sends `Subscribe`, reads `Hello`, feeds `Start`, then waits until the control session closes or `stop` is set (`asyncio.wait(..., return_when=FIRST_COMPLETED)`), and feeds `SessionClosed` |
| `Subscriber.fetch_snapshot(min_epoch)` | Started as a task when `step` returns `SendSnapReq`, because the synchronous UDP callback can't `await`. Keep a reference to the task (an unreferenced task can be garbage-collected mid-run). It connects to the snapshot server, sends `SnapReq`, reads and decodes the `Snapshot`, then feeds `GotSnapshot` |

**Step 7: `tests/test_m2_loopback.py`.** The done-when. See below.

**Step 8: green.** `pytest`, `ruff check .`, `mypy --strict feed/`. Update the M2 row in `ARCHITECTURE.md`.

**How "hashes match for 60 s" is checked before the checker exists (M3).** Both sides record `checkpoints[seq] = book.hash` at every `checkpoint_interval` seqs. The loopback test runs one publisher and one subscriber in one event loop over real `127.0.0.1` sockets for `M2_SECONDS` (default 2; set it to 60 for the proof). It then stops the tick loop, waits until the subscriber has applied the last seq, and asserts:

- the final hashes are equal, and so is every checkpoint seq both sides recorded;
- the subscriber is LIVE, with `unplanned_gaps == 0` and `integrity_errors == 0`.

It also prints `missed_ticks`. Put the 60 s run's final seq and `missed_ticks` in the commit message.

**Out of scope for M2:** the ring and retransmit (M4), the dropper (M4), epochs changing and `min_epoch` (M5), the snapshot cost and `Semaphore` (M5), the cache (M6), `Report`/`PubReport` and the checker (M3), the self-check stagger (M3), and the `cmd/` entry points and subfleet processes (M3).

### M3: self-check stagger

With about 25 subscribers per subfleet process, all checkpointing at `seq % 100 == 0`, every book in the process runs `full_hash()` (~1 ms each) on the same tick: about 25 ms of blocking, longer than one 10 ms tick, every 100 ticks. Every subscriber in that process falls more than two ticks behind, which shows up in time-to-consistent like a GC pause.

**Rule:** `Sub` gets a `sub_id` (assigned by its subfleet). `_apply` runs the full self-check when `seq % checkpoint_interval == sub_id % checkpoint_interval`, so at most one ~1 ms recompute runs per process per tick, in the ~9 ms of idle time between ticks. Every book is still fully verified every `checkpoint_interval` seqs.

**Checkpoints stay at `seq % checkpoint_interval == 0`.** They only store `book.hash` (cheap), and the publisher and subscriber must record the same seqs.

**Where it changes:** `sub.py` (`sub_id` field, the self-check condition in `_apply`) and the subfleet that assigns ids. `pub.py` is unchanged.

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
  - **Per-message apply time**: from datagram decoded to book updated, using `time.perf_counter_ns()`. Time **`book.apply` only**. The self-check runs on exactly 1 message in `checkpoint_interval` (1%), so if it were inside the timed region it would *be* the p99 (~1 ms against ~6.5 µs), and the average would hide it. Report the self-check's cost separately, as a deliberate integrity cost.
  - **Time-to-consistent**: across processes, using `time.time_ns()` on one host, so one kernel clock.
- **Distributions, not averages**: p50, p99, p99.9, max, and N. Write your own log-linear histogram.
- **Tick loop**: sleep until `start + k × tick_ns`. Count the ticks you miss.
- **Unplanned loss**: count gaps the dropper didn't cause (real kernel drops) and report them separately.
- **Say the machine**: CPU model, cores, kernel, CPython version, uvloop yes or no, free-threaded or not, date, WSL2 or not, and the socket buffer sizes `getsockopt` actually returned. Pick one host and never mix numbers from different hosts.
- Log garbage-collection pauses through `gc.callbacks`, and record whether you used `gc.freeze()`.

---

## 12. Traps

1. **The built-in** `hash()` **is randomized for each process.** Use `blake2b`.
2. **TTL, MaxGap, and ring depth are linked.** A snapshot up to TTL old leaves a gap of up to TTL / tick diffs. If MaxGap is below that, the subscriber asks for another snapshot. If the ring is shallower than MaxGap, the resend comes back GONE and the subscriber again asks for a snapshot. Both are loops, so `Config` refuses to build rather than let you find them in the data.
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
14. **A running hash is only as good as its choke point.** If any code path changes a level without going through `set_level`, the hash describes the old book and the checker sees a match on a wrong book. Order doesn't matter (hash first or level first fails the same way); funnelling every change through one method does. `MappingProxyType` blocks accidental external writes through the public view, while the M0 test and the self-check catch any direct bypass on `_levels`.
15. **Synchronized self-checks stall a process.** 25 books running a ~1 ms full recompute on the same tick block one event loop for ~25 ms, more than a tick. Stagger them by `sub_id` (§9 "M3: self-check stagger").
16. **Mixed time units silently disable invariants.** A TTL in seconds over a tick in milliseconds turns `max_gap > TTL / tick` into `max_gap > 0.2`. Every duration is integer nanoseconds with an `_ns` name (§5 "Parameters").

---

## 13. Writeup outline (one page plus figures)

1. **Setup**: host, configuration table with the invariants, date, N, runtime details, actual socket buffer sizes.
2. **For each scenario**: what broke (with the number from the broken version), why, the fix, and the recovery time as a distribution. One plot each.
3. **Per-message apply time**, in its own section and labelled as a different boundary. The self-check's cost is reported next to it, not inside it.
4. **Threats to validity**: single host, unicast instead of multicast, injected loss, artificial snapshot cost, small recovery-socket buffers, WSL2 or burstable CPU, CPython.
5. **The three sentences**, all from the same run:
   - *Jane Street*: Lossy UDP fan-out with retransmit from the process that still has the message. In a restart storm of 100 clients, the snapcache let 1 request reach the publisher. The alert watches the book hash, not the process.
   - *Jump*: On `<machine>`, one stuck consumer on the reliable snapshot path. With a serial broadcast, the healthy 99's time-to-consistent p99 was X; with per-client writers and a cut it was X′, against Y with no stuck client. On the UDP stream, a stuck reader can't slow the sender, so the live p99 is shown only as a control.
   - *Citadel Securities*: Time-to-consistent-book after a gap was p99 Z ms on `<host>`, `<date>`, with a stated floor of 1–2 ticks. Per-message apply time is W µs, which is a separate boundary.

**If asked "why Python":** the claims are about protocol behaviour: recovery time, request merging, and isolating a slow consumer. CPython makes absolute latency worse, but it doesn't change those results. Per-message time stays labelled as Python-on-this-host.

---

## 14. Tests that stay green

- **Unit**: book (incremental vs full hash, same-seed determinism, different-seed divergence, read-only view `TypeError`, a test that fails if anything other than `set_level` writes `_levels`, and out-of-range side, price and quantity leaving the book unchanged), generator (every diff has 1–10 distinct levels within distances 1 to `top`), codecs, histogram.
- **Config**: the defaults build; each broken invariant (`tick_ns` 0 and negative, `max_gap` at the limit, `ring_depth` one below `2 × max_gap`, `max_diff_entries` one over the datagram limit) raises `ConfigError` whose message names the rule. Test each rule at its exact boundary, and the value just inside it must build.
- **`net`**: `read_frame` on a `StreamReader` fed one frame returns its payload; a bad length raises `WireError` before the payload is read; a connection closed mid-frame raises `asyncio.IncompleteReadError`.
- **Publisher, fake transport** (any object with `sendto(data, addr)` that records calls; no sockets): seq goes 1, 2, 3; every datagram decodes with the right epoch, seq and `sched_ns`; replaying the decoded diffs onto a reference book seeded by a same-seed generator (`seed_book` first) gives `pub.book.hash`; one datagram per subscriber per tick; zero subscribers still ticks; checkpoints hold exactly the multiples of `checkpoint_interval`, each with the right hash; `tick` without a transport raises `RuntimeError`; `snapshot_frame()` decodes to `pub.book.levels` at `pub.seq`.
- **Subscriber, scripted `step`** (no sockets): `Start` → one `SendSnapReq(0)` and SYNCING; diffs in SYNCING are stored, not applied; snapshot at S with pending S−1 … S+3 → `expected == S + 4`, LIVE, and the hash equals a book that applied the same diffs; a level missing from the snapshot does not survive the load; a LIVE duplicate is dropped and counted; a LIVE gap → `unplanned_gaps == 1`, `SendSnapReq`, SYNCING; `SessionClosed` → INIT; a level written straight into `_levels` is caught by the self-check.
- **Hypothesis property tests**: decoders, plus random event streams fed to `step()`. **Property:** with any interleaving of drop, reorder, dup, and resend, a subscriber that reaches LIVE has a hash equal to the publisher's at that seq.
- **Scripted state-machine cases** (M4+): gap, dup, reorder that fills a hole, resend after the hole was already filled, epoch change during RECOVERING, GONE, timeout, snapshot older than the buffered epoch, control session lost during SYNCING.
- **Cache**: merging of simultaneous requests, invalidation on session loss, `min_epoch` floor, broadcast with one stuck client.
- **Integration over loopback**: M2's one publisher + one subscriber (`tests/test_m2_loopback.py`); later one publisher + 3 subscribers + cache.
- A harness smoke run (N = 1) before each commit.
- `mypy --strict` or strict `pyright`; `@dataclass(slots=True)` for messages and state.

**Async tests.** The repo has no `pytest-asyncio`. An async test is a plain `def` that calls `asyncio.run(main())`, and everything asyncio-related (`StreamReader`, servers, connections) is created **inside** `main`. On CPython 3.14, `asyncio.StreamReader()` created outside a running loop raises `RuntimeError: There is no current event loop`.
