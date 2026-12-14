# Architecture overview

Start here. This file is the map: what the system is, how one run flows, what is built, and where each milestone stands.

- **Rules and exact layouts** (wire bytes, config fields, the state machine, traps, measurement rules): [GUIDE.md](GUIDE.md).
- **Building a milestone:** its sheet in [milestones/](milestones/). Each sheet holds why it matters, the steps, the tests, the done-when, its open questions and, once done, its result.
- **History:** git.

## The story in five lines

1. A publisher changes its order book every 10 ms and sends each change as one numbered UDP datagram.
2. UDP loses, reorders and duplicates datagrams, so each subscriber's copy of the book can silently go wrong.
3. Each subscriber notices holes in the numbering and repairs them: small holes by asking for just the missing datagrams again (**resend**), big holes by fetching the whole book (**snapshot**).
4. A checker compares every copy's hash against the publisher's to prove each copy is correct, and measures how long recovery takes.
5. For each failure you build the broken version, measure it, fix it, and measure again. The difference is the result.

## One run, as a picture

```
publisher (every 10 ms)                       subscriber
───────────────────────                       ──────────
next diff → apply to own book → seq += 1
encode once → keep in ring → UDP ───────────► DiffProtocol → step(GotDiff)
                                                in order?  apply
                                                ahead?     keep in pending, ask to repair
control server  ◄── TCP: Subscribe / Hello ─── run() (held open: "I'm alive")
snapshot server ◄── TCP: SnapReq / Snapshot ── fetch_snapshot (join, or a wide hole)
retransmit srv  ◄── TCP: ResendReq / Resp ──── fetch_resend (a small hole)   [M4]
         │                                          │
         └─────── PubReport ──► checker ◄── Report ─┘                         [M3]
```

## Milestones

Build order: M0, M1, M2, **M4 before M3**, then M5 to M10. Why, and the "broken version first" rule: [GUIDE.md §9](GUIDE.md#9-milestones).

| # | Sheet | Builds | Status |
|---|---|---|---|
| M0 | [Order book, generator and incremental hash](milestones/M0.md) | `book`: generator, apply, incremental hash | done |
| M1 | [Wire codecs](milestones/M1.md) | `wire` codecs | done |
| M2 | [Publisher and one subscriber over loopback](milestones/M2.md) | Publisher + 1 subscriber: control session + UDP stream, no faults | done |
| M4 | [Loss recovery by retransmit](milestones/M4.md) | Dropper (drop / reorder / dup), ring, retransmit, RECOVERING | **in progress** |
| M3 | [Checker, reports and 100 subscribers](milestones/M3.md) | Checker + per-tick reports; 100 subscribers in about 4 subfleets; stagger the self-check by `sub_id` |  |
| M5 | [Snapshots, epochs and a restart, without the cache](milestones/M5.md) | Snapshot cost, epoch, MaxGap; publisher kill/restart **without the cache** |  |
| M6 | [The snapshot cache](milestones/M6.md) | `snapcache` with session-based invalidation |  |
| M7 | [A slow reader on the recovery path](milestones/M7.md) | Slow reader on the recovery path, broken then fixed |  |
| M8 | [Divergence alert](milestones/M8.md) | Divergence alert |  |
| M9 | [Harness](milestones/M9.md) | Harness: every scenario × N = 30, raw CSV per run |  |
| M10 | [Writeup](milestones/M10.md) | Writeup |  |

Rough pace: one milestone every 2–4 evenings, so about 4–5 weeks part-time.

## How the built system works (M0–M2)

This is the system as it stands. Read it to explain your own code.


**One run, step by step.**

1. **Publisher starts.** `Config` checks its invariants. `Publisher.__init__` sets `epoch = time.time_ns()`, seeds its book (2,000 levels) and sets `seq = 0`. `start()` opens the UDP sender and the control and snapshot servers. `run(stop)` starts ticking, even with no subscribers.
2. **Subscriber opens its UDP socket** on port 0 and reads back the port the OS picked.
3. **It dials the control server** and sends `Subscribe(udp_port)`. The publisher adds `(peer host, udp_port)` to `subscribers` and answers `Hello(epoch, seq)` with no `await` in between. Diffs start arriving from the next tick.
4. **`step(Start)`** returns `SendSnapReq` and moves to SYNCING. Diffs arriving meanwhile go to `pending`.
5. **The snapshot server** reads `SnapReq`, encodes the book with its `(epoch, seq)` with no `await` in between, sends it and closes.
6. **`step(GotSnapshot)`** loads it (`expected = S + 1`, pending ≤ S dropped), then `advance` applies the rest of `pending` in order. Pending is empty → LIVE.
7. **LIVE:** each `Diff` with `seq == expected` is applied. A run is thousands of repeats of this step.

**Why M2 already needs a snapshot.** The deep levels never change after startup, so no `Diff` ever mentions them. A subscriber that starts from an empty book and only applies diffs can never match. Only a `Snapshot` carries the whole book.

**Why Subscribe comes before SnapReq.** `Hello` is sent at `head_seq` H, and every diff after H goes to the new address. The snapshot is taken later, at some S ≥ H, so every diff from S + 1 on is in `pending` already or on its way. Snapshot first, and the diffs between the snapshot and the `Subscribe` reach no one.

**File by file.**

| File | Name | What it is for |
|---|---|---|
| `config.py` | `Config`, `ConfigError` | Every number in one frozen object, checked at construction (§5 "Parameters") |
| `book.py` | `OrderBook.set_level`, `apply`, `hash`, `full_hash`, `levels` | The book and its running hash; one choke point for every change (§5 "Book") |
| `gen.py` | `FeedGenerator.seed_book`, `next_diff` | Seeded synthetic market (§2) |
| `wire.py` | `encode_*` / `decode_*` | Every message's bytes (§6) |
| `net.py` | `read_frame(reader)` | The one TCP frame reader: `readexactly` the 4-byte length, check it, `readexactly` the payload. TCP is a byte stream, so `read(4)` could return 2 bytes; `readexactly` waits for all. A connection closed mid-frame raises `IncompleteReadError`, the "peer hung up" signal |
| `pub.py` | `Publisher.__init__` | State: `config`, `epoch`, `seq`, `gen`, `book`, `subscribers: set[(host, udp_port)]`, `transport`, `control_server`, `snapshot_server`, `missed_ticks`, `checkpoints` |
| | `tick(sched_ns)` | One tick, synchronous: next diff → apply → `seq += 1` → encode once → `sendto` every subscriber → checkpoint `book.hash` at multiples of `checkpoint_interval`. Raises `RuntimeError` before `start()`. No `await`, so a snapshot never sees half a tick |
| | `snapshot_frame()` | The whole book as one frame, testable without sockets |
| | `start()` | Opens the UDP sender (`create_datagram_endpoint` with the do-nothing `DatagramProtocol`, port 0: nobody dials it) and the two TCP servers (`start_server(handler, host, port)`) |
| | `run(stop)` | Drift-free tick loop. Tick `k` is due at `start_mono + k × tick_ns` on the monotonic clock (waiting) and labelled `start_wall + k × tick_ns` on the wall clock (`sched_ns`). Subtract only values from the same clock. Always `await asyncio.sleep(...)`, even when late, so handlers get a turn. Late by ≥ one tick → `missed_ticks += 1`; the tick still runs. Checks `stop` after waking so no tick fires after stop |
| | `handle_control` | Reads `Subscribe`, adds the address, writes `Hello`, then holds the line with `await reader.read()` until the subscriber hangs up; `finally` removes the address |
| | `handle_snapshot` | Reads `SnapReq`, writes `snapshot_frame()`, drains, closes. Expected client errors are caught quietly at this top level |
| `sub.py` | `Sub`, events, actions, `_apply`, `_load_snapshot`, `advance`, `step` | The brain (§7): pure, synchronous, testable with scripted events |
| | `Subscriber` | The body: owns a `Sub`; `transport`, `tasks` (strong references to background tasks, removed by `add_done_callback(tasks.discard)`), `wire_errors` |
| | `run(stop)` | Opens the UDP ear (`lambda: DiffProtocol(self)`: the factory must take no arguments), reads its port from `get_extra_info("sockname")`, dials control, `Subscribe` → `Hello` → `step(Start)`, then `asyncio.wait` on "publisher hung up" vs "stop", cancels the loser, feeds `SessionClosed`. One `try`/`finally` per resource, so a failed dial still closes the UDP socket |
| | `fetch_snapshot(min_epoch)` | One TCP call: dial, `SnapReq`, `read_frame` → `decode_snapshot`, close, then `step(GotSnapshot)` outside the `try` |
| | `on_datagram(data)` | Decode (only this line in the `try`; `WireError` → `wire_errors += 1`), then `step(GotDiff)` → `_execute` |
| | `_execute(actions)` | The only place actions are carried out: a loop with `match` per action, `assert_never` for the rest |
| | `DiffProtocol` | The ear: `datagram_received` forwards the bytes to `on_datagram`, nothing else |
| `tests/` | `test_m2_loopback.py` | The 60 s proof (`M2_SECONDS`, default 2), plus a failed dial closing the UDP socket and a garbage datagram being counted |

## Glossary

| Word | Meaning |
|---|---|
| tick | One publisher step, every `tick_ns` (10 ms): one diff, one datagram |
| diff | The levels that changed in one tick, as absolute values (`qty = 0` deletes) |
| seq | Update number within a run. Starts at 1. The publisher's `seq` is the last one sent |
| epoch | Run id: the publisher's start time in ns. A restart gives a bigger epoch and restarts seq at 1. `(epoch, seq)` names one exact book state |
| `sched_ns` | Wall-clock time the tick was **scheduled** for, carried in every datagram, so a stall shows up in latency instead of hiding |
| `expected` | The next seq the subscriber needs |
| `pending` | Diffs that arrived ahead of `expected`, kept by seq until the hole before them is filled |
| hole / gap | Missing seqs between `expected` and what has arrived |
| duplicate | A diff with `seq < expected`: already applied, dropped and counted |
| snapshot | The whole book at one `(epoch, seq)`, about 34 KB |
| resend | The publisher sends specific old datagrams again, byte for byte, from its ring |
| ring | The publisher's memory of the last `ring_depth` datagrams it sent |
| MaxGap | `max_gap`: holes wider than this go to a snapshot, narrower ones to a resend |
| book hash | Running 64-bit hash of every level. Same book, same hash, however it was built |
| checkpoint | `checkpoints[seq] = book.hash` every `checkpoint_interval` seqs, on both sides, so two books can be compared without the checker |
| self-check | A full recompute of the hash compared with the running one: catches code that changed the book behind `set_level`'s back |
| states | INIT (not started) → SYNCING (waiting for a snapshot) → LIVE (in order) ⇄ RECOVERING (waiting for a resend) |
| brain / body | `Sub` + `step` decide (pure, no I/O); `Subscriber` hears and acts (sockets). Sans-I/O |
| time-to-consistent | From the fault to the first moment the subscriber's hash equals the publisher's at the same seq (§11) |
| broken baseline | The version without the fix, measured first. For loss: "every hole → snapshot", which is exactly M2's behaviour, kept behind `resend_enabled = False` |
