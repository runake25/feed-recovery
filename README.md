# Feed recovery

A toy market-data feed, built to the spec in [GUIDE.md](GUIDE.md): unicast UDP diffs, TCP retransmit, a snapshot cache, and a checker. **Work in progress**: the book, wire codecs and publisher core are built and tested; the network layer and recovery paths are being built now.

## Status (2026-12-10)

| Milestone | Status |
|---|---|
| M0: order book with incremental hash, seeded generator | Done |
| M1: wire codecs for all 10 messages (UDP datagram, TCP frames) | Done |
| M2: publisher + 1 subscriber over loopback | In progress: config, frame reader and publisher tick logic done and tested; subscriber state machine and sockets in progress |
| M3 to M10: checker, retransmit, snapshots and epochs, snapshot cache, slow-reader isolation, divergence alert, harness, writeup | Not started |

208 tests pass (`uv run pytest`), including Hypothesis property tests on every decoder; `ruff check .` and `mypy --strict feed/` are clean. Overview and milestone index: [ARCHITECTURE.md](ARCHITECTURE.md); one sheet per milestone in [milestones/](milestones/).

## Out of scope

- Matching engine, message bus or broker, chaos framework, ITCH parser
- Multicast, multiple hosts, publisher failover, persistence, TLS or auth
- Any link to the crypto dashboard, any UI, Docker or k8s
- A second language

## Design notes and CPython trade-offs

**Incremental book hash with one choke point (`book.py`, built).** Rather than hashing the diff stream, which would make a snapshot-loaded book and a diff-replayed book hash differently, the order book keeps a 64-bit modular sum of blake2b digests over its active `(side, price, qty)` levels. Every mutation goes through `set_level()`, and external readers get a read-only `MappingProxyType`. Tests check the running hash against a full recompute after each of 100,000 seeded diffs. Snapshot loading (M2) and ghost-level fault injection (M8) will go through the same `set_level()`.

**Sans-I/O subscriber state machine (`sub.py`, in progress).** All protocol logic (gap detection, the pending buffer, epoch checks and recovery transitions) is designed as a pure, synchronous `step(sub, event) -> list[Action]` with no sockets, clock or `await`. CPython asyncio never preempts between `await` points, so keeping `step()` and `set_level()` free of `await` makes every transition atomic without locks, and lets Hypothesis drive `step()` with random event streams. The state types and `_apply` are written; `_load_snapshot`, `advance`, `step` and their tests are next.

**Zero-reserialization ring buffer (`pub.py`, planned for M4).** The publisher will pack each tick's UDP datagram once into immutable `bytes` and keep that reference in a fixed-size circular buffer (`seq % ring_depth`). Because `ResendResp` embeds raw, self-delimiting Diff datagrams in one TCP frame, retransmit responses can send the stored bytes unchanged, with no re-encoding. The wire codec for this is built and tested (M1); the ring and the retransmit server are not.
