# Architecture: open questions and status

[GUIDE.md](GUIDE.md) is the spec and holds every settled decision. This file lists only what is still undecided, each with the milestone that must settle it, plus where each milestone stands. When a question is settled, move the rule into the guide and delete the row here.

## Open questions

| Question | What must be decided | Settle by |
|---|---|---|
| `pending` key across epochs | `Sub.pending` is keyed by seq alone (`dict[int, DiffMsg]`); each `DiffMsg` carries its epoch. Once epochs change (M5), a diff from the new epoch can share a seq with a buffered diff from the old one. Decide between keying by `(epoch, seq)` and clearing `pending` whenever the subscriber adopts a new epoch | Start of M5 |
| Bucketed top hash | How the 64 bucket hashes combine into the reported hash. Summing them mod 2^64 makes the top hash equal the M0 hash `H`; any other combination changes the reported value | Start of M8 bucket work |

## Milestone status

| Milestone | Status (2026-12-15) |
|---|---|
| M0 | **Done.** `feed/book.py` and `feed/gen.py`; 24 tests pass (`tests/test_book.py`, `tests/test_gen.py`), with the 100k-diff test at 3.27 s; `mypy --strict` and `ruff check .` are clean |
| M1 | **Done.** `feed/wire.py` encodes and decodes all 10 GUIDE §6 messages. UDP `Diff`: encode rejects datagrams over 1,200 bytes. TCP: every encoder returns a full frame (`len:u32` + payload, `len` ≤ `MAX_FRAME` = 65,536, sized for a 300-diff `ResendResp` ≈ 59 KB); `frame_length` validates the 4-byte prefix; decoders take the payload only. `ResendResp` carries ring bytes unchanged and its decoder walks each self-delimiting Diff, then checks the cursor lands on the frame end. Every decoder raises only `WireError` (truncated, oversized, trailing bytes, wrong count, wrong type, bad side/state/status, negative price/qty, `first > last`, duplicate snapshot level, non-OK status with diffs). 166 tests in `tests/test_wire.py` and `tests/test_wire_tcp.py`, including 18 Hypothesis properties (round trip, random bytes, one-byte corruption) at 100 examples each. Diff measured on the generator stream (CPython 3.14, WSL2): encode ~0.4 µs, decode ~1.7 µs per datagram; `LevelChange`, `Diff` and `DiffMsg` stay frozen (un-freezing measured 1.1 µs, kept GUIDE §5 as is). `mypy --strict` and `ruff check .` are clean |
| M2 | **Done.** `feed/config.py`, `feed/net.py`, `feed/pub.py` (pure `tick` plus sockets: `start` opens the UDP sender and the control and snapshot TCP servers; `run` is a drift-free tick loop on the monotonic clock that counts `missed_ticks`) and `feed/sub.py` (sans-I/O `step` plus the I/O shell: `Subscriber.run`, `fetch_snapshot`, `DiffProtocol`). Proof: `tests/test_m2_loopback.py` with `M2_SECONDS=60` ran one publisher and one subscriber over real 127.0.0.1 sockets to final seq 6,000 with `missed_ticks` 0; final hash and every shared checkpoint match, the subscriber is LIVE with 0 unplanned gaps, 0 integrity errors and 0 wire errors. 219 tests pass; `mypy --strict feed/` and `ruff check .` are clean. Measured: `tick` ≈ 120 µs with 100 subscribers, about 1.2% of the 10 ms budget (GUIDE §5 "Measured costs") |
| M3 | Not started. Includes the self-check stagger by `sub_id` (GUIDE §9 "M3: self-check stagger") |
| M4 to M10 | Not started |
