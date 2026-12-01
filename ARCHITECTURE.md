# Architecture: open questions and status

[GUIDE.md](GUIDE.md) (v2.3) is the spec and holds every settled decision. This file lists only what is still undecided, each with the milestone that must settle it, plus where each milestone stands. When a question is settled, move the rule into the guide and delete the row here.

## Open questions

| Question | What must be decided | Settle by |
|---|---|---|
| Self-check scheduling | Guide §5 says every book does a full recompute every 100 ticks. Measured on 2026-11-30: one recompute of a 2,000-level book takes about 1.08 ms, so 25 books recomputing on the same tick take about 27 ms, against a 10 ms tick. Staggering (subscriber `i` checks when `tick % 100 == i % 100`) keeps the same per-book cadence with at most one recompute per tick | Start of M3 |
| Pure `step` and the book | Does `advance` mutate the book held in subscriber state, or return apply actions for the shell to run? This decides what "pure" means for `step` in guide §7 | Start of M4 |
| Bucketed top hash | How the 64 bucket hashes combine into the reported hash. Summing them mod 2^64 makes the top hash equal the M0 hash `H`; any other combination changes the reported value | Start of M8 bucket work |

## Milestone status

| Milestone | Status (2026-12-01) |
|---|---|
| M0 | **Done.** `feed/book.py` and `feed/gen.py`; 24 tests pass (`tests/test_book.py`, `tests/test_gen.py`), with the 100k-diff test at 3.27 s; `mypy --strict` and `ruff check .` are clean |
| M1 | **In progress.** `feed/wire.py`: the UDP `Diff` datagram is done. Encode checks the size from `n` before packing; decode raises `WireError` for every malformed input (oversized, truncated, trailing bytes, wrong count, wrong type, bad side, negative price or quantity). 30 tests in `tests/test_wire.py`, including Hypothesis round-trip and fuzz. Measured on the generator stream (CPython 3.14, WSL2): encode ~0.4 µs, decode ~1.7 µs per datagram; `LevelChange`, `Diff` and `DiffMsg` stay frozen (un-freezing measured 1.1 µs, kept GUIDE §5 as is). TCP frames (length prefix, the fixed-size messages, `Snapshot`, `Report`, `ResendResp`) not started |
| M2 to M10 | Not started |
