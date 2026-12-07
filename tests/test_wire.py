"""Tests for feed/wire.py: the UDP Diff datagram (GUIDE §6, M1 "Done when").

Targets the agreed signatures:
    encode_diff(epoch, seq, sched_ns, diff) -> bytes
    decode_diff(buf) -> DiffMsg
"""

import struct

import pytest
from hypothesis import given
from hypothesis import strategies as st

from feed.book import ASK, BID, Diff, LevelChange, Side
from feed.wire import (
    DIFF_HEADER,
    LEVEL_ENTRY,
    DiffMsg,
    MsgType,
    WireError,
    decode_diff,
    encode_diff,
)

U64_MAX = 2**64 - 1
I64_MIN, I64_MAX = -(2**63), 2**63 - 1
MAX_DATAGRAM = 1200
N_OFFSET = 25  # byte offset of the n:u16 field in the Diff header


def make_diff(n: int) -> Diff:
    return Diff(
        tuple(LevelChange(BID if i % 2 else ASK, 4500 + i, 7 + i) for i in range(n))
    )


TWO_CHANGES = Diff((LevelChange(BID, 4500, 7), LevelChange(ASK, 4501, 0)))


def valid_buf() -> bytes:
    return encode_diff(7, 1, -5, TWO_CHANGES)


# --- Layout -----------------------------------------------------------------


def test_layout_sizes() -> None:
    assert DIFF_HEADER.size == 27
    assert LEVEL_ENTRY.size == 17


@pytest.mark.parametrize("n", [0, 1, 10])
def test_encoded_size_is_27_plus_17n(n: int) -> None:
    assert len(encode_diff(1, 1, 0, make_diff(n))) == 27 + 17 * n


def test_encoded_bytes_are_fixed() -> None:
    # Locks type code, field order, little-endian and signedness. If this changes,
    # every subscriber built against the old layout breaks.
    expected = bytes.fromhex(
        "01"  # type = DIFF
        "0700000000000000"  # epoch = 7
        "0100000000000000"  # seq = 1
        "fbffffffffffffff"  # sched_ns = -5 (i64)
        "0200"  # n = 2
        "00"
        "9411000000000000"
        "0700000000000000"  # BID 4500 qty 7
        "01"
        "9511000000000000"
        "0000000000000000"  # ASK 4501 qty 0 (delete)
    )
    assert valid_buf() == expected


# --- Round trip -------------------------------------------------------------


@pytest.mark.parametrize(
    ("epoch", "seq", "sched_ns", "diff"),
    [
        (7, 1, 0, Diff(())),  # empty diff = heartbeat tick
        (7, 1, -5, TWO_CHANGES),  # includes a delete (qty 0)
        (U64_MAX, U64_MAX, I64_MIN, make_diff(10)),  # field extremes
        (0, 0, I64_MAX, Diff((LevelChange(ASK, 0, I64_MAX),))),  # price 0, max qty
    ],
)
def test_round_trip(epoch: int, seq: int, sched_ns: int, diff: Diff) -> None:
    buf = encode_diff(epoch, seq, sched_ns, diff)
    assert decode_diff(buf) == DiffMsg(epoch, seq, sched_ns, diff)


def test_decoded_changes_are_levelchanges_with_side_enum() -> None:
    msg = decode_diff(valid_buf())
    assert isinstance(msg.diff, Diff)
    assert isinstance(msg.diff.changes, tuple)
    for change in msg.diff.changes:
        assert isinstance(change, LevelChange)
        assert isinstance(change.side, Side)


# --- Size cap (1,200 bytes) -------------------------------------------------


def test_largest_legal_datagram_round_trips() -> None:
    diff = make_diff(69)  # 27 + 17 * 69 == 1200 exactly
    buf = encode_diff(1, 1, 0, diff)
    assert len(buf) == MAX_DATAGRAM
    assert decode_diff(buf).diff == diff


def test_encoder_rejects_over_1200_bytes() -> None:
    with pytest.raises(WireError):
        encode_diff(1, 1, 0, make_diff(70))  # 1217 bytes


def test_encoder_rejects_count_beyond_u16_cleanly() -> None:
    with pytest.raises(WireError):  # not struct.error from the n:u16 field
        encode_diff(1, 1, 0, make_diff(70_000))


def test_decoder_rejects_over_1200_bytes() -> None:
    with pytest.raises(WireError):
        decode_diff(bytes(MAX_DATAGRAM + 1))


# --- Malformed input: every failure is a WireError --------------------------


def test_every_truncation_raises() -> None:
    buf = valid_buf()
    for cut in range(len(buf)):
        with pytest.raises(WireError):
            decode_diff(buf[:cut])


def test_trailing_byte_raises() -> None:
    with pytest.raises(WireError):
        decode_diff(valid_buf() + b"\x00")


@pytest.mark.parametrize("wrong_n", [1, 3, 0, 65535])
def test_wrong_count_raises(wrong_n: int) -> None:
    buf = bytearray(valid_buf())  # real n is 2
    struct.pack_into("<H", buf, N_OFFSET, wrong_n)
    with pytest.raises(WireError):
        decode_diff(bytes(buf))


@pytest.mark.parametrize("bad_type", [0, MsgType.HELLO, 255])
def test_wrong_message_type_raises(bad_type: int) -> None:
    buf = bytearray(valid_buf())
    buf[0] = bad_type
    with pytest.raises(WireError):
        decode_diff(bytes(buf))


@pytest.mark.parametrize("bad_side", [2, 255])
def test_bad_side_raises(bad_side: int) -> None:
    buf = bytearray(valid_buf())
    buf[27] = bad_side  # side byte of the first entry
    with pytest.raises(WireError):
        decode_diff(bytes(buf))


@pytest.mark.parametrize("field_offset", [1, 9], ids=["price", "qty"])
def test_negative_price_or_qty_raises(field_offset: int) -> None:
    buf = bytearray(valid_buf())
    struct.pack_into("<q", buf, 27 + field_offset, -1)  # first entry
    with pytest.raises(WireError):
        decode_diff(bytes(buf))


# --- Hypothesis -------------------------------------------------------------

u64 = st.integers(0, U64_MAX)
i64 = st.integers(I64_MIN, I64_MAX)
non_negative_i64 = st.integers(0, I64_MAX)
changes = st.builds(
    LevelChange, st.sampled_from(Side), non_negative_i64, non_negative_i64
)
diffs = st.lists(changes, max_size=69).map(lambda cs: Diff(tuple(cs)))


@given(epoch=u64, seq=u64, sched_ns=i64, diff=diffs)
def test_round_trip_property(epoch: int, seq: int, sched_ns: int, diff: Diff) -> None:
    buf = encode_diff(epoch, seq, sched_ns, diff)
    assert len(buf) == 27 + 17 * len(diff.changes) <= MAX_DATAGRAM
    assert decode_diff(buf) == DiffMsg(epoch, seq, sched_ns, diff)


@given(st.binary(max_size=MAX_DATAGRAM + 50))
def test_random_bytes_decode_or_raise_wire_error(buf: bytes) -> None:
    # Anything else escaping (struct.error, IndexError, a bare ValueError) fails here.
    try:
        msg = decode_diff(buf)
    except WireError:
        return
    assert isinstance(msg, DiffMsg)


@given(epoch=u64, seq=u64, sched_ns=i64, diff=diffs, data=st.data())
def test_corrupting_one_byte_never_escapes(
    epoch: int, seq: int, sched_ns: int, diff: Diff, data: st.DataObject
) -> None:
    buf = bytearray(encode_diff(epoch, seq, sched_ns, diff))
    i = data.draw(st.integers(0, len(buf) - 1))
    buf[i] = data.draw(st.integers(0, 255))
    try:
        decode_diff(bytes(buf))
    except WireError:
        pass
