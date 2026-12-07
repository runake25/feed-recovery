import struct
from collections.abc import Callable
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from feed.book import ASK, BID, Diff, LevelChange, Side
from feed.wire import (
    FRAME_LENGTH,
    MAX_FRAME,
    REPORT_HEADER,
    RESEND_RESP_HEADER,
    SNAPSHOT_HEADER,
    CutMsg,
    DiffMsg,
    HelloMsg,
    MsgType,
    PubReportMsg,
    ReportMsg,
    ResendReqMsg,
    ResendRespMsg,
    ResendStatus,
    SnapReqMsg,
    SnapshotMsg,
    SubReport,
    SubscribeMsg,
    SubState,
    WireError,
    decode_cut,
    decode_diff,
    decode_hello,
    decode_pub_report,
    decode_report,
    decode_resend_req,
    decode_resend_resp,
    decode_snap_req,
    decode_snapshot,
    decode_subscribe,
    encode_cut,
    encode_diff,
    encode_hello,
    encode_pub_report,
    encode_report,
    encode_resend_req,
    encode_resend_resp,
    encode_snap_req,
    encode_snapshot,
    encode_subscribe,
    frame_length,
)

U64_MAX = 2**64 - 1
I64_MIN, I64_MAX = -(2**63), 2**63 - 1
u64 = st.integers(0, U64_MAX)


def split_frame(frame: bytes) -> bytes:
    n = frame_length(frame[: FRAME_LENGTH.size])
    payload = frame[FRAME_LENGTH.size :]
    assert len(payload) == n
    return payload


@pytest.mark.parametrize("n", [1, 17, MAX_FRAME])
def test_frame_length_accepts_valid(n: int) -> None:
    assert frame_length(FRAME_LENGTH.pack(n)) == n


@pytest.mark.parametrize("n", [0, MAX_FRAME + 1, 2**32 - 1])
def test_frame_length_rejects_out_of_range(n: int) -> None:
    with pytest.raises(WireError):
        frame_length(FRAME_LENGTH.pack(n))


@pytest.mark.parametrize("size", [0, 3, 5])
def test_frame_length_rejects_wrong_header_size(size: int) -> None:
    with pytest.raises(WireError):
        frame_length(b"\x01" * size)


def test_hello_bytes_are_fixed() -> None:
    expected = bytes.fromhex("11000000 03 0700000000000000 6400000000000000")
    assert encode_hello(7, 100) == expected


@pytest.mark.parametrize(("epoch", "head_seq"), [(0, 0), (7, 100), (U64_MAX, U64_MAX)])
def test_hello_round_trip(epoch: int, head_seq: int) -> None:
    assert decode_hello(split_frame(encode_hello(epoch, head_seq))) == HelloMsg(
        epoch, head_seq
    )


def test_hello_every_truncation_raises() -> None:
    payload = split_frame(encode_hello(7, 100))
    for cut in range(len(payload)):
        with pytest.raises(WireError):
            decode_hello(payload[:cut])


def test_hello_trailing_byte_raises() -> None:
    with pytest.raises(WireError):
        decode_hello(split_frame(encode_hello(7, 100)) + b"\x00")


@pytest.mark.parametrize("bad_type", [0, MsgType.DIFF, MsgType.RESEND_REQ, 255])
def test_hello_wrong_type_raises(bad_type: int) -> None:
    payload = bytearray(split_frame(encode_hello(7, 100)))
    payload[0] = bad_type
    with pytest.raises(WireError):
        decode_hello(bytes(payload))


@given(epoch=u64, head_seq=u64)
def test_hello_round_trip_property(epoch: int, head_seq: int) -> None:
    assert decode_hello(split_frame(encode_hello(epoch, head_seq))) == HelloMsg(
        epoch, head_seq
    )


@given(st.binary(max_size=64))
def test_hello_random_bytes_only_raise_wire_error(buf: bytes) -> None:
    try:
        msg = decode_hello(buf)
    except WireError:
        return
    assert isinstance(msg, HelloMsg)


FIXED: dict[
    str, tuple[Callable[..., bytes], Callable[[bytes], Any], type, tuple[int, ...]]
] = {
    "subscribe": (encode_subscribe, decode_subscribe, SubscribeMsg, (9000,)),
    "hello": (encode_hello, decode_hello, HelloMsg, (7, 100)),
    "resend_req": (encode_resend_req, decode_resend_req, ResendReqMsg, (1, 5, 9)),
    "snap_req": (encode_snap_req, decode_snap_req, SnapReqMsg, (3,)),
    "pub_report": (
        encode_pub_report,
        decode_pub_report,
        PubReportMsg,
        (I64_MIN, 1, 2, U64_MAX),
    ),
    "cut": (encode_cut, decode_cut, CutMsg, (255,)),
}
FIXED_SIZES = {
    "subscribe": 3,
    "hello": 17,
    "resend_req": 25,
    "snap_req": 9,
    "pub_report": 33,
    "cut": 2,
}


@pytest.mark.parametrize("name", FIXED)
def test_fixed_round_trip_and_size(name: str) -> None:
    enc, dec, cls, args = FIXED[name]
    payload = split_frame(enc(*args))
    assert len(payload) == FIXED_SIZES[name]
    assert dec(payload) == cls(*args)


@pytest.mark.parametrize("name", FIXED)
def test_fixed_every_truncation_and_trailing_byte_raise(name: str) -> None:
    enc, dec, _, args = FIXED[name]
    payload = split_frame(enc(*args))
    for cut in range(len(payload)):
        with pytest.raises(WireError):
            dec(payload[:cut])
    with pytest.raises(WireError):
        dec(payload + b"\x00")


@pytest.mark.parametrize("name", FIXED)
@pytest.mark.parametrize("bad_type", [0, MsgType.DIFF, MsgType.SNAPSHOT, 255])
def test_fixed_wrong_type_raises(name: str, bad_type: int) -> None:
    enc, dec, _, args = FIXED[name]
    payload = bytearray(split_frame(enc(*args)))
    payload[0] = bad_type
    with pytest.raises(WireError):
        dec(bytes(payload))


def test_resend_req_rejects_first_after_last() -> None:
    with pytest.raises(WireError):
        decode_resend_req(split_frame(encode_resend_req(1, 9, 5)))


def test_resend_req_single_seq_is_valid() -> None:
    assert decode_resend_req(split_frame(encode_resend_req(1, 7, 7))) == ResendReqMsg(
        1, 7, 7
    )


@pytest.mark.parametrize("name", FIXED)
@given(buf=st.binary(max_size=64))
def test_fixed_random_bytes_only_raise_wire_error(name: str, buf: bytes) -> None:
    try:
        decode = FIXED[name][1]
        decode(buf)
    except WireError:
        pass


# --- Snapshot ---------------------------------------------------------------

N_OFFSET_SNAPSHOT = 17
TWO_LEVELS = {(0, 100): 5, (1, 101): 7}
MAX_LEVELS = (MAX_FRAME - SNAPSHOT_HEADER.size) // 17


def snapshot_payload(levels: dict[tuple[int, int], int] = TWO_LEVELS) -> bytes:
    return split_frame(encode_snapshot(1, 2, levels))


def test_snapshot_bytes_are_fixed() -> None:
    expected = bytes.fromhex(
        "37000000"
        " 07 0100000000000000 0200000000000000 02000000"
        " 00 6400000000000000 0500000000000000"
        " 01 6500000000000000 0700000000000000"
    )
    assert encode_snapshot(1, 2, TWO_LEVELS) == expected


@pytest.mark.parametrize(
    "levels",
    [{}, TWO_LEVELS, {(1, 0): I64_MAX, (0, I64_MAX): 1}],
    ids=["empty", "two", "extremes"],
)
def test_snapshot_round_trip(levels: dict[tuple[int, int], int]) -> None:
    assert decode_snapshot(snapshot_payload(levels)) == SnapshotMsg(1, 2, levels)


def test_snapshot_largest_frame_round_trips() -> None:
    levels = {(0, p): 1 for p in range(MAX_LEVELS)}
    frame = encode_snapshot(1, 2, levels)
    assert frame_length(frame[:4]) <= MAX_FRAME
    assert decode_snapshot(split_frame(frame)).levels == levels


def test_snapshot_encoder_rejects_over_max_frame() -> None:
    with pytest.raises(WireError):
        encode_snapshot(1, 2, {(0, p): 1 for p in range(MAX_LEVELS + 1)})


def test_snapshot_every_truncation_raises() -> None:
    payload = snapshot_payload()
    for cut in range(len(payload)):
        with pytest.raises(WireError):
            decode_snapshot(payload[:cut])


def test_snapshot_trailing_byte_raises() -> None:
    with pytest.raises(WireError):
        decode_snapshot(snapshot_payload() + b"\x00")


@pytest.mark.parametrize("wrong_n", [0, 1, 3, 2**32 - 1])
def test_snapshot_wrong_count_raises(wrong_n: int) -> None:
    payload = bytearray(snapshot_payload())
    struct.pack_into("<I", payload, N_OFFSET_SNAPSHOT, wrong_n)
    with pytest.raises(WireError):
        decode_snapshot(bytes(payload))


@pytest.mark.parametrize("bad_type", [0, MsgType.DIFF, 255])
def test_snapshot_wrong_type_raises(bad_type: int) -> None:
    payload = bytearray(snapshot_payload())
    payload[0] = bad_type
    with pytest.raises(WireError):
        decode_snapshot(bytes(payload))


@pytest.mark.parametrize(
    ("offset", "fmt", "value"),
    [(0, "<B", 2), (1, "<q", -1), (9, "<q", 0), (9, "<q", -1)],
    ids=["side-2", "price-neg", "qty-zero", "qty-neg"],
)
def test_snapshot_bad_entry_raises(offset: int, fmt: str, value: int) -> None:
    payload = bytearray(snapshot_payload())
    struct.pack_into(fmt, payload, SNAPSHOT_HEADER.size + offset, value)
    with pytest.raises(WireError):
        decode_snapshot(bytes(payload))


def test_snapshot_duplicate_level_raises() -> None:
    payload = bytearray(snapshot_payload())
    entry = payload[SNAPSHOT_HEADER.size : SNAPSHOT_HEADER.size + 17]
    payload[SNAPSHOT_HEADER.size + 17 :] = entry
    with pytest.raises(WireError):
        decode_snapshot(bytes(payload))


levels_st = st.dictionaries(
    st.tuples(st.integers(0, 1), st.integers(0, I64_MAX)),
    st.integers(1, I64_MAX),
    max_size=200,
)


@given(epoch=u64, seq=u64, levels=levels_st)
def test_snapshot_round_trip_property(
    epoch: int, seq: int, levels: dict[tuple[int, int], int]
) -> None:
    msg = decode_snapshot(split_frame(encode_snapshot(epoch, seq, levels)))
    assert msg == SnapshotMsg(epoch, seq, levels)


@given(st.binary(max_size=200))
def test_snapshot_random_bytes_only_raise_wire_error(buf: bytes) -> None:
    try:
        decode_snapshot(buf)
    except WireError:
        pass


# --- Report -----------------------------------------------------------------

K_OFFSET_REPORT = 11
STATE_OFFSET = REPORT_HEADER.size + 2
MAX_SUBS = (MAX_FRAME - REPORT_HEADER.size) // 27
THREE_SUBS = (
    SubReport(1, SubState.LIVE, 7, 100, 0xABC),
    SubReport(2, SubState.RECOVERING, 7, 98, 0),
    SubReport(65535, SubState.INIT, U64_MAX, U64_MAX, U64_MAX),
)


def report_payload(subs: tuple[SubReport, ...] = THREE_SUBS) -> bytes:
    return split_frame(encode_report(4, -5, subs))


def test_report_bytes_are_fixed() -> None:
    expected = bytes.fromhex(
        "28000000"
        " 08 0400 fbffffffffffffff 0100"
        " 0100 02 0700000000000000 6400000000000000 bc0a000000000000"
    )
    assert encode_report(4, -5, THREE_SUBS[:1]) == expected


@pytest.mark.parametrize("subs", [(), THREE_SUBS[:1], THREE_SUBS], ids=["0", "1", "3"])
def test_report_round_trip(subs: tuple[SubReport, ...]) -> None:
    assert decode_report(report_payload(subs)) == ReportMsg(4, -5, subs)


def test_report_decoded_state_is_enum() -> None:
    for sub in decode_report(report_payload()).subs:
        assert isinstance(sub.state, SubState)


def test_report_largest_frame_round_trips() -> None:
    subs = tuple(SubReport(i, SubState.LIVE, 1, i, i) for i in range(MAX_SUBS))
    assert decode_report(report_payload(subs)).subs == subs


def test_report_encoder_rejects_over_max_frame() -> None:
    subs = [SubReport(i, SubState.LIVE, 1, i, i) for i in range(MAX_SUBS + 1)]
    with pytest.raises(WireError):
        encode_report(4, -5, subs)


def test_report_every_truncation_raises() -> None:
    payload = report_payload()
    for cut in range(len(payload)):
        with pytest.raises(WireError):
            decode_report(payload[:cut])


def test_report_trailing_byte_raises() -> None:
    with pytest.raises(WireError):
        decode_report(report_payload() + b"\x00")


@pytest.mark.parametrize("wrong_k", [0, 2, 4, 65535])
def test_report_wrong_count_raises(wrong_k: int) -> None:
    payload = bytearray(report_payload())
    struct.pack_into("<H", payload, K_OFFSET_REPORT, wrong_k)
    with pytest.raises(WireError):
        decode_report(bytes(payload))


@pytest.mark.parametrize("bad_type", [0, MsgType.PUB_REPORT, 255])
def test_report_wrong_type_raises(bad_type: int) -> None:
    payload = bytearray(report_payload())
    payload[0] = bad_type
    with pytest.raises(WireError):
        decode_report(bytes(payload))


@pytest.mark.parametrize("bad_state", [4, 255])
def test_report_bad_state_raises(bad_state: int) -> None:
    payload = bytearray(report_payload())
    payload[STATE_OFFSET] = bad_state
    with pytest.raises(WireError):
        decode_report(bytes(payload))


sub_reports = st.builds(
    SubReport,
    st.integers(0, 65535),
    st.sampled_from(SubState),
    u64,
    u64,
    u64,
)


@given(
    fleet_id=st.integers(0, 65535),
    ts_ns=st.integers(I64_MIN, I64_MAX),
    subs=st.lists(sub_reports, max_size=120).map(tuple),
)
def test_report_round_trip_property(
    fleet_id: int, ts_ns: int, subs: tuple[SubReport, ...]
) -> None:
    msg = decode_report(split_frame(encode_report(fleet_id, ts_ns, subs)))
    assert msg == ReportMsg(fleet_id, ts_ns, subs)


@given(st.binary(max_size=200))
def test_report_random_bytes_only_raise_wire_error(buf: bytes) -> None:
    try:
        decode_report(buf)
    except WireError:
        pass


# --- ResendResp -------------------------------------------------------------

DIFF_101 = encode_diff(
    7, 101, 9, Diff((LevelChange(BID, 100, 5), LevelChange(ASK, 101, 0)))
)
DIFF_102 = encode_diff(7, 102, 10, Diff(()))
DIFF_103 = encode_diff(7, 103, 11, Diff((LevelChange(ASK, 4501, 3),)))
RING = [DIFF_101, DIFF_102, DIFF_103]
BIG_DIFF = encode_diff(1, 1, 0, Diff(tuple(LevelChange(BID, p, 1) for p in range(69))))


def resend_payload(
    status: ResendStatus = ResendStatus.OK, diffs: list[bytes] = RING
) -> bytes:
    return split_frame(encode_resend_resp(status, diffs))


def test_resend_resp_carries_ring_bytes_unchanged() -> None:
    payload = resend_payload()
    assert payload[: RESEND_RESP_HEADER.size] == RESEND_RESP_HEADER.pack(
        MsgType.RESEND_RESP, ResendStatus.OK, 3
    )
    assert payload[RESEND_RESP_HEADER.size :] == DIFF_101 + DIFF_102 + DIFF_103


def test_resend_resp_decodes_raw_concatenated_diffs() -> None:
    payload = RESEND_RESP_HEADER.pack(
        MsgType.RESEND_RESP, ResendStatus.OK, 3
    ) + b"".join(RING)
    msg = decode_resend_resp(payload)
    assert msg == ResendRespMsg(ResendStatus.OK, tuple(decode_diff(d) for d in RING))
    assert [d.seq for d in msg.diffs] == [101, 102, 103]
    assert [len(d.diff.changes) for d in msg.diffs] == [2, 0, 1]


@pytest.mark.parametrize("status", list(ResendStatus))
def test_resend_resp_empty_round_trips(status: ResendStatus) -> None:
    msg = decode_resend_resp(resend_payload(status, []))
    assert msg == ResendRespMsg(status, ())
    assert isinstance(msg.status, ResendStatus)


@pytest.mark.parametrize("status", [ResendStatus.GONE, ResendStatus.WRONG_EPOCH])
def test_resend_resp_encoder_rejects_diffs_with_non_ok(status: ResendStatus) -> None:
    with pytest.raises(WireError):
        encode_resend_resp(status, [DIFF_101])


def test_resend_resp_largest_frame_round_trips() -> None:
    k = (MAX_FRAME - RESEND_RESP_HEADER.size) // len(BIG_DIFF)
    assert len(decode_resend_resp(resend_payload(diffs=[BIG_DIFF] * k)).diffs) == k


def test_resend_resp_encoder_rejects_over_max_frame() -> None:
    k = (MAX_FRAME - RESEND_RESP_HEADER.size) // len(BIG_DIFF) + 1
    with pytest.raises(WireError):
        encode_resend_resp(ResendStatus.OK, [BIG_DIFF] * k)


def test_resend_resp_every_truncation_raises() -> None:
    payload = resend_payload()
    for cut in range(len(payload)):
        with pytest.raises(WireError):
            decode_resend_resp(payload[:cut])


def test_resend_resp_trailing_bytes_raise() -> None:
    for extra in (b"\x00", b"\x00" * 27, DIFF_102):
        with pytest.raises(WireError):
            decode_resend_resp(resend_payload() + extra)


@pytest.mark.parametrize("wrong_count", [0, 1, 2, 4, 2**32 - 1])
def test_resend_resp_wrong_count_raises(wrong_count: int) -> None:
    payload = bytearray(resend_payload())
    struct.pack_into("<I", payload, 2, wrong_count)
    with pytest.raises(WireError):
        decode_resend_resp(bytes(payload))


@pytest.mark.parametrize("bad_status", [3, 255])
def test_resend_resp_bad_status_raises(bad_status: int) -> None:
    payload = bytearray(resend_payload(diffs=[]))
    payload[1] = bad_status
    with pytest.raises(WireError):
        decode_resend_resp(bytes(payload))


@pytest.mark.parametrize("status", [ResendStatus.GONE, ResendStatus.WRONG_EPOCH])
def test_resend_resp_non_ok_with_diffs_raises(status: ResendStatus) -> None:
    payload = RESEND_RESP_HEADER.pack(MsgType.RESEND_RESP, status, 1) + DIFF_101
    with pytest.raises(WireError):
        decode_resend_resp(payload)


@pytest.mark.parametrize("bad_type", [0, MsgType.RESEND_REQ, 255])
def test_resend_resp_wrong_type_raises(bad_type: int) -> None:
    payload = bytearray(resend_payload())
    payload[0] = bad_type
    with pytest.raises(WireError):
        decode_resend_resp(bytes(payload))


@pytest.mark.parametrize(
    ("offset", "value"),
    [(0, 0), (0, MsgType.SNAPSHOT), (27, 2)],
    ids=["inner-type-0", "inner-type-snapshot", "inner-side-2"],
)
def test_resend_resp_corrupt_inner_diff_raises(offset: int, value: int) -> None:
    payload = bytearray(resend_payload())
    payload[RESEND_RESP_HEADER.size + offset] = value
    with pytest.raises(WireError):
        decode_resend_resp(bytes(payload))


diff_changes = st.builds(
    LevelChange,
    st.sampled_from(Side),
    st.integers(0, I64_MAX),
    st.integers(0, I64_MAX),
)
raw_diffs = st.builds(
    encode_diff,
    u64,
    u64,
    st.integers(I64_MIN, I64_MAX),
    st.lists(diff_changes, max_size=10).map(lambda cs: Diff(tuple(cs))),
)


@given(st.lists(raw_diffs, max_size=50))
def test_resend_resp_round_trip_property(diffs: list[bytes]) -> None:
    msg = decode_resend_resp(resend_payload(ResendStatus.OK, diffs))
    assert msg.diffs == tuple(decode_diff(d) for d in diffs)
    assert all(isinstance(d, DiffMsg) for d in msg.diffs)


@given(st.binary(max_size=300))
def test_resend_resp_random_bytes_only_raise_wire_error(buf: bytes) -> None:
    try:
        decode_resend_resp(buf)
    except WireError:
        pass


@given(diffs=st.lists(raw_diffs, min_size=1, max_size=5), data=st.data())
def test_resend_resp_one_byte_corruption_never_escapes(
    diffs: list[bytes], data: st.DataObject
) -> None:
    payload = bytearray(resend_payload(ResendStatus.OK, diffs))
    i = data.draw(st.integers(0, len(payload) - 1))
    payload[i] = data.draw(st.integers(0, 255))
    try:
        decode_resend_resp(bytes(payload))
    except WireError:
        pass


def test_subscribe_rejects_port_zero() -> None:
    with pytest.raises(WireError):
        decode_subscribe(split_frame(encode_subscribe(0)))
