import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Final

from feed.book import SIDES, Diff, LevelChange

__all__ = [
    "CUT",
    "DIFF_HEADER",
    "FRAME_LENGTH",
    "HELLO",
    "LEVEL_ENTRY",
    "MAX_DATAGRAM",
    "MAX_FRAME",
    "PUB_REPORT",
    "REPORT_ENTRY",
    "REPORT_HEADER",
    "RESEND_REQ",
    "RESEND_RESP_HEADER",
    "SNAPSHOT_HEADER",
    "SNAP_REQ",
    "SUBSCRIBE",
    "CutMsg",
    "DiffMsg",
    "HelloMsg",
    "MsgType",
    "PubReportMsg",
    "ReportMsg",
    "ResendReqMsg",
    "ResendRespMsg",
    "ResendStatus",
    "SnapReqMsg",
    "SnapshotMsg",
    "SubReport",
    "SubState",
    "SubscribeMsg",
    "WireError",
    "decode_cut",
    "decode_diff",
    "decode_hello",
    "decode_pub_report",
    "decode_report",
    "decode_resend_req",
    "decode_resend_resp",
    "decode_snap_req",
    "decode_snapshot",
    "decode_subscribe",
    "encode_cut",
    "encode_diff",
    "encode_hello",
    "encode_pub_report",
    "encode_report",
    "encode_resend_req",
    "encode_resend_resp",
    "encode_snap_req",
    "encode_snapshot",
    "encode_subscribe",
    "frame_length",
]

MAX_DATAGRAM: Final = 1200
MAX_FRAME: Final = 65_536


class WireError(ValueError):
    pass


class MsgType(IntEnum):
    DIFF = 1
    SUBSCRIBE = 2
    HELLO = 3
    RESEND_REQ = 4
    RESEND_RESP = 5
    SNAP_REQ = 6
    SNAPSHOT = 7
    REPORT = 8
    PUB_REPORT = 9
    CUT = 10


class ResendStatus(IntEnum):
    OK = 0
    GONE = 1
    WRONG_EPOCH = 2


class SubState(IntEnum):
    INIT = 0
    SYNCING = 1
    LIVE = 2
    RECOVERING = 3


RESEND_STATUSES: Final[tuple[ResendStatus, ...]] = tuple(ResendStatus)
SUB_STATES: Final[tuple[SubState, ...]] = tuple(SubState)


# Byte layouts from GUIDE §6. Every payload starts with its type byte.
FRAME_LENGTH: Final = struct.Struct("<I")
DIFF_HEADER: Final = struct.Struct("<BQQqH")
LEVEL_ENTRY: Final = struct.Struct("<Bqq")
SUBSCRIBE: Final = struct.Struct("<BH")
HELLO: Final = struct.Struct("<BQQ")
RESEND_REQ: Final = struct.Struct("<BQQQ")
SNAP_REQ: Final = struct.Struct("<BQ")
PUB_REPORT: Final = struct.Struct("<BqQQQ")
CUT: Final = struct.Struct("<BB")
SNAPSHOT_HEADER: Final = struct.Struct("<BQQI")
REPORT_HEADER: Final = struct.Struct("<BHqH")
REPORT_ENTRY: Final = struct.Struct("<HBQQQ")
RESEND_RESP_HEADER: Final = struct.Struct("<BBI")


# TCP framing: a byte stream has no message boundaries, so every TCP message
# goes out as len:u32 + payload. The reader checks len before reading the rest.


def _frame(payload: bytes) -> bytes:
    return FRAME_LENGTH.pack(len(payload)) + payload


def frame_length(header: bytes) -> int:
    if len(header) != FRAME_LENGTH.size:
        raise WireError(
            f"Frame length: {len(header)} bytes, expected {FRAME_LENGTH.size}"
        )
    length: int
    (length,) = FRAME_LENGTH.unpack(header)
    if not 1 <= length <= MAX_FRAME:
        raise WireError(f"Frame length: {length} outside [1, {MAX_FRAME}]")
    return length


# UDP: one Diff per tick. The datagram is its own frame, capped at 1,200 bytes.


@dataclass(frozen=True, slots=True)
class DiffMsg:
    epoch: int
    seq: int
    sched_ns: int
    diff: Diff


def encode_diff(epoch: int, seq: int, sched_ns: int, diff: Diff) -> bytes:
    changes = diff.changes
    n = len(changes)
    size = DIFF_HEADER.size + LEVEL_ENTRY.size * n
    if size > MAX_DATAGRAM:
        raise WireError(f"Diff: {size} bytes (n={n}) exceeds {MAX_DATAGRAM}")
    header = DIFF_HEADER.pack(MsgType.DIFF, epoch, seq, sched_ns, n)
    return header + b"".join(
        [LEVEL_ENTRY.pack(c.side, c.price, c.new_qty) for c in changes]
    )


def decode_diff(buf: bytes) -> DiffMsg:
    size = len(buf)
    if size > MAX_DATAGRAM:
        raise WireError(f"Diff: {size} bytes exceeds {MAX_DATAGRAM}")
    if size < DIFF_HEADER.size:
        raise WireError(f"Diff: {size} bytes, shorter than the header")

    msg_type, epoch, seq, sched_ns, n = DIFF_HEADER.unpack_from(buf)
    if msg_type != MsgType.DIFF:
        raise WireError(f"Diff: type {msg_type}, expected {MsgType.DIFF}")
    expected = DIFF_HEADER.size + LEVEL_ENTRY.size * n
    if size != expected:
        raise WireError(f"Diff: {size} bytes, expected {expected} for n={n}")

    out: list[LevelChange] = []
    append = out.append
    for side, price, qty in LEVEL_ENTRY.iter_unpack(buf[DIFF_HEADER.size :]):
        if side > 1:
            raise WireError(f"Diff: invalid side {side}")
        if price < 0:
            raise WireError(f"Diff: negative price {price}")
        if qty < 0:
            raise WireError(f"Diff: negative quantity {qty}")
        append(LevelChange(SIDES[side], price, qty))
    return DiffMsg(epoch, seq, sched_ns, Diff(tuple(out)))


# TCP, fixed size: one struct per message, so the payload must be exactly that size.


def _unpack_fixed(
    buf: bytes, layout: struct.Struct, msg_type: MsgType, name: str
) -> tuple[Any, ...]:
    size = len(buf)
    if size != layout.size:
        raise WireError(f"{name}: {size} bytes, expected {layout.size}")
    fields = layout.unpack(buf)
    if fields[0] != msg_type:
        raise WireError(f"{name}: type {fields[0]}, expected {msg_type}")
    return fields


@dataclass(frozen=True, slots=True)
class SubscribeMsg:
    udp_port: int


def encode_subscribe(udp_port: int) -> bytes:
    return _frame(SUBSCRIBE.pack(MsgType.SUBSCRIBE, udp_port))


def decode_subscribe(buf: bytes) -> SubscribeMsg:
    _, udp_port = _unpack_fixed(buf, SUBSCRIBE, MsgType.SUBSCRIBE, "Subscribe")
    if udp_port == 0:
        raise WireError("Subscribe: udp_port 0 cannot receive datagrams")
    return SubscribeMsg(udp_port)


@dataclass(frozen=True, slots=True)
class HelloMsg:
    epoch: int
    head_seq: int


def encode_hello(epoch: int, head_seq: int) -> bytes:
    return _frame(HELLO.pack(MsgType.HELLO, epoch, head_seq))


def decode_hello(buf: bytes) -> HelloMsg:
    _, epoch, head_seq = _unpack_fixed(buf, HELLO, MsgType.HELLO, "Hello")
    return HelloMsg(epoch, head_seq)


@dataclass(frozen=True, slots=True)
class ResendReqMsg:
    epoch: int
    first: int
    last: int


def encode_resend_req(epoch: int, first: int, last: int) -> bytes:
    return _frame(RESEND_REQ.pack(MsgType.RESEND_REQ, epoch, first, last))


def decode_resend_req(buf: bytes) -> ResendReqMsg:
    _, epoch, first, last = _unpack_fixed(
        buf, RESEND_REQ, MsgType.RESEND_REQ, "ResendReq"
    )
    if first > last:
        raise WireError(f"ResendReq: first {first} is after last {last}")
    return ResendReqMsg(epoch, first, last)


@dataclass(frozen=True, slots=True)
class SnapReqMsg:
    min_epoch: int


def encode_snap_req(min_epoch: int) -> bytes:
    return _frame(SNAP_REQ.pack(MsgType.SNAP_REQ, min_epoch))


def decode_snap_req(buf: bytes) -> SnapReqMsg:
    _, min_epoch = _unpack_fixed(buf, SNAP_REQ, MsgType.SNAP_REQ, "SnapReq")
    return SnapReqMsg(min_epoch)


@dataclass(frozen=True, slots=True)
class PubReportMsg:
    ts_ns: int
    epoch: int
    seq: int
    hash: int


def encode_pub_report(ts_ns: int, epoch: int, seq: int, book_hash: int) -> bytes:
    return _frame(PUB_REPORT.pack(MsgType.PUB_REPORT, ts_ns, epoch, seq, book_hash))


def decode_pub_report(buf: bytes) -> PubReportMsg:
    _, ts_ns, epoch, seq, book_hash = _unpack_fixed(
        buf, PUB_REPORT, MsgType.PUB_REPORT, "PubReport"
    )
    return PubReportMsg(ts_ns, epoch, seq, book_hash)


@dataclass(frozen=True, slots=True)
class CutMsg:
    reason: int


def encode_cut(reason: int) -> bytes:
    return _frame(CUT.pack(MsgType.CUT, reason))


def decode_cut(buf: bytes) -> CutMsg:
    _, reason = _unpack_fixed(buf, CUT, MsgType.CUT, "Cut")
    return CutMsg(reason)


# TCP, counted: a header carrying a count, then that many entries. Decoders check
# the header fits first, then that the whole payload is exactly header + entries.


@dataclass(frozen=True, slots=True)
class SnapshotMsg:
    epoch: int
    seq: int
    levels: Mapping[tuple[int, int], int]


def encode_snapshot(
    epoch: int, seq: int, levels: Mapping[tuple[int, int], int]
) -> bytes:
    n = len(levels)
    size = SNAPSHOT_HEADER.size + LEVEL_ENTRY.size * n
    if size > MAX_FRAME:
        raise WireError(f"Snapshot: {size} bytes (n={n}) exceeds {MAX_FRAME}")
    header = SNAPSHOT_HEADER.pack(MsgType.SNAPSHOT, epoch, seq, n)
    return _frame(
        header
        + b"".join(
            [
                LEVEL_ENTRY.pack(side, price, qty)
                for (side, price), qty in levels.items()
            ]
        )
    )


def decode_snapshot(buf: bytes) -> SnapshotMsg:
    size = len(buf)
    if size < SNAPSHOT_HEADER.size:
        raise WireError(f"Snapshot: {size} bytes, shorter than the header")
    msg_type, epoch, seq, n = SNAPSHOT_HEADER.unpack_from(buf)
    if msg_type != MsgType.SNAPSHOT:
        raise WireError(f"Snapshot: type {msg_type}, expected {MsgType.SNAPSHOT}")
    expected = SNAPSHOT_HEADER.size + LEVEL_ENTRY.size * n
    if size != expected:
        raise WireError(f"Snapshot: {size} bytes, expected {expected} for n={n}")

    levels: dict[tuple[int, int], int] = {}
    for side, price, qty in LEVEL_ENTRY.iter_unpack(buf[SNAPSHOT_HEADER.size :]):
        if side > 1:
            raise WireError(f"Snapshot: invalid side {side}")
        if price < 0:
            raise WireError(f"Snapshot: negative price {price}")
        if qty <= 0:
            raise WireError(f"Snapshot: non-positive quantity {qty}")
        key = (side, price)
        if key in levels:
            raise WireError(f"Snapshot: duplicate level side {side}, price {price}")
        levels[key] = qty
    return SnapshotMsg(epoch, seq, levels)


@dataclass(frozen=True, slots=True)
class SubReport:
    sub_id: int
    state: SubState
    epoch: int
    seq: int
    hash: int


@dataclass(frozen=True, slots=True)
class ReportMsg:
    fleet_id: int
    ts_ns: int
    subs: tuple[SubReport, ...]


def encode_report(fleet_id: int, ts_ns: int, subs: Sequence[SubReport]) -> bytes:
    k = len(subs)
    size = REPORT_HEADER.size + REPORT_ENTRY.size * k
    if size > MAX_FRAME:
        raise WireError(f"Report: {size} bytes (k={k}) exceeds {MAX_FRAME}")
    header = REPORT_HEADER.pack(MsgType.REPORT, fleet_id, ts_ns, k)
    return _frame(
        header
        + b"".join(
            [REPORT_ENTRY.pack(s.sub_id, s.state, s.epoch, s.seq, s.hash) for s in subs]
        )
    )


def decode_report(buf: bytes) -> ReportMsg:
    size = len(buf)
    if size < REPORT_HEADER.size:
        raise WireError(f"Report: {size} bytes, shorter than the header")
    msg_type, fleet_id, ts_ns, k = REPORT_HEADER.unpack_from(buf)
    if msg_type != MsgType.REPORT:
        raise WireError(f"Report: type {msg_type}, expected {MsgType.REPORT}")
    expected = REPORT_HEADER.size + REPORT_ENTRY.size * k
    if size != expected:
        raise WireError(f"Report: {size} bytes, expected {expected} for k={k}")

    subs: list[SubReport] = []
    append = subs.append
    for sub_id, state, epoch, seq, book_hash in REPORT_ENTRY.iter_unpack(
        buf[REPORT_HEADER.size :]
    ):
        if state > 3:
            raise WireError(f"Report: invalid state {state}")
        append(SubReport(sub_id, SUB_STATES[state], epoch, seq, book_hash))
    return ReportMsg(fleet_id, ts_ns, tuple(subs))


@dataclass(frozen=True, slots=True)
class ResendRespMsg:
    status: ResendStatus
    diffs: tuple[DiffMsg, ...]


def encode_resend_resp(status: ResendStatus, diffs: Sequence[bytes]) -> bytes:
    if status != ResendStatus.OK and diffs:
        raise WireError(f"ResendResp: status {status} must carry no diffs")
    body = b"".join(diffs)
    size = RESEND_RESP_HEADER.size + len(body)
    if size > MAX_FRAME:
        raise WireError(f"ResendResp: {size} bytes exceeds {MAX_FRAME}")
    header = RESEND_RESP_HEADER.pack(MsgType.RESEND_RESP, status, len(diffs))
    return _frame(header + body)


def decode_resend_resp(buf: bytes) -> ResendRespMsg:
    size = len(buf)
    if size < RESEND_RESP_HEADER.size:
        raise WireError(f"ResendResp: {size} bytes, shorter than the header")
    msg_type, status, count = RESEND_RESP_HEADER.unpack_from(buf)
    if msg_type != MsgType.RESEND_RESP:
        raise WireError(f"ResendResp: type {msg_type}, expected {MsgType.RESEND_RESP}")
    if status > 2:
        raise WireError(f"ResendResp: invalid status {status}")
    if status != ResendStatus.OK and count != 0:
        raise WireError(f"ResendResp: status {status} with count {count}")

    cursor = RESEND_RESP_HEADER.size
    diffs: list[DiffMsg] = []
    append = diffs.append
    for _ in range(count):
        if cursor + DIFF_HEADER.size > size:
            raise WireError(f"ResendResp: diff header at {cursor} runs past {size}")
        n = DIFF_HEADER.unpack_from(buf, cursor)[4]
        diff_size = DIFF_HEADER.size + LEVEL_ENTRY.size * n
        if cursor + diff_size > size:
            raise WireError(f"ResendResp: diff at {cursor} runs past {size}")
        append(decode_diff(buf[cursor : cursor + diff_size]))
        cursor += diff_size
    if cursor != size:
        raise WireError(f"ResendResp: {size - cursor} trailing bytes")
    return ResendRespMsg(RESEND_STATUSES[status], tuple(diffs))
