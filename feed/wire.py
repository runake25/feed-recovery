import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import IntEnum
from typing import Final

from feed.book import SIDES, Diff, LevelChange

__all__ = [
    "DIFF_HEADER",
    "ENTRY",
    "MAX_DATAGRAM",
    "DiffMsg",
    "MsgType",
    "WireError",
    "decode_diff",
    "encode_diff",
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


"""
Subscribe  = udp_port:u16
Hello      = epoch:u64 head_seq:u64
ResendReq  = epoch:u64 from:u64 to:u64
ResendResp = status:u8 (OK | GONE | WRONG_EPOCH) count:u32, then `count` raw Diff datagrams (concatenated, no per-diff len prefix)
SnapReq    = min_epoch:u64          # highest epoch this client has seen on the stream, else 0
Snapshot   = epoch:u64 seq:u64 n:u32 { side:u8 price:i64 qty:i64 } * n
Report     = fleet_id:u16 ts_ns:i64 k:u16 { sub_id:u16 state:u8 epoch:u64 seq:u64 hash:u64 } * k
PubReport  = ts_ns:i64 epoch:u64 seq:u64 hash:u64
Cut        = reason:u8
"""


# the format of the header message is:
# 1 byte: message type
# 8 bytes: epoch
# 8 bytes: sequence number
# 8 bytes: scheduled time in nanoseconds
# 2 bytes: number of changes
DIFF_HEADER: Final = struct.Struct("<BQQqH")
HELLO: Final = struct.Struct("<BQQ")  # 8 bytes: epoch, 8 bytes: sequence number
SUBSCRIBE: Final = struct.Struct("<BI")  # 1 byte: message type, 2 bytes: UDP port
RESEND_REQ: Final = struct.Struct(
    "<BQQQ"
)  # 1 byte: message type, 8 bytes: epoch, 8 bytes: to, 8 bytes: from
RESEND_RESP: Final = struct.Struct(
    "<BBI"
)  # 1 byte: message type, 1 byte: status, 4 bytes: count
SNAP_REQ: Final = struct.Struct("<BQ")  # 1 byte: message type, 8 bytes: min_epoch
SNAPSHOT: Final = struct.Struct(
    "<BQQI"
)  # 1 byte: message type, 8 bytes: epoch, 8 bytes: sequence number, 4 bytes: number of levels
REPORT: Final = struct.Struct(
    "<BQI"
)  # 1 byte: message type, 8 bytes: fleet_id, 8 bytes: timestamp in nanoseconds, 2 bytes: number of subscribers
PUB_REPORT: Final = struct.Struct(
    "<QBQQ"
)  # 1 byte: message type, 8 bytes: timestamp in nanoseconds, 8 bytes: epoch, 8 bytes: sequence number, 8 bytes: hash
CUT: Final = struct.Struct("<B")  # 1 byte: message type, 1 byte: reason

REPORT_ENTRY: Final = struct.Struct(
    "<BIQQQ"
)  # 1 byte: message type, 8 bytes: subscriber ID, 1 byte: state, 8 bytes: epoch, 8 bytes: sequence number, 8 bytes: hash

# the format of the entry message is:
# 1 byte: side
# 8 bytes: price
# 8 bytes: quantity
ENTRY: Final = struct.Struct("<Bqq")

FRAME_LENGTH: Final = struct.Struct("<H")  # 4 bytes: frame length


@dataclass(frozen=True, slots=True)
class DiffMsg:
    epoch: int
    seq: int
    sched_ns: int
    diff: Diff


@dataclass(frozen=True, slots=True)
class HelloMsg:
    epoch: int
    seq: int


def _frame(payload: bytes) -> bytes:
    return FRAME_LENGTH.pack(len(payload)) + payload


def encode_hello(epoch: int, seq: int) -> bytes:

    return _frame(HELLO.pack(MsgType.HELLO, epoch, seq))


def decode_hello(buf: bytes) -> HelloMsg:
    # check type
    size = len(buf)
    if size != HELLO.size:
        raise WireError(f"Hello: {size} bytes, expected {HELLO.size} bytes")

    msg_type, epoch, seq = HELLO.unpack_from(buf)
    if msg_type != MsgType.HELLO:
        raise WireError(f"Hello: type {msg_type}, expected {MsgType.HELLO}")
    return HelloMsg(epoch, seq)


def encode_diff(epoch: int, seq: int, sched_ns: int, diff: Diff) -> bytes:
    changes = diff.changes
    n = len(changes)
    size = DIFF_HEADER.size + ENTRY.size * n
    if size > MAX_DATAGRAM:
        raise WireError(f"Diff: {size} bytes (n={n}) exceeds {MAX_DATAGRAM}")
    header = DIFF_HEADER.pack(MsgType.DIFF, epoch, seq, sched_ns, n)
    return header + b"".join([ENTRY.pack(c.side, c.price, c.new_qty) for c in changes])


def decode_diff(buf: bytes) -> DiffMsg:
    size = len(buf)
    if size > MAX_DATAGRAM:
        raise WireError(f"Diff: {size} bytes exceeds {MAX_DATAGRAM}")
    if size < DIFF_HEADER.size:
        raise WireError(f"Diff: {size} bytes, shorter than the header")

    msg_type, epoch, seq, sched_ns, n = DIFF_HEADER.unpack_from(buf)
    if msg_type != MsgType.DIFF:
        raise WireError(f"Diff: type {msg_type}, expected {MsgType.DIFF}")
    expected = DIFF_HEADER.size + ENTRY.size * n
    if size != expected:
        raise WireError(f"Diff: {size} bytes, expected {expected} for n={n}")

    out: list[LevelChange] = []
    append = out.append
    for side, price, qty in ENTRY.iter_unpack(buf[DIFF_HEADER.size :]):
        if side > 1:
            raise WireError(f"Diff: invalid side {side}")
        if price < 0:
            raise WireError(f"Diff: negative price {price}")
        if qty < 0:
            raise WireError(f"Diff: negative quantity {qty}")
        append(LevelChange(SIDES[side], price, qty))
    return DiffMsg(epoch, seq, sched_ns, Diff(tuple(out)))


def frame_length(header: bytes) -> int:
    if len(header) != FRAME_LENGTH.size:
        raise WireError(
            f"Frame length: {len(header)} bytes, expected {FRAME_LENGTH.size} bytes"
        )
    length: tuple[int, ...] = FRAME_LENGTH.unpack(header)
    if not (1 <= length[0] <= MAX_FRAME):
        raise WireError(f"Frame length: {length[0]} is invalid")
    return length[0]


# ---------------------------------------------------------------------------
# Enums carried inside messages
# ---------------------------------------------------------------------------


class ResendStatus(IntEnum):
    OK = 0
    GONE = 1
    WRONG_EPOCH = 2


class SubState(IntEnum):
    INIT = 0
    SYNCING = 1
    LIVE = 2
    RECOVERING = 3


# ---------------------------------------------------------------------------
# Subscribe: subscriber -> publisher, opens the control session
# payload: type:u8 udp_port:u16  -> 3 bytes
# SUBSCRIBE = struct.Struct(...)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SubscribeMsg:
    udp_port: int


def encode_subscribe(udp_port: int) -> bytes:
    return _frame(SUBSCRIBE.pack(MsgType.SUBSCRIBE, udp_port))


def decode_subscribe(buf: bytes) -> SubscribeMsg:
    size = len(buf)
    if size != SUBSCRIBE.size:
        raise WireError(f"Subscribe: {size} bytes, expected {SUBSCRIBE.size} bytes")
    msg_type, udp_port = SUBSCRIBE.unpack_from(buf)
    if msg_type != MsgType.SUBSCRIBE:
        raise WireError(f"Subscribe: type {msg_type}, expected {MsgType.SUBSCRIBE}")
    return SubscribeMsg(udp_port)


# ---------------------------------------------------------------------------
# ResendReq: subscriber -> publisher, asks for seqs [first, last] inclusive
# payload: type:u8 epoch:u64 first:u64 last:u64  -> 25 bytes
# GUIDE calls them from/to; `from` is a Python keyword, so first/last
# RESEND_REQ = struct.Struct(...)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ResendReqMsg:
    epoch: int
    first: int
    last: int


def encode_resend_req(epoch: int, first: int, last: int) -> bytes:
    return _frame(RESEND_REQ.pack(MsgType.RESEND_REQ, epoch, first, last))


def decode_resend_req(buf: bytes) -> ResendReqMsg:
    # checks: exact size, type, first <= last
    size = len(buf)
    if size != RESEND_REQ.size:
        raise WireError(f"ResendReq: {size} bytes, expected {RESEND_REQ.size} bytes")
    msg_type, epoch, first, last = RESEND_REQ.unpack_from(buf)
    if msg_type != MsgType.RESEND_REQ:
        raise WireError(f"ResendReq: type {msg_type}, expected {MsgType.RESEND_REQ}")
    if first > last:
        raise WireError(f"ResendReq: first > last ({first} > {last})")
    return ResendReqMsg(epoch, first, last)


# ---------------------------------------------------------------------------
# SnapReq: subscriber -> snapcache/publisher
# payload: type:u8 min_epoch:u64  -> 9 bytes
# min_epoch = highest epoch this client has seen on the stream, else 0
# SNAP_REQ = struct.Struct(...)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SnapReqMsg:
    min_epoch: int


def encode_snap_req(min_epoch: int) -> bytes:
    return _frame(SNAP_REQ.pack(MsgType.SNAP_REQ, min_epoch))


def decode_snap_req(buf: bytes) -> SnapReqMsg:
    # checks: exact size, type
    size = len(buf)
    if size != SNAP_REQ.size:
        raise WireError(f"SnapReq: {size} bytes, expected {SNAP_REQ.size} bytes")
    msg_type, min_epoch = SNAP_REQ.unpack_from(buf)
    if msg_type != MsgType.SNAP_REQ:
        raise WireError(f"SnapReq: type {msg_type}, expected {MsgType.SNAP_REQ}")
    return SnapReqMsg(min_epoch)


# ---------------------------------------------------------------------------
# PubReport: publisher -> checker, once per tick
# payload: type:u8 ts_ns:i64 epoch:u64 seq:u64 hash:u64  -> 33 bytes
# PUB_REPORT = struct.Struct(...)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PubReportMsg:
    ts_ns: int
    epoch: int
    seq: int
    hash: int


def encode_pub_report(ts_ns: int, epoch: int, seq: int, hash: int) -> bytes:
    return _frame(PUB_REPORT.pack(MsgType.PUB_REPORT, ts_ns, epoch, seq, hash))


def decode_pub_report(buf: bytes) -> PubReportMsg:
    # checks: exact size, type
    size = len(buf)
    if size != PUB_REPORT.size:
        raise WireError(f"PubReport: {size} bytes, expected {PUB_REPORT.size} bytes")
    msg_type, ts_ns, epoch, seq, hash = PUB_REPORT.unpack_from(buf)
    if msg_type != MsgType.PUB_REPORT:
        raise WireError(f"PubReport: type {msg_type}, expected {MsgType.PUB_REPORT}")
    return PubReportMsg(ts_ns, epoch, seq, hash)


# ---------------------------------------------------------------------------
# Cut: server -> client, sent just before closing a stuck client (M7)
# payload: type:u8 reason:u8  -> 2 bytes
# GUIDE defines no reason codes yet; any u8 decodes
# CUT = struct.Struct(...)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CutMsg:
    reason: int


def encode_cut(reason: int) -> bytes:
    return _frame(CUT.pack(MsgType.CUT, reason))


def decode_cut(buf: bytes) -> CutMsg:
    # checks: exact size, type
    size = len(buf)
    if size != CUT.size:
        raise WireError(f"Cut: {size} bytes, expected {CUT.size} bytes")
    msg_type, reason = CUT.unpack_from(buf)
    if msg_type != MsgType.CUT:
        raise WireError(f"Cut: type {msg_type}, expected {MsgType.CUT}")
    return CutMsg(reason)


# ---------------------------------------------------------------------------
# Snapshot: publisher/snapcache -> subscriber, the full book at (epoch, seq)
# payload: header + n entries
#   header: type:u8 epoch:u64 seq:u64 n:u32           -> 21 bytes
#   entry:  side:u8 price:i64 qty:i64 (same as ENTRY)  -> 17 bytes
# largest n that fits MAX_FRAME: (65_536 - 21) // 17 = 3_853
# SNAPSHOT_HEADER = struct.Struct(...)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SnapshotMsg:
    epoch: int
    seq: int
    levels: Mapping[tuple[int, int], int]


def encode_snapshot(
    epoch: int, seq: int, levels: Mapping[tuple[int, int], int]
) -> bytes:
    # levels is OrderBook.levels: (side, price) -> qty, every qty > 0
    # raise WireError if the payload would exceed MAX_FRAME
    raise NotImplementedError


def decode_snapshot(buf: bytes) -> SnapshotMsg:
    # checks, in order:
    #   size >= header size, type, exact size header + 17n
    #   per entry: side <= 1, price >= 0, qty > 0 (a snapshot lists only
    #   levels that exist, so qty 0 is invalid here, unlike in a Diff)
    #   no duplicate (side, price): a dict would silently keep the last one
    raise NotImplementedError


# ---------------------------------------------------------------------------
# Report: subfleet -> checker, once per tick, one entry per subscriber
# payload: header + k entries
#   header: type:u8 fleet_id:u16 ts_ns:i64 k:u16                    -> 13 bytes
#   entry:  sub_id:u16 state:u8 epoch:u64 seq:u64 hash:u64          -> 27 bytes
# REPORT_HEADER = struct.Struct(...)
# REPORT_ENTRY = struct.Struct(...)
# ---------------------------------------------------------------------------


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
    # raise WireError if the payload would exceed MAX_FRAME
    return _frame(REPORT.pack(MsgType.REPORT, fleet_id, ts_ns, len(subs))) + b"".join(
        [
            REPORT_ENTRY.pack(sub.sub_id, sub.state, sub.epoch, sub.seq, sub.hash)
            for sub in subs
        ]
    )


def decode_report(buf: bytes) -> ReportMsg:
    # checks: size >= header size, type, exact size header + 27k
    # per entry: state is a valid SubState (same trick as SIDES)
    size = len(buf)
    if size != REPORT.size:
        raise WireError(f"Report: {size} bytes, expected {REPORT.size} bytes")
    msg_type, fleet_id, ts_ns, k = REPORT.unpack_from(buf)
    if msg_type != MsgType.REPORT:
        raise WireError(f"Report: type {msg_type}, expected {MsgType.REPORT}")
    expected = REPORT.size + REPORT_ENTRY.size * k
    if size != expected:
        raise WireError(f"Report: {size} bytes, expected {expected} for k={k}")
    out: list[SubReport] = []
    append = out.append
    for sub_id, state, epoch, seq, hash in REPORT_ENTRY.iter_unpack(buf[REPORT.size :]):
        if state > 3:
            raise WireError(f"Report: invalid state {state}")
        append(SubReport(sub_id, SubState(state), epoch, seq, hash))
    return ReportMsg(fleet_id, ts_ns, tuple(out))


# ---------------------------------------------------------------------------
# ResendResp: publisher -> subscriber, answer to a ResendReq
# payload: header + `count` raw Diff datagrams, concatenated
#   header: type:u8 status:u8 count:u32  -> 6 bytes
#   each diff is self-delimiting: read its n at offset 25, size = 27 + 17n
# the publisher passes ring bytes straight through: no re-encoding
# RESEND_RESP_HEADER = struct.Struct(...)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ResendRespMsg:
    status: ResendStatus
    diffs: tuple[DiffMsg, ...]


def encode_resend_resp(status: ResendStatus, diffs: Sequence[bytes]) -> bytes:

    return _frame(RESEND_RESP.pack(MsgType.RESEND_RESP, status, len(diffs))) + b"".join(
        diffs
    )
    # diffs are already-encoded Diff datagrams from the ring
    # GONE / WRONG_EPOCH carry count 0
    # raise WireError if the payload would exceed MAX_FRAME


def decode_resend_resp(buf: bytes) -> ResendRespMsg:
    # checks: size >= header size, type, valid status,
    #   status != OK requires count == 0
    # walk a cursor `count` times:
    #   enough bytes left for a diff header?
    #   read n at cursor + 25, size = 27 + 17n, enough bytes left for it?
    #   decode_diff(buf[cursor : cursor + size]), cursor += size
    # after the loop the cursor must land exactly on len(buf)
    size = len(buf)
    if size != RESEND_RESP.size:
        raise WireError(f"ResendResp: {size} bytes, expected {RESEND_RESP.size} bytes")
    msg_type, status, count = RESEND_RESP.unpack_from(buf)
    if msg_type != MsgType.RESEND_RESP:
        raise WireError(f"ResendResp: type {msg_type}, expected {MsgType.RESEND_RESP}")
    if status != ResendStatus.OK and count != 0:
        raise WireError(f"ResendResp: status {status} requires count == 0")
    expected = RESEND_RESP.size + diff_size * count
    if size != expected:
        raise WireError(
            f"ResendResp: {size} bytes, expected {expected} for count={count}"
        )
    
