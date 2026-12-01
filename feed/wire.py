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


# the format of the header message is:
# 1 byte: message type
# 8 bytes: epoch
# 8 bytes: sequence number
# 8 bytes: scheduled time in nanoseconds
# 2 bytes: number of changes
DIFF_HEADER: Final = struct.Struct("<BQQqH")
HELLO: Final = struct.Struct("<BQQ")  # 8 bytes: epoch, 8 bytes: sequence number

# the format of the entry message is:
# 1 byte: side
# 8 bytes: price
# 8 bytes: quantity
ENTRY: Final = struct.Struct("<Bqq")

FRAME_LENGTH: Final = struct.Struct("<I")  # 4 bytes: frame length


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
    raise NotImplementedError


def decode_subscribe(buf: bytes) -> SubscribeMsg:
    # checks: exact size, type
    # open question: is udp_port 0 a valid port to send diffs to?
    raise NotImplementedError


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
    raise NotImplementedError


def decode_resend_req(buf: bytes) -> ResendReqMsg:
    # checks: exact size, type, first <= last
    raise NotImplementedError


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
    raise NotImplementedError


def decode_snap_req(buf: bytes) -> SnapReqMsg:
    # checks: exact size, type
    raise NotImplementedError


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
    raise NotImplementedError


def decode_pub_report(buf: bytes) -> PubReportMsg:
    # checks: exact size, type
    raise NotImplementedError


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
    raise NotImplementedError


def decode_cut(buf: bytes) -> CutMsg:
    # checks: exact size, type
    raise NotImplementedError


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
    raise NotImplementedError


def decode_report(buf: bytes) -> ReportMsg:
    # checks: size >= header size, type, exact size header + 27k
    # per entry: state is a valid SubState (same trick as SIDES)
    raise NotImplementedError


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
    
    return _frame(RESEND_RESP.pack(MsgType.RESEND_RESP, status, n) + b"".join(diffs))
    # diffs are already-encoded Diff datagrams from the ring
    # GONE / WRONG_EPOCH carry count 0
    # raise WireError if the payload would exceed MAX_FRAME
    raise NotImplementedError


def decode_resend_resp(buf: bytes) -> ResendRespMsg:
    # checks: size >= header size, type, valid status,
    #   status != OK requires count == 0
    # walk a cursor `count` times:
    #   enough bytes left for a diff header?
    #   read n at cursor + 25, size = 27 + 17n, enough bytes left for it?
    #   decode_diff(buf[cursor : cursor + size]), cursor += size
    # after the loop the cursor must land exactly on len(buf)
    raise NotImplementedError
