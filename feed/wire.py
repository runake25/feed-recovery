import struct
from dataclasses import dataclass
from enum import IntEnum

from feed.book import SIDES, Diff, LevelChange, Side

# the format of the header message is:
# 1 byte: message type
# 8 bytes: epoch
# 8 bytes: sequence number
# 8 bytes: scheduled time in nanoseconds
# 2 bytes: number of changes

# the format of the entry message is:
# 1 byte: side
# 8 bytes: price
# 8 bytes: quantity
ENTRY = struct.Struct("<Bqq")

DIFF_HEADER = struct.Struct("<BQQqH")


@dataclass(frozen=True, slots=True)
class DiffMsg:
    epoch: int
    seq: int
    sched_ns: int
    diff: Diff


class WireError(ValueError):
    """Raised by every decoder for malformed input."""


class MsgType(IntEnum):
    DIFF = 1
    SUBSCRIBE = 2
    HELLO = 3
    RESENDREQ = 4
    RESENDRESP = 5
    SNAPREQ = 6
    SNAPSHOT = 7
    REPORT = 8
    PUBREPORT = 9
    CUT = 10


def encode_diff(epoch: int, seq: int, sched_ns: int, diff: Diff) -> bytes:
    # A list comprehension, not a generator: measured faster at p50 and in the tail
    # (generator start-up and per-item resume cost more than the list).
    changes = diff.changes
    header = DIFF_HEADER.pack(MsgType.DIFF, epoch, seq, sched_ns, len(changes))
    entries = b"".join([ENTRY.pack(c.side, c.price, c.new_qty) for c in changes])
    msg = header + entries
    if len(msg) > 1200:
        raise WireError(f"Diff message too large: {len(msg)} bytes")
    return msg


def decode_diff(msg: bytes) -> DiffMsg:
    if len(msg) > 1200:
        raise WireError(f"Diff message too large: {len(msg)} bytes")
    if len(msg) < DIFF_HEADER.size:
        raise WireError(f"Diff message too small: {len(msg)} bytes")

    header = DIFF_HEADER.unpack_from(msg)
    msg_type, epoch, seq, sched_ns, num_changes = header
    if msg_type != MsgType.DIFF:
        raise WireError(f"Expected message type {MsgType.DIFF}, got {msg_type}")
    expected = DIFF_HEADER.size + ENTRY.size * num_changes
    if len(msg) != expected:
        raise WireError(f"Expected {expected} bytes (n={num_changes}), got {len(msg)}")
    out: list[LevelChange] = []
    for side, price, new_qty in ENTRY.iter_unpack(msg[DIFF_HEADER.size :]):
        if side > 1:
            raise WireError(f"Invalid side: {side}")
        if price < 0:
            raise WireError(f"Invalid price: {price}")
        if new_qty < 0:
            raise WireError(f"Invalid new quantity: {new_qty}")
        out.append(LevelChange(side=SIDES[side], price=price, new_qty=new_qty))

    return DiffMsg(epoch=epoch, seq=seq, sched_ns=sched_ns, diff=Diff(tuple(out)))


if __name__ == "__main__":
    print(
        encode_diff(
            1, 1, 1, Diff(changes=(LevelChange(side=Side.BID, price=100, new_qty=100),))
        )
    )
