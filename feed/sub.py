from dataclasses import dataclass, field
from typing import assert_never

from feed.book import OrderBook
from feed.config import Config
from feed.wire import DiffMsg, SnapshotMsg, SubState


@dataclass(slots=True)
class Sub:
    config: Config

    epoch: int = 0
    highest_epoch: int = 0

    state: SubState = SubState.INIT
    expected: int = 0
    pending: dict[int, DiffMsg] = field(default_factory=dict)
    book: OrderBook = field(default_factory=OrderBook)

    duplicates: int = 0
    unplanned_gaps: int = 0
    integrity_errors: int = 0
    checkpoints: dict[int, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Start:
    pass


@dataclass(frozen=True, slots=True)
class GotDiff:
    msg: DiffMsg


@dataclass(frozen=True, slots=True)
class GotSnapshot:
    msg: SnapshotMsg


@dataclass(frozen=True, slots=True)
class SessionClosed:
    pass


@dataclass(frozen=True, slots=True)
class SendSnapReq:
    min_epoch: int


type Event = Start | GotDiff | GotSnapshot | SessionClosed

type Action = SendSnapReq  # add sendresendreq later on


def _apply(sub: Sub, msg: DiffMsg) -> None:
    sub.book.apply(msg.diff)
    if sub.expected % sub.config.checkpoint_interval == 0:
        # compare full recompute of the book with the running hash
        if sub.book.full_hash() != sub.book.hash:
            sub.integrity_errors += 1
        sub.checkpoints[sub.expected] = sub.book.hash
    sub.expected += 1


def _load_snapshot(sub: Sub, msg: SnapshotMsg) -> None:
    new_orderbook = OrderBook()
    for (side, price), qty in msg.levels.items():
        new_orderbook.set_level(side, price, qty)
    sub.book = new_orderbook
    sub.epoch = msg.epoch
    sub.highest_epoch = max(sub.highest_epoch, msg.epoch)
    sub.expected = msg.seq + 1
    sub.pending = {k: v for k, v in sub.pending.items() if k > msg.seq}


def _on_diff(sub: Sub, msg: DiffMsg) -> list[Action]:
    if sub.state in (SubState.INIT, SubState.SYNCING):
        sub.pending[msg.seq] = msg
        return []
    if msg.seq < sub.expected:
        sub.duplicates += 1
        return []
    if msg.seq == sub.expected:
        _apply(sub, msg)
        return []
    sub.unplanned_gaps += 1
    sub.pending[msg.seq] = msg
    sub.state = SubState.SYNCING
    return [SendSnapReq(min_epoch=sub.highest_epoch)]


def _on_snapshot(sub: Sub, msg: SnapshotMsg) -> list[Action]:
    if sub.state != SubState.SYNCING:
        return []  # late or unwanted snapshot
    _load_snapshot(sub, msg)
    return advance(sub)


def advance(sub: Sub) -> list[Action]:

    while sub.expected in sub.pending:
        msg: DiffMsg = sub.pending.pop(sub.expected)
        _apply(sub, msg)
    if not sub.pending:
        sub.state = SubState.LIVE
        return []
    sub.state = SubState.SYNCING
    return [SendSnapReq(min_epoch=sub.highest_epoch)]


def step(sub: Sub, event: Event) -> list[Action]:
    match event:
        case GotDiff(msg):
            return _on_diff(sub, msg)
        case GotSnapshot(msg):
            return _on_snapshot(sub, msg)
        case Start():
            sub.state = SubState.SYNCING
            return [SendSnapReq(min_epoch=sub.highest_epoch)]
        case SessionClosed():
            sub.state = SubState.INIT
            return []
        case _ as unreachable:
            assert_never(unreachable)


# class Subscriber:
#     def __init__(self, config: Config, seed_id: int) -> None:
#         pass

#     def step(self, sched_ns: int) -> None:
#         pass

#     def _apply_diff(self, diff: Diff) -> None:
#         pass

#     def _load_snapshot(self, snapshot: Snapshot) -> None:
#         pass

#     def advance(self, sched_ns: int) -> None:
#         pass
