from dataclasses import dataclass, field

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
