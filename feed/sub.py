import asyncio
from dataclasses import dataclass, field
from typing import assert_never

from feed.book import OrderBook
from feed.config import Config
from feed.net import read_frame
from feed.wire import (
    DiffMsg,
    SnapshotMsg,
    SubState,
    WireError,
    decode_diff,
    decode_hello,
    decode_snapshot,
    encode_snap_req,
    encode_subscribe,
)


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
        case _:
            assert_never(event)


class Subscriber:
    def __init__(self, config: Config, control_port: int, snapshot_port: int) -> None:
        self.config = config
        self.control_port = control_port
        self.snapshot_port = snapshot_port
        self.sub = Sub(config)
        self.transport: asyncio.DatagramTransport | None = None
        self.tasks: set[asyncio.Task[None]] = set()
        self.wire_errors: int = 0

    async def run(self, stop: asyncio.Event) -> None:
        event_loop = asyncio.get_running_loop()
        self.transport, _ = await event_loop.create_datagram_endpoint(
            lambda: DiffProtocol(self),
            local_addr=(self.config.host, 0),
        )
        _, udp_port = self.transport.get_extra_info("sockname")

        try:
            reader, writer = await asyncio.open_connection(
                self.config.host, self.control_port
            )
            try:
                request: bytes = encode_subscribe(udp_port)
                writer.write(request)
                await writer.drain()
                frame: bytes = await read_frame(reader)
                _ = decode_hello(frame)
                self._execute(step(self.sub, Start()))

                read_task: asyncio.Task[bytes] = asyncio.create_task(reader.read())
                stop_task: asyncio.Task[bool] = asyncio.create_task(stop.wait())
                done, pending = await asyncio.wait(
                    [read_task, stop_task], return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()
                if read_task in done:
                    if not read_task.cancelled():
                        read_task.exception()
                self._execute(step(self.sub, SessionClosed()))

            finally:
                writer.close()
                await writer.wait_closed()
        finally:
            self.transport.close()

    async def fetch_snapshot(self, min_epoch: int) -> None:
        reader, writer = await asyncio.open_connection(
            self.config.host, self.snapshot_port
        )
        try:
            request: bytes = encode_snap_req(min_epoch)
            writer.write(request)
            await writer.drain()
            frame: bytes = await read_frame(reader)
            msg: SnapshotMsg = decode_snapshot(frame)

        finally:
            writer.close()
            await writer.wait_closed()

        self._execute(step(self.sub, GotSnapshot(msg)))

    def on_datagram(self, data: bytes) -> None:
        try:
            diff_msg = decode_diff(data)
        except WireError:
            self.wire_errors += 1
            return
        self._execute(step(self.sub, GotDiff(diff_msg)))

    def _execute(self, actions: list[Action]) -> None:
        for action in actions:
            match action:
                case SendSnapReq(min_epoch):
                    task = asyncio.create_task(self.fetch_snapshot(min_epoch))
                    self.tasks.add(task)
                    task.add_done_callback(self.tasks.discard)
                case _:
                    assert_never(action)


class DiffProtocol(asyncio.DatagramProtocol):
    def __init__(self, subscriber: Subscriber) -> None:
        super().__init__()
        self.subscriber = subscriber

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.subscriber.on_datagram(data)
