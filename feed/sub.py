import asyncio
from asyncio import IncompleteReadError
from dataclasses import dataclass, field
from typing import assert_never

from feed.book import OrderBook
from feed.config import Config
from feed.net import read_frame
from feed.wire import (
    DiffMsg,
    ResendRespMsg,
    ResendStatus,
    SnapshotMsg,
    SubState,
    WireError,
    decode_diff,
    decode_hello,
    decode_resend_resp,
    decode_snapshot,
    encode_resend_req,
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

    # the (first, last) currently in flight.
    outstanding_resend: tuple[int, int] | None = None
    retried: bool = False

    duplicates: int = 0
    gaps: int = 0
    resend_requests: int = 0
    snapshot_loads: int = 0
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


@dataclass(frozen=True, slots=True)
class GotResend:
    first: int
    last: int
    msg: ResendRespMsg


@dataclass(frozen=True, slots=True)
class ResendTimeout:
    first: int
    last: int


@dataclass(frozen=True, slots=True)
class SendResendReq:
    epoch: int
    first: int
    last: int


type Event = Start | GotDiff | GotSnapshot | SessionClosed | GotResend | ResendTimeout

type Action = SendSnapReq | SendResendReq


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
    sub.snapshot_loads += 1
    sub.outstanding_resend = None
    sub.retried = False


def _on_diff(sub: Sub, msg: DiffMsg) -> list[Action]:
    if sub.state in (SubState.INIT, SubState.SYNCING):
        sub.pending[msg.seq] = msg
        return []
    if msg.seq < sub.expected:
        sub.duplicates += 1
        return []
    if sub.state == SubState.LIVE and msg.seq == sub.expected:
        _apply(sub, msg)
        return []
    if sub.state == SubState.LIVE:
        sub.gaps += 1
    sub.pending[msg.seq] = msg
    return advance(sub)


def _on_snapshot(sub: Sub, msg: SnapshotMsg) -> list[Action]:
    if sub.state != SubState.SYNCING:
        return []  # late or unwanted snapshot
    _load_snapshot(sub, msg)
    return advance(sub)


def _on_resend(sub: Sub, first: int, last: int, msg: ResendRespMsg) -> list[Action]:
    if (first, last) != sub.outstanding_resend:
        return []
    if msg.status != ResendStatus.OK:
        return _on_resend_failed(sub, first, last)
    sub.outstanding_resend = None
    sub.retried = False
    # add each diff in msg.diff whose seq >= expected to pending
    for diff in msg.diffs:
        if diff.seq >= sub.expected:
            sub.pending[diff.seq] = diff
    return advance(sub)


def _on_resend_failed(sub: Sub, first: int, last: int) -> list[Action]:
    if (first, last) != sub.outstanding_resend:
        return []
    if not sub.retried:
        sub.retried = True
        sub.outstanding_resend = None
        return advance(sub)
    return _to_snapshot(sub)


def _to_snapshot(sub: Sub) -> list[Action]:
    sub.outstanding_resend = None
    sub.retried = False
    sub.state = SubState.SYNCING
    return [SendSnapReq(min_epoch=sub.highest_epoch)]


def advance(sub: Sub) -> list[Action]:
    while sub.expected in sub.pending:
        msg: DiffMsg = sub.pending.pop(sub.expected)
        _apply(sub, msg)
    if not sub.pending:
        sub.state = SubState.LIVE
        sub.outstanding_resend = None
        sub.retried = False
        return []
    if (
        not sub.config.resend_enabled
        or max(sub.pending) - sub.expected > sub.config.max_gap
    ):
        return _to_snapshot(sub)
    # recovering
    sub.state = SubState.RECOVERING
    if sub.outstanding_resend is None:
        last = min(sub.pending) - 1
        sub.outstanding_resend = (sub.expected, last)
        sub.resend_requests += 1
        return [SendResendReq(sub.epoch, sub.expected, last)]

    return []


def step(sub: Sub, event: Event) -> list[Action]:
    match event:
        case GotDiff(msg):
            return _on_diff(sub, msg)
        case GotSnapshot(msg):
            return _on_snapshot(sub, msg)
        case Start():
            return _to_snapshot(sub)
        case SessionClosed():
            sub.state = SubState.INIT
            sub.outstanding_resend = None
            sub.retried = False
            return []
        case GotResend(first, last, msg):
            return _on_resend(sub, first, last, msg)
        case ResendTimeout(first, last):
            return _on_resend_failed(sub, first, last)
        case _:
            assert_never(event)


class Subscriber:
    def __init__(
        self,
        config: Config,
        control_port: int,
        snapshot_port: int,
        retransmit_port: int,
    ) -> None:
        self.config = config
        self.control_port = control_port
        self.snapshot_port = snapshot_port
        self.retransmit_port = retransmit_port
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

    async def fetch_resend(self, epoch: int, first: int, last: int) -> None:
        try:
            async with asyncio.timeout(self.config.retransmit_timeout_ns / 1e9):
                reader, writer = await asyncio.open_connection(
                    self.config.host, self.retransmit_port
                )
                try:
                    request = encode_resend_req(epoch, first, last)
                    writer.write(request)
                    await writer.drain()
                    frame: bytes = await read_frame(reader)
                    msg: ResendRespMsg = decode_resend_resp(frame)
                finally:
                    writer.close()
                    await writer.wait_closed()
        except TimeoutError, IncompleteReadError, WireError, OSError:
            self._execute(step(self.sub, ResendTimeout(first, last)))
        else:
            self._execute(step(self.sub, GotResend(first, last, msg)))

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
                case SendResendReq(epoch, first, last):
                    task = asyncio.create_task(self.fetch_resend(epoch, first, last))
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
