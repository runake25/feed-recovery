import asyncio
import time
from asyncio import IncompleteReadError

from feed.book import OrderBook
from feed.config import Config
from feed.fault import Dropper
from feed.gen import FeedGenerator
from feed.net import read_frame
from feed.wire import (
    ResendReqMsg,
    ResendStatus,
    SubscribeMsg,
    WireError,
    decode_resend_req,
    decode_snap_req,
    decode_subscribe,
    encode_diff,
    encode_hello,
    encode_resend_resp,
    encode_snapshot,
)


class Publisher:
    def __init__(self, config: Config, seed_id: int) -> None:
        self.config = config

        self.epoch: int = time.time_ns()

        self.seq: int = 0
        self.gen: FeedGenerator = FeedGenerator(seed_id)
        self.dropper: Dropper | None = None
        self.book: OrderBook = OrderBook()
        self.gen.seed_book(self.book)
        self.ring: list[tuple[int, bytes] | None] = [None] * config.ring_depth

        self.subscribers: set[tuple[str, int]] = set()
        self.transport: asyncio.DatagramTransport | None = None
        self.control_server: asyncio.Server | None = None
        self.snapshot_server: asyncio.Server | None = None
        self.resend_server: asyncio.Server | None = None

        self.missed_ticks: int = 0
        self.resends_served: int = 0
        self.checkpoints: dict[int, int] = {}

    def tick(self, sched_ns: int) -> None:
        if sched_ns < 0:
            raise ValueError(f"Invalid schedule time: {sched_ns}")
        if self.transport is None:
            raise RuntimeError("Transport not initialized")
        diff = self.gen.next_diff()
        self.book.apply(diff)
        self.seq += 1
        diff_frame = encode_diff(self.epoch, self.seq, sched_ns, diff)

        self.ring[self.seq % self.config.ring_depth] = (self.seq, diff_frame)
        if self.dropper is not None:
            outgoing = self.dropper.route(self.seq, diff_frame)
        else:
            outgoing = [diff_frame]
        for frame in outgoing:
            for addr, port in self.subscribers:
                self.transport.sendto(frame, (addr, port))

        # i want to perform the checkpoints[seq] = book.hash if seq % 100 == 0
        if self.seq % self.config.checkpoint_interval == 0:
            self.checkpoints[self.seq] = self.book.hash

    def snapshot_frame(self) -> bytes:
        return encode_snapshot(self.epoch, self.seq, self.book.levels)

    def resend_frames(self, first: int, last: int) -> list[bytes] | None:
        if first < 1 or last > self.seq or last - first + 1 > self.config.max_gap:
            return None
        frames: list[bytes] = []
        for wanted in range(first, last + 1):
            index = wanted % self.config.ring_depth
            entry = self.ring[index]
            if entry is None:
                return None
            stored_seq, frame = entry
            if stored_seq != wanted:
                return None
            frames.append(frame)
        return frames

    async def start(self) -> None:
        event_loop = asyncio.get_running_loop()
        self.transport, _ = await event_loop.create_datagram_endpoint(
            asyncio.DatagramProtocol,
            local_addr=(self.config.host, 0),
        )
        self.control_server = await asyncio.start_server(
            self.handle_control, self.config.host, self.config.control_port
        )
        self.snapshot_server = await asyncio.start_server(
            self.handle_snapshot, self.config.host, self.config.snapshot_port
        )
        self.resend_server = await asyncio.start_server(
            self.handle_resend, self.config.host, self.config.retransmit_port
        )

    async def run(self, stop: asyncio.Event) -> None:
        start_mono = time.monotonic_ns()
        start_wall = time.time_ns()
        k = 0
        while not stop.is_set():
            due_mono = start_mono + self.config.tick_ns * k
            due_wall = start_wall + self.config.tick_ns * k
            wait = due_mono - time.monotonic_ns()
            await asyncio.sleep(wait / 1e9)
            if stop.is_set():
                break
            late = time.monotonic_ns() - due_mono
            if late >= self.config.tick_ns:
                self.missed_ticks += 1
            self.tick(due_wall)
            k += 1

    async def handle_snapshot(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            request: bytes = await read_frame(reader)
            _ = decode_snap_req(request)
            writer.write(self.snapshot_frame())
            await writer.drain()
        except IncompleteReadError, WireError, ConnectionResetError:
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    async def handle_resend(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            request: bytes = await read_frame(reader)
            resend_req: ResendReqMsg = decode_resend_req(request)
            frames = self.resend_frames(resend_req.first, resend_req.last)
            if resend_req.epoch != self.epoch:
                writer.write(encode_resend_resp(ResendStatus.WRONG_EPOCH, []))
            elif frames is None:
                writer.write(encode_resend_resp(ResendStatus.GONE, []))
            else:
                writer.write(encode_resend_resp(ResendStatus.OK, frames))
                self.resends_served += 1
            await writer.drain()
        except IncompleteReadError, WireError, ConnectionResetError:
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    async def handle_control(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        addr = None
        try:
            request: bytes = await read_frame(reader)
            subscribe_msg: SubscribeMsg = decode_subscribe(request)
            host, _ = writer.get_extra_info("peername")
            addr = (host, subscribe_msg.udp_port)
            self.subscribers.add(addr)
            writer.write(encode_hello(self.epoch, self.seq))
            await writer.drain()
            await reader.read()
        except IncompleteReadError, WireError, ConnectionResetError:
            pass
        finally:
            if addr is not None:
                self.subscribers.discard(addr)
            writer.close()
            await writer.wait_closed()
