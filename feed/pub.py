import asyncio
import time

from feed.book import OrderBook
from feed.config import Config
from feed.gen import FeedGenerator
from feed.wire import encode_diff, encode_snapshot


class Publisher:
    def __init__(self, config: Config, seed_id: int) -> None:
        self.config = config

        self.epoch: int = time.time_ns()

        self.seq: int = 0
        self.gen: FeedGenerator = FeedGenerator(seed_id)
        self.book: OrderBook = OrderBook()
        self.gen.seed_book(self.book)

        self.subscribers: set[tuple[str, int]] = set()
        self.transport: asyncio.DatagramTransport | None = None

        self.missed_ticks: int = 0
        self.checkpoints: dict[int, int] = {}

    def start(self) -> None:
        pass

    def tick(self, sched_ns: int) -> None:
        if sched_ns < 0:
            raise ValueError(f"Invalid schedule time: {sched_ns}")
        if self.transport is None:
            raise RuntimeError("Transport not initialized")
        diff = self.gen.next_diff()
        self.book.apply(diff)
        self.seq += 1
        diff_frame = encode_diff(self.epoch, self.seq, sched_ns, diff)
        for addr, port in self.subscribers:
            self.transport.sendto(diff_frame, (addr, port))
        # i want to perform the checkpoints[seq] = book.hash if seq % 100 == 0
        if self.seq % self.config.checkpoint_interval == 0:
            self.checkpoints[self.seq] = self.book.hash

    def run(self) -> None:
        pass

    def snapshot_frame(self) -> bytes:
        return encode_snapshot(self.epoch, self.seq, self.book.levels)
