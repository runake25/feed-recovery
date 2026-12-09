from collections import Counter

import pytest

from feed.book import OrderBook
from feed.config import Config
from feed.gen import FeedGenerator
from feed.pub import Publisher
from feed.wire import FRAME_LENGTH, decode_diff, decode_snapshot


class _FakeTransport:
    def __init__(self) -> None:
        self.sent: list[tuple[bytes, tuple[str, int]]] = []

    def sendto(self, data: bytes, addr: tuple[str, int]) -> None:
        self.sent.append((data, addr))


def _publisher() -> tuple[Publisher, _FakeTransport]:
    pub = Publisher(Config(), seed_id=7)
    transport = _FakeTransport()
    pub.transport = transport  # type: ignore[assignment]
    return pub, transport


def _tick(pub: Publisher, n: int) -> None:
    for i in range(n):
        pub.tick(i)


def test_seq_counts_one_two_three() -> None:
    pub, transport = _publisher()
    pub.subscribers.add(("127.0.0.1", 1))
    _tick(pub, 3)
    assert pub.seq == 3
    msgs = [decode_diff(data) for data, _ in transport.sent]
    assert [msg.seq for msg in msgs] == [1, 2, 3]
    assert {msg.epoch for msg in msgs} == {pub.epoch}


def test_replay_of_sent_diffs_matches_the_book() -> None:
    # seed_book and next_diff share one generator. The reference must seed
    # its book before any diff, or its sequence will not be the publisher's.
    pub, transport = _publisher()
    pub.subscribers.add(("127.0.0.1", 1))
    _tick(pub, 10)
    reference = OrderBook()
    FeedGenerator(7).seed_book(reference)
    for data, _ in transport.sent:
        reference.apply(decode_diff(data).diff)
    assert reference.hash == pub.book.hash


def test_one_datagram_per_subscriber_per_tick() -> None:
    pub, transport = _publisher()
    addrs = {("127.0.0.1", 1), ("127.0.0.1", 2), ("127.0.0.1", 3)}
    pub.subscribers.update(addrs)
    _tick(pub, 2)
    assert len(transport.sent) == 6
    assert Counter(addr for _, addr in transport.sent) == dict.fromkeys(addrs, 2)


def test_zero_subscribers_still_ticks() -> None:
    pub, transport = _publisher()
    _tick(pub, 3)
    assert pub.seq == 3
    assert transport.sent == []


def test_checkpoints_record_every_hundredth_seq() -> None:
    pub, _ = _publisher()
    _tick(pub, 100)
    assert pub.checkpoints == {100: pub.book.hash}

    pub, _ = _publisher()
    _tick(pub, 250)
    assert set(pub.checkpoints) == {100, 200}


def test_tick_without_a_transport_raises() -> None:
    pub = Publisher(Config(), seed_id=7)
    with pytest.raises(RuntimeError):
        pub.tick(0)


def test_snapshot_frame_round_trip() -> None:
    pub, _ = _publisher()
    _tick(pub, 4)
    msg = decode_snapshot(pub.snapshot_frame()[FRAME_LENGTH.size :])
    assert msg.epoch == pub.epoch
    assert msg.seq == pub.seq
    assert msg.levels == pub.book.levels
