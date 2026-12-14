import asyncio

from feed.config import Config
from feed.fault import Dropper
from feed.net import read_frame
from feed.pub import Publisher
from feed.wire import (
    ResendRespMsg,
    ResendStatus,
    decode_diff,
    decode_resend_resp,
    encode_resend_req,
)

_SMALL = Config(cache_ttl_ns=20_000_000, max_gap=5, ring_depth=10)


class _FakeTransport:
    def __init__(self) -> None:
        self.sent: list[tuple[bytes, tuple[str, int]]] = []

    def sendto(self, data: bytes, addr: tuple[str, int]) -> None:
        self.sent.append((data, addr))


def _publisher(
    config: Config | None = None, subscribers: int = 1
) -> tuple[Publisher, _FakeTransport]:
    pub = Publisher(config or Config(), seed_id=7)
    transport = _FakeTransport()
    pub.transport = transport  # type: ignore[assignment]
    for port in range(1, subscribers + 1):
        pub.subscribers.add(("127.0.0.1", port))
    return pub, transport


def _tick(pub: Publisher, n: int) -> None:
    for i in range(n):
        pub.tick(i)


def test_ring_returns_the_exact_bytes_that_were_sent() -> None:
    pub, transport = _publisher()
    _tick(pub, 5)
    frames = pub.resend_frames(2, 4)
    assert frames is not None
    sent = [data for data, _ in transport.sent[1:4]]
    assert frames == sent
    assert all(a is b for a, b in zip(frames, sent, strict=True))


def test_resend_frames_refuses_unservable_ranges() -> None:
    pub, _ = _publisher(_SMALL)
    _tick(pub, 6)
    assert pub.resend_frames(4, 7) is None
    assert pub.resend_frames(0, 2) is None
    assert pub.resend_frames(1, 6) is None
    assert pub.resend_frames(2, 6) is not None


def test_resend_frames_refuses_a_range_overwritten_by_the_wrap() -> None:
    pub, transport = _publisher(_SMALL)
    _tick(pub, 25)
    assert pub.resend_frames(3, 5) is None
    frames = pub.resend_frames(21, 25)
    assert frames == [data for data, _ in transport.sent[20:25]]


def test_no_dropper_by_default() -> None:
    pub, _ = _publisher()
    assert pub.dropper is None


def test_dropper_withholds_from_the_wire_but_not_from_the_ring() -> None:
    pub, transport = _publisher()
    pub.dropper = Dropper(1, drop=frozenset({2}))
    _tick(pub, 3)
    assert [decode_diff(data).seq for data, _ in transport.sent] == [1, 3]
    assert pub.resend_frames(2, 2) is not None


def test_one_dropper_fate_for_the_whole_fan_out() -> None:
    pub, transport = _publisher(subscribers=2)
    pub.dropper = Dropper(1, drop=frozenset({2}), dup=frozenset({3}))
    _tick(pub, 3)
    assert pub.dropper.dropped == 1
    assert pub.dropper.duplicated == 1
    for port in (1, 2):
        seqs = [decode_diff(d).seq for d, addr in transport.sent if addr[1] == port]
        assert seqs == [1, 3, 3]


async def _ask(port: int, epoch: int, first: int, last: int) -> ResendRespMsg:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(encode_resend_req(epoch, first, last))
        await writer.drain()
        return decode_resend_resp(await read_frame(reader))
    finally:
        writer.close()
        await writer.wait_closed()


def test_retransmit_server_answers_ok_gone_and_wrong_epoch() -> None:
    async def main() -> None:
        pub, transport = _publisher()
        _tick(pub, 10)
        server = await asyncio.start_server(pub.handle_resend, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            ok = await _ask(port, pub.epoch, 3, 5)
            assert ok.status == ResendStatus.OK
            sent = [decode_diff(data) for data, _ in transport.sent[2:5]]
            assert list(ok.diffs) == sent

            gone = await _ask(port, pub.epoch, 8, 20)
            assert gone.status == ResendStatus.GONE
            assert gone.diffs == ()

            wrong = await _ask(port, pub.epoch - 1, 3, 5)
            assert wrong.status == ResendStatus.WRONG_EPOCH
            assert wrong.diffs == ()

            assert pub.resends_served == 1
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(asyncio.wait_for(main(), 10))


def test_retransmit_server_survives_a_garbage_request() -> None:
    async def main() -> None:
        pub, _ = _publisher()
        _tick(pub, 10)
        server = await asyncio.start_server(pub.handle_resend, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"\x00\x00\x00\x03abc")
            await writer.drain()
            assert await reader.read() == b""
            writer.close()
            await writer.wait_closed()

            ok = await _ask(port, pub.epoch, 1, 2)
            assert ok.status == ResendStatus.OK
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(asyncio.wait_for(main(), 10))
