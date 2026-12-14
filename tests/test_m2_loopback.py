import asyncio
import os
import time

import pytest

from feed.book import BID, Diff, LevelChange
from feed.config import Config
from feed.pub import Publisher
from feed.sub import DiffProtocol, Subscriber
from feed.wire import SubState, encode_diff

# Default 2 s. Set M2_SECONDS=60 for the full proof run. Floats are allowed.
M2_SECONDS = float(os.environ.get("M2_SECONDS", "2"))


def test_loopback_hashes_match() -> None:
    async def main() -> None:
        cfg = Config()
        pub_stop = asyncio.Event()
        sub_stop = asyncio.Event()
        pub = Publisher(cfg, seed_id=7)
        sub_task: asyncio.Task[None] | None = None
        try:
            await pub.start()
            assert pub.control_server is not None and pub.control_server.sockets
            assert pub.snapshot_server is not None and pub.snapshot_server.sockets
            assert pub.resend_server is not None and pub.resend_server.sockets
            control_port = pub.control_server.sockets[0].getsockname()[1]
            snapshot_port = pub.snapshot_server.sockets[0].getsockname()[1]
            retransmit_port = pub.resend_server.sockets[0].getsockname()[1]
            sub = Subscriber(cfg, control_port, snapshot_port, retransmit_port)
            sub_task = asyncio.create_task(sub.run(sub_stop))

            loop = asyncio.get_running_loop()
            loop.call_later(M2_SECONDS, pub_stop.set)
            await pub.run(pub_stop)

            deadline = time.monotonic() + 2
            while sub.sub.expected - 1 != pub.seq:
                if sub_task.done() and not sub_task.cancelled():
                    err = sub_task.exception()
                    if err is not None:
                        raise AssertionError(
                            f"subscriber at {sub.sub.expected - 1}, "
                            f"publisher at {pub.seq}"
                        ) from err
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        f"subscriber at {sub.sub.expected - 1}, publisher at {pub.seq}"
                    )
                await asyncio.sleep(0.01)

            # Stop feeds SessionClosed, which sets INIT. Check LIVE first.
            assert sub.sub.state == SubState.LIVE
            assert sub.sub.book.hash == pub.book.hash
            assert sub.sub.checkpoints, "subscriber recorded no checkpoints"
            assert set(sub.sub.checkpoints) <= set(pub.checkpoints)
            for seq, digest in sub.sub.checkpoints.items():
                assert pub.checkpoints[seq] == digest
            assert sub.sub.gaps == 0
            assert sub.sub.integrity_errors == 0
            assert sub.wire_errors == 0
            print(f"final seq {pub.seq} missed_ticks {pub.missed_ticks}")

            sub_stop.set()
            await sub_task
            assert sub.sub.state == SubState.INIT
            noticed = time.monotonic() + 0.1
            while pub.subscribers and time.monotonic() < noticed:
                await asyncio.sleep(0.01)
            assert pub.subscribers == set()
        finally:
            sub_stop.set()
            if sub_task is not None and not sub_task.done():
                await sub_task
            if pub.control_server is not None:
                pub.control_server.close()
                await pub.control_server.wait_closed()
            if pub.snapshot_server is not None:
                pub.snapshot_server.close()
                await pub.snapshot_server.wait_closed()
            if pub.resend_server is not None:
                pub.resend_server.close()
                await pub.resend_server.wait_closed()
            if pub.transport is not None:
                pub.transport.close()

    asyncio.run(asyncio.wait_for(main(), M2_SECONDS + 15))


def test_subscriber_dial_failure_closes_udp() -> None:
    async def main() -> None:
        sub = Subscriber(Config(), control_port=1, snapshot_port=1, retransmit_port=1)
        with pytest.raises(ConnectionRefusedError):
            await sub.run(asyncio.Event())
        assert sub.transport is not None
        assert sub.transport.is_closing() is True

    asyncio.run(asyncio.wait_for(main(), M2_SECONDS + 15))


def test_garbage_datagram_counted() -> None:
    sub = Subscriber(Config(), 0, 0, 0)
    protocol = DiffProtocol(sub)
    protocol.datagram_received(b"garbage", ("127.0.0.1", 1))
    assert sub.wire_errors == 1

    protocol.datagram_received(
        encode_diff(1, 1, 0, Diff((LevelChange(BID, 100, 5),))),
        ("127.0.0.1", 1),
    )
    assert sub.wire_errors == 1
    assert sub.sub.state == SubState.INIT
    assert set(sub.sub.pending) == {1}
