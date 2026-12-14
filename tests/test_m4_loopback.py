import asyncio
import os
import socket
import time
from dataclasses import dataclass

from feed.config import Config
from feed.fault import Dropper
from feed.pub import Publisher
from feed.sub import Subscriber
from feed.wire import SubState

M4_SECONDS = float(os.environ.get("M4_SECONDS", "2"))

_LOSS_SEED = 19
_BURST = frozenset(range(50, 100))


@dataclass
class _Result:
    pub: Publisher
    sub: Subscriber


def _port(server: asyncio.Server | None) -> int:
    assert server is not None and server.sockets
    port: int = server.sockets[0].getsockname()[1]
    return port


def _dead_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
    return port


def _run(
    dropper: Dropper | None,
    config: Config | None = None,
    retransmit_port: int | None = None,
) -> _Result:
    async def main() -> _Result:
        cfg = config or Config()
        pub = Publisher(cfg, seed_id=7)
        pub.dropper = dropper
        sub_stop = asyncio.Event()
        pub_stop = asyncio.Event()
        sub_task: asyncio.Task[None] | None = None
        try:
            await pub.start()
            sub = Subscriber(
                cfg,
                _port(pub.control_server),
                _port(pub.snapshot_server),
                retransmit_port or _port(pub.resend_server),
            )
            sub_task = asyncio.create_task(sub.run(sub_stop))
            asyncio.get_running_loop().call_later(M4_SECONDS, pub_stop.set)
            await pub.run(pub_stop)

            deadline = time.monotonic() + 2
            while sub.sub.expected - 1 != pub.seq or sub.sub.state != SubState.LIVE:
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        f"subscriber at {sub.sub.expected - 1} "
                        f"({sub.sub.state.name}), publisher at {pub.seq}"
                    )
                await asyncio.sleep(0.01)

            assert sub.sub.book.hash == pub.book.hash
            assert sub.sub.integrity_errors == 0
            assert sub.wire_errors == 0
            return _Result(pub, sub)
        finally:
            sub_stop.set()
            if sub_task is not None:
                await sub_task
            for server in (pub.control_server, pub.snapshot_server, pub.resend_server):
                if server is not None:
                    server.close()
                    await server.wait_closed()
            if pub.transport is not None:
                pub.transport.close()

    return asyncio.run(asyncio.wait_for(main(), M4_SECONDS + 15))


def test_no_faults_needs_only_the_join_snapshot() -> None:
    r = _run(None)
    assert r.sub.sub.gaps == 0
    assert r.sub.sub.resend_requests == 0
    assert r.sub.sub.snapshot_loads == 1


def test_fifty_datagram_burst_recovers_by_one_resend() -> None:
    dropper = Dropper(1, drop=_BURST)
    r = _run(dropper)
    assert dropper.dropped == 50
    assert r.sub.sub.gaps == 1
    assert r.sub.sub.resend_requests == 1
    assert r.pub.resends_served == 1
    assert r.sub.sub.snapshot_loads == 1


def test_one_percent_random_loss_recovers_without_a_snapshot() -> None:
    dropper = Dropper(_LOSS_SEED, loss=0.01)
    r = _run(dropper)
    assert dropper.dropped > 0
    assert r.sub.sub.gaps == dropper.dropped
    assert r.sub.sub.snapshot_loads == 1


def test_reorder_by_one_recovers_without_a_snapshot() -> None:
    dropper = Dropper(1, reorder=frozenset({30, 60, 90}))
    r = _run(dropper)
    assert dropper.reordered == 3
    assert r.sub.sub.gaps == 3
    assert r.sub.sub.duplicates == 0
    assert r.sub.sub.snapshot_loads == 1


def test_duplicates_are_counted_and_harmless() -> None:
    dropper = Dropper(1, dup=frozenset({30, 60, 90}))
    r = _run(dropper)
    assert r.sub.sub.duplicates == 3
    assert r.sub.sub.gaps == 0
    assert r.sub.sub.snapshot_loads == 1


def test_baseline_switch_sends_the_burst_to_a_snapshot() -> None:
    r = _run(Dropper(1, drop=_BURST), Config(resend_enabled=False))
    assert r.sub.sub.gaps == 1
    assert r.sub.sub.resend_requests == 0
    assert r.pub.resends_served == 0
    assert r.sub.sub.snapshot_loads == 2


def test_burst_wider_than_max_gap_goes_to_a_snapshot() -> None:
    narrow = Config(cache_ttl_ns=200_000_000, max_gap=30, ring_depth=60)
    r = _run(Dropper(1, drop=_BURST), narrow)
    assert r.sub.sub.resend_requests == 0
    assert r.sub.sub.snapshot_loads == 2


def test_retransmit_server_down_retries_once_then_snapshots() -> None:
    r = _run(Dropper(1, drop=_BURST), retransmit_port=_dead_port())
    assert r.sub.sub.resend_requests == 2
    assert r.sub.sub.snapshot_loads == 2
