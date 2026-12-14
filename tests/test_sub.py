from feed.book import BID, OrderBook
from feed.config import Config
from feed.gen import FeedGenerator
from feed.pub import Publisher
from feed.sub import (
    GotDiff,
    GotSnapshot,
    SendSnapReq,
    SessionClosed,
    Start,
    Sub,
    _apply,
    step,
)
from feed.wire import (
    FRAME_LENGTH,
    DiffMsg,
    SnapshotMsg,
    SubState,
    decode_diff,
    decode_snapshot,
)

_SEED = 7


class _FakeTransport:
    def __init__(self) -> None:
        self.sent: list[tuple[bytes, tuple[str, int]]] = []

    def sendto(self, data: bytes, addr: tuple[str, int]) -> None:
        self.sent.append((data, addr))


def _publisher(config: Config | None = None) -> tuple[Publisher, _FakeTransport]:
    pub = Publisher(config or Config(), seed_id=_SEED)
    transport = _FakeTransport()
    pub.transport = transport  # type: ignore[assignment]
    pub.subscribers.add(("127.0.0.1", 1))
    return pub, transport


def _snapshot(pub: Publisher) -> SnapshotMsg:
    return decode_snapshot(pub.snapshot_frame()[FRAME_LENGTH.size :])


def _diffs(transport: _FakeTransport) -> list[DiffMsg]:
    return [decode_diff(data) for data, _ in transport.sent]


def test_start_requests_a_snapshot_and_enters_syncing() -> None:
    sub = Sub(Config())
    assert step(sub, Start()) == [SendSnapReq(min_epoch=0)]
    assert sub.state == SubState.SYNCING


def test_diffs_while_syncing_are_stored_not_applied() -> None:
    pub, transport = _publisher()
    for i in range(3):
        pub.tick(i)
    sub = Sub(pub.config)
    step(sub, Start())
    before = sub.book.hash
    diffs = _diffs(transport)
    for msg in diffs:
        assert step(sub, GotDiff(msg)) == []
    assert sub.pending == {msg.seq: msg for msg in diffs}
    assert sub.book.hash == before
    assert sub.expected == 0


def test_snapshot_with_overlap_goes_live_at_the_reference_hash() -> None:
    # Pending holds S-1..S+3. The snapshot already contains seq <= S, so those
    # waiters are dropped and S+1..S+3 are applied: expected lands on S+4.
    snapshot_seq = 4
    pub, transport = _publisher()
    for i in range(snapshot_seq):
        pub.tick(i)
    snap = _snapshot(pub)
    assert snap.seq == snapshot_seq
    for i in range(3):
        pub.tick(snapshot_seq + i)
    by_seq = {msg.seq: msg for msg in _diffs(transport)}

    sub = Sub(pub.config)
    step(sub, Start())
    for seq in range(snapshot_seq - 1, snapshot_seq + 4):
        step(sub, GotDiff(by_seq[seq]))
    assert set(sub.pending) == set(range(snapshot_seq - 1, snapshot_seq + 4))

    assert step(sub, GotSnapshot(snap)) == []
    assert sub.expected == snapshot_seq + 4
    assert sub.state == SubState.LIVE
    assert sub.pending == {}

    # seed_book and the diffs share one generator. Seed a fresh one, then
    # apply these decoded diffs; drawing next_diff() again would not match.
    reference = OrderBook()
    FeedGenerator(_SEED).seed_book(reference)
    for seq in range(1, snapshot_seq + 4):
        reference.apply(by_seq[seq].diff)
    assert sub.book.hash == reference.hash


def test_level_missing_from_the_snapshot_does_not_survive() -> None:
    pub, _transport = _publisher()
    snap = _snapshot(pub)
    ghost = (BID, 1)
    assert ghost not in snap.levels

    sub = Sub(pub.config)
    step(sub, Start())
    sub.book.set_level(BID, 1, 50)
    step(sub, GotSnapshot(snap))
    assert ghost not in sub.book.levels
    assert sub.book.levels == snap.levels


def test_live_duplicate_is_counted_and_leaves_the_book() -> None:
    pub, transport = _publisher()
    snap = _snapshot(pub)
    pub.tick(0)
    msg = _diffs(transport)[0]
    sub = Sub(pub.config)
    step(sub, Start())
    step(sub, GotDiff(msg))
    step(sub, GotSnapshot(snap))
    assert sub.state == SubState.LIVE

    # The same absolute diff applied twice would not change the hash, so
    # expected is what shows the duplicate was dropped.
    before = sub.book.hash
    assert step(sub, GotDiff(msg)) == []
    assert sub.duplicates == 1
    assert sub.book.hash == before
    assert sub.expected == msg.seq + 1


def test_live_gap_requests_a_snapshot_when_resend_is_disabled() -> None:
    pub, transport = _publisher(Config(resend_enabled=False))
    snap = _snapshot(pub)
    for i in range(3):
        pub.tick(i)
    diffs = _diffs(transport)
    sub = Sub(pub.config)
    step(sub, Start())
    step(sub, GotDiff(diffs[0]))
    step(sub, GotSnapshot(snap))
    assert sub.state == SubState.LIVE
    assert sub.expected == 2

    actions = step(sub, GotDiff(diffs[2]))
    assert actions == [SendSnapReq(min_epoch=pub.epoch)]
    assert sub.state == SubState.SYNCING
    assert sub.gaps == 1
    assert sub.expected == 2
    assert sub.pending == {diffs[2].seq: diffs[2]}


def test_session_closed_from_live_and_syncing_returns_to_init() -> None:
    pub, _transport = _publisher()
    snap = _snapshot(pub)

    syncing = Sub(pub.config)
    step(syncing, Start())
    assert syncing.state == SubState.SYNCING
    assert step(syncing, SessionClosed()) == []
    assert syncing.state == SubState.INIT

    live = Sub(pub.config)
    step(live, Start())
    step(live, GotSnapshot(snap))
    assert live.state == SubState.LIVE
    assert step(live, SessionClosed()) == []
    assert live.state == SubState.INIT


def test_self_check_catches_a_level_written_past_set_level() -> None:
    # First checkpoint is seq 4 when expected starts at 1.
    config = Config(checkpoint_interval=4)
    pub, transport = _publisher(config)
    for i in range(4):
        pub.tick(i)
    diffs = _diffs(transport)
    assert [msg.seq for msg in diffs] == [1, 2, 3, 4]

    sub = Sub(config)
    sub.expected = diffs[0].seq
    # Bypass set_level: the running hash never includes this level.
    sub.book._levels[(BID, 1)] = 9
    for msg in diffs[:-1]:
        _apply(sub, msg)
    assert sub.integrity_errors == 0
    _apply(sub, diffs[-1])
    assert sub.integrity_errors == 1
    assert (BID, 1) in sub.book._levels
