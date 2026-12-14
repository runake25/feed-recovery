from feed.config import Config
from feed.pub import Publisher
from feed.sub import (
    GotDiff,
    GotResend,
    GotSnapshot,
    ResendTimeout,
    SendResendReq,
    SendSnapReq,
    SessionClosed,
    Start,
    Sub,
    step,
)
from feed.wire import (
    FRAME_LENGTH,
    DiffMsg,
    ResendRespMsg,
    ResendStatus,
    SubState,
    decode_diff,
    decode_snapshot,
)

_SMALL = Config(cache_ttl_ns=20_000_000, max_gap=5, ring_depth=10)


class _FakeTransport:
    def __init__(self) -> None:
        self.sent: list[tuple[bytes, tuple[str, int]]] = []

    def sendto(self, data: bytes, addr: tuple[str, int]) -> None:
        self.sent.append((data, addr))


def _live(
    config: Config | None = None, ticks: int = 12
) -> tuple[Publisher, Sub, dict[int, DiffMsg]]:
    pub = Publisher(config or Config(), seed_id=7)
    transport = _FakeTransport()
    pub.transport = transport  # type: ignore[assignment]
    pub.subscribers.add(("127.0.0.1", 1))
    snap = decode_snapshot(pub.snapshot_frame()[FRAME_LENGTH.size :])
    for i in range(ticks):
        pub.tick(i)
    diffs = {m.seq: m for m in (decode_diff(data) for data, _ in transport.sent)}
    sub = Sub(pub.config)
    step(sub, Start())
    step(sub, GotSnapshot(snap))
    assert sub.state == SubState.LIVE
    return pub, sub, diffs


def _feed(sub: Sub, diffs: dict[int, DiffMsg], *seqs: int) -> None:
    for seq in seqs:
        step(sub, GotDiff(diffs[seq]))


def _ok(diffs: dict[int, DiffMsg], first: int, last: int) -> ResendRespMsg:
    return ResendRespMsg(
        ResendStatus.OK, tuple(diffs[s] for s in range(first, last + 1))
    )


_GONE = ResendRespMsg(ResendStatus.GONE, ())
_WRONG_EPOCH = ResendRespMsg(ResendStatus.WRONG_EPOCH, ())


def _with_hole(
    config: Config | None = None,
) -> tuple[Publisher, Sub, dict[int, DiffMsg], list[SendResendReq | SendSnapReq]]:
    pub, sub, diffs = _live(config)
    _feed(sub, diffs, 1, 2, 3, 4)
    actions = step(sub, GotDiff(diffs[8]))
    return pub, sub, diffs, actions


def test_live_gap_asks_for_a_resend() -> None:
    pub, sub, _, actions = _with_hole()
    assert actions == [SendResendReq(pub.epoch, 5, 7)]
    assert sub.state == SubState.RECOVERING
    assert sub.gaps == 1
    assert sub.resend_requests == 1
    assert sub.outstanding_resend == (5, 7)
    assert sub.snapshot_loads == 1


def test_resend_ok_goes_live_at_the_publisher_hash() -> None:
    pub, sub, diffs, _ = _with_hole()
    assert step(sub, GotResend(5, 7, _ok(diffs, 5, 7))) == []
    assert sub.state == SubState.LIVE
    assert sub.expected == 9
    assert sub.outstanding_resend is None
    _feed(sub, diffs, 9, 10, 11, 12)
    assert sub.book.hash == pub.book.hash
    assert sub.snapshot_loads == 1
    assert sub.integrity_errors == 0


def test_only_one_resend_in_flight() -> None:
    _, sub, diffs, _ = _with_hole()
    assert step(sub, GotDiff(diffs[9])) == []
    assert step(sub, GotDiff(diffs[10])) == []
    assert sub.resend_requests == 1
    assert sub.gaps == 1
    assert sub.state == SubState.RECOVERING


def test_the_race_late_live_diffs_win_and_the_resend_is_ignored() -> None:
    pub, sub, diffs, _ = _with_hole()
    _feed(sub, diffs, 5, 6)
    assert sub.state == SubState.RECOVERING
    assert step(sub, GotDiff(diffs[7])) == []
    assert sub.state == SubState.LIVE
    assert sub.outstanding_resend is None

    assert step(sub, GotResend(5, 7, _ok(diffs, 5, 7))) == []
    assert sub.state == SubState.LIVE
    assert sub.expected == 9
    assert sub.duplicates == 0
    _feed(sub, diffs, 9, 10, 11, 12)
    assert sub.book.hash == pub.book.hash


def test_resend_that_overlaps_live_diffs_applies_each_seq_once() -> None:
    pub, sub, diffs, _ = _with_hole()
    _feed(sub, diffs, 5)
    assert step(sub, GotResend(5, 7, _ok(diffs, 5, 7))) == []
    assert sub.state == SubState.LIVE
    _feed(sub, diffs, 9, 10, 11, 12)
    assert sub.book.hash == pub.book.hash
    assert sub.integrity_errors == 0


def test_gone_retries_once_then_snapshots() -> None:
    pub, sub, _, _ = _with_hole()
    assert step(sub, GotResend(5, 7, _GONE)) == [SendResendReq(pub.epoch, 5, 7)]
    assert sub.retried is True
    assert sub.resend_requests == 2
    assert sub.state == SubState.RECOVERING

    assert step(sub, GotResend(5, 7, _GONE)) == [SendSnapReq(pub.epoch)]
    assert sub.state == SubState.SYNCING
    assert sub.outstanding_resend is None
    assert sub.retried is False


def test_wrong_epoch_takes_the_failure_path() -> None:
    pub, sub, _, _ = _with_hole()
    assert step(sub, GotResend(5, 7, _WRONG_EPOCH)) == [SendResendReq(pub.epoch, 5, 7)]
    assert step(sub, GotResend(5, 7, _WRONG_EPOCH)) == [SendSnapReq(pub.epoch)]


def test_timeout_behaves_like_gone() -> None:
    pub, sub, _, _ = _with_hole()
    assert step(sub, ResendTimeout(5, 7)) == [SendResendReq(pub.epoch, 5, 7)]
    assert step(sub, ResendTimeout(5, 7)) == [SendSnapReq(pub.epoch)]
    assert sub.state == SubState.SYNCING


def test_retry_after_a_failure_can_find_the_hole_already_closed() -> None:
    pub, sub, diffs, _ = _with_hole()
    _feed(sub, diffs, 5, 6, 7)
    assert sub.state == SubState.LIVE
    assert step(sub, ResendTimeout(5, 7)) == []
    assert sub.state == SubState.LIVE
    assert sub.resend_requests == 1


def test_stale_answers_are_ignored() -> None:
    _, sub, diffs, _ = _with_hole()
    assert step(sub, ResendTimeout(1, 2)) == []
    assert step(sub, GotResend(1, 2, _GONE)) == []
    assert step(sub, GotResend(6, 7, _ok(diffs, 6, 7))) == []
    assert sub.state == SubState.RECOVERING
    assert sub.outstanding_resend == (5, 7)
    assert sub.retried is False
    assert 6 not in sub.pending


def test_second_hole_gets_its_own_request_after_the_first_closes() -> None:
    pub, sub, diffs = _live()
    _feed(sub, diffs, 1, 2, 3, 4)
    assert step(sub, GotDiff(diffs[8])) == [SendResendReq(pub.epoch, 5, 7)]
    assert step(sub, GotDiff(diffs[11])) == []
    actions = step(sub, GotResend(5, 7, _ok(diffs, 5, 7)))
    assert actions == [SendResendReq(pub.epoch, 9, 10)]
    assert sub.state == SubState.RECOVERING
    assert sub.gaps == 1
    assert step(sub, GotResend(9, 10, _ok(diffs, 9, 10))) == []
    assert sub.state == SubState.LIVE
    _feed(sub, diffs, 12)
    assert sub.book.hash == pub.book.hash


def test_hole_wider_than_max_gap_goes_to_a_snapshot() -> None:
    pub, sub, diffs = _live(_SMALL)
    _feed(sub, diffs, 1)
    assert step(sub, GotDiff(diffs[8])) == [SendSnapReq(pub.epoch)]
    assert sub.state == SubState.SYNCING
    assert sub.resend_requests == 0


def test_hole_exactly_at_max_gap_is_still_resent() -> None:
    pub, sub, diffs = _live(_SMALL)
    _feed(sub, diffs, 1)
    assert step(sub, GotDiff(diffs[7])) == [SendResendReq(pub.epoch, 2, 6)]


def test_resend_disabled_sends_every_hole_to_a_snapshot() -> None:
    pub, sub, _, actions = _with_hole(Config(resend_enabled=False))
    assert actions == [SendSnapReq(pub.epoch)]
    assert sub.state == SubState.SYNCING
    assert sub.resend_requests == 0
    assert sub.gaps == 1


def test_snapshot_after_failed_resends_clears_resend_state() -> None:
    pub, sub, diffs, _ = _with_hole()
    step(sub, ResendTimeout(5, 7))
    step(sub, ResendTimeout(5, 7))
    assert sub.state == SubState.SYNCING
    snap = decode_snapshot(pub.snapshot_frame()[FRAME_LENGTH.size :])
    step(sub, GotSnapshot(snap))
    assert sub.state == SubState.LIVE
    assert sub.snapshot_loads == 2
    assert sub.outstanding_resend is None
    assert sub.retried is False
    assert sub.book.hash == pub.book.hash


def test_session_closed_in_recovering_resets_to_init() -> None:
    _, sub, _, _ = _with_hole()
    step(sub, ResendTimeout(5, 7))
    assert step(sub, SessionClosed()) == []
    assert sub.state == SubState.INIT
    assert sub.outstanding_resend is None
    assert sub.retried is False


def test_duplicate_while_recovering_is_counted() -> None:
    _, sub, diffs, _ = _with_hole()
    assert step(sub, GotDiff(diffs[3])) == []
    assert sub.duplicates == 1
    assert sub.state == SubState.RECOVERING
