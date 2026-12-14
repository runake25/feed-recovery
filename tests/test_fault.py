from feed.fault import Dropper


def _frame(seq: int) -> bytes:
    return seq.to_bytes(4, "big")


def _seqs(out: list[bytes]) -> list[int]:
    return [int.from_bytes(f, "big") for f in out]


def _run(dropper: Dropper, first: int, last: int) -> list[list[int]]:
    return [_seqs(dropper.route(s, _frame(s))) for s in range(first, last + 1)]


def test_no_faults_passes_every_frame_once() -> None:
    dropper = Dropper(1)
    assert _run(dropper, 1, 5) == [[1], [2], [3], [4], [5]]
    assert (dropper.dropped, dropper.reordered, dropper.duplicated) == (0, 0, 0)


def test_drop_removes_exactly_those_seqs() -> None:
    dropper = Dropper(1, drop=frozenset({2, 4}))
    assert _run(dropper, 1, 5) == [[1], [], [3], [], [5]]
    assert dropper.dropped == 2


def test_dup_sends_the_frame_twice() -> None:
    dropper = Dropper(1, dup=frozenset({3}))
    assert _run(dropper, 1, 4) == [[1], [2], [3, 3], [4]]
    assert dropper.duplicated == 1


def test_reorder_delivers_k_right_after_k_plus_one() -> None:
    dropper = Dropper(1, reorder=frozenset({5}))
    assert _run(dropper, 4, 7) == [[4], [], [6, 5], [7]]
    assert dropper.reordered == 1


def test_delayed_frame_is_released_whatever_happens_next() -> None:
    after_dup = Dropper(1, reorder=frozenset({5}), dup=frozenset({6}))
    assert _run(after_dup, 5, 7) == [[], [6, 6, 5], [7]]

    after_drop = Dropper(1, reorder=frozenset({5}), drop=frozenset({6}))
    assert _run(after_drop, 5, 7) == [[], [5], [7]]
    assert after_drop.dropped == 1


def test_every_seq_is_sent_exactly_once_except_planned_faults() -> None:
    dropper = Dropper(
        1, drop=frozenset({8}), reorder=frozenset({5}), dup=frozenset({6})
    )
    sent = [s for out in _run(dropper, 1, 10) for s in out]
    assert sorted(sent) == [1, 2, 3, 4, 5, 6, 6, 7, 9, 10]


def test_same_seed_gives_the_same_output() -> None:
    a = _run(Dropper(7, loss=0.1), 1, 500)
    b = _run(Dropper(7, loss=0.1), 1, 500)
    assert a == b


def test_random_losses_do_not_depend_on_the_sets() -> None:
    plain = Dropper(7, loss=0.1)
    with_drop = Dropper(7, loss=0.1, drop=frozenset({50}))
    lost_plain = {
        s for s, out in zip(range(1, 501), _run(plain, 1, 500), strict=True) if not out
    }
    lost_drop = {
        s
        for s, out in zip(range(1, 501), _run(with_drop, 1, 500), strict=True)
        if not out
    }
    assert lost_drop - {50} == lost_plain - {50}


def test_loss_rate_is_roughly_honoured_and_counted() -> None:
    dropper = Dropper(3, loss=0.01)
    lost = sum(1 for s in range(1, 100_001) if not dropper.route(s, _frame(s)))
    assert lost == dropper.dropped
    assert 800 < lost < 1200
