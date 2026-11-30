import pytest

from feed.book import ASK, OrderBook
from feed.gen import MAX_CHANGES, MAX_QTY, FeedGenerator


def _run(seed: int, diffs: int) -> int:
    book = OrderBook()
    gen = FeedGenerator(seed)
    gen.seed_book(book)
    for _ in range(diffs):
        book.apply(gen.next_diff())
    return book.hash


def test_same_diff_twice_is_idempotent() -> None:
    book = OrderBook()
    gen = FeedGenerator(1)
    gen.seed_book(book)
    diff = gen.next_diff()
    book.apply(diff)
    once = book.hash
    book.apply(diff)
    assert book.hash == once
    assert book.hash == book.full_hash()


def test_seed_determines_the_final_hash() -> None:
    assert _run(1, 1_000) == _run(1, 1_000)
    assert _run(1, 1_000) != _run(2, 1_000)


def test_deep_levels_never_change_after_startup() -> None:
    book = OrderBook()
    gen = FeedGenerator(7)
    gen.seed_book(book)
    deep = {
        key: qty for key, qty in book.levels.items() if abs(key[1] - gen.mid) > gen.top
    }
    assert len(deep) == 2 * (gen.depth - gen.top)
    for _ in range(5_000):
        book.apply(gen.next_diff())
    for key, qty in deep.items():
        assert book.levels[key] == qty


def test_incremental_hash_matches_full_recompute_every_step() -> None:
    # Forty levels, not two thousand: each step still recomputes from scratch,
    # and the 1,000-deep grid is covered by the deep-level test.
    book = OrderBook()
    gen = FeedGenerator(1, depth=20, top=20)
    gen.seed_book(book)
    assert book.hash == book.full_hash()
    for step in range(100_000):
        book.apply(gen.next_diff())
        assert book.hash == book.full_hash(), step


def test_generator_settings_are_read_only() -> None:
    gen = FeedGenerator(1)
    for name in ("depth", "top", "mid"):
        with pytest.raises(AttributeError):
            setattr(gen, name, 5)


@pytest.mark.parametrize("top", [20, 3, 1])
def test_every_diff_changes_distinct_levels_within_top(top: int) -> None:
    gen = FeedGenerator(3, depth=20, top=top)
    most = min(MAX_CHANGES, 2 * top)
    for _ in range(10_000):
        changes = gen.next_diff().changes
        assert 1 <= len(changes) <= most
        levels = [(c.side, c.price) for c in changes]
        assert len(set(levels)) == len(levels)
        for c in changes:
            distance = c.price - gen.mid if c.side == ASK else gen.mid - c.price
            assert 1 <= distance <= top
            assert 0 <= c.new_qty <= MAX_QTY
