import struct

import pytest

from feed.book import ASK, BID, Diff, LevelChange, OrderBook

# blake2b-64 of the packed levels (side=0, price=100, qty=5) and
# (side=1, price=101, qty=7), summed mod 2**64. Locks the digest so a
# per-process builtin hash() cannot satisfy this test.
_FIXED_BOOK_HASH = 0xF37B5BA7C15E136E


def test_fixed_book_hash_is_stable() -> None:
    book = OrderBook()
    book.set_level(BID, 100, 5)
    book.set_level(ASK, 101, 7)
    assert book.hash == _FIXED_BOOK_HASH
    assert book.hash == book.full_hash()


def test_delete_removes_level_and_its_digest() -> None:
    book = OrderBook()
    book.set_level(BID, 100, 5)
    book.set_level(BID, 100, 0)
    assert book.levels == {}
    assert book.hash == 0


def test_replace_hashes_the_new_quantity_only() -> None:
    book = OrderBook()
    book.set_level(BID, 100, 5)
    book.set_level(BID, 100, 9)
    alone = OrderBook()
    alone.set_level(BID, 100, 9)
    assert book.hash == alone.hash
    assert book.levels[(BID, 100)] == 9


def test_same_quantity_is_a_noop() -> None:
    book = OrderBook()
    book.set_level(BID, 100, 5)
    digest = book.hash
    book.set_level(BID, 100, 5)
    assert book.hash == digest
    assert dict(book.levels) == {(BID, 100): 5}


def test_public_levels_reject_writes() -> None:
    book = OrderBook()
    book.set_level(BID, 100, 4)
    with pytest.raises(TypeError):
        book.levels[(BID, 100)] = 9  # type: ignore[index]


def test_out_of_band_storage_write_desyncs_the_running_hash() -> None:
    book = OrderBook()
    book.set_level(BID, 100, 4)
    book._levels[(BID, 100)] = 9
    assert book.hash != book.full_hash()


def test_side_and_qty_are_checked() -> None:
    book = OrderBook()
    with pytest.raises(ValueError):
        book.set_level(2, 100, 1)
    with pytest.raises(ValueError):
        book.set_level(BID, 100, -1)


@pytest.mark.parametrize(
    ("side", "price", "qty", "error"),
    [
        (2, 100, 1, ValueError),  # not a side
        (True, 100, 1, ValueError),  # bool equals ASK but is not a side
        (1.0, 100, 1, ValueError),  # float equals ASK but is not a side
        (BID, -1, 1, ValueError),
        (BID, 100.0, 1, ValueError),
        (BID, 100, -1, ValueError),
        (BID, 100, 2.5, ValueError),
        (BID, 100, 2**63, struct.error),  # too large for <Bqq: fails before writing
    ],
)
def test_rejected_input_leaves_the_book_unchanged(
    side: float, price: float, qty: float, error: type[Exception]
) -> None:
    book = OrderBook()
    book.set_level(BID, 100, 5)
    before = (dict(book.levels), book.hash)
    with pytest.raises(error):
        book.set_level(side, price, qty)  # type: ignore[arg-type]  # wrong types on purpose
    assert (dict(book.levels), book.hash) == before
    assert book.hash == book.full_hash()


def test_invalid_diff_is_not_half_applied() -> None:
    book = OrderBook()
    book.set_level(BID, 100, 5)
    before = (dict(book.levels), book.hash)
    diff = Diff((LevelChange(BID, 101, 4), LevelChange(BID, 102, -1)))
    with pytest.raises(ValueError):
        book.apply(diff)
    assert (dict(book.levels), book.hash) == before
