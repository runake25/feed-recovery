import math
import random

from feed.book import MAX_CHANGES, MAX_QTY, Diff, LevelChange, OrderBook, Side


class FeedGenerator:
    def __init__(self, seed_id: int, *, depth: int = 1000, top: int = 20) -> None:

        if depth <= 0:
            raise ValueError(f"Invalid depth: {depth}")
        if not (1 <= top <= depth):
            raise ValueError(f"Invalid top: {top}")
        self._rng: random.Random = random.Random(seed_id)
        self._depth: int = depth
        self._top: int = top
        self._mid: int = int(self._depth * math.e)
        self._top_levels: tuple[tuple[Side, int], ...] = tuple(
            (side, self._mid - distance if side is Side.BID else self._mid + distance)
            for distance in range(1, self._top + 1)
            for side in Side
        )

    @property
    def depth(self) -> int:
        return self._depth

    @property
    def top(self) -> int:
        return self._top

    @property
    def mid(self) -> int:
        return self._mid

    def seed_book(self, book: OrderBook) -> None:
        for distance in range(1, self._depth + 1):
            book.set_level(
                Side.BID, self._mid - distance, self._rng.randint(1, MAX_QTY)
            )
            book.set_level(
                Side.ASK, self._mid + distance, self._rng.randint(1, MAX_QTY)
            )

    def next_diff(self) -> Diff:
        max_changes = min(MAX_CHANGES, len(self._top_levels))
        changed_levels = self._rng.sample(
            self._top_levels, k=self._rng.randint(1, max_changes)
        )
        return Diff(
            tuple(
                LevelChange(side, price, self._rng.randint(0, MAX_QTY))
                for side, price in changed_levels
            )
        )
