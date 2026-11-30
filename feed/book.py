import struct
from dataclasses import dataclass, field
from enum import IntEnum
from hashlib import blake2b
from types import MappingProxyType
from typing import Final

LEVEL = struct.Struct("<Bqq")

MAX_64 = 0xFFFFFFFFFFFFFFFF

MAX_CHANGES: Final[int] = 10

MAX_QTY: Final[int] = 1000


class Side(IntEnum):
    BID = 0
    ASK = 1


BID, ASK = Side.BID, Side.ASK

_SIDES: Final = frozenset(Side)


@dataclass(frozen=True, slots=True)
class LevelChange:
    side: Side
    price: int
    new_qty: int


@dataclass(frozen=True, slots=True)
class Diff:
    changes: tuple[LevelChange, ...]


def hash_level(side: int, price: int, quantity: int) -> int:
    return int.from_bytes(
        blake2b(LEVEL.pack(side, price, quantity), digest_size=8).digest(),
        "little",
        signed=False,
    )


@dataclass(slots=True)
class OrderBook:
    # the orderbook itself mapping _levels[(side, price)] = quantity
    _levels: dict[tuple[int, int], int] = field(default_factory=dict, init=False)
    # the hash H is defined as H = Σ h(side, price, qty) mod 2^64 using blake2b-64
    hash: int = field(default=0, init=False)

    @property
    def levels(self) -> MappingProxyType[tuple[int, int], int]:
        return MappingProxyType(self._levels)

    def set_level(self, side: int, price: int, new_qty: int) -> None:

        self._validate_params(side, price, new_qty)
        level = (side, price)
        old_qty = self._levels.get(level, 0)
        if old_qty == new_qty:
            return
        old_hash = hash_level(*level, old_qty) if old_qty else 0
        new_hash = hash_level(*level, new_qty) if new_qty else 0
        if new_qty > 0:
            self._levels[level] = new_qty
        else:
            del self._levels[level]

        self.hash = (self.hash - old_hash + new_hash) & MAX_64

    def _validate_params(self, side: int, price: int, new_qty: int) -> None:
        if isinstance(side, bool) or not isinstance(side, int) or side not in _SIDES:
            raise ValueError(f"Invalid side: {side}")
        if type(price) is not int or price < 0:
            raise ValueError(f"Invalid price: {price}")
        if type(new_qty) is not int or new_qty < 0:
            raise ValueError(f"Invalid quantity: {new_qty}")

    def full_hash(self) -> int:
        """
        Recalculate the hash from all stored levels without changing the book.
        """
        return (
            sum(hash_level(*level, qty) for level, qty in self._levels.items()) & MAX_64
        )

    def apply(self, diff: Diff) -> None:
        for change in diff.changes:
            self._validate_params(change.side, change.price, change.new_qty)
        for change in diff.changes:
            self.set_level(change.side, change.price, change.new_qty)
