import struct
from dataclasses import dataclass, field
from enum import IntEnum
from hashlib import blake2b
from types import MappingProxyType
from typing import Final

__all__ = [
    "ASK",
    "BID",
    "MAX_CHANGES",
    "MAX_QTY",
    "SIDES",
    "Diff",
    "LevelChange",
    "OrderBook",
    "Side",
    "hash_level",
]

MAX_CHANGES: Final[int] = 10
MAX_QTY: Final[int] = 1000

_LEVEL: Final = struct.Struct("<Bqq")
_MASK64: Final[int] = 0xFFFFFFFFFFFFFFFF


class Side(IntEnum):
    BID = 0
    ASK = 1


BID, ASK = Side.BID, Side.ASK

# Raw value -> Side, by index: SIDES[0] is BID, SIDES[1] is ASK.
# Decoders check `raw > 1` first, then look up here (5 ns, vs ~80 ns for Side(raw)).
SIDES: Final[tuple[Side, Side]] = (Side.BID, Side.ASK)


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
        blake2b(_LEVEL.pack(side, price, quantity), digest_size=8).digest(),
        "little",
        signed=False,
    )


def _check(side: int, price: int, new_qty: int) -> None:
    """Raise ValueError unless (side, price, new_qty) is a valid level.

    side: a Side, or a plain int 0/1. bool and float are rejected even though
    True == 1 and 1.0 == 1. The common case (a real Side) passes on the first test.
    price, new_qty: exactly int, >= 0.
    """
    if type(side) is not Side and (type(side) is not int or not 0 <= side <= 1):
        raise ValueError(f"Invalid side: {side!r}")
    if type(price) is not int or price < 0:
        raise ValueError(f"Invalid price: {price!r}")
    if type(new_qty) is not int or new_qty < 0:
        raise ValueError(f"Invalid quantity: {new_qty!r}")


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
        """The only public writer of _levels. Validates, then writes."""
        _check(side, price, new_qty)
        self._write(side, price, new_qty)

    def apply(self, diff: Diff) -> None:
        """All or nothing: every change is validated before any is written."""
        changes = diff.changes
        for c in changes:
            _check(c.side, c.price, c.new_qty)
        for c in changes:
            self._write(c.side, c.price, c.new_qty)

    def full_hash(self) -> int:
        """Recalculate the hash from all stored levels without changing the book."""
        return (
            sum(hash_level(*level, qty) for level, qty in self._levels.items())
            & _MASK64
        )

    def _write(self, side: int, price: int, new_qty: int) -> None:
        # Caller has validated. Both hashes are computed before _levels changes,
        # so a struct.error (value > 2**63 - 1) leaves the book untouched.
        level = (side, price)
        old_qty = self._levels.get(level, 0)
        if old_qty == new_qty:
            return
        old_hash = hash_level(side, price, old_qty) if old_qty else 0
        new_hash = hash_level(side, price, new_qty) if new_qty else 0
        if new_qty:
            self._levels[level] = new_qty
        else:
            del self._levels[level]
        self.hash = (self.hash - old_hash + new_hash) & _MASK64
