"""Full-depth L2 book of one market, as a client keeps it."""

from __future__ import annotations

import heapq
from collections.abc import Callable, Iterable, Iterator
from decimal import Decimal
from typing import Self

from datahose.hyperliquid.core._native import NativeL2View
from datahose.hyperliquid.core.l2 import CHECKSUM_MOD, SIDE_ASK, SIDE_BID, Level, level_hash


def price_key(px: str) -> int | Decimal:
    """Scale prices exactly. Use an integer for the usual prices with up to eight decimals."""
    whole, _, fraction = px.partition(".")
    if len(fraction) <= 8 and whole.lstrip("-").isascii() and whole.lstrip("-").isdigit():
        digits = fraction.ljust(8, "0")
        if digits.isascii() and digits.isdigit():
            magnitude = abs(int(whole)) * 100_000_000 + int(digits)
            return -magnitude if whole.startswith("-") else magnitude
    value = Decimal(px).as_tuple()
    if not isinstance(value.exponent, int):
        raise ValueError(f"invalid price {px!r}")
    return Decimal((value.sign, value.digits, value.exponent + 8))


def _digits(px: str) -> tuple[str, str]:
    """A price's whole and fraction digits without leading and trailing zeros: equal for equal
    values, at any length."""
    whole, _, fraction = px.partition(".")
    return whole.lstrip("0"), fraction.rstrip("0")


class Book:
    """Levels per side: px -> (sz, n), prices and sizes as the wire strings.

    ``_sum`` is the sum of all level hashes, kept up to date per change, so :attr:`checksum`
    costs nothing.
    """

    __slots__ = ("_keys", "_lookup", "_sides", "_sum")

    def __init__(self, bids: Iterable[Level] = (), asks: Iterable[Level] = ()) -> None:
        self._lookup: Callable[[], Book | None] | None = None
        self._sides: tuple[dict[str, tuple[str, int]], dict[str, tuple[str, int]]] = ({}, {})
        self._keys: tuple[dict[str, int | Decimal], dict[str, int | Decimal]] = ({}, {})
        self._sum: int = 0
        self.apply(SIDE_BID, bids)
        self.apply(SIDE_ASK, asks)

    @classmethod
    def _view_of(cls, lookup: Callable[[], Book | None]) -> Self:
        view = cls()
        view._lookup = lookup
        return view

    def _current(self) -> Book:
        if self._lookup is not None and (book := self._lookup()) is not None:
            return book
        return self

    @property
    def sides(self) -> tuple[dict[str, tuple[str, int]], dict[str, tuple[str, int]]]:
        bids, asks = self._current()._sides
        return bids.copy(), asks.copy()

    def apply(self, side: int, levels: Iterable[Level]) -> None:
        """Replace levels; sz "0" removes the level."""
        if self._lookup is not None:
            raise TypeError("live books are read-only")
        lv, keys = self._sides[side], self._keys[side]
        for px, sz, n in levels:
            old = lv.get(px)
            if old is not None:
                self._sum -= level_hash(side, px, *old)
            if sz == "0":
                lv.pop(px, None)
                keys.pop(px, None)
            else:
                if old is None:
                    keys[px] = price_key(px)
                lv[px] = (sz, n)
                self._sum += level_hash(side, px, sz, n)

    @property
    def checksum(self) -> int:
        """The wire checksum ``c`` of this book (:func:`datahose.hyperliquid.core.l2.book_checksum`)."""
        return self._current()._sum % CHECKSUM_MOD

    def top(self, side: int, n: int = 0) -> list[Level]:
        """Best n levels (0 = all): bids descending, asks ascending."""
        book = self._current()
        lv, keys = book._sides[side], book._keys[side]
        if n:
            pick = heapq.nlargest if side == SIDE_BID else heapq.nsmallest
            best = pick(n, lv, key=keys.__getitem__)
        else:
            best = sorted(lv, key=keys.__getitem__, reverse=side == SIDE_BID)
        return [(px, *lv[px]) for px in best]

    def levels(self, side: int) -> Iterator[Level]:
        """Every level of one side, best first, one at a time (stop when you have enough). A walk
        kept across blocks gives each later level as it is then, and skips a level gone by then."""
        book = self._current()
        lv, keys = book._sides[side], book._keys[side]
        for px in sorted(lv, key=keys.__getitem__, reverse=side == SIDE_BID):
            now = self._current()._sides[side]
            if px in now:
                yield (px, *now[px])

    def level(self, side: int, px: str) -> Level | None:
        """The level of ``side`` at price ``px``, or None. ``px`` matches by value: ``"1.5"``
        finds ``"1.50"``."""
        whole, _, fraction = px.partition(".")
        digits = whole + fraction
        if not digits.isascii() or not digits.isdecimal():
            return None
        lv = self._current()._sides[side]
        if px not in lv:
            value = _digits(px)
            px = next((p for p in lv if _digits(p) == value), "")
            if not px:
                return None
        return (px, *lv[px])

    def copy(self) -> Book:
        b = Book()
        book = self._current()
        b._sides = (dict(book._sides[SIDE_BID]), dict(book._sides[SIDE_ASK]))
        b._keys = (book._keys[SIDE_BID].copy(), book._keys[SIDE_ASK].copy())
        b._sum = book._sum
        return b

    def best(self, side: int) -> Level | None:
        top = self.top(side, 1)
        return top[0] if top else None

    def depth(self) -> tuple[int, int]:
        bids, asks = self._current()._sides
        return len(bids), len(asks)

    def __bool__(self) -> bool:
        bids, asks = self._current()._sides
        return bool(bids or asks)


class _RustBook(Book):
    __slots__ = ("_view",)

    def __init__(self, view: NativeL2View) -> None:
        self._view = view

    def apply(self, side: int, levels: Iterable[Level]) -> None:
        raise TypeError("live books are read-only")

    @property
    def checksum(self) -> int:
        return self._view.checksum()

    def top(self, side: int, n: int = 0) -> list[Level]:
        return self._view.top(side, n)

    def levels(self, side: int) -> Iterator[Level]:
        return self._view.levels(side)

    def level(self, side: int, px: str) -> Level | None:
        return self._view.level(side, px)

    def best(self, side: int) -> Level | None:
        return self._view.best(side)

    def depth(self) -> tuple[int, int]:
        return self._view.depth()

    def __bool__(self) -> bool:
        return self.depth() != (0, 0)

    @property
    def sides(self) -> tuple[dict[str, tuple[str, int]], dict[str, tuple[str, int]]]:
        bids, asks = self._view.levels_by_side()
        return ({px: (sz, n) for px, sz, n in bids}, {px: (sz, n) for px, sz, n in asks})

    def copy(self) -> Book:
        return Book(*self._view.levels_by_side())
