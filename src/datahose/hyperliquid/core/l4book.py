"""L4 book of one market: every resting order with its owner, as a client keeps it.

:class:`L4Book` is a read-only view of the decoder's state of one market, so it is always
current. Its :meth:`L4Book.top` gives the same levels as an L2 :class:`~.book.Book`.
"""

from __future__ import annotations

import heapq
import string
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Any

from datahose.hyperliquid.core._native import NativeL4View
from datahose.hyperliquid.core.l2 import SIDE_ASK, SIDE_BID, Level
from datahose.hyperliquid.core.l4 import FMT_EXACT, CoinState, Dec, dec_key, dec_parse, dec_str, default_attrs, order_fields


@dataclass(frozen=True, slots=True)
class Order:
    """A resting order (or a trigger order waiting for its trigger), prices and sizes as text."""

    oid: int
    user: str  # 0x-prefixed address, lowercase
    side: int  # SIDE_BID or SIDE_ASK
    px: str  # limit price
    sz: str  # size left
    timestamp: int  # when it was placed, ms since 1970-01-01 UTC (a fired trigger: its block's time)


_EMPTY_MARKET = CoinState()


def _owners(users: Iterable[str] | None) -> frozenset[bytes] | None:
    """The owners a filter keeps, as bytes (None: everyone). Addresses in any case."""
    if users is None:
        return None
    if isinstance(users, str):
        raise TypeError(f"users is a collection of addresses: write [{users!r}]")
    owners = set()
    for user in users:
        if len(user) != 42 or user[:2] not in ("0x", "0X") or not all(c in string.hexdigits for c in user[2:]):
            raise ValueError(f"not an address: {user!r}")
        owners.add(bytes.fromhex(user[2:]))
    return frozenset(owners)


class L4Book:
    """Orders of one market, by price level in queue order (the front fills first)."""

    __slots__ = ("_lookup", "_state", "block_ns", "coin")

    def __init__(self, cs: CoinState, coin: str = "", block_ns: int = 0) -> None:
        """``coin``, ``block_ns`` (the current block's time): for the order objects of :meth:`details`."""
        self._state = cs
        self._lookup: Callable[[], CoinState | None] | None = None
        self.coin = coin
        self.block_ns = block_ns

    @classmethod
    def _view_of(cls, coin: str, lookup: Callable[[], CoinState | None]) -> L4Book:
        view = cls(_EMPTY_MARKET, coin)
        view._lookup = lookup
        return view

    @property
    def _cs(self) -> CoinState:
        if self._lookup is not None and (market := self._lookup()) is not None:
            return market
        return self._state

    def _order(self, oid: int) -> Order:
        uid, side, px, sz = self._cs.orders[oid]
        a = self._cs.attrs.get(oid)
        timestamp = a.timestamp if a is not None else self._cs.block_ms
        return Order(oid, "0x" + self._cs.dict.addr(uid).hex(), side, dec_str(px), dec_str(sz), timestamp)

    def _keys(self, side: int, n: int = 0) -> list[int]:
        """Price keys of one side, best first (0 = all)."""
        keys = [k for s, k in self._cs.levels if s == side]
        if n:
            return (heapq.nlargest if side == SIDE_BID else heapq.nsmallest)(n, keys)
        return sorted(keys, reverse=side == SIDE_BID)

    def order(self, oid: int) -> Order | None:
        return self._order(oid) if oid in self._cs.orders else None

    def orders(self, side: int | None = None, users: Iterable[str] | None = None) -> Iterator[Order]:
        """Resting orders, best price first, in queue order within a price; optionally one side
        or the orders of ``users`` (a collection of addresses) only. One at a time, of the orders
        of the block it started in: once a block changes them (the market is in
        ``L4Block.changed``) or a snapshot replaces the book, the next step raises
        ``RuntimeError`` (start again). Not for a thread other than the client's."""
        cs = self._cs
        return self._orders(cs, cs.revision, side, _owners(users))

    def _orders(self, cs: CoinState, revision: int, side: int | None, owners: frozenset[bytes] | None) -> Iterator[Order]:
        def unchanged() -> None:
            if self._cs is not cs or cs.revision != revision:
                raise RuntimeError("the book changed during iteration: start again")

        unchanged()
        for s in (SIDE_BID, SIDE_ASK) if side is None else (side,):
            for k in self._keys(s):
                for oid in cs.levels[(s, k)]:
                    if owners is None or cs.dict.addr(cs.orders[oid][0]) in owners:
                        yield self._order(oid)
                        unchanged()

    def top(self, side: int, n: int = 0) -> list[Level]:
        """Best n levels (0 = all) as (px, total size, number of orders): bids descending, asks
        ascending, as in an L2 book."""
        return [self._level(side, k) for k in self._keys(side, n)]

    def level(self, side: int, px: str) -> Level | None:
        """The level of ``side`` at price ``px``, or None if no order rests there. ``px``
        matches by value: ``"1.5"`` finds ``"1.50"``."""
        whole, _, fraction = px.partition(".")
        digits = whole + fraction
        if not digits.isascii() or not digits.isdecimal():
            return None
        whole, fraction = whole.lstrip("0") or "0", fraction.rstrip("0")
        try:
            d = dec_parse(f"{whole}.{fraction}" if fraction else whole)
        except ValueError:  # more digits than int() takes: no price in the book
            return None
        if d is None or (side, dec_key(d)) not in self._cs.levels:
            return None
        return self._level(side, dec_key(d))

    def levels(self, side: int) -> Iterator[Level]:
        """Every level of one side, best first, one at a time (stop when you have enough). A walk
        kept across blocks gives each later level as it is then, and skips a level gone by then."""
        for k in self._keys(side):
            if (side, k) in self._cs.levels:
                yield self._level(side, k)

    def _level(self, side: int, key: int) -> Level:
        oids = self._cs.levels[(side, key)]
        return (dec_str(self._cs.orders[oids[0]][2]), _sum(self._cs.orders[o][3] for o in oids), len(oids))

    def best(self, side: int) -> Level | None:
        top = self.top(side, 1)
        return top[0] if top else None

    def depth(self) -> tuple[int, int]:
        """Price levels per side: bids, asks."""
        bids = sum(1 for s, _ in self._cs.levels if s == SIDE_BID)
        return bids, len(self._cs.levels) - bids

    def details(self, oid: int) -> dict[str, Any]:
        """A resting order as the order object of spec/l4.md section 4, with its ``user``."""
        uid, side, px, sz = self._cs.orders[oid]
        user = self._cs.dict.addr(uid)
        a = self._cs.attrs.get(oid) or default_attrs(self.block_ns, sz, user)
        return {"user": "0x" + user.hex(), **order_fields(self.coin, side, px, sz, oid, a)}

    def snapshot(self) -> list[list[dict[str, Any]]]:
        """Every resting order's :meth:`details`: bids best price first, then asks best price
        first, each price's orders in fill order (an ``l4Book`` snapshot)."""
        return [[self.details(oid) for k in self._keys(side) for oid in self._cs.levels[(side, k)]] for side in (SIDE_BID, SIDE_ASK)]

    def trigger_snapshot(self) -> list[tuple[str, dict[str, Any]]]:
        """The trigger orders as (user, order object), by order id (``untriggeredOrders``)."""
        out = []
        for oid in sorted(self._cs.triggers):
            t = self._cs.triggers[oid]
            out.append(("0x" + t.user.hex(), order_fields(self.coin, t.side, t.limit_px, t.sz, oid, t.attrs)))
        return out

    def triggers(self, users: Iterable[str] | None = None) -> Iterator[Order]:
        """Trigger orders waiting for their trigger (not in the book yet), by order id;
        optionally those of ``users`` (a collection of addresses) only."""
        owners = _owners(users)
        out = []
        for oid in sorted(self._cs.triggers):
            t = self._cs.triggers[oid]
            if owners is None or t.user in owners:
                out.append(Order(oid, "0x" + t.user.hex(), t.side, dec_str(t.limit_px), dec_str(t.sz), t.attrs.timestamp))
        return iter(out)

    @property
    def checksum(self) -> int:
        """The book checksum of spec/l4.md section 7.12, as the frames carry it."""
        return self._cs.sum

    def __len__(self) -> int:
        """Resting orders."""
        return len(self._cs.orders)

    def __bool__(self) -> bool:
        return bool(self._cs.orders)


def _sum(sizes: Iterable[Dec]) -> str:
    """The sum as text, with as many decimals as the most precise size (as Decimal adds)."""
    total = scale = 0
    for v, fmt in sizes:
        if fmt == FMT_EXACT:
            whole, _, fraction = v.partition(".")
            v, digits = int(whole + fraction), len(fraction)
        else:
            digits = max(fmt - 1, 0)
        if digits > scale:
            total *= 10 ** (digits - scale)
            scale = digits
        total += v * 10 ** (scale - digits)
    return dec_str((total, scale + 1 if scale else 0))


def _texts(owners: frozenset[bytes] | None) -> list[str] | None:
    return None if owners is None else ["0x" + o.hex() for o in owners]


class _RustL4Book(L4Book):
    __slots__ = ("_view",)

    def __init__(self, view: NativeL4View) -> None:
        self._view = view
        self.coin = view.coin()

    def order(self, oid: int) -> Order | None:
        return self._view.order(oid)

    def orders(self, side: int | None = None, users: Iterable[str] | None = None) -> Iterator[Order]:
        return self._view.orders(side, _texts(_owners(users)))

    def top(self, side: int, n: int = 0) -> list[Level]:
        return self._view.top(side, n)

    def levels(self, side: int) -> Iterator[Level]:
        return self._view.levels(side)

    def best(self, side: int) -> Level | None:
        return self._view.best(side)

    def level(self, side: int, px: str) -> Level | None:
        return self._view.level(side, px)

    def depth(self) -> tuple[int, int]:
        return self._view.depth()

    def details(self, oid: int) -> dict[str, Any]:
        return self._view.details(oid)

    def snapshot(self) -> list[list[dict[str, Any]]]:
        return self._view.snapshot()

    def triggers(self, users: Iterable[str] | None = None) -> Iterator[Order]:
        return iter(self._view.triggers(_texts(_owners(users))))

    def trigger_snapshot(self) -> list[tuple[str, dict[str, Any]]]:
        return self._view.trigger_snapshot()

    @property
    def checksum(self) -> int:
        return self._view.checksum()

    def __len__(self) -> int:
        return self._view.len()

    def __bool__(self) -> bool:
        return len(self) != 0
