"""Hyperliquid's WebSocket messages from our books and blocks (spec/proxy.md), without I/O.

:func:`parse_subscription` reads what a program subscribes to; the other functions render
one message each, as the JSON value to send.
"""

from __future__ import annotations

import functools
import json
import math
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import (
    MAX_EMAX,
    MAX_PREC,
    MIN_EMIN,
    ROUND_HALF_EVEN,
    Context,
    Decimal,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    localcontext,
)
from typing import Any, Final, Protocol

from datahose.hyperliquid.core.l2 import SIDE_ASK, SIDE_BID, Level, Trade
from datahose.hyperliquid.core.l4book import L4Book

L2_TYPES: Final = frozenset({"l2Book", "bbo", "trades"})
L4_TYPES: Final = frozenset({"l4Book", "untriggeredOrders"})
DEFAULT_LEVELS: Final[int] = 100
INFO_LEVELS: Final[int] = 20  # l2Book over HTTP: as many as Hyperliquid's own
MAX_LEVELS: Final[int] = 1 << 31  # "every level"
FIELDS: Final = {  # what the proxy recognises of each type it serves on both streams (recentTrades: HTTP only)
    "l2Book": frozenset({"type", "coin", "nSigFigs", "mantissa", "nLevels"}),
    "bbo": frozenset({"type", "coin"}),
    "trades": frozenset({"type", "coin"}),
    "recentTrades": frozenset({"type", "coin"}),
}
INFO_TYPES: Final = frozenset({"l2Book", "recentTrades"})  # HTTP POST /info requests the proxy can answer
# grouping's own decimal context, every setting given: an application's (or its DefaultContext's) don't apply
EXACT: Final = Context(
    prec=MAX_PREC, rounding=ROUND_HALF_EVEN, Emin=MIN_EMIN, Emax=MAX_EMAX, traps=[InvalidOperation, DivisionByZero, Overflow], flags=[]
)
Message = dict[str, Any]


class SubscriptionError(ValueError):
    """A subscription the proxy can't serve; the text is for the program's user."""


@dataclass(frozen=True, slots=True)
class PassOn:
    """A subscription or request of a type the proxy serves, but not one it recognises exactly:
    it goes to Hyperliquid, which answers it (spec/proxy.md section 5). ``why``: for the log."""

    why: str


class Levels(Protocol):
    """What rendering needs of a book: an L2 :class:`~datahose.hyperliquid.core.Book` or an
    :class:`~datahose.hyperliquid.core.L4Book`."""

    def top(self, side: int, n: int = 0) -> list[Level]: ...

    def levels(self, side: int) -> Iterator[Level]: ...


@dataclass(frozen=True, slots=True)
class Subscription:
    type: str
    coin: str
    n_sig: int | None = None
    mantissa: int | None = None
    n_levels: int = DEFAULT_LEVELS
    key: str = ""  # the subscription object as canonical JSON: what identifies it


def parse_subscription(sub: Any, l4: bool) -> Subscription | PassOn | None:
    """The subscription the proxy serves; None for a type it passes on to Hyperliquid; a
    :class:`PassOn` for one of the types Hyperliquid serves too that it doesn't recognise
    exactly (no coin, a field it doesn't know, an option out of range): Hyperliquid answers that
    one. ``l4``: the proxy reads the L4 stream. Raises :class:`SubscriptionError`."""
    if not isinstance(sub, dict) or not isinstance(sub.get("type"), str):
        raise SubscriptionError(f"Invalid subscription {json.dumps(sub)}")
    kind = sub["type"]
    if kind not in L2_TYPES | L4_TYPES:
        return None
    try:
        return _parse(sub, kind, l4)
    except SubscriptionError as e:
        if kind in L4_TYPES:  # Hyperliquid has none of these
            raise
        return PassOn(str(e))


def _parse(sub: dict[str, Any], kind: str, l4: bool) -> Subscription:
    if kind in L4_TYPES and not l4:
        raise SubscriptionError(f"{kind} needs the proxy started on the l4 stream (--streams l4)")
    coin = sub.get("coin")
    if not isinstance(coin, str) or not coin:
        # passed on: a reason that doesn't echo the request, so the log says it once
        raise SubscriptionError(f"Invalid subscription {json.dumps(sub)}: no coin" if kind in L4_TYPES else "no coin")
    unknown = sorted(set(sub) - FIELDS.get(kind, set(sub)))
    if unknown:
        raise SubscriptionError(f"unknown field {json.dumps(unknown[0])}")
    n_sig, mantissa, n_levels = sub.get("nSigFigs"), sub.get("mantissa"), sub.get("nLevels", DEFAULT_LEVELS)
    if kind == "l2Book":
        if n_sig is not None and (not _is_int(n_sig) or n_sig not in (2, 3, 4, 5)):
            raise SubscriptionError(f"nSigFigs must be null or 2 to 5, not {json.dumps(n_sig)}")
        if mantissa is not None and (n_sig != 5 or not _is_int(mantissa) or mantissa not in (1, 2, 5)):
            raise SubscriptionError(f"mantissa must be null, or 1, 2 or 5 with nSigFigs 5, not {json.dumps(mantissa)}")
        if (
            isinstance(n_levels, bool)
            or not isinstance(n_levels, int | float)
            or not n_levels >= 1
            or not (math.isinf(n_levels) or float(n_levels).is_integer())
        ):
            raise SubscriptionError(f"nLevels must be a whole number of levels, at least 1, not {json.dumps(n_levels)}")
    else:
        n_sig = mantissa = None
        n_levels = DEFAULT_LEVELS
    levels = MAX_LEVELS if n_levels >= MAX_LEVELS or math.isinf(n_levels) else int(n_levels)
    return Subscription(kind, coin, n_sig, mantissa, levels, json.dumps(sub, sort_keys=True, separators=(",", ":")))


def _is_int(v: Any) -> bool:
    """A JSON integer: not ``5.0`` or ``true``, which Python takes for ``5`` and ``1``."""
    return isinstance(v, int) and not isinstance(v, bool)


def info_subscription(request: Any, levels: int = INFO_LEVELS) -> Subscription | PassOn | None:
    """What an HTTP ``POST /info`` request asks for, as a subscription: an ``l2Book`` with
    ``levels`` (default :data:`INFO_LEVELS`) unless it says ``nLevels``, or ``recentTrades``;
    None for any other request; a :class:`PassOn` for one of these it doesn't recognise exactly
    (Hyperliquid answers those)."""
    if not isinstance(request, dict) or not isinstance(request.get("type"), str) or request["type"] not in INFO_TYPES:
        return None
    if request["type"] == "recentTrades":
        try:
            return _parse(request, "recentTrades", l4=False)
        except SubscriptionError as e:
            return PassOn(str(e))
    return parse_subscription({"nLevels": levels, **request}, l4=False)


def block_ms(time: str) -> int:
    """A block time (``YYYY-MM-DDTHH:MM:SS`` and up to 9 fraction digits, UTC) in milliseconds."""
    whole, _, frac = time.partition(".")
    seconds = datetime.strptime(whole, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp()
    return int(seconds) * 1000 + int((frac + "000")[:3])


def repeat_due(last_ms: int | None, time_ms: int, repeat_s: float | None, stalled: bool) -> bool:
    """Whether an unchanged ``l2Book`` or ``bbo`` goes out again at a block of ``time_ms``
    (spec/proxy.md section 3): repeats on (``repeat_s``), the stream not stalled, and at least
    ``repeat_s`` seconds of block time since the subscription's last message (``last_ms``)."""
    # in seconds: (time_ms - last_ms) / 1000 is the nearest number to the seconds passed, as repeat_s is to
    # what the user typed; repeat_s * 1000 can come out above a whole number of milliseconds
    return repeat_s is not None and not stalled and last_ms is not None and (time_ms - last_ms) / 1000 >= repeat_s


STALL_S: Final[float] = 2.0  # seconds the stream may be later than usual before HTTP l2Book goes to Hyperliquid


class Stall:
    """Whether the stream has stalled (spec/proxy.md section 4): the last block's time and the
    smallest delay (received minus block time) of any block so far."""

    __slots__ = ("_last_s", "_usual")

    def __init__(self) -> None:
        self._last_s = 0.0
        self._usual: float | None = None

    def block(self, time_ms: int, received: float) -> None:
        """A block passed on: its block time in milliseconds, and when it was received (the source's steady clock)."""
        self._last_s = time_ms / 1000
        delay = received - self._last_s
        self._usual = delay if self._usual is None else min(self._usual, delay)

    def at(self, clock: float) -> bool:
        """Whether the stream has stalled at ``clock`` (the source's steady clock); with no block yet, it has."""
        return self._usual is None or clock - self._last_s - self._usual > STALL_S


# ---- L2


def level(lv: Level) -> dict[str, Any]:
    return {"px": lv[0], "sz": lv[1], "n": lv[2]}


def grouped(levels: Iterable[Level], side: int, n_sig: int, mantissa: int | None, reference: str, limit: int = MAX_LEVELS) -> list[Level]:
    """Price levels grouped to ``n_sig`` significant figures (spec/proxy.md section 3): one step
    for the book, from the price ``reference`` (the best bid, else the best ask); bids rounded
    down, asks up, a bid below the step into the lowest group; sizes and order counts summed.
    ``levels`` best first; reads only as many as the first ``limit`` groups need. Exact: sizes may
    have more digits than the default 28 of :mod:`decimal`."""
    with localcontext(EXACT):
        return _grouped(levels, side, step(Decimal(reference), n_sig, mantissa), limit)


def step(reference: Decimal, n_sig: int, mantissa: int | None) -> Decimal:
    """The size of a group: ``n_sig`` significant figures of ``reference``, times ``mantissa``."""
    return Decimal(10) ** (reference.adjusted() + 1 - n_sig) * (mantissa or 1)


def _grouped(levels: Iterable[Level], side: int, unit: Decimal, limit: int) -> list[Level]:
    out: list[tuple[Decimal, Decimal, int]] = []
    for px, sz, n in levels:
        p = Decimal(px)
        if p <= 0:
            continue
        q = (p / unit).to_integral_value(rounding="ROUND_FLOOR" if side == SIDE_BID else "ROUND_CEILING") * unit
        q = q or unit  # a bid below the step: the lowest group
        if out and out[-1][0] == q:
            out[-1] = (q, out[-1][1] + level_size(sz, n), out[-1][2] + n)
        elif len(out) == limit:
            break  # a group beyond the limit: the others are complete
        else:
            out.append((q, level_size(sz, n), n))
    return [(_number(q), _size(s), n) for q, s, n in out]


@functools.lru_cache(maxsize=1 << 16)  # most levels stay as they are from block to block
def level_size(sz: str, n: int) -> Decimal:
    """The size a level's text stands for. The text is Hyperliquid's print of its binary64 sum of
    the level's ``n`` orders, which can be a few ulps off ("1963074.5999999999" for 1963074.6): the
    decimal with the fewest decimals (0 to 10) whose binary64 is within ``n`` ulps of that value."""
    with localcontext(EXACT):
        d = Decimal(sz)
        x = float(d)
        tolerance = max(n, 1) * math.ulp(x)
        for places in range(11):
            c = d.quantize(Decimal(1).scaleb(-places), rounding="ROUND_HALF_EVEN")
            if abs(float(c) - x) <= tolerance:
                return c
        return d


def _number(d: Decimal) -> str:
    """No exponent, no trailing zeros after the point, ``.0`` when whole."""
    text = format(d.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text if "." in text else text + ".0"


def _size(d: Decimal) -> str:
    """A size as Hyperliquid writes a group's: the nearest binary64, 10 decimals, no trailing zeros, ``.0`` when whole."""
    text = f"{float(d):.10f}".rstrip("0")
    return text + "0" if text.endswith(".") else text


def other_side(coin: str) -> str | None:
    """The other side of an outcome market (spec/proxy.md section 3): ``#E`` gives ``#E xor 1``
    (E = 10 × outcome + side, so the last digit's lowest bit); None for any other market."""
    digits = coin[1:]
    if coin[:1] == "#" and digits.isascii() and digits.isdigit():
        return coin[:-1] + str(int(coin[-1]) ^ 1)
    return None


def with_other_sides(coins: Iterable[str]) -> list[str]:
    """``coins`` with the other side of each outcome market added after it, if not there already."""
    out: dict[str, None] = {}
    for c in coins:
        out[c] = None
        if (other := other_side(c)) is not None:
            out.setdefault(other, None)
    return list(out)


class Merged:
    """An outcome market's book as Hyperliquid's ``l2Book`` shows it (spec/proxy.md section 3):
    its own levels and the other side's, mirrored: the other side's asks at 1 − price among the
    bids, its bids among the asks."""

    __slots__ = ("_sides",)

    def __init__(self, own: Levels, other: Levels) -> None:
        with localcontext(EXACT):
            self._sides = tuple(_merged(own.levels(side), other.levels(1 - side), side) for side in (SIDE_BID, SIDE_ASK))

    def top(self, side: int, n: int = 0) -> list[Level]:
        levels = self._sides[side]
        return levels[:n] if n else list(levels)

    def levels(self, side: int) -> Iterator[Level]:
        return iter(self._sides[side])


def _merged(own: Iterable[Level], other: Iterable[Level], side: int) -> list[Level]:
    """One side of :class:`Merged`, best first: a price in both books is one level, sizes summed as
    a group's, order counts added; a level of one book keeps its texts."""
    by_price: dict[Decimal, Level] = {}
    for px, sz, n in own:
        by_price[Decimal(px)] = (px, sz, n)
    for px, sz, n in other:
        p = 1 - Decimal(px)
        if p in by_price:
            mine = by_price[p]
            by_price[p] = (mine[0], _size(level_size(mine[1], mine[2]) + level_size(sz, n)), mine[2] + n)
        else:
            by_price[p] = (_number(p), sz, n)
    return [by_price[p] for p in sorted(by_price, reverse=side == SIDE_BID)]


def side_levels(book: Levels, side: int, sub: Subscription) -> list[Level]:
    if sub.n_sig is None:
        return book.top(side, 0 if sub.n_levels >= MAX_LEVELS else sub.n_levels)
    best = book.top(SIDE_BID, 1) or book.top(SIDE_ASK, 1)  # the step's price: the best bid, else the best ask
    if not best:
        return []
    return grouped(book.levels(side), side, sub.n_sig, sub.mantissa, best[0][0], sub.n_levels)


def l2_book(sub: Subscription, book: Levels, time_ms: int) -> Message:
    levels = [[level(lv) for lv in side_levels(book, side, sub)] for side in (SIDE_BID, SIDE_ASK)]
    data: dict[str, Any] = {"coin": sub.coin, "time": time_ms, "levels": levels}
    if sub.n_sig is not None and (gap := spread(book)) is not None:
        data["spread"] = gap
    return {"channel": "l2Book", "data": data}


def spread(book: Levels) -> str | None:
    """A grouped ``l2Book``'s ``spread`` (spec/proxy.md section 3): the best ask minus the best bid,
    before grouping, written as a group's price; None when a side is empty."""
    bid, ask = book.top(SIDE_BID, 1), book.top(SIDE_ASK, 1)
    if not bid or not ask:
        return None
    with localcontext(EXACT):
        return _number(Decimal(ask[0][0]) - Decimal(bid[0][0]))


def bbo(coin: str, book: Levels, time_ms: int) -> Message:
    best = [book.top(side, 1) for side in (SIDE_BID, SIDE_ASK)]
    return {"channel": "bbo", "data": {"coin": coin, "time": time_ms, "bbo": [level(b[0]) if b else None for b in best]}}


def trades(coin: str, items: Sequence[Trade]) -> Message:
    return {"channel": "trades", "data": [{"coin": coin, **t} for t in items]}


# ---- L4


def l4_snapshot(coin: str, book: L4Book | None, time_ms: int, height: int) -> Message:
    levels = book.snapshot() if book is not None else [[], []]
    return {"channel": "l4Book", "data": {"Snapshot": {"coin": coin, "time": time_ms, "height": height, "levels": levels}}}


def l4_updates(statuses: list[Any], diffs: list[Any], time_ms: int, height: int) -> Message:
    return {"channel": "l4Book", "data": {"Updates": {"time": time_ms, "height": height, "order_statuses": statuses, "book_diffs": diffs}}}


def untriggered(coin: str, book: L4Book | None, time_ms: int, height: int) -> Message:
    orders = [list(t) for t in book.trigger_snapshot()] if book is not None else []  # a book of triggers only is empty
    return {"channel": "untriggeredOrders", "data": {"coin": coin, "time": time_ms, "height": height, "orders": orders}}


# ---- answers


def subscription_response(request: Any) -> Message:
    return {"channel": "subscriptionResponse", "data": request}


def error(text: str) -> Message:
    return {"channel": "error", "data": text}


PONG: Final[Message] = {"channel": "pong"}
