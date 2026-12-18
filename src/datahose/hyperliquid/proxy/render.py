"""Hyperliquid's WebSocket messages from our books and blocks (spec/proxy.md), without I/O.

:func:`parse_subscription` reads what a program subscribes to; the other functions render
one message each, as the JSON value to send.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import MAX_PREC, Decimal, localcontext
from typing import Any, Final, Protocol

from datahose.hyperliquid.core.l2 import SIDE_ASK, SIDE_BID, Level, Trade
from datahose.hyperliquid.core.l4book import L4Book

L2_TYPES: Final = frozenset({"l2Book", "bbo", "trades"})
L4_TYPES: Final = frozenset({"l4Book", "untriggeredOrders"})
DEFAULT_LEVELS: Final[int] = 100
INFO_LEVELS: Final[int] = 20  # l2Book over HTTP: as many as Hyperliquid's own
MAX_LEVELS: Final[int] = 1 << 31  # "every level"
Message = dict[str, Any]


class SubscriptionError(ValueError):
    """A subscription the proxy can't serve; the text is for the program's user."""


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


def parse_subscription(sub: Any, l4: bool) -> Subscription | None:
    """The subscription the proxy serves, or None for a type it passes on to Hyperliquid.
    ``l4``: the proxy reads the L4 stream. Raises :class:`SubscriptionError`."""
    if not isinstance(sub, dict) or not isinstance(sub.get("type"), str):
        raise SubscriptionError(f"Invalid subscription {json.dumps(sub)}")
    kind = sub["type"]
    if kind not in L2_TYPES | L4_TYPES:
        return None
    if kind in L4_TYPES and not l4:
        raise SubscriptionError(f"{kind} needs the proxy started on the l4 stream (--streams l4)")
    coin = sub.get("coin")
    if not isinstance(coin, str) or not coin:
        raise SubscriptionError(f"Invalid subscription {json.dumps(sub)}: no coin")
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


def info_subscription(request: Any) -> Subscription | None:
    """The ``l2Book`` an HTTP ``POST /info`` request asks for, as a subscription with
    :data:`INFO_LEVELS` unless it says ``nLevels``; None for any other request, or one with an
    option out of range (Hyperliquid answers those)."""
    if not isinstance(request, dict) or request.get("type") != "l2Book":
        return None
    try:
        return parse_subscription({"nLevels": INFO_LEVELS, **request}, l4=False)
    except SubscriptionError:
        return None


def block_ms(time: str) -> int:
    """A block time (``YYYY-MM-DDTHH:MM:SS`` and up to 9 fraction digits, UTC) in milliseconds."""
    whole, _, frac = time.partition(".")
    seconds = datetime.strptime(whole, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp()
    return int(seconds) * 1000 + int((frac + "000")[:3])


# ---- L2


def level(lv: Level) -> dict[str, Any]:
    return {"px": lv[0], "sz": lv[1], "n": lv[2]}


def grouped(levels: Iterable[Level], side: int, n_sig: int, mantissa: int | None, limit: int = MAX_LEVELS) -> list[Level]:
    """Price levels grouped to ``n_sig`` significant figures (spec/proxy.md section 3): bids
    rounded down, asks up, sizes and order counts summed. ``levels`` best first; reads only as
    many as the first ``limit`` groups need. Exact: sizes may have more digits than the default
    28 of :mod:`decimal`."""
    with localcontext(prec=MAX_PREC):
        return _grouped(levels, side, n_sig, mantissa, limit)


def _grouped(levels: Iterable[Level], side: int, n_sig: int, mantissa: int | None, limit: int) -> list[Level]:
    out: list[tuple[Decimal, Decimal, int]] = []
    for px, sz, n in levels:
        p = Decimal(px)
        if p <= 0:
            continue
        unit = Decimal(10) ** (p.adjusted() + 1 - n_sig) * (mantissa or 1)
        q = (p / unit).to_integral_value(rounding="ROUND_FLOOR" if side == SIDE_BID else "ROUND_CEILING") * unit
        if out and out[-1][0] == q:
            out[-1] = (q, out[-1][1] + Decimal(sz), out[-1][2] + n)
        elif len(out) == limit:
            break  # a group beyond the limit: the others are complete
        else:
            out.append((q, Decimal(sz), n))
    return [(_number(q), _number(s), n) for q, s, n in out]


def _number(d: Decimal) -> str:
    """No exponent, no trailing zeros after the point, ``.0`` when whole."""
    text = format(d.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text if "." in text else text + ".0"


def side_levels(book: Levels, side: int, sub: Subscription) -> list[Level]:
    if sub.n_sig is None:
        return book.top(side, 0 if sub.n_levels >= MAX_LEVELS else sub.n_levels)
    return grouped(book.levels(side), side, sub.n_sig, sub.mantissa, sub.n_levels)


def l2_book(sub: Subscription, book: Levels, time_ms: int) -> Message:
    levels = [[level(lv) for lv in side_levels(book, side, sub)] for side in (SIDE_BID, SIDE_ASK)]
    return {"channel": "l2Book", "data": {"coin": sub.coin, "time": time_ms, "levels": levels}}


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
