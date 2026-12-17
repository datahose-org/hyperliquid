"""L2 books kept from an L4 stream, for ``l2Book`` and ``bbo`` of the l4 stream.

Summing every level of an L4 book each block costs too much (thousands of levels, each a sum
of its orders); a block changes only a few prices. :class:`LevelBooks` keeps an L2
:class:`~datahose.hyperliquid.core.Book` per market and sums again only the prices of the
block's book diffs.

A level is an L4 price queue: equal prices with different text (``"0.27"``, ``"0.270"``) are one
level (spec/l4.md section 7.1), shown with the text of its first order, as
:meth:`~datahose.hyperliquid.core.L4Book.top` gives it. That text can change when the first order
does, so each level's text is kept by price key, to remove the level under its old text.
"""

from __future__ import annotations

from collections.abc import Mapping

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, Book, L4Block, L4Book
from datahose.hyperliquid.core.l2 import Level
from datahose.hyperliquid.core.l4 import dec_key, dec_parse

SIDES = {"B": SIDE_BID, "A": SIDE_ASK}


class LevelBooks:
    def __init__(self) -> None:
        self.books: dict[str, Book] = {}
        self._texts: dict[tuple[str, int], dict[int, str]] = {}  # (coin, side): price key -> the level's text in books

    def load(self, books: Mapping[str, L4Book]) -> None:
        """After a keyframe: every level again."""
        self.books = {coin: Book(b.top(SIDE_BID), b.top(SIDE_ASK)) for coin, b in books.items()}
        self._texts = {
            (coin, side): {k: px for px, _, _ in book.top(side) if (k := _key(px)) is not None}
            for coin, book in self.books.items()
            for side in (SIDE_BID, SIDE_ASK)
        }

    def update(self, block: L4Block, books: Mapping[str, L4Book]) -> None:
        """After a block: the levels at the prices its book diffs touched, and those orders left
        when a new order of their oid took their place elsewhere (:attr:`L4Block.moved`)."""
        touched: dict[tuple[str, int], set[str]] = {}
        for market, left, price in block.moved:
            touched.setdefault((market, left), set()).add(price)
        for d in block.diffs:
            if not isinstance(d, dict):
                continue
            side, coin, px = SIDES.get(str(d.get("side"))), d.get("coin"), d.get("px")
            if side is not None and isinstance(coin, str) and isinstance(px, str):
                touched.setdefault((coin, side), set()).add(px)
        for (coin, side), prices in touched.items():
            l4 = books.get(coin)
            texts = self._texts.setdefault((coin, side), {})
            levels: list[Level] = []
            for k, px in {k: px for px in prices if (k := _key(px)) is not None}.items():
                now = l4.level(side, px) if l4 else None
                old = texts.pop(k, None)
                if old is not None and (now is None or now[0] != old):
                    levels.append((old, "0", 0))
                if now is not None:
                    levels.append(now)
                    texts[k] = now[0]
            self.books.setdefault(coin, Book()).apply(side, levels)


def _key(px: str) -> int | None:
    d = dec_parse(px)
    return None if d is None else dec_key(d)
