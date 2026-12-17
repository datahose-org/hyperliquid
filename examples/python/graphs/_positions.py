"""Open positions of one market, as the PositionMap graphs read them."""

from __future__ import annotations

import heapq
from typing import Any, NamedTuple

from _page import Traders

from datahose.hyperliquid.core import MarketPositions


class Holding(NamedTuple):
    account: str
    size: float  # signed: long above zero, short below
    entry: float  # entry price: the position's cost basis per coin

    def pnl(self, mid: float) -> float:
        """Unrealized profit or loss at price ``mid``."""
        return self.size * (mid - self.entry)

    def row(self, mid: float, traders: Traders) -> dict[str, Any]:
        """The position as the pages show it, its owner named by ``traders``. ``move``: the price move since entry in percent,
        positive when it went the position's way."""
        move = (mid - self.entry) / self.entry * 100 * (1 if self.size > 0 else -1)
        return {
            "who": traders(self.account),
            "side": "long" if self.size > 0 else "short",
            "size": round(abs(self.size), 4),
            "entry": self.entry,
            "pnl": round(self.pnl(mid)),
            "move": round(move, 2),
        }


def holdings(market: MarketPositions | None) -> list[Holding]:
    """Every open position with a known entry price. Reads the integer fields ``s8`` (size in
    10⁻⁸ coins) and ``e`` (cost in 10⁻⁶ USD) rather than the decimals, which is faster for the
    tens of thousands of positions of a large market."""
    if market is None:
        return []
    return [Holding(p.account, p.s8 / 1e8, p.e * 100 / abs(p.s8)) for p in market if p.s8 and p.e]


def winners_and_losers(held: list[Holding], mid: float, n: int = 5) -> tuple[list[Holding], list[Holding]]:
    """The ``n`` largest unrealized losses and the ``n`` largest unrealized profits, largest
    first."""
    losers = [h for h in heapq.nsmallest(n, held, key=lambda h: h.pnl(mid)) if h.pnl(mid) < 0]
    winners = [h for h in heapq.nlargest(n, held, key=lambda h: h.pnl(mid)) if h.pnl(mid) > 0]
    return losers, winners


def open_interest(market: MarketPositions | None) -> tuple[float, float]:
    """Total long and total short size, in coins."""
    if market is None:
        return 0.0, 0.0
    long8, short8 = market.open_interest()
    return long8 / 1e8, short8 / 1e8
