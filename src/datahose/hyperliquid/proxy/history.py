"""The trades of each market since the last snapshot, for HTTP ``recentTrades`` (spec/proxy.md section 4).

Hyperliquid's own ``recentTrades`` has a market's last 10 trades. :class:`TradeHistory` keeps up
to ``cap`` per market from the stream's blocks, each as the JSON text of a ``trades`` message's
trade, and answers with all of them, newest first, once it has at least 10. A snapshot block
empties it: the trades between the last block before a resync and the snapshot are lost, and a
history with a hole would look complete.
"""

from __future__ import annotations

import json
from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from typing import Final

from datahose.hyperliquid.core.l2 import Trade

RECENT_TRADES: Final[int] = 10  # Hyperliquid's own recentTrades: the last 10; fewer here go to Hyperliquid
TRADE_HISTORY: Final[int] = 10_000  # trades kept per market by default


class TradeHistory:
    """Up to ``cap`` trades per market (0: none, every request goes to Hyperliquid)."""

    def __init__(self, cap: int = TRADE_HISTORY) -> None:
        self.cap = cap
        self._held: dict[str, deque[str]] = {}
        self._markets: frozenset[str] | None = None  # None: every market

    def serve(self, markets: Iterable[str]) -> None:
        """Keeps only the trades of ``markets`` from now on: those the proxy serves, so a market
        listed after it started takes no memory."""
        self._markets = frozenset(markets)

    def block(self, trades: Mapping[str, Sequence[Trade]], snapshot: bool = False) -> None:
        """A block's trades by market, in the stream's order; ``snapshot``: a snapshot block, which
        starts every market again."""
        if snapshot:
            self._held.clear()
        if not self.cap:
            return
        for coin, items in trades.items():
            if items and (self._markets is None or coin in self._markets):
                held = self._held.get(coin)
                if held is None:
                    held = self._held[coin] = deque(maxlen=self.cap)
                held.extend(json.dumps({"coin": coin, **t}, separators=(",", ":")) for t in items)

    def held(self, coin: str) -> int:
        """How many trades of ``coin`` it holds."""
        held = self._held.get(coin)
        return len(held) if held is not None else 0

    def answer(self, coin: str) -> bytes | None:
        """The ``recentTrades`` answer for ``coin``: every trade held, newest first; None with fewer
        than :data:`RECENT_TRADES`."""
        held = self._held.get(coin)
        if held is None or len(held) < RECENT_TRADES:
            return None
        return ("[" + ",".join(reversed(held)) + "]").encode()
