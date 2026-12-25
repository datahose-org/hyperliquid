"""A market's trade history through CCXT and the Datahose proxy, then its trades as they come.

    datahose proxy --coins BTC                                  # in another terminal
    python examples/ccxt/trades.py BTC/USDC:USDC --minutes 5 --follow

CCXT's ``fetch_trades`` on Hyperliquid reads one account's fills, not the market's trades.
Hyperliquid's ``recentTrades`` request has the market's trades, every participant's: from
Hyperliquid the last 10, from the proxy every trade it has seen since it started (up to
10,000 per market). CCXT doesn't call it, but its implicit API sends it, and
``parse_trades`` turns the answer into CCXT's usual trades, oldest first, with ``since`` and
``limit`` applied. ``--follow`` then adds the trades of each block from ``watch_trades``.
"""

from __future__ import annotations

import argparse
import asyncio
import time
from datetime import UTC, datetime
from typing import Any

import ccxt.pro

SUBSCRIBE_S = 1.0  # time the subscription takes at most to the proxy on this machine


def addresses(port: int) -> dict[str, Any]:
    """CCXT's settings for the proxy: market data there, orders straight to Hyperliquid."""
    return {
        "urls": {
            "api": {
                "public": f"http://127.0.0.1:{port}",
                "private": "https://api.hyperliquid.xyz",
                "ws": {"public": f"ws://127.0.0.1:{port}/ws"},
            }
        }
    }


def wire_coin(market: dict[str, Any]) -> str:
    """The market's name in Hyperliquid's requests, as CCXT sends it: a perpetual's base name
    (``BTC``, ``xyz:XYZ100``), a spot market's id (``@107``)."""
    return str(market["baseName"] if market.get("swap") else market["id"])


async def recent_trades(exchange: Any, symbol: str, since: int | None = None, limit: int | None = None) -> list[dict[str, Any]]:
    """The market's trades the proxy holds (Hyperliquid itself: the last 10), as CCXT trades."""
    market = exchange.market(symbol)
    raw = await exchange.publicPostInfo({"type": "recentTrades", "coin": wire_coin(market)})
    return list(exchange.parse_trades(raw, market, since, limit))


def summary(trades: list[dict[str, Any]]) -> str:
    """Count, time span, and the amounts bought and sold (by the side that took)."""
    if not trades:
        return "no trades"
    first, last = (datetime.fromtimestamp(t["timestamp"] / 1000, UTC).strftime("%H:%M:%S") for t in (trades[0], trades[-1]))
    bought = sum(t["amount"] for t in trades if t["side"] == "buy")
    sold = sum(t["amount"] for t in trades if t["side"] == "sell")
    return f"{len(trades)} trades from {first} to {last} UTC, bought {bought:g}, sold {sold:g}"


async def show(symbol: str, minutes: float | None, follow: bool, port: int = 8765) -> None:
    exchange = ccxt.pro.hyperliquid(addresses(port))
    coming = None
    try:
        await exchange.load_markets()  # passed on to Hyperliquid
        if follow:  # subscribe before reading the history, so no trade falls between the two
            coming = asyncio.ensure_future(exchange.watch_trades(symbol))
            await asyncio.wait({coming}, timeout=SUBSCRIBE_S)
        since = int((time.time() - minutes * 60) * 1000) if minutes else None
        trades = await recent_trades(exchange, symbol, since)
        print(summary(trades))
        while coming is not None:
            print_new(await coming, trades)
            coming = asyncio.ensure_future(exchange.watch_trades(symbol))
    finally:
        if coming is not None:
            coming.cancel()
        await exchange.close()


def print_new(trades: list[dict[str, Any]], history: list[dict[str, Any]]) -> None:
    """``trades`` from ``watch_trades``, without those the history already has."""
    for t in new_trades(trades, history):
        clock = datetime.fromtimestamp(t["timestamp"] / 1000, UTC).strftime("%H:%M:%S.%f")[:12]
        print(f"{clock}  {t['side']:4}  {t['amount']:>12g} at {t['price']:g}")


def new_trades(trades: list[dict[str, Any]], history: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """``trades`` without those of ``history`` (oldest first): the first blocks from
    ``watch_trades`` came before the history was read, so it holds them too. Only trades up to
    the history's newest time are compared, by id."""
    if not history:
        return trades
    newest = history[-1]["timestamp"]
    held = {t["id"] for t in history}
    return [t for t in trades if t["timestamp"] > newest or t["id"] not in held]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("symbol", nargs="?", default="BTC/USDC:USDC", help="a CCXT symbol (default: %(default)s)")
    p.add_argument("--minutes", type=float, help="only the last N minutes (default: all the proxy holds)")
    p.add_argument("--follow", action="store_true", help="then print each trade as it comes")
    p.add_argument("--port", type=int, default=8765, help="the proxy's port (default: %(default)s)")
    args = p.parse_args()
    asyncio.run(show(args.symbol, args.minutes, args.follow, args.port))


if __name__ == "__main__":
    main()
