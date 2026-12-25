"""One market's order book through CCXT and the Datahose proxy: as deep as you ask, every block.

    datahose proxy --coins BTC                                  # in another terminal
    python examples/ccxt/order_book.py BTC/USDC:USDC --levels 1000

First one book over HTTP (``fetch_order_book``), then the WebSocket book
(``watch_order_book``), one line per update: the time, best bid and ask, the levels per side
and the size within 1% of the mid price, or as far from it as both sides' levels reach (the
``reach`` column). CCXT doesn't send ``limit`` to Hyperliquid, nor cut its book to it; the
depth goes in ``params`` instead, a proxy option (Hyperliquid itself always sends 20 levels).
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import UTC, datetime
from typing import Any

import ccxt.pro

BAND = 0.01  # the size summed: within 1% of the mid price, or as far as both sides' levels reach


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


def size_near_mid(bids: list[list[float]], asks: list[list[float]], levels: int, band: float = BAND) -> tuple[float, float, float]:
    """How far from the mid price the size is summed (a fraction: ``band``, or less where a side
    has all ``levels`` asked and its last is nearer: a side cut off there would look thinner than
    it is), and the bid and ask size that far. A side with fewer levels than asked is the whole
    side."""
    mid = (bids[0][0] + asks[0][0]) / 2
    far = mid * band  # in price
    if len(bids) >= levels:
        far = min(far, mid - bids[-1][0])
    if len(asks) >= levels:
        far = min(far, asks[-1][0] - mid)
    near = far + mid * 1e-9  # distances compared, not prices: the level that sets far is in, rounding aside
    return (
        far / mid,
        sum(size for price, size, *_ in bids if mid - price <= near),
        sum(size for price, size, *_ in asks if price - mid <= near),
    )


def line(book: dict[str, Any], levels: int) -> str:
    bids, asks = book["bids"], book["asks"]
    t = datetime.fromtimestamp(book["timestamp"] / 1000, UTC).strftime("%H:%M:%S.%f")[:12] if book["timestamp"] else "-"
    reach, bid_size, ask_size = size_near_mid(bids, asks, levels) if bids and asks else (0.0, 0.0, 0.0)
    best = f"{bids[0][0]:>12g}  {asks[0][0]:>12g}" if bids and asks else f"{'-':>12}  {'-':>12}"
    return f"{t:12}  {best}  {len(bids):>5}/{len(asks):<5}  {reach * 100:>7.2f}  {bid_size:>12.4f}  {ask_size:>12.4f}"


async def watch(symbol: str, levels: int, port: int = 8765, count: int | None = None) -> None:
    exchange = ccxt.pro.hyperliquid(addresses(port))
    try:
        await exchange.load_markets()  # passed on to Hyperliquid
        coin = wire_coin(exchange.market(symbol))
        book = await exchange.fetch_order_book(symbol, params={"nLevels": levels})
        print(f"HTTP: {len(book['bids'])} bids, {len(book['asks'])} asks")
        print(f"{'time':12}  {'bid':>12}  {'ask':>12}  {'levels':^11}  {'reach %':>7}  {'bid size':>12}  {'ask size':>12}")
        params = {"subscription": {"type": "l2Book", "coin": coin, "nLevels": levels}}
        n = 0
        while count is None or n < count:
            book = await exchange.watch_order_book(symbol, params=params)
            print(line(book, levels))
            n += 1
    finally:
        await exchange.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("symbol", nargs="?", default="BTC/USDC:USDC", help="a CCXT symbol (default: %(default)s)")
    p.add_argument("--levels", type=int, default=100, help="levels per side (default: %(default)s)")
    p.add_argument("--port", type=int, default=8765, help="the proxy's port (default: %(default)s)")
    p.add_argument("--count", type=int, help="stop after this many updates")
    args = p.parse_args()
    asyncio.run(watch(args.symbol, args.levels, args.port, args.count))


if __name__ == "__main__":
    main()
