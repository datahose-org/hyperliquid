"""Many markets' order books at once through CCXT and one Datahose proxy: a depth scanner.

    datahose proxy                                              # every market, in another terminal
    python examples/ccxt/scanner.py --levels 100 --every 5

Watches the book of every perpetual market the proxy serves (or those of ``--coins``), each
with ``--levels`` levels per side, on one CCXT instance: one WebSocket connection to the
proxy, nothing of it to Hyperliquid. Every ``--every`` seconds it prints the markets whose
book within 1% of the mid price leans most to one side, with their spread and how many
updates a second each sent since the last table. Where ``--levels`` don't reach 1% from the
mid price on both sides, both sides are weighed only as far as the shorter one reaches (the
``reach`` column), so a book cut off on one side doesn't look as if it leaned to the other.
Start the proxy with the same markets (no ``--coins``: every market).
"""

from __future__ import annotations

import argparse
import asyncio
import re
import time
from collections import Counter
from typing import Any

import ccxt.pro

BAND = 0.01  # the book weighed: within 1% of the mid price, or as far as both sides' levels reach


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


def lean(bids: list[list[float]], asks: list[list[float]], levels: int, band: float = BAND) -> tuple[float, float, float, float]:
    """The spread in basis points, how far from the mid price the book is weighed (a fraction:
    ``band``, or less where a side has all ``levels`` asked and its last is nearer), and the value
    (price x size) of the bids and of the asks that far. A side with fewer levels than asked is
    the whole side."""
    mid = (bids[0][0] + asks[0][0]) / 2
    spread = (asks[0][0] - bids[0][0]) / mid * 10_000
    far = mid * band  # in price
    if len(bids) >= levels:
        far = min(far, mid - bids[-1][0])
    if len(asks) >= levels:
        far = min(far, asks[-1][0] - mid)
    near = far + mid * 1e-9  # distances compared, not prices: the level that sets far is in, rounding aside
    bid_value = sum(price * size for price, size, *_ in bids if mid - price <= near)
    ask_value = sum(price * size for price, size, *_ in asks if price - mid <= near)
    return spread, far / mid, bid_value, ask_value


def unserved(coin: str, error: str) -> bool:
    """Whether the proxy's ``error`` says it doesn't serve ``coin`` (not a market whose name ends
    the same: ``NEAR`` isn't ``AR``)."""
    return re.search(rf"(?<![\w:@-]){re.escape(coin)} isn't served", error) is not None


def ranked(books: dict[str, tuple[float, float, float, float]], top: int) -> list[tuple[str, float, float, float, float, float]]:
    """The ``top`` markets by how far their book leans (bids minus asks over both, -1 to 1),
    each with that lean, its spread, reach and both sides' values."""
    rows = []
    for symbol, (spread, reach, bids, asks) in books.items():
        if bids + asks > 0:
            rows.append((symbol, (bids - asks) / (bids + asks), spread, reach, bids, asks))
    return sorted(rows, key=lambda r: -abs(r[1]))[:top]


async def scan(coins: list[str] | None, levels: int, every: float, top: int, port: int = 8765, rounds: int | None = None) -> None:
    exchange = ccxt.pro.hyperliquid(addresses(port))
    books: dict[str, tuple[float, float, float, float]] = {}
    updates: Counter[str] = Counter()
    skipped: list[str] = []
    failing: dict[str, str] = {}  # market -> the last error while it can't be watched

    async def watch(symbol: str, coin: str) -> None:
        params = {"subscription": {"type": "l2Book", "coin": coin, "nLevels": levels}}
        while True:
            try:
                book = await exchange.watch_order_book(symbol, params=params)
            except ccxt.BaseError as e:
                # an error from the proxy reaches every watch waiting on the connection: only the
                # market it names is skipped, the others ask again; a lost connection (the proxy
                # restarted) too: CCXT connects again at the next watch
                books.pop(symbol, None)
                if unserved(coin, str(e)):
                    failing.pop(symbol, None)  # not failing: skipped
                    skipped.append(coin)
                    return
                failing[symbol] = f"{type(e).__name__}: {e}"
                await asyncio.sleep(1)
                continue
            failing.pop(symbol, None)
            updates[symbol] += 1
            if book["bids"] and book["asks"]:
                books[symbol] = lean(book["bids"], book["asks"], levels)
            else:
                books.pop(symbol, None)  # one side empty: nothing to weigh

    try:
        await exchange.load_markets()  # passed on to Hyperliquid
        markets = [m for m in exchange.markets.values() if m.get("swap") and m.get("active") and (coins is None or m["baseName"] in coins)]
        tasks = [asyncio.create_task(watch(m["symbol"], m["baseName"])) for m in markets]
        print(f"watching {len(tasks)} markets, {levels} levels per side")
        n = 0
        while rounds is None or n < rounds:
            start = time.monotonic()
            await asyncio.sleep(every)
            n += 1
            seconds = time.monotonic() - start  # updates counted since the last table
            not_served = f"; not served: {', '.join(skipped)}" if skipped else ""
            print(f"\n{len(books)} books, {sum(updates.values()) / seconds:.0f} updates/s in all{not_served}")
            if failing:
                print(f"{len(failing)} markets failing, e.g. {next(iter(failing.values()))}")
            print(f"{'market':24} {'lean':>6} {'spread bp':>10} {'reach %':>8} {'bids $':>14} {'asks $':>14} {'updates/s':>10}")
            for symbol, tilt, spread, reach, bids, asks in ranked(books, top):
                rate = updates[symbol] / seconds
                print(f"{symbol:24} {tilt:>+6.2f} {spread:>10.2f} {reach * 100:>8.2f} {bids:>14,.0f} {asks:>14,.0f} {rate:>10.1f}")
            updates.clear()
        for t in tasks:
            t.cancel()
    finally:
        await exchange.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--coins", help="only these markets, comma-separated, as the proxy's --coins (default: every perpetual market)")
    p.add_argument("--levels", type=int, default=100, help="levels per side (default: %(default)s)")
    p.add_argument("--every", type=float, default=5.0, help="seconds between tables (default: %(default)g)")
    p.add_argument("--top", type=int, default=10, help="markets per table (default: %(default)s)")
    p.add_argument("--port", type=int, default=8765, help="the proxy's port (default: %(default)s)")
    args = p.parse_args()
    coins = args.coins.split(",") if args.coins else None
    asyncio.run(scan(coins, args.levels, args.every, args.top, args.port))


if __name__ == "__main__":
    main()
