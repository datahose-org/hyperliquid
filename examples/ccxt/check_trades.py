"""Checks the proxy's trade history against Hyperliquid itself, through CCXT.

    datahose proxy --coins BTC,ETH                              # in another terminal
    python examples/ccxt/check_trades.py --minutes 10

For ``--minutes`` it collects every trade CCXT's ``watch_trades`` gets straight from
Hyperliquid (not through the proxy), then asks the proxy for ``recentTrades`` and compares
trade ids over the time both cover (without its first and last millisecond, where either may
hold part of a block only): trades Hyperliquid sent that the proxy lacks, and the other way
round. Also whether the proxy's answer is newest first, and how many of
Hyperliquid's own 10 recent trades (up to the proxy's newest) the proxy has. One line of
JSON per market.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from collections.abc import Iterable
from typing import Any

import ccxt.pro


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


def perpetuals(markets: Iterable[dict[str, Any]], coins: list[str]) -> dict[str, str]:
    """CCXT's symbol of each perpetual market named as Hyperliquid names it (``BTC``,
    ``xyz:XYZ100``, ``kPEPE``): CCXT's symbols differ for some (``XYZ-XYZ100/USDC:USDC``)."""
    symbols = {m["baseName"]: m["symbol"] for m in markets if m.get("swap")}
    missing = [c for c in coins if c not in symbols]
    if missing:
        raise SystemExit(f"not a perpetual market CCXT knows: {', '.join(missing)}")
    return {c: symbols[c] for c in coins}


def compare(direct: dict[str, int], proxied: list[dict[str, Any]], hyperliquid: list[dict[str, Any]]) -> dict[str, Any]:
    """``direct``: trade id -> time of the trades Hyperliquid sent; ``proxied`` and
    ``hyperliquid``: the ``recentTrades`` answers of the proxy and of Hyperliquid."""
    times = [t["time"] for t in proxied]
    if not times or not direct:
        return {"proxy_trades": len(times), "direct_trades": len(direct)}
    low = max(min(times), min(direct.values()))  # the time both cover
    high = min(max(times), max(direct.values()))
    ours = {str(t["tid"]) for t in proxied if low < t["time"] < high}
    theirs = {tid for tid, t in direct.items() if low < t < high}
    held = {str(t["tid"]) for t in proxied}
    recent = [str(t["tid"]) for t in hyperliquid if t["time"] <= max(times)]
    return {
        "proxy_trades": len(proxied),
        "proxy_span_s": round((max(times) - min(times)) / 1000, 1),
        "both_cover_s": round((high - low) / 1000, 1),
        "direct_trades_then": len(theirs),
        "missing_from_proxy": len(theirs - ours),
        "only_in_proxy": len(ours - theirs),
        "newest_first": times == sorted(times, reverse=True),
        "hyperliquid_recent_up_to_then": len(recent),
        "of_those_in_proxy": sum(tid in held for tid in recent),
    }


async def check(coins: list[str], minutes: float, port: int = 8765) -> None:
    direct = ccxt.pro.hyperliquid()  # Hyperliquid's own addresses
    proxied = ccxt.pro.hyperliquid(addresses(port))
    seen: dict[str, dict[str, int]] = {c: {} for c in coins}
    end = time.time() + minutes * 60

    async def watch(coin: str) -> None:
        while time.time() < end:
            try:
                trades = await asyncio.wait_for(direct.watch_trades(symbols[coin]), 30)
            except TimeoutError:
                continue
            for t in trades:
                seen[coin][t["id"]] = t["timestamp"]

    try:
        await direct.load_markets()
        proxied.set_markets(direct.markets, direct.currencies)
        symbols = perpetuals(direct.markets.values(), coins)
        await asyncio.gather(*(watch(c) for c in coins))
        for coin in coins:
            ours = await proxied.publicPostInfo({"type": "recentTrades", "coin": coin})
            theirs = await direct.publicPostInfo({"type": "recentTrades", "coin": coin})
            print(json.dumps({"coin": coin, **compare(seen[coin], ours, theirs)}))
    finally:
        await direct.close()
        await proxied.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--coins", default="BTC,ETH", help="perpetual markets, comma-separated (default: %(default)s)")
    p.add_argument("--minutes", type=float, default=10.0, help="how long to collect (default: %(default)g)")
    p.add_argument("--port", type=int, default=8765, help="the proxy's port (default: %(default)s)")
    args = p.parse_args()
    asyncio.run(check(args.coins.split(","), args.minutes, args.port))


if __name__ == "__main__":
    main()
