"""Print Hyperliquid's liquidations as they happen, one JSON line per liquidation trade.

    python examples/python/l2/watch_liquidations.py              # every market
    python examples/python/l2/watch_liquidations.py BTC ETH      # some markets

The L2 stream carries every trade; a liquidation's trade also says who was liquidated. This
keeps those and drops the rest, so the output is small enough to store or forward as is. A
key for a number of markets has to name them; a key for all markets may leave them out.

Each line is a JSON object:

- ``time``: trade time, UTC; ``block``: the Hyperliquid block it is in.
- ``market``: market name, e.g. ``BTC`` or ``xyz:XYZ100``.
- ``side``: the liquidated position, ``long`` or ``short``; ``null`` when the liquidated
  account is neither the buyer nor the seller of the trade.
- ``px``, ``sz``: price and size of the trade, as decimal strings (exact).
- ``user``: the liquidated account; ``markPx``: the mark price; ``method``: how Hyperliquid
  liquidated it (e.g. ``market``).

One liquidation can fill against several orders and then shows up as several lines, all in
the same block: add them up per ``block``, ``user`` and ``market`` for the liquidation's total
size (the same account can be liquidated in the same market again later). ``--count`` counts
these lines.

What it can't see: the trades of the blocks up to the first full copy of the books, which
follows the connection within about 30 seconds, and nothing from before. The same holds after
a gap: the library logs the missed blocks, and their liquidations are lost. With ``--source
cache`` it is the other way round: the cache process passes on the blocks it has kept since
its last full copy, so the first lines can be liquidations from before the program started,
and a restarted program can print some of them again.

What it costs, following every market with the ``fast`` extra installed: about 7 % of one CPU
core, at most 96 MiB of memory (resident) and 91 KB/s of incoming data. Measured 2026-12-23
20:22 to 2026-12-24 00:49 UTC on a small cloud server: 2 virtual cores (Intel Haswell, 2.4 GHz),
4 GB of memory. Fewer markets need less.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from datetime import UTC, datetime
from typing import Any

from datahose.hyperliquid.live import AccessRefused
from datahose.hyperliquid.sources import open_source


def liquidation(market: str, block: int, trade: dict[str, Any]) -> dict[str, Any] | None:
    """The output line for one trade, or None if it isn't a liquidation."""
    liq = trade.get("liq")
    if not isinstance(liq, dict):
        return None
    user = liq.get("user") or liq.get("liquidatedUser")  # the stream sends user; liquidatedUser is the node's name
    buyer, seller = (trade.get("users") or [None, None])[:2]
    side = "short" if user is not None and user == buyer else "long" if user is not None and user == seller else None
    ms = trade.get("time")
    return {
        "time": datetime.fromtimestamp(ms / 1000, UTC).isoformat(timespec="milliseconds") if isinstance(ms, int) else None,
        "block": block,
        "market": market,
        "side": side,
        "px": trade.get("px"),
        "sz": trade.get("sz"),
        "user": user,
        "markPx": liq.get("markPx"),
        "method": liq.get("method"),
    }


async def watch(
    coins: list[str] | None = None, url: str | None = None, count: int | None = None, source: str = "live", speed: float = 1.0
) -> None:
    """``coins``: None = every market. ``count``: stop after this many liquidation lines (None =
    run until Ctrl-C or the end of a replay). ``source``, ``speed``: see
    :func:`datahose.hyperliquid.sources.open_source`."""
    stream = open_source(source, "l2", coins, url=url, speed=speed)
    which = "every market" if coins is None else ", ".join(coins)
    print(f"Following liquidations in {which}...", file=sys.stderr)
    async with contextlib.aclosing(stream.blocks()) as blocks:  # closes the connection when done
        async for block in blocks:
            for market, trades in block.trades.items():
                for trade in trades:
                    line = liquidation(market, block.block, trade)
                    if line is None:
                        continue
                    print(json.dumps(line, separators=(",", ":")), flush=True)  # line by line, also into a pipe
                    if count is not None:
                        count -= 1
                        if count == 0:
                            return
        print("End of the recording.", file=sys.stderr)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Liquidations as they happen, one JSON line per liquidation trade.")
    p.add_argument("markets", nargs="*", help="market names, e.g. BTC ETH (default: every market)")
    p.add_argument(
        "--source",
        default="live",
        help="live (default), cache (a cache process on this machine), sample (a short recording we publish; no token needed), "
        "or replay:FILE: archive files from 'datahose record'",
    )
    p.add_argument(
        "--speed", type=float, default=1.0, help="replay speed: 1 = as recorded (default), 10 = ten times faster, 0 = as fast as possible"
    )
    p.add_argument("--count", type=int, help="stop after this many lines (default: run until Ctrl-C or the end of a replay)")
    a = p.parse_args()
    if a.count is not None and a.count < 1:
        p.error(f"--count must be 1 or more, not {a.count}")
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl-C ends it
        try:
            asyncio.run(watch(a.markets or None, count=a.count, source=a.source, speed=a.speed))
        except (ValueError, OSError) as e:  # a source that can't be opened
            sys.exit(str(e))
        except AccessRefused as e:
            hint = "; here: name the markets after the program, e.g. BTC ETH" if e.error == "too_many_coins" else ""
            sys.exit(f"{e}{hint}")
