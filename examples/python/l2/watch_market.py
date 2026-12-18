"""Print one line per block for one market, as the blocks arrive.

    python examples/python/l2/watch_market.py BTC

Hyperliquid makes more than 10 blocks a second, and you get every one: ``*`` marks the blocks
that changed this market's book.

Columns:

- ``bid``, ``ask``: best bid and best ask price.
- ``levels``: price levels in the whole book, bids/asks (Hyperliquid's public API sends only the
  best 20 per side). Changes when a price level appears or disappears, not when a size changes.
- ``trades``: trades in this market in this block.
- ``delay``: from our server producing the message (``sent``) to this program reading it
  (``received``), measured with two clocks, ours and this computer's: if yours is off, the delay
  is off by the same amount, even negative. A program that falls behind shows up as extra delay
  too, even when the network is fine. The time before our server isn't included; ``received``
  minus the block ``time`` would give the block's full age. ``-`` on the snapshot line (its
  arrival is the download, which says nothing). The first lines after it can show a longer
  delay: blocks that arrived while the book was loading, applied right after it.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import sys

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, Book
from datahose.hyperliquid.sources import open_source


async def watch(coin: str, url: str | None = None, count: int | None = None, source: str = "live", speed: float = 1.0) -> None:
    """``count``: stop after this many blocks (None = run until Ctrl-C or the end of a replay).
    ``source``, ``speed``: see :func:`datahose.hyperliquid.sources.open_source`."""
    stream = open_source(source, "l2", [coin], url=url, speed=speed)
    print(f"Waiting for the next full copy of the {coin} book (one comes about every 30 seconds)...", file=sys.stderr)
    print(f"{'block':>10}  {'time':12}  {'bid':>10}  {'ask':>10}  {'levels':>11}  trades  delay")
    first = True
    async with contextlib.aclosing(stream.blocks()) as blocks:  # closes the connection when done
        async for block in blocks:
            if first and coin not in stream.books:
                sys.exit(f"There is no market named {coin!r}, or it has no orders right now (names are case-sensitive, e.g. kPEPE).")
            if block.snapshot:  # the full copy is in; the blocks that came meanwhile follow at once
                again = "" if first else "A block went missing. "
                print(f"{again}Book loaded at block {block.block}; following the stream.", file=sys.stderr)
            first = False
            book = stream.books.get(coin, Book())  # a later snapshot leaves out a market without orders
            bid, ask = book.best(SIDE_BID), book.best(SIDE_ASK)
            levels = "{}/{}".format(*book.depth())
            trades = len(block.trades.get(coin, []))
            delay = "-" if block.snapshot else f"{(block.received - block.sent / 1000) * 1000:.0f} ms"
            mark = "*" if coin in block.changed else ""
            print(
                f"{block.block:>10}  {block.time[11:23]:12}  {bid[0] if bid else '-':>10}  {ask[0] if ask else '-':>10}  "
                f"{levels:>11}  {trades:>6}  {delay:>6} {mark}",
                flush=True,  # line by line, also into a pipe
            )
            if count is not None:
                count -= 1
                if count == 0:
                    break
        else:
            print("End of the recording.", file=sys.stderr)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="One market, a line per block: best prices, price levels, trades.")
    p.add_argument("market", help="market name, e.g. BTC")
    p.add_argument(
        "--source",
        default="live",
        help="live (default), cache (a cache process on this machine), sample (a short recording we publish; no token needed), "
        "or replay:FILE: archive files from 'datahose record'",
    )
    p.add_argument(
        "--speed", type=float, default=1.0, help="replay speed: 1 = as recorded (default), 10 = ten times faster, 0 = as fast as possible"
    )
    p.add_argument("--count", type=int, help="stop after this many blocks (default: run until Ctrl-C or the end of a replay)")
    a = p.parse_args()
    if a.count is not None and a.count < 1:
        p.error(f"--count must be 1 or more, not {a.count}")
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl-C ends it
        try:
            asyncio.run(watch(a.market, count=a.count, source=a.source, speed=a.speed))
        except (ValueError, OSError) as e:  # a source that can't be opened
            sys.exit(str(e))
