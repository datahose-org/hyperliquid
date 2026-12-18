"""Watch the individual orders of one market, block by block.

    python examples/python/l4/watch_orders.py BTC

L2 shows how much rests at each price. L4 shows every order on its own: here, how many were
placed, removed and resized in each block, and how many orders make up the best prices.

One line per block (``*`` marks the blocks that changed the book):

- ``bid``, ``ask``: best bid and best ask price, and how many orders rest at it.
- ``orders``: resting orders in the whole book.
- ``new``, ``gone``, ``resized``: orders placed, removed (filled or canceled) and changed in
  size in this block.
- ``trades``: trades in this block.
- ``delay``: from our server producing the frame to this program reading it, measured with our
  clock and this computer's (see ../l2/watch_market.py). ``-`` on the keyframe line.

The lines right after the keyframe come from frames that arrived while it loaded. They are
applied together, so their bid, ask and orders show the book after the last of them.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import sys

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, L4Block, L4Book
from datahose.hyperliquid.sources import open_source


def line(block: L4Block, coin: str, book: L4Book | None) -> str:
    def best(side: int) -> str:
        level = book.best(side) if book else None
        return f"{level[0]} ({level[2]})" if level else "-"

    kinds = [d["raw_book_diff"] if isinstance(d["raw_book_diff"], str) else next(iter(d["raw_book_diff"])) for d in block.diffs]
    new, gone, resized = (kinds.count(k) for k in ("new", "remove", "update"))
    trades = len(block.trades.get(coin, []))
    delay = "-" if block.snapshot else f"{(block.received - block.sent / 1000) * 1000:.0f} ms"
    mark = "*" if coin in block.changed else ""
    return (
        f"{block.block:>10}  {block.time[11:23]:12}  {best(SIDE_BID):>14}  {best(SIDE_ASK):>14}  {len(book) if book else 0:>7}  "
        f"{new:>4}  {gone:>4}  {resized:>7}  {trades:>6}  {delay:>6} {mark}"
    )


async def watch(coin: str, url: str | None = None, count: int | None = None, source: str = "live", speed: float = 1.0) -> None:
    """``count``: stop after this many blocks (None = run until Ctrl-C or the end of a replay).
    ``source``, ``speed``: see :func:`datahose.hyperliquid.sources.open_source`."""
    stream = open_source(source, "l4", [coin], url=url, speed=speed)
    print(f"Waiting for the next full copy of the {coin} orders (one comes about every 30 seconds)...", file=sys.stderr)
    print(f"{'block':>10}  {'time':12}  {'bid':>14}  {'ask':>14}  {'orders':>7}  {'new':>4}  {'gone':>4}  resized  trades  delay")
    first = True
    async with contextlib.aclosing(stream.blocks()) as blocks:  # closes the connection when done
        async for block in blocks:
            book = stream.books.get(coin)  # None: no orders right now
            if first and book is None:
                sys.exit(f"There is no market named {coin!r}, or it has no orders right now (names are case-sensitive, e.g. kPEPE).")
            if block.snapshot:  # the full copy is in; the blocks that came meanwhile follow at once
                again = "" if first else "A block went missing. "
                print(f"{again}Orders loaded at block {block.block}; following the stream.", file=sys.stderr)
            first = False
            print(line(block, coin, book), flush=True)  # line by line, also into a pipe
            if count is not None:
                count -= 1
                if count == 0:
                    break
        else:
            print("End of the recording.", file=sys.stderr)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="One market's individual orders, a line per block.")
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
