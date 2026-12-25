"""Print a summary of every order book by price band, once a minute.

    python examples/python/l2/book_summary.py                        # every market
    python examples/python/l2/book_summary.py BTC ETH --every 5      # some markets, every 5 minutes

The L2 stream carries every market's book at full depth, and the client keeps the books up to
date. This adds them up once a minute: how much rests in each price band near the mid price,
and how much further out. A key for a number of markets has to name them; a key for all
markets may leave them out.

Each line is a JSON object for one market:

- ``time``: the start of the minute it summarises (below), UTC; ``block``: the books are as
  they were after this block, normally the first one of that minute.
- ``market``: market name, e.g. ``BTC`` or ``xyz:XYZ100``; ``mid``: halfway between the best
  bid and the best ask.
- ``step``: the width of a band. Picked per market at its first line, ``--band`` percent of
  the mid price rounded down to 1, 2 or 5 times a power of ten (BTC at 87,000 and 0.5 %: 200),
  then kept while the program runs, so the bands stay put from one minute to the next.
- ``bids``, ``asks``: ``[px, sz, n]`` per band with orders, best first, within ``--range``
  percent of the mid price: ``px`` the band's lower edge (it holds the prices from ``px`` up
  to ``px + step``), ``sz`` the size resting in it, ``n`` the number of orders. Prices and
  sizes are decimal strings (exact).
- ``bidsBeyond``, ``asksBeyond``: ``[sz, n]`` for the rest of that side of the book.

A market without a bid or without an ask has no mid price and is left out.

Lines come at the start of each minute by block time, or with ``--every 5`` at :00, :05, :10
and so on. The books load within about 30 seconds of connecting, and the first lines come at
the next of those times after that. After a gap the books reload: a time that passed during
the gap gets its lines as soon as they are back (``block`` says when), the latest such time
only. With ``--source cache`` the books come from the cache process, so this can run next to
other programs on one connection.

What it costs, following every market with the ``fast`` extra installed: about 8 % of one CPU
core, at most 86 MiB of memory (resident) and 96 KB/s of incoming data. Measured 2026-12-24
01:49 to 02:46 UTC on a small cloud server: 2 virtual cores (Intel Haswell, 2.4 GHz), 4 GB of
memory. Fewer markets need less. The lines for every market come to about 0.8 MB a minute.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, Book, Level
from datahose.hyperliquid.live import AccessRefused
from datahose.hyperliquid.sources import open_source


def text(d: Decimal) -> str:
    """A decimal as plain digits, without trailing zeros: ``1E+2`` → ``100``."""
    return f"{d.normalize():f}"


def pick_step(mid: Decimal, band: Decimal) -> Decimal:
    """``band`` percent of ``mid``, rounded down to 1, 2 or 5 times a power of ten."""
    target = mid * band / 100
    power = Decimal(1).scaleb(target.adjusted())  # 10 to the power of target's first digit
    lead = target / power  # 1 <= lead < 10
    return power * (5 if lead >= 5 else 2 if lead >= 2 else 1)


def add_up(levels: Iterable[Level], step: Decimal, near: Callable[[Decimal], bool]) -> tuple[list[list[Any]], list[Any]]:
    """Levels (best first) added up per band while ``near``, the rest into one total."""
    bands: dict[Decimal, list[Any]] = {}
    beyond: list[Any] = [Decimal(0), 0]
    for px, sz, n in levels:
        p = Decimal(px)
        total = bands.setdefault(p // step * step, [Decimal(0), 0]) if near(p) else beyond
        total[0] += Decimal(sz)
        total[1] += n
    return [[text(lo), text(s), k] for lo, (s, k) in bands.items()], [text(beyond[0]), beyond[1]]


def summary(market: str, book: Book, step: Decimal | None, band: Decimal, reach: Decimal) -> tuple[dict[str, Any], Decimal] | None:
    """One market's line without ``time`` and ``block``, and its step (``step`` None: pick one);
    None for a book without a bid or an ask. ``reach``: ``--range`` as a fraction."""
    bid, ask = book.best(SIDE_BID), book.best(SIDE_ASK)
    if bid is None or ask is None:
        return None
    mid = (Decimal(bid[0]) + Decimal(ask[0])) / 2
    step = step or pick_step(mid, band)
    low, high = mid * (1 - reach), mid * (1 + reach)
    bids, bids_beyond = add_up(book.top(SIDE_BID), step, lambda p: p >= low)
    asks, asks_beyond = add_up(book.top(SIDE_ASK), step, lambda p: p <= high)
    line = {"market": market, "mid": text(mid), "step": text(step), "bids": bids, "asks": asks}
    return line | {"bidsBeyond": bids_beyond, "asksBeyond": asks_beyond}, step


def minute(time: str) -> int:
    """Minutes since 1970-01-01 UTC of a block time (``2026-11-13T18:00:51.475405351``)."""
    return int(datetime.fromisoformat(time[:16]).replace(tzinfo=UTC).timestamp()) // 60


async def watch(
    coins: list[str] | None = None,
    url: str | None = None,
    count: int | None = None,
    source: str = "live",
    speed: float = 1.0,
    every: int = 1,
    band: Decimal = Decimal("0.5"),
    reach: Decimal = Decimal(10),
) -> None:
    """``coins``: None = every market. ``count``: stop after this many summaries, one line per
    market each (None = run until Ctrl-C or the end of a replay). ``every``: minutes between
    summaries. ``band``, ``reach``: band width and range, percent of the mid price. ``source``,
    ``speed``: see :func:`datahose.hyperliquid.sources.open_source`."""
    stream = open_source(source, "l2", coins, url=url, speed=speed)
    which = "every market" if coins is None else ", ".join(coins)
    print(f"Summing up the books of {which} every {every} min, from the next full copy (within about 30 seconds)...", file=sys.stderr)
    steps: dict[str, Decimal] = {}
    last = None
    async with contextlib.aclosing(stream.blocks()) as blocks:  # closes the connection when done
        async for block in blocks:
            slot = minute(block.time) // every
            if last is None or slot == last:
                last = slot  # the first block seen may be in the middle of a minute: wait for the next
                continue
            last = slot
            time = datetime.fromtimestamp(slot * every * 60, UTC).isoformat()
            for market, book in stream.books.items():
                got = summary(market, book, steps.get(market), band, reach / 100)
                if got is not None:
                    line, steps[market] = got
                    print(json.dumps({"time": time, "block": block.block} | line, separators=(",", ":")))
            sys.stdout.flush()  # minute by minute, also into a pipe
            if count is not None:
                count -= 1
                if count == 0:
                    return
        print("End of the recording.", file=sys.stderr)


def percent(value: str) -> Decimal:
    try:
        d = Decimal(value)
    except InvalidOperation:
        raise argparse.ArgumentTypeError(f"not a number: {value!r}") from None
    if not d.is_finite() or d <= 0:
        raise argparse.ArgumentTypeError(f"must be more than 0, not {value}")
    return d


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Every order book added up by price band, once a minute: one JSON line per market.")
    p.add_argument("markets", nargs="*", help="market names, e.g. BTC ETH (default: every market)")
    p.add_argument("--every", type=int, default=1, help="minutes between summaries (default: 1)")
    p.add_argument("--band", type=percent, default=Decimal("0.5"), help="band width, percent of the price (default: 0.5)")
    p.add_argument("--range", type=percent, default=Decimal(10), help="bands up to this many percent from the mid price (default: 10)")
    p.add_argument(
        "--source",
        default="live",
        help="live (default), cache (a cache process on this machine), sample (a short recording we publish; no token needed), "
        "or replay:FILE: archive files from 'datahose record'",
    )
    p.add_argument(
        "--speed", type=float, default=1.0, help="replay speed: 1 = as recorded (default), 10 = ten times faster, 0 = as fast as possible"
    )
    p.add_argument("--count", type=int, help="stop after this many summaries (default: run until Ctrl-C or the end of a replay)")
    a = p.parse_args()
    if a.every < 1:
        p.error(f"--every must be 1 or more, not {a.every}")
    if a.count is not None and a.count < 1:
        p.error(f"--count must be 1 or more, not {a.count}")
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl-C ends it
        try:
            asyncio.run(watch(a.markets or None, count=a.count, source=a.source, speed=a.speed, every=a.every, band=a.band, reach=a.range))
        except (ValueError, OSError) as e:  # a source that can't be opened
            sys.exit(str(e))
        except AccessRefused as e:
            hint = "; here: name the markets after the program, e.g. BTC ETH" if e.error == "too_many_coins" else ""
            sys.exit(f"{e}{hint}")
