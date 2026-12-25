"""Print the positions opened and closed per market and hour, and the profit or loss the closes
realized.

    python examples/python/posmap/opens_and_closes.py                     # every market, every hour
    python examples/python/posmap/opens_and_closes.py BTC ETH --every 15  # some markets, every 15 minutes

PositionMap gives every account's position in every perpetual market (spot and outcome markets
have none), block by block: its size and its cost basis. L2 gives every trade with its buyer and
seller. Together, on one connection, they show each change of a position and the prices it
happened at. PositionMap sends only the new values, so this keeps its own copy of every
position, to know what each one was before. Needs a key for both streams; a key for a number of
markets has to name them.

Each line is a JSON object for one market and hour (or ``--every`` minutes) with changes:

- ``time``: the start of the hour, UTC, by block time; ``first``, ``last``: the first and last
  block counted. ``complete``: false for an hour some of whose changes weren't counted: the
  hour the positions loaded in, an hour with a gap in PositionMap, and the hour a replay ends
  in.
- ``market``: market name, e.g. ``BTC`` or ``xyz:XYZ100``.
- ``opened``: ``{"long": [n, sz], "short": [n, sz]}``, positions that grew (new ones
  included): how many times, and by how much in total. PositionMap gives a position once per
  block, so changes within one block count as one.
- ``closed``: the same for positions that shrank (closed in full included). A position that
  turns from long to short in one block counts as closed (long) and opened (short).
- ``pnl``: the profit or loss the closes realized, in the market's collateral (USDC for most
  markets): per close, the closed size times (exit price − entry price) for a long, (entry −
  exit) for a short, rounded to 6 decimals, half to even. Entry: the position's cost basis per
  coin before the close. Exit: the average price, weighted by size, of the account's fills on
  the closing side in that block.
- ``pnlUnknown``: ``[n, sz]`` for the closes without ``pnl``: the cost basis is unknown, or
  the account has no fill on the closing side in that block (its trades weren't seen, e.g.
  around a gap).

Sizes are in coins, and sizes and ``pnl`` are decimal strings (exact).

Like Hyperliquid's ``closedPnl``, ``pnl`` leaves out fees and funding. It is not the same
number. Hyperliquid first rounds the entry price down to the market's price step (0.1 for
BTC), so a close differs by up to that step per coin closed. And PositionMap shows only a
block's net change: when an account trades both ways in one block (sells and buys back, or
turns from long to short), this prices the net close at the average of all its fills on the
closing side, where Hyperliquid realizes each closing fill on its own.

An hour's lines come with the first PositionMap block after it, once that block is counted:
when L2 has reached it too, or PositionMap is 3,000 blocks further on. A replay that ends
prints the hour so far. The
positions load within about a minute of connecting; changes
before that aren't counted. After a gap in PositionMap the positions reload: the changes of
the missed blocks aren't counted. A gap in L2 loses the trades of its blocks: their closes
count in ``pnlUnknown``, as do those of the blocks when one stream falls more than 3,000
blocks (about 5 minutes) behind the other, rather than being kept waiting (it says so on
stderr).

What it costs, following every market with the ``fast`` extra installed: about 7 % of one CPU
core, at most 209 MiB of memory (resident) and 80 KB/s of incoming data. Measured 2026-12-24
03:25 to 04:25 UTC on a small cloud server: 2 virtual cores (Intel Haswell, 2.4 GHz), 4 GB of
memory. Fewer markets need less. Most of the memory is the copy of the positions, about
390,000 of them when measured.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from fractions import Fraction
from typing import Any

from datahose.hyperliquid.core import Block, MarketPositions, Position
from datahose.hyperliquid.live import AccessRefused
from datahose.hyperliquid.sources import open_source

ZERO = Decimal(0)
LAG = 3000  # blocks one stream may wait for the other


def text(d: Decimal) -> str:
    """A decimal as plain digits, without trailing zeros: ``1E+2`` → ``100``."""
    return f"{d.normalize():f}"


def coins(s8: int) -> Decimal:
    """A size in units of 10⁻⁸ as coins."""
    return Decimal(s8).scaleb(-8)


def minute(time: str) -> int:
    """Minutes since 1970-01-01 UTC of a block time (``2026-11-13T18:00:51.475405351``)."""
    return int(datetime.fromisoformat(time[:16]).replace(tzinfo=UTC).timestamp()) // 60


def fills(block: Block) -> dict[tuple[str, str], list[Decimal]]:
    """Per market and account: size bought, price × size bought, size sold, price × size sold."""
    out: dict[tuple[str, str], list[Decimal]] = {}
    for market, trades in block.trades.items():
        for trade in trades:
            px, sz = Decimal(trade["px"]), Decimal(trade["sz"])
            for i, user in enumerate((trade.get("users") or [None, None])[:2]):  # buyer, seller
                if user:
                    f = out.setdefault((market, user), [ZERO, ZERO, ZERO, ZERO])
                    f[2 * i] += sz
                    f[2 * i + 1] += px * sz
    return out


class Tally:
    """One market's changes in one period."""

    def __init__(self) -> None:
        self.opened = {"long": [0, 0], "short": [0, 0]}  # [n, size in 10⁻⁸]
        self.closed = {"long": [0, 0], "short": [0, 0]}
        self.pnl = ZERO
        self.unknown = [0, 0]

    def open(self, s8: int, size: int) -> None:
        side = self.opened["long" if s8 > 0 else "short"]
        side[0] += 1
        side[1] += size

    def close(self, old_s8: int, old_e: int, size: int, fill: list[Decimal] | None) -> None:
        side = self.closed["long" if old_s8 > 0 else "short"]
        side[0] += 1
        side[1] += size
        pnl = realized(old_s8, old_e, size, fill)
        if pnl is None:
            self.unknown[0] += 1
            self.unknown[1] += size
        else:
            self.pnl += pnl

    def line(self) -> dict[str, Any]:
        def sides(t: dict[str, list[int]]) -> dict[str, list[Any]]:
            return {side: [n, text(coins(s8))] for side, (n, s8) in t.items()}

        return {
            "opened": sides(self.opened),
            "closed": sides(self.closed),
            "pnl": text(self.pnl),
            "pnlUnknown": [self.unknown[0], text(coins(self.unknown[1]))],
        }


def realized(old_s8: int, old_e: int, s8: int, fill: list[Decimal] | None) -> Decimal | None:
    """The profit or loss of closing ``s8`` (10⁻⁸) of a position of ``old_s8`` and cost basis
    ``old_e``, at the average price of ``fill``'s closing side; None if it can't be known."""
    sz, px_sz = (fill[2], fill[3]) if fill and old_s8 > 0 else (fill[0], fill[1]) if fill else (ZERO, ZERO)
    if not old_e or not sz:
        return None
    # exact: the average exit price, less the cost per coin, times the size closed
    pnl = Fraction(s8, 10**8) * (Fraction(px_sz) / Fraction(sz) - Fraction(old_e * 100, abs(old_s8)))
    return Decimal(round((pnl if old_s8 > 0 else -pnl) * 10**6)).scaleb(-6)  # round(): half to even


class Flows:
    """The program's copy of the positions, the blocks waiting for the other stream, and the
    periods added up."""

    def __init__(self, every: int) -> None:
        self.every = every
        self.held: dict[str, dict[str, tuple[int, int]]] | None = None  # market -> account -> (s8, e)
        self.changes: dict[int, tuple[str, dict[str, list[Position]]]] = {}  # block -> (time, changes)
        self.fills: dict[int, dict[tuple[str, str], list[Decimal]]] = {}
        self.l2_at = self.pm_at = -1  # the last block of each stream
        self.slot: int | None = None  # the period being counted
        self.first = self.last = 0
        self.complete = False
        self.gap_until: int | None = None  # the period of the last keyframe: blocks up to it weren't counted
        self.lagging: str | None = None  # the stream more than LAG blocks behind
        self.periods = 0  # periods ended
        self.tallies: dict[str, Tally] = {}

    def load(self, books: Mapping[str, MarketPositions], block: int, time: str) -> Iterator[dict[str, Any]]:
        """The positions as a PositionMap keyframe of ``block`` at ``time`` brought them: counting
        starts (again) after it."""
        if self.held is not None:  # a gap: count what came before it, then start over
            yield from self.advance(block - 1)
            self.complete = False
        self.gap_until = minute(time) // self.every
        if self.l2_at < 0:  # L2 not started yet: it waits from here on
            self.l2_at = block
        self.held = {market: {p.account: (p.s8, p.e) for p in positions} for market, positions in books.items()}
        self.changes = {n: c for n, c in self.changes.items() if n > block}
        self.fills = {n: f for n, f in self.fills.items() if n > block}

    def advance(self, until: int | None = None) -> Iterator[dict[str, Any]]:
        """Count every block both streams have given (or up to ``until``), in order; the lines
        of each period that ended. A stream more than ``LAG`` blocks behind isn't waited for."""
        top = max(min(self.l2_at, self.pm_at), max(self.l2_at, self.pm_at) - LAG) if until is None else until
        if self.held is None:  # nothing to count yet
            self.fills = {n: f for n, f in self.fills.items() if n > top}
            return
        behind = None if abs(self.l2_at - self.pm_at) <= LAG else "L2" if self.l2_at < self.pm_at else "PositionMap"
        if behind != self.lagging:
            self.lagging = behind
            if behind is None:
                print("Both streams in step again.", file=sys.stderr)
            else:
                print(f"{behind} is more than {LAG} blocks behind: counting without it; closes count as unknown", file=sys.stderr)
        for n in sorted(k for k in self.changes if k <= top):
            time, changes = self.changes.pop(n)
            slot = minute(time) // self.every
            if slot != self.slot:
                yield from self.end()
                # complete: no blocks of it before the last keyframe, so none uncounted
                self.complete = self.gap_until is not None and slot > self.gap_until
                self.slot, self.first = slot, n
            self.last = n
            self.count(changes, self.fills.pop(n, {}))
        for k in [k for k in self.fills if k <= top]:
            del self.fills[k]

    def count(self, changes: dict[str, list[Position]], fill: dict[tuple[str, str], list[Decimal]]) -> None:
        assert self.held is not None
        for market, positions in changes.items():
            held = self.held.setdefault(market, {})
            for p in positions:
                old_s8, old_e = held.pop(p.account, (0, 0))
                if p.s8:
                    held[p.account] = (p.s8, p.e)
                if p.s8 == old_s8:
                    continue
                tally = self.tallies.setdefault(market, Tally())
                if old_s8 and (not p.s8 or (p.s8 > 0) != (old_s8 > 0)):  # closed in full, maybe turned
                    tally.close(old_s8, old_e, abs(old_s8), fill.get((market, p.account)))
                    if p.s8:
                        tally.open(p.s8, abs(p.s8))
                elif abs(p.s8) > abs(old_s8):
                    tally.open(p.s8, abs(p.s8) - abs(old_s8))
                else:
                    tally.close(old_s8, old_e, abs(old_s8) - abs(p.s8), fill.get((market, p.account)))

    def end(self) -> Iterator[dict[str, Any]]:
        """The lines of the period counted so far."""
        if self.slot is not None:
            self.periods += 1
            time = datetime.fromtimestamp(self.slot * self.every * 60, UTC).isoformat()
            head = {"time": time, "first": self.first, "last": self.last, "complete": self.complete}
            for market, tally in sorted(self.tallies.items()):  # by name, as the Rust twin
                yield head | {"market": market} | tally.line()
        self.tallies = {}


async def watch(
    coins: list[str] | None = None,
    url: str | None = None,
    count: int | None = None,
    source: str = "live",
    speed: float = 1.0,
    every: int = 60,
) -> None:
    """``coins``: None = every market. ``count``: stop after this many periods, one line per
    market with changes each (None = run until Ctrl-C or the end of a replay). ``every``:
    minutes per period. ``source``, ``speed``: see :func:`datahose.hyperliquid.sources.open_source`."""
    stream = open_source(source, "l2,posmap", coins, url=url, speed=speed)
    which = "every market" if coins is None else ", ".join(coins)
    print(f"Counting the opens and closes of {which} per {every} min, once the positions have loaded...", file=sys.stderr)
    flows = Flows(every)

    def show(lines: Iterator[dict[str, Any]]) -> bool:
        """Print the lines of the periods up to ``count``; True once ``count`` have ended."""
        for line in lines:
            if count is not None and flows.periods > count:
                return True
            print(json.dumps(line, separators=(",", ":")))
        sys.stdout.flush()  # hour by hour, also into a pipe
        return count is not None and flows.periods >= count

    async with contextlib.aclosing(stream.blocks()) as blocks:  # closes the connection when done
        async for block in blocks:
            if stream.stream_of(block) is stream.pm:
                flows.pm_at = block.block
                if block.snapshot:
                    if show(flows.load(stream.pm.books, block.block, block.time)):
                        return
                else:
                    flows.changes[block.block] = (block.time, block.changes)
            else:
                flows.fills[block.block] = fills(block)
                flows.l2_at = block.block
            if show(flows.advance()):
                return
        # a replay ended: count what PositionMap gave, and print the period so far
        if show(flows.advance(flows.pm_at)):
            return
        flows.complete = False
        show(flows.end())
        print("End of the recording.", file=sys.stderr)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Positions opened and closed per market and hour, with the profit or loss the closes realized.")
    p.add_argument("markets", nargs="*", help="market names, e.g. BTC ETH (default: every market)")
    p.add_argument("--every", type=int, default=60, help="minutes per period (default: 60)")
    p.add_argument(
        "--source",
        default="live",
        help="live (default), cache (a cache process on this machine), sample (a short recording we publish; no token needed), "
        "or replay:FILE,FILE: archive files of both streams from 'datahose record'",
    )
    p.add_argument(
        "--speed", type=float, default=1.0, help="replay speed: 1 = as recorded (default), 10 = ten times faster, 0 = as fast as possible"
    )
    p.add_argument("--count", type=int, help="stop after this many periods (default: run until Ctrl-C or the end of a replay)")
    a = p.parse_args()
    if a.every < 1:
        p.error(f"--every must be 1 or more, not {a.every}")
    if a.count is not None and a.count < 1:
        p.error(f"--count must be 1 or more, not {a.count}")
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl-C ends it
        try:
            asyncio.run(watch(a.markets or None, count=a.count, source=a.source, speed=a.speed, every=a.every))
        except (ValueError, OSError) as e:  # a source that can't be opened
            sys.exit(str(e))
        except AccessRefused as e:
            hint = "; here: name the markets after the program, e.g. BTC ETH" if e.error == "too_many_coins" else ""
            sys.exit(f"{e}{hint}")
