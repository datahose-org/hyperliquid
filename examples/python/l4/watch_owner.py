"""See who trades in one market, and follow one of them: only L4 knows who owns an order.

    python examples/python/l4/watch_owner.py BTC              # who is most active
    python examples/python/l4/watch_owner.py BTC top          # follow the most active
    python examples/python/l4/watch_owner.py BTC 0x<address>  # follow this one

It counts what each owner does in the blocks that arrive while the full copy of the book
loads (up to about 30 seconds of the market). Without an owner, it lists the owners with the most events in them (orders placed,
changed, removed; order statuses; trades), with their resting orders, and stops. With ``top``
it follows the first of them, so there is a lot going on. With an address it follows that owner.

Following an owner, it first lists their resting orders and trigger orders, then prints a line
for each of their events:

- ``book``: one of their orders enters the book (``new``), changes size (``update``) or
  leaves it (``remove``: filled or canceled).
- ``status``: the order status Hyperliquid reports (open, filled, canceled, triggered,
  rejected, ...), also for orders that never rest in the book.
- ``trade``: a trade of theirs, as buyer or seller.

When nothing happens for a minute, it says so, so a quiet owner doesn't look like a hang.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import re
import sys
import time
from collections import Counter
from typing import Any

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, L4Block, L4Book
from datahose.hyperliquid.sources import open_source

SIDES = {"B": "bid", "A": "ask", SIDE_BID: "bid", SIDE_ASK: "ask"}
TOP = "top"


def involved(block: L4Block, coin: str) -> list[str]:
    """The owner of every event in the block, once per event."""
    users = [d.get("user") for d in block.diffs] + [st.get("user") for st in block.statuses]
    users += [u for t in block.trades.get(coin, []) for u in t.get("users", [])]
    return [u for u in users if isinstance(u, str)]


def ranked(book: L4Book | None, activity: Counter[str], n: int) -> list[tuple[str, int, int]]:
    """The n busiest owners: (address, events, resting orders), most events first."""
    resting = Counter(o.user for o in book.orders()) if book is not None else Counter()
    owners = sorted(activity.keys() | resting.keys(), key=lambda u: (activity[u], resting[u]), reverse=True)
    return [(u, activity[u], resting[u]) for u in owners[:n]]


def holdings(book: L4Book | None, coin: str, owner: str, block: int) -> list[str]:
    resting = list(book.orders(users=[owner])) if book is not None else []  # a book of triggers only is falsy
    triggers = list(book.triggers(users=[owner])) if book is not None else []
    out = [f"{owner} in {coin} at block {block}: {len(resting)} resting orders, {len(triggers)} trigger orders"]
    for kind, orders in (("resting", resting), ("trigger", triggers)):
        out += [f"  {kind:7}  {SIDES[o.side]}  {o.px:>10}  {o.sz:>12}  oid {o.oid}" for o in orders]
    if not resting and not triggers:
        out.append("  (nothing right now; their orders show up here as they come)")
    return out


def events(block: L4Block, coin: str, owner: str) -> list[str]:
    head = f"{block.block:>10}  {block.time[11:23]:12}"
    out = []
    for d in block.diffs:
        if d.get("user") == owner:
            raw = d["raw_book_diff"]
            what = raw if isinstance(raw, str) else next(iter(raw))
            sz = "-" if what == "remove" else raw["new"]["sz"] if what == "new" else raw["update"]["newSz"]
            out.append(f"{head}  book    {what:9}  {SIDES[d['side']]}  {d['px']:>10}  {sz:>12}  oid {d['oid']}")
    for s in block.statuses:
        o: dict[str, Any] = s.get("order", {})
        if s.get("user") == owner:
            out.append(f"{head}  status  {s['status']!s:9}  {SIDES[o['side']]}  {o['limitPx']:>10}  {o['sz']:>12}  oid {o['oid']}")
    for t in block.trades.get(coin, []):
        if owner in t.get("users", []):
            role = "buy" if t["users"][0] == owner else "sell"
            out.append(f"{head}  trade   {role:9}  {'':3}  {t['px']:>10}  {t['sz']:>12}  tid {t['tid']}")
    return out


async def watch(
    coin: str,
    owner: str | None = None,
    url: str | None = None,
    count: int | None = None,
    top: int = 10,
    quiet_s: float = 60.0,
    source: str = "live",
    speed: float = 1.0,
) -> None:
    """``owner``: an address, ``"top"`` (the most active owner) or None (list the ``top`` most
    active owners and stop). ``count``: stop after this many blocks (None = run
    until Ctrl-C or the end of a replay). ``quiet_s``: say so after this many seconds without events.
    ``source``, ``speed``: see :func:`datahose.hyperliquid.sources.open_source`."""
    owner = owner.lower() if owner else None
    stream = open_source(source, "l4", [coin], url=url, speed=speed)
    print(f"Waiting for the next full copy of the {coin} orders (one comes about every 30 seconds)...", file=sys.stderr)
    first = True
    loaded_at = 0.0  # when the full copy came in: blocks that arrived before it are caught up
    activity: Counter[str] = Counter()  # events per owner in the caught-up blocks
    caught_up = 0
    heard = time.monotonic()
    async with contextlib.aclosing(stream.blocks()) as blocks:  # closes the connection when done
        async for block in blocks:
            book = stream.books.get(coin)  # None: no orders right now
            if first and book is None:
                sys.exit(f"There is no market named {coin!r}, or it has no orders right now (names are case-sensitive, e.g. kPEPE).")
            if block.snapshot:  # the full copy is in; the blocks that came meanwhile follow at once
                again = "" if first else "A block went missing. "
                print(f"{again}Orders loaded at block {block.block}; following the stream.", file=sys.stderr)
                loaded_at = block.received
            first = False
            if owner in (None, TOP):  # pick an owner from what happened while the copy loaded
                if block.snapshot or block.received < loaded_at:
                    activity.update(involved(block, coin))
                    caught_up += not block.snapshot
                    continue
                busiest = ranked(book, activity, 1 if owner == TOP else top)
                if owner is None:
                    print(f"Most active owners in {coin} over the last {caught_up} blocks:")
                    for user, n, resting in busiest:
                        print(f"  {user}  {n:>5} events  {resting:>5} resting orders")
                    print(f"Follow one: python watch_owner.py {coin} <address>   (or {TOP} for the first)")
                    return
                if not busiest:
                    sys.exit(f"Nobody was active in {coin} over the last {caught_up} blocks and nobody rests an order; name an address.")
                owner = busiest[0][0]
                print(f"Following the most active owner of the last {caught_up} blocks: {owner} ({busiest[0][1]} events)", flush=True)
                lines = holdings(book, coin, owner, block.block) + events(block, coin, owner)
            else:
                lines = holdings(book, coin, owner, block.block) if block.snapshot else events(block, coin, owner)
            for text in lines:
                print(text, flush=True)  # line by line, also into a pipe
            if lines:
                heard = time.monotonic()
            elif time.monotonic() - heard >= quiet_s:
                heard = time.monotonic()
                print(f"  (no activity of {owner} in {coin} in the last {quiet_s:g} s)", flush=True)
            if count is not None:
                count -= 1
                if count == 0:
                    break
        else:
            print("End of the recording.", file=sys.stderr)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Who is most active in one market, and follow one of them.")
    p.add_argument("market", help="market name, e.g. BTC")
    p.add_argument("owner", nargs="?", help=f"{TOP} (the most active) or an address; none: list the most active")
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
    if a.owner not in (None, TOP) and not re.fullmatch(r"0x[0-9a-fA-F]{40}", a.owner):
        p.error(f"owner must be {TOP} or an address (0x and 40 hex digits), not {a.owner!r}")
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl-C ends it
        try:
            asyncio.run(watch(a.market, a.owner, count=a.count, source=a.source, speed=a.speed))
        except (ValueError, OSError) as e:  # a source that can't be opened
            sys.exit(str(e))
