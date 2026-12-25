"""Compare Hyperliquid's own order book API with the Datahose stream, on your machine.

    python examples/python/l2/compare_api.py BTC

Every second it asks Hyperliquid's public API for the market's book (HTTP ``POST /info``,
``l2Book``: 20 levels per side) and looks for the block of the stream whose best 20 levels per
side are exactly the same. Hyperliquid's answer has no block number; the match gives it one.
Outcome markets (``#…``) are refused: Hyperliquid's book of one side also shows the other side's
orders, the stream's doesn't.

Each minute it prints a summary:

- ``round trip``: from sending the request to having Hyperliquid's answer (p50/p90/p99).
- ``book age``: how many blocks older the API's book was than the newest block this program had
  from the stream when the answer came, and the same in block time. Negative: the API's book was
  newer, the stream was behind.
- ``matched``: answers whose book is that of one of the blocks kept (the last 2000).
  ``ambiguous``: of those, answers whose book was that of more than one block (nothing changed in the
  top 20 between them). The newest of them up to the newest block this program had counts, which
  favours the API; a later block only if no earlier one had the book.
  An unmatched answer is a book no block had: a block not kept, or a difference to look into.
- ``failed``: requests Hyperliquid didn't answer with a book (an error status, a broken connection); the
  program goes on.
- ``API newer``: matched answers whose book no block up to the newest this program had, only a later
  one.

``--csv FILE`` writes one row per request, for your own statistics:

- ``sent``, ``answered``: UTC, when the request went out and the answer was in.
- ``round_trip_ms``.
- ``block``: the block whose book the API answered, chosen as above; empty if no block had it.
- ``matches``, ``first``, ``last``: how many blocks had that book, the oldest and the newest of them
  (to choose differently).
- ``newest``: the newest block this program had from the stream when the answer came.
- ``age_blocks``, ``age_ms``: ``newest`` minus ``block``, in blocks and in block time.
- ``stream_delay_ms``: how long after its block time ``newest`` had reached this program (the stream's
  own delay, from Hyperliquid to here).
- ``error``: why a request failed (then ``answered`` is when it failed and the other columns are empty).

Hyperliquid limits requests per IP address; one ``l2Book`` a second uses a small part of it.
Set ``DATAHOSE_TOKEN`` for the live stream. On a key for one connection, nothing else may use it
meanwhile (or use ``--source cache`` with a cache process).
"""

from __future__ import annotations

import argparse
import asyncio
import calendar
import contextlib
import csv
import http.client
import json
import statistics
import sys
import time
from collections import deque
from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, Stopped
from datahose.hyperliquid.sources import open_source

API_HOST = "api.hyperliquid.xyz"
LEVELS = 20  # per side, as Hyperliquid's API answers
KEEP = 2000  # blocks kept to match against: a few minutes
WAIT_S = 3.0  # after an answer, wait this long for blocks the stream hasn't delivered yet

Top = tuple[tuple[tuple[Decimal, Decimal, int], ...], tuple[tuple[Decimal, Decimal, int], ...]]


def norm(px: str, sz: str, n: int) -> tuple[Decimal, Decimal, int]:
    """A level by value: "100.0" and "100" are the same price."""
    return Decimal(px).normalize(), Decimal(sz).normalize(), int(n)


def api_top(answer: dict[str, Any]) -> Top:
    bids, asks = answer["levels"]
    return tuple(norm(x["px"], x["sz"], x["n"]) for x in bids), tuple(norm(x["px"], x["sz"], x["n"]) for x in asks)


class Api:
    """Hyperliquid's info API over one kept-open HTTPS connection, as a bot would use it."""

    def __init__(self) -> None:
        self.conn = http.client.HTTPSConnection(API_HOST, timeout=10)

    def l2book(self, coin: str) -> tuple[float, float, dict[str, Any]]:
        """Hyperliquid's book of ``coin``: (sent, answered) as time.time(), and the answer."""
        body = json.dumps({"type": "l2Book", "coin": coin})
        for attempt in (1, 2):  # a kept-open connection the server closed meanwhile: once more
            sent = time.time()
            try:
                self.conn.request("POST", "/info", body, {"Content-Type": "application/json"})
                r = self.conn.getresponse()
                data = r.read()
            except (OSError, http.client.HTTPException):
                self.conn.close()
                if attempt == 2:
                    raise
                continue
            answered = time.time()
            if r.status != 200:
                raise OSError(f"Hyperliquid answered {r.status}: {data[:200]!r}")
            answer = json.loads(data)
            try:  # a book down to every level, or a failed request (null, an error object, a level without n)
                levels = answer["levels"]
                if not (isinstance(levels, list) and len(levels) == 2 and all(isinstance(side, list) for side in levels)):
                    raise ValueError("levels")
                api_top(answer)
            except (TypeError, KeyError, ValueError, ArithmeticError):
                raise ValueError(f"Hyperliquid answered no book: {data[:200]!r}") from None
            return sent, answered, answer
        raise AssertionError("unreachable")


def newest_at(kept: Iterable[tuple[int, float, float, Any]], answered: float) -> tuple[int, float, float]:
    """The newest block (block, block time, received) of ``kept`` (in the order they came) that had come
    by ``answered``; the first kept if none had (an answer from before the stream's first block). All of
    them are looked at: a clock set back makes receipt times go down."""
    known = None
    for blk, t, received, _ in kept:
        if received <= answered:
            known = (blk, t, received)
    if known is None:
        blk, t, received, _ = next(iter(kept))
        known = (blk, t, received)
    return known


def choose(hits: list[tuple[int, float]], newest: int) -> tuple[int, float]:
    """Of the blocks (block, block time) that had the API's book, the one it answered: the newest up to
    ``newest`` (the newest block this program had when the answer came), else the oldest later one."""
    known = [h for h in hits if h[0] <= newest]
    return known[-1] if known else hits[0]


def pct(values: list[float], p: float) -> float:
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[int(p) - 1]


def spread(values: list[float], unit: str, digits: int = 0) -> str:
    if not values:
        return "-"
    return " / ".join(f"{pct(values, p):.{digits}f}" for p in (50, 90, 99)) + f" {unit}"


async def compare(
    coin: str,
    minutes: float | None,
    every: float = 1.0,
    source: str = "live",
    show: bool = False,
    url: str | None = None,
    csv_path: str | None = None,
) -> None:
    """``minutes``: stop after this long (None: until Ctrl-C or the end of the stream). ``source``, ``url``:
    see :func:`datahose.hyperliquid.sources.open_source`. ``csv_path``: a row per request there."""
    stream = open_source(source, "l2", [coin], url=url)
    kept: deque[tuple[int, float, float, Top]] = deque(maxlen=KEEP)  # block, block time (s), received, top levels
    newest: list[tuple[int, float, float]] = []  # the newest block, its block time and when it came, once one came
    loaded = asyncio.Event()

    def block_s(t: str) -> float:
        whole, _, frac = t.partition(".")
        return calendar.timegm(time.strptime(whole, "%Y-%m-%dT%H:%M:%S")) + float("0." + (frac or "0"))

    async def follow() -> None:
        async with contextlib.aclosing(stream.blocks()) as blocks:
            async for b in blocks:
                book = stream.books.get(coin)
                if book is None:
                    # an error, not sys.exit: the run still writes the rows of the answers waiting
                    raise ValueError(f"There is no market named {coin!r}, or it has no orders right now (names are case-sensitive).")
                top = (
                    tuple(norm(*lv) for lv in book.top(SIDE_BID, LEVELS)),
                    tuple(norm(*lv) for lv in book.top(SIDE_ASK, LEVELS)),
                )
                t = block_s(b.time)
                kept.append((b.block, t, b.received, top))
                newest[:] = [(b.block, t, b.received)]
                loaded.set()

    reader = asyncio.create_task(follow())
    print(f"Waiting for the {coin} book from the stream (a full copy comes about every 30 seconds)...", file=sys.stderr)
    first = asyncio.create_task(loaded.wait())
    try:
        await asyncio.wait({reader, first}, timeout=None if minutes is None else minutes * 60, return_when=asyncio.FIRST_COMPLETED)
    finally:
        first.cancel()
    if not loaded.is_set():
        if reader.done():
            reader.result()  # the stream's failure (a refused key, a stream the cache doesn't have), raised here
            raise ValueError(f"The stream ended before the {coin} book came.")
        reader.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reader
        raise ValueError(f"No {coin} book from the stream within {minutes:g} minutes.")
    print("Comparing; a summary every minute. Ctrl-C ends it.", file=sys.stderr)
    api = Api()
    rtts: list[float] = []
    ages: list[float] = []
    ages_ms: list[float] = []
    asked = matched = ambiguous = newer = failed = 0
    out = None if csv_path is None else open(csv_path, "w", newline="")  # noqa: SIM115 (closed below)
    rows = None if out is None else csv.writer(out)
    if rows is not None:
        rows.writerow(
            [
                "sent",
                "answered",
                "round_trip_ms",
                "block",
                "matches",
                "first",
                "last",
                "newest",
                "age_blocks",
                "age_ms",
                "stream_delay_ms",
                "error",
            ]
        )

    def utc(t: float) -> str:
        s, ms = divmod(round(t * 1000), 1000)
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(s)) + f".{ms:03d}"

    def row(
        sent: float, answered: float, at_answer: tuple[int, float, float], hits: list[tuple[int, float]], hit: tuple[int, float] | None
    ) -> None:
        if rows is None or out is None:
            return
        newest_blk, newest_t, received = at_answer
        found: list[object] = ["", "", "", "", "", ""]
        if hit is not None:
            found = [hit[0], len(hits), hits[0][0], hits[-1][0], newest_blk - hit[0], f"{(newest_t - hit[1]) * 1000:.0f}"]
        block, n, first, last, age, age_ms = found
        rows.writerow(
            [
                utc(sent),
                utc(answered),
                f"{(answered - sent) * 1000:.1f}",
                block,
                n,
                first,
                last,
                newest_blk,
                age,
                age_ms,
                f"{(received - newest_t) * 1000:.0f}",
                "",
            ]
        )
        out.flush()

    def failure(sent: float, at: float, error: str) -> None:
        if rows is None or out is None:
            return
        rows.writerow([utc(sent), utc(at), "", "", "", "", "", "", "", "", "", error[:200]])
        out.flush()

    pending: set[asyncio.Task[None]] = set()  # answers waiting for later blocks
    end = None if minutes is None else time.monotonic() + minutes * 60
    next_summary = time.monotonic() + 60

    async def judge(sent: float, answered: float, answer: dict[str, Any]) -> None:
        nonlocal matched, ambiguous, newer
        await asyncio.sleep(WAIT_S)  # blocks the stream may still deliver
        at_answer = newest_at(kept, answered)  # by when each came, not when this task runs
        want = api_top(answer)
        hits = [(blk, t) for blk, t, _, top in kept if top == want]
        if not hits:
            row(sent, answered, at_answer, hits, None)
            if show:
                print(f"  round trip {(answered - sent) * 1000:.0f} ms, no block with this book", flush=True)
            return
        matched += 1
        if len(hits) > 1:
            ambiguous += 1
        blk, t = choose(hits, at_answer[0])
        row(sent, answered, at_answer, hits, (blk, t))
        age, age_ms = at_answer[0] - blk, (at_answer[1] - t) * 1000
        newer += age < 0
        ages.append(age)
        ages_ms.append(age_ms)
        if show:
            print(f"  round trip {(answered - sent) * 1000:.0f} ms, API book = block {blk}, {age:+d} blocks ({age_ms:+.0f} ms)", flush=True)

    def summary() -> None:
        print(
            f"{time.strftime('%H:%M:%S')}  asked {asked}  matched {matched}  ambiguous {ambiguous}  failed {failed}  API newer {newer}  "
            f"round trip {spread(rtts, 'ms')}  book age {spread(ages, 'blocks')}, {spread(ages_ms, 'ms')}  (p50 / p90 / p99)",
            flush=True,
        )

    try:
        while end is None or time.monotonic() < end:
            if reader.done():
                reader.result()  # the stream's failure, if any
                break
            started = time.monotonic()
            asked += 1
            try:
                sent, answered, answer = await asyncio.to_thread(api.l2book, coin)
            except (OSError, http.client.HTTPException, ValueError) as e:  # Hyperliquid's outage is a result too
                failed += 1
                failure(time.time() - (time.monotonic() - started), time.time(), str(e))
                print(f"  request failed: {str(e)[:200]}", file=sys.stderr, flush=True)
            else:
                rtts.append((answered - sent) * 1000)
                task = asyncio.create_task(judge(sent, answered, answer))
                pending.add(task)
                task.add_done_callback(pending.discard)
            if time.monotonic() >= next_summary:
                summary()
                next_summary += 60
            await asyncio.sleep(max(0.0, every - (time.monotonic() - started)))
    finally:
        if pending:  # however it ends (the stream stopped, Ctrl-C): the rows of the answers still waiting
            await asyncio.wait(pending)
        if out is not None:
            out.close()
        reader.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reader
    summary()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Hyperliquid's l2Book API against the Datahose stream: round trip and book age.")
    p.add_argument("market", help="market name, e.g. BTC (a busy market gives clear matches)")
    p.add_argument("--minutes", type=float, help="stop after this many minutes (default: until Ctrl-C)")
    p.add_argument("--every", type=float, default=1.0, help="seconds between requests to Hyperliquid (default 1)")
    p.add_argument("--source", default="live", help="live (default) or cache (a cache process on this machine)")
    p.add_argument("--show", action="store_true", help="a line for every request too")
    p.add_argument("--csv", metavar="FILE", help="write a row per request to FILE")
    a = p.parse_args()
    if a.every < 0.2:
        p.error("--every below 0.2 s uses too much of Hyperliquid's request limit")
    if a.market.startswith("#"):
        p.error("outcome markets can't be compared: Hyperliquid's l2Book of one side also shows the other side's orders")
    with contextlib.suppress(KeyboardInterrupt):
        try:
            asyncio.run(compare(a.market, a.minutes, a.every, a.source, a.show, csv_path=a.csv))
        except (ValueError, OSError, Stopped) as e:  # Stopped: the stream refused (a revoked key, ...)
            sys.exit(str(e))
