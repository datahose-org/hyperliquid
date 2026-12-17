"""Positions and resting orders near the price: positions at a loss, and the orders below them.

    python examples/python/graphs/positions_and_orders.py BTC --source sample --loop

Top: open positions by entry price, about 1% either side of the mid price (PositionMap).
Bottom: the orders resting at the same prices (L4), in bands by how long each has been resting.
Longs at a loss sit above the mid price, with bids below it: if those bids are thin or new, a
drop can run through them. Orders resting for minutes are more likely to stay than ones that
just arrived, but any order can be pulled at once: resting size is an upper bound on support,
never a promise.

An order's age counts from when it was placed (its ``timestamp``) to the block shown, in the
stream's own time, so a page shows every order's age from its first frame on.
"""

from __future__ import annotations

import bisect
import contextlib
import itertools
import sys
from datetime import UTC, datetime

from _page import Every, Frame, Frames, main, mid, nice_step, synced
from _positions import Holding, holdings

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, L4Book
from datahose.hyperliquid.stream import Combined

TITLE = "Positions and resting orders near the price"
ABOUT = "Open positions about 1% either side of the mid price, above the orders resting there, by how long they have been resting."
STREAMS = "l4,posmap"
WINDOW = 0.01  # ±1% around the price
BUCKETS = 120
AGES_MIN = (1, 3, 10, 30)  # age bands: under 1 minute, 1-3, 3-10, 10-30, 30 and more
LASTING_MIN = 10  # the status line counts orders resting this long or longer


def block_ms(time: str) -> int:
    """A block's time (``2026-11-13T18:00:51.475405351``, any number of decimals, also none after
    the point) in milliseconds since 1970-01-01 UTC."""
    return int(datetime.fromisoformat(time[:26].rstrip(".")).replace(tzinfo=UTC).timestamp() * 1000)


class Axis:
    """Price buckets covering ``WINDOW`` on both sides of the price, moved once the price
    nears an edge."""

    def __init__(self) -> None:
        self.base = self.step = 0.0
        self.n = 0

    def fit(self, m: float) -> None:
        if self.base + 0.15 * self.n * self.step < m < self.base + 0.85 * self.n * self.step:
            return
        self.step = nice_step(2 * WINDOW * m / BUCKETS)
        self.base = (m * (1 - WINDOW) // self.step) * self.step
        self.n = int((m * (1 + WINDOW) - self.base) / self.step) + 1

    def bucket(self, price: float) -> int | None:
        i = int((price - self.base) / self.step)
        return i if 0 <= i < self.n and price >= self.base else None


def window_frame(held: list[Holding], book: L4Book, axis: Axis, m: float, now_ms: int) -> Frame:
    """The frame of the L4 book of the block at ``now_ms`` (its time, in milliseconds since
    1970-01-01 UTC)."""
    longs, shorts = [0.0] * axis.n, [0.0] * axis.n
    for h in held:
        i = axis.bucket(h.entry)
        if i is not None:
            (longs if h.size > 0 else shorts)[i] += abs(h.size)
    # per side, per age band (youngest first), per price bucket
    resting = {side: [[0.0] * axis.n for _ in range(len(AGES_MIN) + 1)] for side in (SIDE_BID, SIDE_ASK)}
    for side, bands in resting.items():
        for order in book.orders(side):  # best first: stop at the first order outside the window
            i = axis.bucket(float(order.px))
            if i is None:
                break
            minutes = (now_ms - order.timestamp) / 60_000
            bands[bisect.bisect_right(AGES_MIN, minutes)][i] += float(order.sz)
    lasting = bisect.bisect_left(AGES_MIN, LASTING_MIN) + 1  # the first band of LASTING_MIN and more
    top = axis.base + axis.n * axis.step
    return {
        "mid": m,
        "base": axis.base,
        "step": axis.step,
        "longs": [round(v, 4) for v in longs],
        "shorts": [round(v, 4) for v in shorts],
        "bids": [[round(v, 4) for v in band] for band in resting[SIDE_BID]],
        "asks": [[round(v, 4) for v in band] for band in resting[SIDE_ASK]],
        "ages": [f"under {AGES_MIN[0]}"] + [f"{a}–{b}" for a, b in itertools.pairwise(AGES_MIN)] + [f"{AGES_MIN[-1]}+"],
        "bids_lasting": round(sum(sum(band) for band in resting[SIDE_BID][lasting:]), 2),
        "asks_lasting": round(sum(sum(band) for band in resting[SIDE_ASK][lasting:]), 2),
        "lasting_minutes": LASTING_MIN,
        "longs_at_a_loss": round(sum(abs(h.size) for h in held if h.size > 0 and m < h.entry < top), 2),
        "shorts_at_a_loss": round(sum(abs(h.size) for h in held if h.size < 0 and axis.base <= h.entry < m), 2),
    }


async def frames(source: Combined, coin: str) -> Frames:
    axis = Axis()
    every = Every(0.5)
    shown = 0  # the time of the L4 book's block: a PositionMap block may be the one that draws it
    async with contextlib.aclosing(source.blocks()) as blocks:
        async for block in blocks:
            if source.stream_of(block) is source.main:
                shown = block_ms(block.time)
            book = source.main.books.get(coin)
            m = mid(book)
            market = source.pm.books.get(coin)
            if book is None or m is None or market is None or not synced(source.main, source.pm) or not every.due():
                continue
            axis.fit(m)
            yield block, window_frame(holdings(market), book, axis, m, shown)


HEIGHT = 560
NOTE = """About 1% either side of the mid price (the orange line); the range moves once the mid price nears an edge.
<b>Top</b>: open positions by entry price (hatched), longs up (green), shorts down (red). <b>Bottom</b>: resting orders
at the same prices (solid), bids green, asks red, by how long they have been resting: under 1 minute (dimmest), 1–3, 3–10, 10–30 and
30 minutes or more (brightest, next to the line). An order's age counts from when it was placed, in the stream's own
time. Orders can be pulled at any moment: resting size is an upper bound on support, never a promise."""

DRAW = """
function draw(f) {
  const n = f.longs.length, left = 30, bw = (W - 2 * left) / n, x = (px) => left + (px - f.base) / f.step * bw;
  const pTop = 24, pH = 230, pZero = pTop + pH / 2, dTop = pTop + pH + 34, dH = H - dTop - 26;
  const pmax = Math.log1p(Math.max(1e-9, ...f.longs, ...f.shorts));
  for (let i = 0; i < n; i++) for (const [v, color, dir] of [[f.longs[i], C.bid, -1], [f.shorts[i], C.ask, 1]]) {
    if (v <= 0) continue;
    const h = Math.log1p(v) / pmax * (pH / 2 - 6);
    hatched(color, .4 + .6 * Math.log1p(v) / pmax, left + i * bw, dir < 0 ? pZero - h : pZero, bw - 1, h);
  }
  const shade = f.ages.map((_, b) => .2 + .75 * b / (f.ages.length - 1));  // youngest dimmest, oldest brightest
  const total = (bands, i) => bands.reduce((s, band) => s + band[i], 0);
  const dmax = Math.log1p(Math.max(1e-9, ...Array.from({ length: n }, (_, i) => Math.max(total(f.bids, i), total(f.asks, i)))));
  for (let i = 0; i < n; i++) {
    const both = total(f.bids, i) > 0 && total(f.asks, i) > 0;  // the bucket at the mid price: bids and asks side by side
    for (const [bands, color, half] of [[f.bids, C.bid, 0], [f.asks, C.ask, 1]]) {
      const all = total(bands, i);
      if (all <= 0) continue;
      const bx = left + i * bw + (both ? half * bw / 2 : 0), w = (both ? bw / 2 : bw) - 1;
      let y = dTop, h = Math.log1p(all) / dmax * dH;  // the bar's height, split by size: oldest next to the line
      for (let b = bands.length - 1; b >= 0; b--) {
        const part = h * bands[b][i] / all;
        ctx.fillStyle = alpha(color, shade[b]); ctx.fillRect(bx, y, w, part);
        y += part;
      }
    }
  }
  const mx = x(f.mid);
  ctx.fillStyle = C.price; ctx.fillRect(mx - 1, pTop, 2, dTop + dH - pTop);
  text(price(f.mid), mx + 4, pTop + 12, C.price, `12px ${MONO}`);
  text('positions (hatched) by entry price: longs up, shorts down', left, pTop - 8);
  text('resting orders (solid), minutes resting:', left, dTop - 8);
  f.ages.forEach((label, b) => {
    const lx = left + 200 + b * 70;
    ctx.fillStyle = alpha(C.bid, shade[b]); ctx.fillRect(lx, dTop - 17, 12, 10);
    text(label, lx + 16, dTop - 8);
  });
  for (const i of [0, n / 2, n]) text(price(f.base + i * f.step), left + i * bw, H - 6, C.muted, `11px ${SANS}`, 'center');
  return `longs at a loss in view ${size(f.longs_at_a_loss)} vs bids resting ${f.lasting_minutes}+ minutes ` +
    `${size(f.bids_lasting)} · shorts at a loss ${size(f.shorts_at_a_loss)} vs asks resting ${f.lasting_minutes}+ minutes ` +
    `${size(f.asks_lasting)}`;
}
"""

if __name__ == "__main__":
    main([sys.modules[__name__]], TITLE)
