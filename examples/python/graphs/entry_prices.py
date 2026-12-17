"""Open positions by entry price: where traders entered, and whether they are in profit or at a loss now.

    python examples/python/graphs/entry_prices.py BTC --source sample --loop

PositionMap gives every trader's position and what it paid; L2 gives the mid price. Put
together, they show at which prices traders entered, and who is in profit or at a loss now.
Longs and shorts add up to the same size over the whole market, but not at each entry price:
that difference is what the picture shows.
"""

from __future__ import annotations

import contextlib
import sys

from _page import Every, Frame, Frames, main, mid, nice_step, synced
from _positions import Holding, holdings, open_interest

from datahose.hyperliquid.stream import Combined

TITLE = "Open positions by entry price"
ABOUT = "Open positions by their entry price, in profit or at a loss at the mid price."
STREAMS = "l2,posmap"
BUCKETS = 90
AXIS_S = 30.0  # the price axis is rebuilt at most this often, so the picture stays still


class Axis:
    """Price buckets from ``base``, ``step`` wide, covering the entries of 96% of the open size."""

    def __init__(self) -> None:
        self.base = self.step = 0.0
        self.n = 0
        self.made_at = -AXIS_S

    def fit(self, held: list[Holding], m: float, now: float) -> None:
        inside = self.base + 0.05 * self.n * self.step < m < self.base + 0.95 * self.n * self.step
        if inside and now - self.made_at < AXIS_S:
            return
        ordered = sorted(held, key=lambda h: h.entry)
        total, running = sum(abs(h.size) for h in ordered), 0.0
        lo = hi = None
        for h in ordered:  # the entries at 2% and at 98% of the open size
            running += abs(h.size)
            if lo is None and running >= total * 0.02:
                lo = h.entry
            if hi is None and running >= total * 0.98:
                hi = h.entry
        lo = min(ordered[0].entry if lo is None else lo, m * 0.99)  # the price itself always fits
        hi = max(ordered[-1].entry if hi is None else hi, m * 1.01)
        self.step = nice_step((hi - lo) / BUCKETS)
        self.base = (lo // self.step) * self.step
        self.n = int((hi - self.base) / self.step) + 1
        self.made_at = now

    def bucket(self, price: float) -> int | None:
        """The bucket of ``price``, or None outside the axis."""
        i = int((price - self.base) // self.step)
        return i if 0 <= i < self.n else None


def positions_frame(held: list[Holding], m: float, axis: Axis, oi: tuple[float, float]) -> Frame:
    """Per bucket the long and short size; the size entered outside the axis; the share of
    each side's size at a loss."""
    longs, shorts = [0.0] * axis.n, [0.0] * axis.n
    outside = {"long": 0.0, "short": 0.0}
    sums = {"long": [0.0, 0.0], "short": [0.0, 0.0]}  # size, size at a loss
    for h in held:
        side = "long" if h.size > 0 else "short"
        i = axis.bucket(h.entry)
        if i is None:
            outside[side] += abs(h.size)
        else:
            (longs if h.size > 0 else shorts)[i] += abs(h.size)
        sums[side][0] += abs(h.size)
        sums[side][1] += abs(h.size) if h.pnl(m) < 0 else 0.0
    return {
        "mid": m,
        "base": axis.base,
        "step": axis.step,
        "mid_bucket": axis.bucket(m),
        "longs": [round(v, 4) for v in longs],
        "shorts": [round(v, 4) for v in shorts],
        "at_a_loss": {side: round(s[1] / s[0] * 100, 1) if s[0] else 0 for side, s in sums.items()},
        "outside": {side: round(v, 2) for side, v in outside.items()},
        "open_interest": [round(v, 2) for v in oi],
        "positions": len(held),
    }


async def frames(source: Combined, coin: str) -> Frames:
    axis = Axis()
    every = Every(0.5)  # a large market has tens of thousands of positions to go through
    async with contextlib.aclosing(source.blocks()) as blocks:
        async for block in blocks:
            m = mid(source.main.books.get(coin))
            market = source.pm.books.get(coin)
            if m is None or market is None or not synced(source.main, source.pm) or not every.due():
                continue
            held = holdings(market)
            if held:
                axis.fit(held, m, block.received)
                yield block, positions_frame(held, m, axis, open_interest(market))


HEIGHT = 380
NOTE = """Every open position with a known entry price, added up by entry price. <b>Up</b>: longs, <b>down</b>:
shorts. <b>Green</b>: in profit at the mid price (the orange line), <b>red</b>: at a loss, <b>grey</b>: the step that holds
the mid price, where it depends on the exact entry. Sizes are on a logarithmic scale, so small ones stay visible.
<b>At a loss</b>: the share of the long and of the short size with a known entry price."""

DRAW = """
function draw(f) {
  const n = f.longs.length, left = 30, top = 30, bw = (W - 2 * left) / n;
  const zero = top + (H - top - 70) / 2, half = (H - top - 70) / 2 - 8;
  const pmax = Math.log1p(Math.max(1e-9, ...f.longs, ...f.shorts));
  const color = (i, long) => i === f.mid_bucket ? C.muted  // the step with the price: either way
    : (long ? i < f.mid_bucket : i > f.mid_bucket) ? C.bid : C.ask;
  for (let i = 0; i < n; i++) {
    for (const [v, long] of [[f.longs[i], true], [f.shorts[i], false]]) {
      if (v <= 0) continue;
      const h = Math.log1p(v) / pmax * half;
      hatched(color(i, long), .4 + .6 * Math.log1p(v) / pmax, left + i * bw, long ? zero - h : zero, bw - 1, h);
    }
  }
  ctx.fillStyle = C.line; ctx.fillRect(left, zero, W - 2 * left, 1);
  const mx = left + (f.mid - f.base) / f.step * bw;
  ctx.fillStyle = C.price; ctx.fillRect(mx - 1, top - 6, 2, H - top - 50);
  text(price(f.mid), mx + 4, top + 6, C.price, `12px ${MONO}`);
  for (const i of [0, n / 2, n]) text(price(f.base + i * f.step), left + i * bw, H - 52, C.muted, `11px ${SANS}`, 'center');
  text('positions (hatched): longs ↑ · shorts ↓ · green: in profit at the mid price, red: at a loss', left, 16);
  text(`open interest: ${size(f.open_interest[0])} long · ${size(f.open_interest[1])} short · ` +
    `${f.positions.toLocaleString('en-US')} positions`, left, H - 30);
  text(`at a loss: ${f.at_a_loss.long.toFixed(0)}% of long size · ${f.at_a_loss.short.toFixed(0)}% of short size · ` +
    `entered outside the range shown: ${size(f.outside.long)} long, ${size(f.outside.short)} short`, left, H - 12);
  return `${f.positions.toLocaleString('en-US')} positions with a known entry price, valued at the mid price ${price(f.mid)}`;
}
"""

if __name__ == "__main__":
    main([sys.modules[__name__]], TITLE)
