"""Order book depth: how much rests near the price, from every L2 price level.

    python examples/python/graphs/depth.py BTC --source sample --loop

Hyperliquid's public API sends 20 price levels per side; L2 has all of them. This graph adds
up the size resting within 0.5% of the mid price (50 basis points, bps), in steps of 1.25 bps:
the filled area is the size up to that distance, the thin columns what each step adds. Large
columns are walls.
"""

from __future__ import annotations

import contextlib
import sys
from typing import Any

from _page import Every, Frame, Frames, main, mid, synced

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, Book, L4Book
from datahose.hyperliquid.stream import Stream

TITLE = "Order book depth near the price"
ABOUT = "The size resting within 0.5% of the mid price, from every price level, not just the top 20."
STREAMS = "l2"
STEP_BPS = 1.25  # one step outward from the mid price
STEPS = 40  # 40 × 1.25 bps = 50 bps
BANDS_BPS = (10, 25, 50)


def depth_frame(book: Book | L4Book) -> Frame | None:
    """The size in each step from the mid price, per side, or None while a side is empty. An L4 book
    has the same price levels (``--book l4``)."""
    m = mid(book)
    if m is None:
        return None
    steps = {SIDE_BID: [0.0] * STEPS, SIDE_ASK: [0.0] * STEPS}
    for side, sizes in steps.items():
        for px, sz, _orders in book.levels(side):  # best first: stop at the first level too far out
            bps = abs(float(px) - m) / m * 1e4
            if bps >= STEPS * STEP_BPS:
                break
            sizes[int(bps / STEP_BPS)] += float(sz)
    bids, asks = steps[SIDE_BID], steps[SIDE_ASK]
    within = {b: (sum(bids[: int(b / STEP_BPS)]), sum(asks[: int(b / STEP_BPS)])) for b in BANDS_BPS}
    near_bid, near_ask = within[BANDS_BPS[0]]
    return {
        "mid": m,
        "step_bps": STEP_BPS,
        "bids": [round(s, 4) for s in bids],
        "asks": [round(s, 4) for s in asks],
        "within": {str(b): [round(v, 2) for v in sides] for b, sides in within.items()},
        "balance": round((near_bid - near_ask) / (near_bid + near_ask), 3) if near_bid + near_ask else 0,
        "levels": book.depth(),
    }


async def frames(source: Stream[Any, Any], coin: str) -> Frames:
    every = Every(0.1)
    async with contextlib.aclosing(source.blocks()) as blocks:
        async for block in blocks:
            book = source.books.get(coin)
            if book is None or not synced(source) or not every.due():
                continue
            frame = depth_frame(book)
            if frame is not None:
                yield block, frame


HEIGHT = 400
NOTE = f"""Size resting within ±{STEPS * STEP_BPS:g} bps of the mid price (the orange line): bids to the left,
asks to the right, each step {STEP_BPS} bps further out. <b>Filled areas</b>: all the size up to that distance.
<b>Thin columns</b>: what each step adds; the largest one per side is labelled. <b>Balance</b>: the size within 10 bps,
+1 when it is all bids, −1 when it is all asks."""

DRAW = """
function side(sizes, dir, color, top, cmax, smax) {
  const w = (W / 2 - 20) / sizes.length, base = H - 24, h = base - top;
  let sum = 0, wall = 0;
  ctx.beginPath(); ctx.moveTo(W / 2, base);
  sizes.forEach((s, i) => {
    sum += s;
    const y = base - sum / cmax * h;
    ctx.lineTo(W / 2 + dir * i * w, y); ctx.lineTo(W / 2 + dir * (i + 1) * w, y);
  });
  ctx.lineTo(W / 2 + dir * sizes.length * w, base); ctx.closePath();
  ctx.fillStyle = alpha(color, .22); ctx.fill();
  ctx.strokeStyle = color; ctx.lineWidth = 1.5; ctx.stroke();
  sizes.forEach((s, i) => {
    if (s > sizes[wall]) wall = i;
    const ch = s / smax * h * .4, x = dir > 0 ? W / 2 + i * w : W / 2 - (i + 1) * w;
    ctx.fillStyle = alpha(color, .6); ctx.fillRect(x + w * .25, base - ch, w * .5, ch);
  });
  if (sizes[wall] > 0) {
    text(`${size(sizes[wall])} at ${((wall + 1) * f.step_bps).toFixed(1)} bps`, W / 2 + dir * (wall + .5) * w, top - 6, C.text,
      `11px ${SANS}`, 'center');
  }
}
let f;
function draw(frame) {
  f = frame;
  const top = 78, cum = (s) => s.reduce((a, b) => a + b, 0);
  const cmax = Math.max(cum(f.bids), cum(f.asks), 1e-9), smax = Math.max(...f.bids, ...f.asks, 1e-9);
  side(f.bids, -1, C.bid, top, cmax, smax);
  side(f.asks, 1, C.ask, top, cmax, smax);
  ctx.fillStyle = C.price; ctx.fillRect(W / 2 - 1, 20, 2, H - 44);
  text(`mid ${price(f.mid)}`, W / 2, 14, C.price, `12px ${MONO}`, 'center');
  Object.entries(f.within).forEach(([bps, [b, a]], i) =>
    text(`within ${bps} bps: ${size(b)} bid · ${size(a)} ask`, 12, 20 + i * 16, C.text));
  text(`balance ${f.balance.toFixed(2)}`, W - 12, 20, C.muted, `11px ${SANS}`, 'right');
  text('← bids', 12, H - 8); text('asks →', W - 12, H - 8, C.muted, `11px ${SANS}`, 'right');
  return `price levels in the whole book: ${f.levels[0]} bid / ${f.levels[1]} ask`;
}
"""

if __name__ == "__main__":
    main([sys.modules[__name__]], TITLE)
