"""Most active traders' orders: where the busiest traders near the price have orders resting.

    python examples/python/graphs/active_traders.py BTC --source sample --loop

Only L4 knows who owns an order. This graph ranks traders by how much they place and resize
near the mid price, and shows the ten most active ones as columns. The rows are price steps
of 1 bps from the mid price, asks above it and bids below; a cell is the size a trader has
resting there. Under each column: what that trader bought (or sold) in trades since the page
was opened.
"""

from __future__ import annotations

import contextlib
import sys
import time
from typing import Any

from _page import Every, Frame, Frames, Traders, main, mid, synced

from datahose.hyperliquid.core import SIDE_BID, L4Block, L4Book
from datahose.hyperliquid.stream import Stream

TITLE = "Most active traders' orders"
ABOUT = "Ten of the most active traders near the mid price, and how much each has resting at every price step."
STREAMS = "l4"
ROWS = 30  # price steps per side
STEP_BPS = 1.0
COLUMNS = 10
HALF_LIFE_S = 60  # activity counts half after this long
IDLE_S = 90  # a trader who placed nothing for this long gives up their column
SWAPS = 3  # the last swaps shown under the graph


class Activity:
    """How busy each trader is near the price, from the book diffs, and who traded what."""

    def __init__(self) -> None:
        self.score: dict[str, float] = {}
        self.last_seen: dict[str, float] = {}
        self.bought: dict[str, float] = {}  # net size bought in trades: negative means sold
        self.columns: list[str | None] = [None] * COLUMNS
        self.decayed_at: float | None = None
        self.traders = Traders()
        self.swaps: list[str] = []  # the last column changes, newest first, e.g. "01:35:12 Trader10 left, Trader11 joined"
        self.vacant: set[int] = set()  # columns left empty by a trader who left: whoever fills one later is said too

    def add(self, block: L4Block, coin: str, m: float) -> None:
        now = block.received  # for a replay: when it arrived while recording
        if self.decayed_at is None:
            self.decayed_at = now
        while now - self.decayed_at >= HALF_LIFE_S:
            self.decayed_at += HALF_LIFE_S
            self.score = {u: s / 2 for u, s in self.score.items() if s / 2 >= 1}
        for d in block.diffs:
            if d["coin"] != coin or abs(float(d["px"]) / m - 1) * 1e4 > ROWS * STEP_BPS:
                continue
            change = d["raw_book_diff"]  # "remove", {"new": {"sz"}} or {"update": {"origSz", "newSz"}}
            # a cancel or fill is activity too, though it adds no size; one large order counts at most 50
            size = 0.0 if change == "remove" else float(change["new"]["sz"] if "new" in change else change["update"]["newSz"])
            self.score[d["user"]] = self.score.get(d["user"], 0.0) + min(max(size, 0.05), 50.0)
            self.last_seen[d["user"]] = now
        for t in block.trades.get(coin, []):
            buyer, seller = t["users"]
            for user, sign in ((buyer, 1), (seller, -1)):
                if user:
                    self.bought[user] = self.bought.get(user, 0.0) + sign * float(t["sz"])
        self.rank(now)

    def rank(self, now: float) -> None:
        """Keep each trader in their column while they stay busy, so the picture doesn't jump;
        give free columns to the busiest traders without one."""
        top = sorted(self.score, key=lambda u: -self.score[u])
        busy = set(top[: COLUMNS * 2])
        left: dict[int, str] = {}
        for i, user in enumerate(self.columns):
            if user is not None and (user not in busy or now - self.last_seen[user] > IDLE_S):
                self.columns[i], left[i] = None, user
        waiting = iter(u for u in top if u not in self.columns and now - self.last_seen[u] <= IDLE_S)
        for i, user in enumerate(self.columns):
            if user is None:
                self.columns[i] = next(waiting, None)
        for i in sorted(left.keys() | self.vacant):  # a column that changed hands: said under the graph
            gone, joined = left.get(i), self.columns[i]
            if gone is None and joined is None:
                continue  # still empty
            said = [f"{self.traders(gone)} left"] if gone else []
            said += [f"{self.traders(joined)} joined"] if joined else []
            self.swaps = [f"{time.strftime('%H:%M:%S', time.gmtime(now))} {', '.join(said)}", *self.swaps][:SWAPS]
            if joined:
                self.vacant.discard(i)
            else:
                self.vacant.add(i)


def traders_frame(book: L4Book, activity: Activity, m: float) -> Frame:
    """The resting size of each column's trader in each price step: ``asks[row][column]`` and
    ``bids[row][column]``, row 0 next to the mid price."""
    asks = [[0.0] * COLUMNS for _ in range(ROWS)]
    bids = [[0.0] * COLUMNS for _ in range(ROWS)]
    column = {u: i for i, u in enumerate(activity.columns) if u}
    for order in book.orders(users=list(column)):
        bps = abs(float(order.px) - m) / m * 1e4
        if bps < ROWS * STEP_BPS:
            (bids if order.side == SIDE_BID else asks)[int(bps / STEP_BPS)][column[order.user]] += float(order.sz)
    return {
        "mid": m,
        "step_bps": STEP_BPS,
        "traders": [{"who": activity.traders(u), "bought": round(activity.bought.get(u, 0.0), 4)} if u else None for u in activity.columns],
        "asks": [[round(s, 4) for s in row] for row in asks],
        "bids": [[round(s, 4) for s in row] for row in bids],
        "swaps": activity.swaps,
    }


async def frames(source: Stream[Any, Any], coin: str) -> Frames:
    activity = Activity()
    every = Every(0.1)
    async with contextlib.aclosing(source.blocks()) as blocks:
        async for block in blocks:
            book = source.books.get(coin)
            m = mid(book)
            if book is None or m is None:
                continue
            activity.add(block, coin, m)  # every block, also those not drawn
            if synced(source) and every.due():
                yield block, traders_frame(book, activity, m)


HEIGHT = 660  # the web page's 640, and a line for the swaps
NOTE = f"""<b>Rows</b>: steps of {STEP_BPS:g} bps from the mid price (the orange line), asks above, bids below, up to
{ROWS * STEP_BPS:g} bps. <b>Columns</b>: {COLUMNS} of the traders placing and resizing the most orders near the mid
price. A trader keeps their column while they stay among the busiest and active, so the picture doesn't jump; a free
column goes to the busiest trader without one, and the line under the graph says who left and who joined.
<b>Cells</b>: the size they have resting there, brighter for more. <b>Bars underneath</b>: what each trader bought
(green) or sold (red) in trades since this page was opened."""

DRAW = """
function draw(f) {
  const rows = f.asks.length, cols = f.traders.length, top = 30, bottom = 90, left = 56;
  const cw = (W - left - 10) / cols, rh = (H - top - bottom) / (2 * rows), midY = top + rows * rh;
  const vmax = Math.max(1e-9, ...f.asks.flat(), ...f.bids.flat()), lmax = Math.log1p(vmax);
  for (let r = 0; r < rows; r++) for (let c = 0; c < cols; c++) {
    for (const [v, color, y] of [[f.asks[r][c], C.ask, midY - (r + 1) * rh], [f.bids[r][c], C.bid, midY + r * rh]]) {
      if (v <= 0) continue;
      ctx.fillStyle = alpha(color, .25 + .75 * Math.log1p(v) / lmax);
      ctx.fillRect(left + c * cw + 1, y, cw - 2, rh - .5);
      ctx.font = `9px ${MONO}`;  // every cell's size, centred, where it fits
      if (rh >= 9 && ctx.measureText(size(v)).width <= cw - 4)
        text(size(v), left + (c + .5) * cw, y + rh / 2 + 3, C.text, `9px ${MONO}`, 'center');
    }
  }
  ctx.fillStyle = C.price; ctx.fillRect(left, midY - 1, W - left - 10, 2);
  text(`+${rows * f.step_bps} bps`, 4, top + 8); text('mid', 4, midY + 4, C.price);
  text(`−${rows * f.step_bps} bps`, 4, H - bottom);
  const bmax = Math.max(1e-9, ...f.traders.map((o) => Math.abs(o ? o.bought : 0)));
  f.traders.forEach((o, c) => {
    const x = left + c * cw, cx = x + cw / 2;
    text(o ? o.who : '–', cx, 16, C.text, `11px ${MONO}`, 'center');
    if (!o) return;
    const w = Math.abs(o.bought) / bmax * (cw / 2 - 6);
    ctx.fillStyle = o.bought >= 0 ? C.bid : C.ask;
    ctx.fillRect(o.bought >= 0 ? cx : cx - w, H - bottom + 18, w, 8);
    text(size(o.bought), cx, H - bottom + 42, C.muted, `11px ${SANS}`, 'center');
  });
  text('bought (+) or sold (−) in trades since the page was opened', left, H - 26);
  text(f.swaps.length ? 'Swapped out (UTC): ' + f.swaps.join(' · ') : 'No trader swapped out yet', left, H - 6);
  const resting = f.asks.flat().concat(f.bids.flat()).reduce((a, b) => a + b, 0);
  return `mid price ${price(f.mid)} · these traders have ${size(resting)} resting within ${rows * f.step_bps} bps`;
}
"""

if __name__ == "__main__":
    main([sys.modules[__name__]], TITLE)
