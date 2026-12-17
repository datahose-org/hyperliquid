"""Largest profits and losses: the five largest unrealized profits and losses in one market.

    python examples/python/graphs/profit_and_loss.py BTC --source sample --loop

PositionMap gives each trader's size and cost; L2 gives the mid price to value them at. This is
profit and loss from the price alone: PositionMap has no margin, leverage or funding, so it
says nothing about how close a position is to being liquidated.
"""

from __future__ import annotations

import contextlib
import sys

from _page import Every, Frames, Traders, main, mid, synced
from _positions import holdings, winners_and_losers

from datahose.hyperliquid.stream import Combined

TITLE = "Largest profits and losses"
ABOUT = "The five largest unrealized profits and losses on open positions, at the mid price."
STREAMS = "l2,posmap"


async def frames(source: Combined, coin: str) -> Frames:
    every, traders = Every(0.5), Traders()
    async with contextlib.aclosing(source.blocks()) as blocks:
        async for block in blocks:
            m = mid(source.main.books.get(coin))
            market = source.pm.books.get(coin)
            if m is None or market is None or not synced(source.main, source.pm) or not every.due():
                continue
            losers, winners = winners_and_losers(holdings(market), m)
            yield (
                block,
                {
                    "mid": m,
                    "traders": len(market),
                    "losers": [h.row(m, traders) for h in losers],
                    "winners": [h.row(m, traders) for h in winners],
                },
            )


HEIGHT = 290
NOTE = """Left: the five largest unrealized <b>losses</b>, right: the five largest unrealized <b>profits</b>, at the
mid price. All bars share one dollar scale. In brackets: how far the price moved since entry, positive when it moved the
position's way."""

DRAW = """
function draw(f) {
  const colW = (W - 30) / 2, row = 34, top = 44;
  const pmax = Math.max(1, ...f.losers.concat(f.winners).map((p) => Math.abs(p.pnl)));
  for (const [list, title, color, x0] of [[f.losers, 'largest losses', C.ask, 10], [f.winners, 'largest profits', C.bid, 20 + colW]]) {
    text(title, x0, 24, C.text, `600 13px ${SANS}`);
    if (!list.length) text('none', x0, top + 16);
    list.forEach((p, i) => {
      const y = top + i * row;
      ctx.fillStyle = alpha(color, .35); ctx.fillRect(x0, y, Math.abs(p.pnl) / pmax * (colW - 20), 10);
      text(`${p.who}  ${p.side} ${size(p.size)} @ ${price(p.entry)}`, x0, y + 24, C.text, `11px ${MONO}`);
      text(`${money(p.pnl)}  (${p.move >= 0 ? '+' : ''}${p.move.toFixed(1)}%)`, x0 + colW - 20, y + 24, color, `11px ${MONO}`, 'right');
    });
  }
  text('at the mid price; the same trader keeps the same name', 10, H - 8);
  return `${f.traders} traders with an open position · valued at the mid price ${price(f.mid)}`;
}
"""

if __name__ == "__main__":
    main([sys.modules[__name__]], TITLE)
