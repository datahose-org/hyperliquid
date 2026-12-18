"""One market's l2Book from the Datahose proxy, with nothing but a WebSocket library.

    datahose proxy --coins BTC                      # in another terminal (or --source sample)
    python examples/proxy/watch_l2book.py BTC

This is Hyperliquid's own protocol: the same code works against wss://api.hyperliquid.xyz/ws,
where it sees 20 levels per side. Through the proxy it sees 100 (or as many as ``--levels``
asks for), updated every block. One line per message: the time, best bid and ask, the levels
per side and the size they hold.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from datetime import UTC, datetime

from websockets.asyncio.client import connect

URL = "ws://127.0.0.1:8765/ws"


async def watch(coin: str, url: str = URL, levels: int | None = None, count: int | None = None) -> None:
    sub: dict[str, object] = {"type": "l2Book", "coin": coin}
    if levels is not None:
        sub["nLevels"] = levels  # a proxy option; Hyperliquid itself always sends 20
    async with connect(url, max_size=None) as ws:
        await ws.send(json.dumps({"method": "subscribe", "subscription": sub}))
        print(f"{'time':12}  {'bid':>10}  {'ask':>10}  {'levels':>9}  {'bid size':>12}  {'ask size':>12}")
        async for raw in ws:
            msg = json.loads(raw)
            if msg["channel"] == "error":
                raise SystemExit(f"the proxy says: {msg['data']}")
            if msg["channel"] != "l2Book":
                continue
            bids, asks = msg["data"]["levels"]
            t = datetime.fromtimestamp(msg["data"]["time"] / 1000, UTC).strftime("%H:%M:%S.%f")[:12]
            depth = f"{len(bids)}/{len(asks)}"
            print(
                f"{t:12}  {bids[0]['px'] if bids else '-':>10}  {asks[0]['px'] if asks else '-':>10}  {depth:>9}  "
                f"{sum(float(b['sz']) for b in bids):>12.4f}  {sum(float(a['sz']) for a in asks):>12.4f}",
                flush=True,
            )
            if count is not None:
                count -= 1
                if count == 0:
                    break


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="One market's l2Book from the Datahose proxy.")
    p.add_argument("market", help="market name, e.g. BTC")
    p.add_argument("--url", default=URL, help=f"the proxy's address (default: {URL})")
    p.add_argument("--levels", type=float, help="levels per side (the proxy's default: 100; 1e99: all)")
    p.add_argument("--count", type=int, help="stop after this many messages, the first book included (default: run until Ctrl-C)")
    a = p.parse_args()
    if a.count is not None and a.count < 1:
        p.error(f"--count must be 1 or more, not {a.count}")
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl-C ends it
        asyncio.run(watch(a.market, a.url, None if a.levels is None else int(min(a.levels, 2**31)), a.count))
