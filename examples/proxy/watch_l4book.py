"""One market's l4Book from the Datahose proxy (started with --streams l4): every order, with
its owner, with nothing but a WebSocket library.

    datahose proxy --streams l4 --coins BTC         # in another terminal (or --source sample)
    python examples/proxy/watch_l4book.py BTC

These are the l4Book messages of Hyperliquid's order_book_server: first a snapshot of every
resting order, then per block the order statuses and book changes. One line per message.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from collections import Counter

from websockets.asyncio.client import connect

URL = "ws://127.0.0.1:8765/ws"


async def watch(coin: str, url: str = URL, count: int | None = None) -> None:
    async with connect(url, max_size=None) as ws:  # a snapshot of a busy market is megabytes
        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l4Book", "coin": coin}}))
        async for raw in ws:
            msg = json.loads(raw)
            if msg["channel"] == "error":
                raise SystemExit(f"the proxy says: {msg['data']}")
            if msg["channel"] != "l4Book":
                continue
            data = msg["data"]
            if "Snapshot" in data:
                bids, asks = data["Snapshot"]["levels"]
                owners = len({o["user"] for o in bids + asks})
                print(
                    f"snapshot at block {data['Snapshot']['height']}: {len(bids)} bids, {len(asks)} asks from {owners} owners", flush=True
                )
            else:
                u = data["Updates"]
                kinds = Counter(
                    d["raw_book_diff"] if isinstance(d["raw_book_diff"], str) else next(iter(d["raw_book_diff"])) for d in u["book_diffs"]
                )
                statuses = Counter(s["status"] for s in u["order_statuses"])
                print(f"block {u['height']}: book {dict(kinds)}, statuses {dict(statuses)}", flush=True)
            if count is not None:
                count -= 1
                if count == 0:
                    break


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="One market's l4Book from the Datahose proxy.")
    p.add_argument("market", help="market name, e.g. BTC")
    p.add_argument("--url", default=URL, help=f"the proxy's address (default: {URL})")
    p.add_argument("--count", type=int, help="stop after this many messages, the first book included (default: run until Ctrl-C)")
    a = p.parse_args()
    if a.count is not None and a.count < 1:
        p.error(f"--count must be 1 or more, not {a.count}")
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl-C ends it
        asyncio.run(watch(a.market, a.url, a.count))
