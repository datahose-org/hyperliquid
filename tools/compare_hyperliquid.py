"""Compare the proxy's l2Book with Hyperliquid's own, message by message (a manual check for
development: it depends on Hyperliquid's servers, so it isn't part of the tests).

    datahose proxy --coins BTC                         # in another terminal
    python tools/compare_hyperliquid.py BTC --seconds 30
    python tools/compare_hyperliquid.py BTC --nsigfigs 3
    python tools/compare_hyperliquid.py BTC --nsigfigs 5 --mantissa 2
    python tools/compare_hyperliquid.py '#14920,#14921,HYPE' --nsigfigs 3   # several on one connection

Both sides subscribe to the same l2Book (20 levels, as Hyperliquid sends). Messages are paired
by market and ``time`` (the block time on both sides); for each pair the whole ``data`` must be
equal: the levels and every other field (``spread``, and any field one side has and the other
hasn't). The report says how many pairs matched and shows the first differences. A difference is
either our bug or something spec/proxy.md has to say differently.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from typing import Any

from websockets.asyncio.client import connect

PROXY = "ws://127.0.0.1:8765/ws"
HYPERLIQUID = "wss://api.hyperliquid.xyz/ws"


async def collect(url: str, subs: list[dict[str, Any]], seconds: float) -> dict[tuple[str, int], Any]:
    """l2Book data by market and time."""
    out: dict[tuple[str, int], Any] = {}
    async with connect(url, max_size=None) as ws:
        for sub in subs:
            await ws.send(json.dumps({"method": "subscribe", "subscription": sub}))
        end = time.monotonic() + seconds
        while (left := end - time.monotonic()) > 0:
            try:
                msg = json.loads(await asyncio.wait_for(ws.recv(), left))
            except TimeoutError:
                break
            if msg.get("channel") == "error":
                raise SystemExit(f"{url}: {msg['data']}")
            if msg.get("channel") == "l2Book":
                out[msg["data"]["coin"], msg["data"]["time"]] = msg["data"]
    return out


def first_difference(ours: Any, theirs: Any) -> str | None:
    for key in sorted(ours.keys() | theirs.keys()):
        if key != "levels" and ours.get(key, "(none)") != theirs.get(key, "(none)"):
            return f"{key}: proxy {ours.get(key, '(none)')}, Hyperliquid {theirs.get(key, '(none)')}"
    for side, name in ((0, "bid"), (1, "ask")):
        a, b = ours["levels"][side], theirs["levels"][side]
        for i in range(max(len(a), len(b))):
            x = a[i] if i < len(a) else None
            y = b[i] if i < len(b) else None
            if x != y:
                return f"{name} level {i + 1}: proxy {x}, Hyperliquid {y}"
    return None


async def main() -> None:
    p = argparse.ArgumentParser(description="Compare the proxy's l2Book with Hyperliquid's.")
    p.add_argument("market", help="a market, or several comma-separated")
    p.add_argument("--seconds", type=float, default=20.0)
    p.add_argument("--nsigfigs", type=int)
    p.add_argument("--mantissa", type=int)
    p.add_argument("--proxy", default=PROXY)
    a = p.parse_args()
    subs = [{"type": "l2Book", "coin": c, "nSigFigs": a.nsigfigs, "mantissa": a.mantissa} for c in a.market.split(",")]
    ours, theirs = await asyncio.gather(
        collect(a.proxy, [{**sub, "nLevels": 20} for sub in subs], a.seconds), collect(HYPERLIQUID, subs, a.seconds)
    )
    common = sorted(ours.keys() & theirs.keys())
    diffs = [(k, d) for k in common if (d := first_difference(ours[k], theirs[k]))]
    print(f"proxy {len(ours)} messages, Hyperliquid {len(theirs)}, same time {len(common)}, equal {len(common) - len(diffs)}")
    for (coin, t), d in diffs[:10]:
        print(f"  {coin} time {t}: {d}")


if __name__ == "__main__":
    asyncio.run(main())
