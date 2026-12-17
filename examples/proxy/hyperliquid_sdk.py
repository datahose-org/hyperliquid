"""Hyperliquid's own Python SDK, pointed at the Datahose proxy instead of Hyperliquid.

    pip install hyperliquid-python-sdk
    datahose proxy --coins BTC                      # in another terminal (or --source sample)
    python examples/proxy/hyperliquid_sdk.py BTC

Only the address changes. The l2Book comes from Datahose (100 levels instead of 20, every
block); what the proxy doesn't serve, like the market list (``meta``) and ``allMids``, it passes
on to Hyperliquid, so the SDK works as usual. Trading doesn't go through the proxy: create the
SDK's ``Exchange`` with Hyperliquid's own address.
"""

from __future__ import annotations

import sys
import time
from typing import Any

from hyperliquid.info import Info

PROXY = "http://127.0.0.1:8765"


def main(coin: str, seconds: float = 10.0) -> None:
    info = Info(PROXY, skip_ws=False)
    print(f"{len(info.meta()['universe'])} perpetual markets (from Hyperliquid, through the proxy)")

    def on_book(msg: Any) -> None:
        bids, asks = msg["data"]["levels"]
        print(f"l2Book {coin}: best bid {bids[0]['px']}, best ask {asks[0]['px']}, {len(bids)}/{len(asks)} levels", flush=True)

    info.subscribe({"type": "l2Book", "coin": coin}, on_book)
    info.subscribe({"type": "allMids"}, lambda msg: print(f"allMids: {len(msg['data']['mids'])} markets", flush=True))
    time.sleep(seconds)
    info.disconnect_websocket()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "BTC")
