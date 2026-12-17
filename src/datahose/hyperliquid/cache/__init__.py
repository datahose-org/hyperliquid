"""The cache process: a live stream kept ready and served again, so a program has its books at
once (spec/cache.md).

    cache = Cache([L2Stream(coins=["BTC"])])
    async with cache.serve(port=8766):     # ws://127.0.0.1:8766/subscribe?streams=l2
        await cache.run()                  # until Ctrl-C

- :mod:`.relay`   one stream: the window of recent messages, the documents, the programs
- :mod:`.server`  the WebSocket and HTTP server in front of the streams
"""

from datahose.hyperliquid.cache.relay import Relay
from datahose.hyperliquid.cache.server import HOST, PORT, Cache

__all__ = ["HOST", "PORT", "Cache", "Relay"]
