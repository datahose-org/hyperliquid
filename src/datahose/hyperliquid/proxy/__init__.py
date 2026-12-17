"""Proxy sink: Hyperliquid's WebSocket protocol on localhost, fed by any source (spec/proxy.md).

- :mod:`.render`  the messages, from books and blocks (no I/O)
- :mod:`.levels`  L2 books kept from an L4 stream (l2Book and bbo on the l4 stream)
- :mod:`.server`  the WebSocket server: one source in, every program's subscriptions out
"""

from datahose.hyperliquid.proxy.server import Proxy, ProxyError

__all__ = ["Proxy", "ProxyError"]
