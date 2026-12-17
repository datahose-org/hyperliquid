"""Core: wire format, books and stream logic, no I/O.

Everything else is a source or a sink on this core: a source delivers blocks and keeps the
books (a :class:`~datahose.hyperliquid.stream.Stream`: live, replay), a sink consumes a source
(your code, the proxy, the recorder, the cache process). Any source plugs into any sink
(spec/api.md).

Each stream has the same three layers, on stream rules they share:

- :mod:`.l2`, :mod:`.l4`, :mod:`.posmap`             wire format: L2 messages; L4 and PositionMap frames, keyframes, checksums
- :mod:`.book`, :mod:`.l4book`, :mod:`.posbook`      one market: price levels; orders with owners; positions
- :mod:`.state`, :mod:`.l4state`, :mod:`.posstate`   the stream's client rules, on :mod:`.follow`
- :mod:`.follow`                                     stream rules: buffering, snapshot references, gaps, duplicates, resync
- :mod:`.envelope`                                   a message's JSON read once: type, stream, block, reference, for all who handle it
"""

from __future__ import annotations

from datahose.hyperliquid.core.book import Book
from datahose.hyperliquid.core.l2 import SIDE_ASK, SIDE_BID, Level, Notice, ProtocolError, Stopped, StreamStatus, Trade, UnknownVersion
from datahose.hyperliquid.core.l4 import DecodeError
from datahose.hyperliquid.core.l4book import L4Book, Order
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState
from datahose.hyperliquid.core.posbook import MarketPositions, Position
from datahose.hyperliquid.core.posstate import PMBlock, PMStreamState
from datahose.hyperliquid.core.state import Block, SnapshotRef, StreamState

__all__ = [
    "SIDE_ASK",
    "SIDE_BID",
    "Block",
    "Book",
    "DecodeError",
    "L4Block",
    "L4Book",
    "L4StreamState",
    "Level",
    "MarketPositions",
    "Notice",
    "Order",
    "PMBlock",
    "PMStreamState",
    "Position",
    "ProtocolError",
    "SnapshotRef",
    "Stopped",
    "StreamState",
    "StreamStatus",
    "Trade",
    "UnknownVersion",
]
