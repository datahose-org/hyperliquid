"""Client rules of the L2 stream (spec/l2.md section 5), without I/O.

:class:`StreamState` turns server messages into books, on the rules of
:class:`~.follow.Follower`: buffering while waiting, snapshot references, duplicates, gaps,
checksum mismatches. A source (e.g. the live WebSocket client) feeds it stream messages; when
:meth:`StreamState.feed` returns a :class:`SnapshotRef`, the source fetches its ``url`` and
hands the result to :meth:`StreamState.snapshot`.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from functools import partial
from typing import Final, Self, cast

from datahose.hyperliquid import __version__
from datahose.hyperliquid.core._native import native_core
from datahose.hyperliquid.core._ruststate import RustFollower
from datahose.hyperliquid.core.book import Book, _RustBook
from datahose.hyperliquid.core.envelope import Envelope
from datahose.hyperliquid.core.follow import MAX_BUFFER, ClientState, Diverged, Follower, SnapshotRef, now
from datahose.hyperliquid.core.l2 import (
    SIDE_ASK,
    SIDE_BID,
    TYPE_L2,
    TYPE_SNAPSHOT,
    CoinChange,
    Message,
    Notice,
    ProtocolError,
    Snapshot,
    Trade,
    parse_frame,
    parse_object,
)

__all__ = ["MAX_BUFFER", "Block", "SnapshotRef", "StreamState"]

log = logging.getLogger("datahose.hyperliquid.core")

_EMPTY: Final = Book()


@dataclass(frozen=True, slots=True)
class Block:
    block: int
    time: str
    sent: int
    received: float  # time.time() when the message arrived
    changed: frozenset[str]  # markets whose book changed
    trades: dict[str, list[Trade]] = field(default_factory=dict)
    snapshot: bool = False  # books rebuilt from a snapshot: ``changed`` holds every market before and after


class StreamState(ClientState[Block]):
    """Applies server messages to :attr:`books`.

    :meth:`feed` returns the applied block, a snapshot to fetch, a new notice, or None. An
    applied snapshot is a :class:`Block` too (``snapshot=True``), so consumers refresh books
    that changed meanwhile.

    ``coins``: the markets the connection subscribed to (None = all). Snapshots cover every
    market; the others are dropped, since the stream never updates them. L2 messages from a
    source that doesn't filter (e.g. a recording of every market) are cut down the same way.
    """

    STREAM = "l2"

    def __new__(cls, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> Self:
        if cls is StreamState:
            implementation = _PythonStreamState if native_core() is None else _RustStreamState
            return cast(Self, object.__new__(implementation))
        return super().__new__(cls)

    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> None:
        raise NotImplementedError

    @property
    def books(self) -> dict[str, Book]:
        raise NotImplementedError

    def snapshot(self, ref: SnapshotRef, body: Snapshot | bytes | None, received: float | None = None) -> list[Block]:
        """Result of fetching ``ref``: the document (its bytes, or the parts a live fetch of some
        markets got), or None if the fetch failed. Returns the snapshot block and the buffered
        blocks applied after it; empty if still waiting."""
        return list(self.join(ref, body, received))

    def join(self, ref: SnapshotRef, body: Snapshot | bytes | None, received: float | None = None) -> Iterator[Block]:
        raise NotImplementedError


class _PythonStreamState(Follower[Message, Block], StreamState):
    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> None:
        super().__init__(max_buffer)
        self.coins: frozenset[str] | None = frozenset(coins) if coins else None
        self._books: dict[str, Book] = {}
        self._views: dict[str, Book] | None = None

    @property
    def books(self) -> dict[str, Book]:
        if self._views is None:
            self._views = {coin: self._book_view(coin) for coin in self._books}
        return self._views.copy()

    def _book_view(self, coin: str) -> Book:
        # Bind the lookup as a method so a replay's trial copy follows its own books.
        return Book._view_of(partial(self._market_book, coin))

    def _market_book(self, coin: str) -> Book | None:
        return self._books.get(coin)

    def _feed(self, env: Envelope, received: float) -> Block | SnapshotRef | Notice | None:
        if self._other_stream(env):
            return None
        try:
            if env.head is None:
                raise ProtocolError(env.error)
            m = parse_frame(env.head, env.raw, env.body, self.coins) if isinstance(env.raw, bytes) else parse_object(env.head)
        except ProtocolError as e:
            self._unreadable(e, env.raw)
            return None
        if isinstance(m, Message) and m.type == TYPE_L2:
            return self._message(m.block, m, received)
        return self._other(m)

    def join(self, ref: SnapshotRef, body: Snapshot | bytes | None, received: float | None = None) -> Iterator[Block]:
        """As :meth:`snapshot`, but each buffered block is applied only when the one before it has
        been taken, so the books are those of the block just taken."""
        if not self._take(ref):
            return iter(())
        if body is None:
            return iter(self._failed(ref, None))
        try:
            snap = body if isinstance(body, Snapshot) else Snapshot.from_document(body)
            m = Message(TYPE_SNAPSHOT, snap.block, snap.time, ref.sent, snap.entries(self.coins), v=snap.v)
            if m.block != ref.block:
                raise ProtocolError(f"block {m.block}, reference said {ref.block}")
        except ProtocolError as e:
            return iter(self._failed(ref, e))
        coins = self._subscribed(m.coins)
        before = set(self._books)
        books = {coin: Book(c.bids, c.asks) for coin, c in coins.items()}
        if self._diverged(m.block, coins, books):  # before joining: a snapshot rejected isn't loaded, nor are blocks missed up to it
            self._resync()
            return iter(())
        self._books = books
        if (views := self._views) is not None:
            self._views = {coin: views[coin] if coin in views else self._book_view(coin) for coin in books}
        self._joined(m.block)
        return self._replay(Block(m.block, m.time, m.sent, now(received), frozenset(before | books.keys()), snapshot=True))

    def _apply(self, m: Message, received: float) -> Block:
        coins = self._subscribed(m.coins)
        changed, trades = [], {}
        for coin, c in coins.items():
            if c.bids or c.asks:
                book = self._books.get(coin)
                if book is None:
                    self._books[coin] = book = Book()
                    if self._views is not None:
                        self._views[coin] = self._book_view(coin)
                book.apply(SIDE_BID, c.bids)
                book.apply(SIDE_ASK, c.asks)
                changed.append(coin)
            if c.trades:
                trades[coin] = c.trades
        if self._diverged(m.block, coins, self._books):
            raise Diverged
        return Block(m.block, m.time, m.sent, received, frozenset(changed), trades)

    def _subscribed(self, coins: dict[str, CoinChange]) -> dict[str, CoinChange]:
        return coins if self.coins is None else {k: v for k, v in coins.items() if k in self.coins}

    def _diverged(self, block: int, coins: dict[str, CoinChange], books: dict[str, Book]) -> bool:
        """Compare every sent checksum with our book; log each mismatch."""
        bad = False
        for coin, c in coins.items():
            if c.checksum is not None and (ours := books.get(coin, _EMPTY).checksum) != c.checksum:
                self.mismatches += 1
                bad = True
                log.error(
                    "CHECKSUM MISMATCH %s block %d: server %d, ours %d (datahose-hyperliquid %s); resyncing. Please report this line.",
                    coin, block, c.checksum, ours, __version__,
                )  # fmt: skip
        return bad


class _RustStreamState(RustFollower[Block, Book], StreamState):
    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> None:
        super().__init__(coins, max_buffer)

    WRAP = _RustBook

    @property
    def books(self) -> dict[str, Book]:
        return self._book_views().copy()

    def join(self, ref: SnapshotRef, body: Snapshot | bytes | None, received: float | None = None) -> Iterator[Block]:
        if isinstance(body, Snapshot):
            return self._join_parts(ref, body, None, received)
        return self._join_document(ref, body, received)
