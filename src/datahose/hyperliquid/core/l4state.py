"""Client rules of the L4 stream (spec/l4.md section 5), without I/O.

:class:`L4StreamState` is the L4 counterpart of :class:`~.state.StreamState`, on the same
rules (:class:`~.follow.Follower`), with frames for L2 messages and keyframes for snapshots. A
source feeds it stream messages; when :meth:`L4StreamState.feed` returns a
:class:`~.follow.SnapshotRef`, the source fetches the parts of the keyframe it needs
(:class:`~.l4.Keyframe`) and hands them to :meth:`L4StreamState.keyframe`.

A frame or keyframe of an encoding version this client doesn't know raises
:class:`~.l4.UnknownVersion`: resyncing won't help, the client must be updated.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Self, cast

from datahose.hyperliquid import __version__
from datahose.hyperliquid.core._native import native_core
from datahose.hyperliquid.core._ruststate import RustFollower
from datahose.hyperliquid.core.envelope import Envelope
from datahose.hyperliquid.core.follow import MAX_BUFFER, ClientState, Diverged, Follower, SnapshotRef, Unreadable, now
from datahose.hyperliquid.core.l2 import Notice, Trade
from datahose.hyperliquid.core.l4 import (
    ChecksumMismatch,
    CoinState,
    DecodeError,
    Decoder,
    FrameHeader,
    Keyframe,
    UnknownVersion,
    frame_header_of,
)
from datahose.hyperliquid.core.l4book import L4Book, _RustL4Book

log = logging.getLogger("datahose.hyperliquid.core")

Event = dict[str, Any]


@dataclass(frozen=True, slots=True)
class L4Block:
    """One block's events (spec/l4.md section 4), in the node's order."""

    block: int
    time: str
    sent: int
    received: float  # time.time() when the frame arrived
    changed: frozenset[str]  # markets whose book changed
    diffs: list[Event] = field(default_factory=list)  # book diffs
    statuses: list[Event] = field(default_factory=list)  # order statuses
    trades: dict[str, list[Trade]] = field(default_factory=dict)
    snapshot: bool = False  # books rebuilt from a keyframe: ``changed`` holds every market before and after
    # (market, side, price) of a level an order left without a diff there: a new order with the oid
    # of a resting one takes its place (spec/l4.md section 7.10), here at another side or price
    moved: list[tuple[str, int, str]] = field(default_factory=list)


class L4StreamState(ClientState[L4Block]):
    """Decodes frames into :attr:`books` and blocks of events.

    :meth:`feed` returns the applied block, a keyframe to fetch, a new notice, or None. An
    applied keyframe is an :class:`L4Block` too (``snapshot=True``, no events).

    Every frame depends on the state of every market it carries, so the keyframe must hold the
    parts of all of them: those the connection subscribed to (the server leaves the others out
    of the frames), or every market of a recording.

    ``coins``: the markets wanted (None = all). Events and books of others are left out, as from
    a source that doesn't filter (e.g. a recording of every market); the decoder keeps them.

    ``events``: False leaves :attr:`L4Block.diffs` and :attr:`L4Block.statuses` empty (the books
    and ``changed`` stay the same), for a program that reads only the books: with the Rust
    backend, much faster.
    """

    STREAM = "l4"
    SNAPSHOT = "keyframe"
    LOST = "order statuses and trades"

    def __new__(cls, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER, events: bool = True) -> Self:
        if cls is L4StreamState:
            implementation = _PythonL4StreamState if native_core() is None else _RustL4StreamState
            return cast(Self, object.__new__(implementation))
        return super().__new__(cls)

    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER, events: bool = True) -> None:
        raise NotImplementedError

    @property
    def books(self) -> dict[str, L4Book]:
        raise NotImplementedError

    def book(self, coin: str) -> L4Book | None:
        raise NotImplementedError

    def keyframe(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> list[L4Block]:
        """Result of fetching ``ref``: the keyframe's parts, or None if the fetch failed. Returns
        the keyframe block and the buffered blocks applied after it; empty if still waiting."""
        return list(self.join(ref, kf, received))

    def join(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> Iterator[L4Block]:
        raise NotImplementedError


class _PythonL4StreamState(Follower[tuple[FrameHeader, Envelope], L4Block], L4StreamState):
    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER, events: bool = True) -> None:
        super().__init__(max_buffer)
        self.coins: frozenset[str] | None = frozenset(coins) if coins else None
        self.events = events
        self.decoder: Decoder | None = None
        self._views: dict[str, L4Book] = {}
        self._view_revision: tuple[int, frozenset[str] | None] | None = None

    @property
    def books(self) -> dict[str, L4Book]:
        """Markets with resting orders or trigger orders. Stale while not :attr:`synced`."""
        return self._book_views().copy()

    def book(self, coin: str) -> L4Book | None:
        return self._book_views().get(coin)

    def _book_views(self) -> dict[str, L4Book]:
        decoder = self.decoder
        if decoder is None:
            return self._views
        revision = decoder.books_revision, self.coins
        if revision != self._view_revision:
            views = self._views
            self._views = {
                coin: views[coin] if coin in views else L4Book._view_of(coin, partial(self._market_state, coin))
                for coin, cs in decoder.books().items()
                if not cs.is_empty() and self._wanted(coin)
            }
            self._view_revision = revision
        return self._views

    def _market_state(self, coin: str) -> CoinState | None:
        return self.decoder.book(coin) if self.decoder is not None else None

    def _feed(self, env: Envelope, received: float) -> L4Block | SnapshotRef | Notice | None:
        if self._other_stream(env):  # before anything of it is read
            return None
        if not env.binary:  # keyframe references and notices, as in L2
            return self._text(env)
        try:
            if env.head is None:
                raise DecodeError(env.error)
            head = frame_header_of(env.head)
        except UnknownVersion:
            raise
        except DecodeError as e:
            self._unreadable(e, env.raw)
            return None
        return self._message(head.block, (head, env), received)

    def join(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> Iterator[L4Block]:
        """As :meth:`keyframe`, but each buffered block is applied only when the one before it has
        been taken, so the books are those of the block just taken."""
        if not self._take(ref):
            return iter(())
        if kf is None:
            return iter(self._failed(ref, None))
        try:
            if isinstance(kf, bytes):
                kf = Keyframe.from_document(kf)
            kf.check()  # its version first: one this client doesn't read stops it, whatever else is wrong
            if kf.block != ref.block:
                raise DecodeError(f"block {kf.block}, reference said {ref.block}")
            decoder = kf.decoder()
        except UnknownVersion:
            raise
        except DecodeError as e:
            return iter(self._failed(ref, e))
        before = set(self._book_views())
        self.decoder = decoder
        self._view_revision = None
        self._joined(decoder.block)
        changed = frozenset(before | self._book_views().keys())
        return self._replay(L4Block(decoder.block, kf.time, ref.sent, now(received), changed, snapshot=True))

    def _apply(self, m: tuple[FrameHeader, Envelope], received: float) -> L4Block:
        assert self.decoder is not None
        head, env = m
        assert isinstance(env.raw, bytes)
        try:
            d = self.decoder.decode_frame(head, env.raw, env.body)
        except ChecksumMismatch as e:
            self.mismatches += 1
            log.error("CHECKSUM MISMATCH %s (datahose-hyperliquid %s); resyncing. Please report this line.", e, __version__)
            raise Diverged from e
        except UnknownVersion:
            raise
        except DecodeError as e:
            raise Unreadable(e) from e
        diffs = [e for e in d.diffs or () if self._wanted(_coin(e))]
        changed = frozenset(c for e in diffs if (c := _coin(e)) is not None)
        if self.events:
            statuses = [e for e in d.statuses or () if self._wanted(_coin(e.get("order") if isinstance(e, dict) else None))]
        else:
            diffs, statuses = [], []
        trades = {coin: t for coin, t in (d.trades or {}).items() if t and self._wanted(coin)}
        moved = [m for m in d.moved if self._wanted(m[0])]
        return L4Block(d.block, d.time, head.sent, received, changed, diffs, statuses, trades, moved=moved)

    def _wanted(self, coin: str | None) -> bool:
        return self.coins is None or coin is None or coin in self.coins  # an event sent as text may lack its market


def _coin(e: Any) -> str | None:
    """The market of a book diff or an order; None for an event sent as text without one."""
    c = e.get("coin") if isinstance(e, dict) else None
    return c if isinstance(c, str) else None


class _RustL4StreamState(RustFollower[L4Block, L4Book], L4StreamState):
    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER, events: bool = True) -> None:
        super().__init__(coins, max_buffer, events)

    WRAP = _RustL4Book

    @property
    def books(self) -> dict[str, L4Book]:
        return self._book_views().copy()

    def book(self, coin: str) -> L4Book | None:
        return self._book_views().get(coin)

    def join(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> Iterator[L4Block]:
        if isinstance(kf, Keyframe):
            return self._join_parts(ref, kf, kf.glob, received)
        return self._join_document(ref, kf, received)
