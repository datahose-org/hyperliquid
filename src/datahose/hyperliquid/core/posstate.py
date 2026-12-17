"""Client rules of the PositionMap stream (spec/posmap.md section 5), without I/O.

:class:`PMStreamState` is the PositionMap counterpart of :class:`~.l4state.L4StreamState`, on
the same rules (:class:`~.follow.Follower`). A source feeds it stream messages; when
:meth:`PMStreamState.feed` returns a :class:`~.follow.SnapshotRef`, the source fetches the parts
of the keyframe it needs (:class:`~.posmap.Keyframe`) and hands them to
:meth:`PMStreamState.keyframe`.

A frame or keyframe of an encoding version this client doesn't know raises
:class:`~.l4.UnknownVersion`: resyncing won't help, the client must be updated.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import Self, cast

from datahose.hyperliquid import __version__
from datahose.hyperliquid.core._native import native_core
from datahose.hyperliquid.core._ruststate import RustFollower
from datahose.hyperliquid.core.envelope import Envelope
from datahose.hyperliquid.core.follow import MAX_BUFFER, ClientState, Diverged, Follower, SnapshotRef, Unreadable, now
from datahose.hyperliquid.core.l2 import Notice
from datahose.hyperliquid.core.posbook import MarketPositions, Position, _RustMarketPositions, address
from datahose.hyperliquid.core.posmap import Keyframe, Positions, frame_header_of, read_sections
from datahose.hyperliquid.core.wire import ChecksumMismatch, DecodeError, FrameHeader, UnknownVersion

log = logging.getLogger("datahose.hyperliquid.core")


@dataclass(frozen=True, slots=True)
class PMBlock:
    """One block's position changes: every position that changed, with its new values."""

    block: int
    time: str
    sent: int
    received: float  # time.time() when the frame arrived
    changed: frozenset[str]  # markets whose positions changed
    changes: dict[str, list[Position]] = field(default_factory=dict)  # by market, by account; s8 = 0: closed
    snapshot: bool = False  # positions loaded from a keyframe: ``changed`` holds every market before and after


class PMStreamState(ClientState[PMBlock]):
    """Decodes frames into :attr:`books` (every market's positions) and blocks of changes.

    :meth:`feed` returns the applied block, a keyframe to fetch, a new notice, or None. A loaded
    keyframe is a :class:`PMBlock` too (``snapshot=True``, no changes).

    ``coins``: the markets wanted (None = all). Sections of others are skipped (a frame depends
    only on the positions of the markets it carries), so the keyframe needs only their parts.
    """

    STREAM = "posmap"
    SNAPSHOT = "keyframe"
    LOST = "single position changes"

    def __new__(cls, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> Self:
        if cls is PMStreamState:
            implementation = _PythonPMStreamState if native_core() is None else _RustPMStreamState
            return cast(Self, object.__new__(implementation))
        return super().__new__(cls)

    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> None:
        raise NotImplementedError

    @property
    def books(self) -> dict[str, MarketPositions]:
        raise NotImplementedError

    def market(self, coin: str) -> MarketPositions | None:
        raise NotImplementedError

    def account(self, account: str) -> dict[str, Position]:
        raise NotImplementedError

    def keyframe(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> list[PMBlock]:
        """Result of fetching ``ref``: the keyframe's parts, or None if the fetch failed. Returns
        the keyframe block and the buffered blocks applied after it; empty if still waiting."""
        return list(self.join(ref, kf, received))

    def join(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> Iterator[PMBlock]:
        raise NotImplementedError


class _PythonPMStreamState(Follower[tuple[FrameHeader, Envelope], PMBlock], PMStreamState):
    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> None:
        super().__init__(max_buffer)
        self.coins: frozenset[str] | None = frozenset(coins) if coins else None
        self.positions: Positions | None = None
        self._books: dict[str, MarketPositions] | None = None  # built on first use after a change

    @property
    def books(self) -> dict[str, MarketPositions]:
        """Markets with open positions, by name. Stale while not :attr:`synced`. Kept until the
        next block or keyframe changes them, so calling it often costs little."""
        p = self.positions
        if p is None:
            return {}
        if self._books is None:
            self._books = {m: MarketPositions(m, p) for m in sorted(p.markets)}
        return dict(self._books)

    def market(self, coin: str) -> MarketPositions | None:
        p = self.positions
        return None if p is None or coin not in p.markets else MarketPositions(coin, p)

    def account(self, account: str) -> dict[str, Position]:
        """Every open position of ``account`` (0x address, any case), by market name."""
        addr, p = address(account), self.positions
        if addr is None or p is None:
            return {}
        hex_ = "0x" + addr.hex()
        out = {m: Position(m, hex_, *v) for m, held in p.markets.items() if (v := held.get(addr)) is not None}
        return dict(sorted(out.items()))

    def _feed(self, env: Envelope, received: float) -> PMBlock | SnapshotRef | Notice | None:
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

    def join(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> Iterator[PMBlock]:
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
            positions = kf.positions(self.coins)
        except UnknownVersion:
            raise
        except DecodeError as e:
            return iter(self._failed(ref, e))
        before = set(self.books)
        if self.positions is None:
            self.positions = positions
        else:  # in place: views handed out before stay current
            self.positions.markets, self.positions.sums = positions.markets, positions.sums
        self._books = None
        self._joined(kf.block)
        changed = frozenset(before | self.books.keys())
        return self._replay(PMBlock(kf.block, kf.time, ref.sent, now(received), changed, snapshot=True))

    def _apply(self, m: tuple[FrameHeader, Envelope], received: float) -> PMBlock:
        assert self.positions is not None
        head, env = m
        assert isinstance(env.raw, bytes)
        try:
            sections = read_sections(memoryview(env.raw)[env.body :])
            sections = [s for s in sections if self._wanted(s.market)]
            if sections:
                self._books = None  # markets may open or empty
            for s in sections:
                self.positions.apply(s)
        except ChecksumMismatch as e:
            self.mismatches += 1
            log.error("CHECKSUM MISMATCH %s (datahose-hyperliquid %s); resyncing. Please report this line.", e, __version__)
            raise Diverged from e
        except UnknownVersion:
            raise
        except DecodeError as e:
            raise Unreadable(e) from e
        changes = {s.market: [Position(s.market, "0x" + a.hex(), s8, e) for a, s8, e in s.entries] for s in sections}
        return PMBlock(head.block, head.time, head.sent, received, frozenset(changes), changes)

    def _wanted(self, coin: str) -> bool:
        return self.coins is None or coin in self.coins


class _RustPMStreamState(RustFollower[PMBlock, MarketPositions], PMStreamState):
    def __init__(self, coins: Iterable[str] | None = None, max_buffer: int = MAX_BUFFER) -> None:
        super().__init__(coins, max_buffer)

    WRAP = _RustMarketPositions

    @property
    def books(self) -> dict[str, MarketPositions]:
        return self._book_views().copy()

    def market(self, coin: str) -> MarketPositions | None:
        return self._book_views().get(coin)

    def account(self, account: str) -> dict[str, Position]:
        return self._state.account(account)

    def join(self, ref: SnapshotRef, kf: Keyframe | bytes | None, received: float | None = None) -> Iterator[PMBlock]:
        if isinstance(kf, Keyframe):
            return self._join_parts(ref, kf, None, received)
        return self._join_document(ref, kf, received)
