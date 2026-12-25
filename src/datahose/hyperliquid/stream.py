"""What every source of a stream has in common: the stream's client state, its books, and
how its snapshots are loaded, kept apart from where the messages come from.

A source class is a kind of stream × a transport, each from its own side:

- kind (this module): :class:`L2Kind` (price levels), :class:`L4Kind` (orders) or
  :class:`PMKind` (positions);
- transport: :class:`~datahose.hyperliquid.live.LiveStream` (the Datahose servers) or
  :class:`~datahose.hyperliquid.replay.ReplayStream` (archive files).

    L2Stream = L2Kind + LiveStream        L2Replay = L2Kind + ReplayStream
    L4Stream = L4Kind + LiveStream        L4Replay = L4Kind + ReplayStream
    PMStream = PMKind + LiveStream      PMReplay = PMKind + ReplayStream

All of them give :meth:`Stream.blocks`, :attr:`Stream.books` and :attr:`Stream.notices`.
A :class:`Tap` added to :attr:`Stream.taps` (a recorder, a cache process) sees what the source
receives, as it receives it, whatever the transport.

:class:`Combined` reads two streams of one transport together: L2 or L4 with PositionMap, on one
connection live, or two archives merged in the order they were received.
"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Generic, Protocol, TypeVar

from datahose.hyperliquid.core import Block, Book, SnapshotRef, StreamState
from datahose.hyperliquid.core._native import native_core
from datahose.hyperliquid.core.envelope import Envelope
from datahose.hyperliquid.core.follow import ClientState
from datahose.hyperliquid.core.l2 import Notice, Snapshot, Stopped, StreamStatus
from datahose.hyperliquid.core.l4 import DecodeError, Keyframe
from datahose.hyperliquid.core.l4book import L4Book
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState
from datahose.hyperliquid.core.posbook import MarketPositions, Position
from datahose.hyperliquid.core.posmap import Keyframe as PMKeyframe
from datahose.hyperliquid.core.posstate import PMBlock, PMStreamState

S = TypeVar("S", bound=ClientState[Any])  # the stream's client state
B = TypeVar("B")  # the stream's applied block


class Tap(Protocol):
    """Sees everything a source receives, as it receives it: every new connection, every message
    (read once, as an :class:`~datahose.hyperliquid.core.envelope.Envelope`), and every fetch of
    a snapshot (L4, PositionMap: keyframe) the client makes. ``received``: when, as time.time()
    gives it (a replay: as recorded). A tap is called while the source reads: it must be quick."""

    def connected(self, received: float) -> None: ...

    def message(self, env: Envelope, received: float) -> None: ...

    def fetched(self, ref: SnapshotRef, content: Any, received: float, stream: Stream[Any, Any]) -> None:
        """A fetch of ``stream`` ended and the client loaded what it got: its content (as
        :meth:`Stream.document` takes it), or None if the fetch failed or the client couldn't use
        the content (a failed fetch for it too). ``stream``: the one of a connection with two
        that fetched."""


class Stream(Generic[S, B]):
    """One stream's blocks and books, from any transport."""

    STREAM: str  # its name: l2, l4 or posmap
    BLOCK: type[Any]  # the stream's applied block
    TRANSPORT: str  # where the messages come from: "live" or "replay"

    def __init__(self, coins: Iterable[str] | None = None) -> None:
        coins = None if coins is None else list(coins)
        self.coins = coins or None  # empty = all markets
        self.state: S = self._rules(self.coins)
        self.connected_at = 0.0  # time.time() of the current connection; earlier blocks are the replayed backlog
        self.reconnects = 0
        self.bytes_received = 0
        self.taps: list[Tap] = []  # see what the source receives; on a Combined, the first stream's see both
        self._reading = False  # a blocks() reads it (_claimed)
        self._combined = False  # part of a Combined

    def blocks(self) -> AsyncGenerator[B]:
        """Every block in order, a snapshot (L4: keyframe) block first; the books are current
        after each one. Of a stream in a :class:`Combined`: ValueError, read the Combined's."""
        return _claimed([self], self._play([self]), alone=True)

    @property
    def books(self) -> Mapping[str, Any]:
        """Every market's book after the last block; stale while the stream resyncs."""
        raise NotImplementedError

    @property
    def notices(self) -> dict[str, Notice]:
        """Notices from Datahose so far, by id, oldest first (each one is also logged once)."""
        return self.state.notices

    @property
    def status(self) -> StreamStatus | None:
        """The newest ``stream_status`` of this connection (``delayed``: no data for ``delayed_s`` seconds,
        the connection stays up and the data catches up; ``recovered``); None: none, data flows."""
        return self.state.status

    # -- what the transport defines

    async def fetch(self, ref: SnapshotRef) -> Any:
        """The content of the snapshot (keyframe) ``ref`` names, as :meth:`document` takes it;
        None if it can't be had. Live: downloaded (only the subscribed markets' parts of a
        keyframe). A replay: the document the archive holds for ``ref``, once playback reaches
        it (None if it ends without one)."""
        raise NotImplementedError

    def clock(self) -> float:
        """Now, as the stream's ``received`` times count it: time.time() live, the time of the
        record being played in a replay."""
        raise NotImplementedError

    def steady(self) -> float:
        """Now, on a clock that setting the machine's clock doesn't move: live, time.time() when
        the program started plus the monotonic time since; a replay: :meth:`clock`. For measuring
        how late blocks come (the proxy's stall rule, spec/proxy.md section 4)."""
        return self.clock()

    def _play(self, lanes: Sequence[Stream[Any, Any]]) -> AsyncGenerator[Any]:
        """The blocks of ``lanes`` (this stream first, then the one :class:`Combined` adds), each
        lane's from its own state, in the order the transport delivers them."""
        raise NotImplementedError

    def _combine(self, rider: Stream[Any, Any]) -> None:
        """Make ready to carry ``rider`` too (:class:`Combined`); ValueError if it can't."""
        raise ValueError(f"{type(self).__name__} can't be combined with another stream")

    # -- what the kind of stream defines

    def _rules(self, coins: list[str] | None) -> S:
        raise NotImplementedError

    def _load(self, ref: SnapshotRef, content: Any, received: float | None = None) -> Iterator[B]:
        """Load a snapshot's content (None: the fetch failed); the blocks it gives, each buffered
        block applied only when the one before it has been taken."""
        raise NotImplementedError

    def _content(self, doc: bytes) -> Any:
        """A snapshot document's bytes as the content :meth:`_load` takes."""
        raise NotImplementedError

    def _load_for(self, taps: Iterable[Tap], ref: SnapshotRef, content: Any, received: float | None, tapped: float) -> Iterator[B]:
        """:meth:`_load` the content, then tell ``taps`` (as of ``tapped``) what the client got:
        the content, or None if the client couldn't use it (the join didn't install it: a failed
        fetch, or a checksum it disagrees with), so a recording holds a failed fetch where the
        client had one. A version it doesn't read stops it: the taps see the content, then it
        raises."""
        try:
            blocks = self._load(ref, content, received)
        except Stopped:
            for tap in taps:
                tap.fetched(ref, content, tapped, self)
            raise
        usable = content is not None and self.state.synced  # joined: in sync at the snapshot's block
        for tap in taps:
            tap.fetched(ref, content if usable else None, tapped, self)
        return blocks

    def document(self, content: Any) -> bytes:
        """Fetched content as a document's bytes, as an archive holds it. Raises ``ProtocolError``
        (L2) or ``DecodeError`` if it can't be read."""
        raise NotImplementedError


class L2Kind:
    """The L2 stream: every price level of every market (spec/l2.md). Snapshot content is a
    complete snapshot document or its selected parts."""

    STREAM = "l2"
    BLOCK: type[Any] = Block
    state: StreamState

    @property
    def books(self) -> dict[str, Book]:
        return self.state.books

    def _rules(self, coins: list[str] | None) -> StreamState:
        return StreamState(coins)

    def _load(
        self, ref: SnapshotRef, content: Snapshot | _KeyframeDocument | bytes | None, received: float | None = None
    ) -> Iterator[Block]:
        return self.state.join(ref, content.raw if isinstance(content, _KeyframeDocument) else content, received)

    def _content(self, doc: bytes) -> Snapshot | _KeyframeDocument:
        if self.state._rust_backend:
            return _KeyframeDocument.from_document(self.STREAM, doc)
        return Snapshot.from_document(doc)

    def document(self, content: Snapshot | _KeyframeDocument | bytes) -> bytes:
        if isinstance(content, _KeyframeDocument):
            return content.raw
        if isinstance(content, bytes):
            Snapshot.from_document(content)  # a custom source may supply bytes without checking the header
            return content
        return content.document()


@dataclass(frozen=True, slots=True)
class _KeyframeDocument:
    """A complete keyframe with its checked header block and original bytes."""

    block: int
    raw: bytes

    @classmethod
    def from_document(cls, stream: str, doc: bytes) -> _KeyframeDocument:
        native = native_core()
        assert native is not None
        block, _, _, offset, ranges = native.keyframe_index(stream, doc)
        if any(offset + end > len(doc) for _, _, end in ranges):
            raise DecodeError("truncated keyframe document")
        return cls(block, doc)


class L4Kind:
    """The L4 stream: every order with its owner, order statuses and trades (spec/l4.md).
    Snapshot content is a complete keyframe or its selected parts."""

    STREAM = "l4"
    BLOCK: type[Any] = L4Block
    state: L4StreamState
    events = True  # see L4StreamState; set before the state is made

    @property
    def books(self) -> dict[str, L4Book]:
        return self.state.books

    def book(self, coin: str) -> L4Book | None:
        return self.state.book(coin)

    def _rules(self, coins: list[str] | None) -> L4StreamState:
        return L4StreamState(coins, events=self.events)

    def _load(
        self, ref: SnapshotRef, content: Keyframe | _KeyframeDocument | bytes | None, received: float | None = None
    ) -> Iterator[L4Block]:
        return self.state.join(ref, content.raw if isinstance(content, _KeyframeDocument) else content, received)

    def _content(self, doc: bytes) -> Keyframe | _KeyframeDocument:
        if self.state._rust_backend:
            return _KeyframeDocument.from_document(self.STREAM, doc)
        return Keyframe.from_document(doc)  # every market in it: each frame may carry any of them

    def document(self, content: Keyframe | _KeyframeDocument | bytes) -> bytes:
        if isinstance(content, _KeyframeDocument):
            return content.raw
        if isinstance(content, bytes):
            self._content(content)  # a custom source may supply bytes without checking the header
            return content
        return content.document()


class PMKind:
    """The PositionMap stream: every account's open perpetual positions (spec/posmap.md).
    Snapshot content is a complete keyframe or its selected parts."""

    STREAM = "posmap"
    BLOCK: type[Any] = PMBlock
    state: PMStreamState

    @property
    def books(self) -> dict[str, MarketPositions]:
        return self.state.books

    def market(self, coin: str) -> MarketPositions | None:
        return self.state.market(coin)

    def account(self, account: str) -> dict[str, Position]:
        return self.state.account(account)

    def _rules(self, coins: list[str] | None) -> PMStreamState:
        return PMStreamState(coins)

    def _load(
        self, ref: SnapshotRef, content: PMKeyframe | _KeyframeDocument | bytes | None, received: float | None = None
    ) -> Iterator[PMBlock]:
        return self.state.join(ref, content.raw if isinstance(content, _KeyframeDocument) else content, received)

    def _content(self, doc: bytes) -> PMKeyframe | _KeyframeDocument:
        if self.state._rust_backend:
            return _KeyframeDocument.from_document(self.STREAM, doc)
        return PMKeyframe.from_document(doc)

    def document(self, content: PMKeyframe | _KeyframeDocument | bytes) -> bytes:
        if isinstance(content, _KeyframeDocument):
            return content.raw
        if isinstance(content, bytes):
            self._content(content)  # a custom source may supply bytes without checking the header
            return content
        return content.document()


WITH_POSMAP = ("l2", "l4")  # the streams PositionMap can share a connection with (spec/posmap.md section 1)


def takes(owner: str | None, name: str, names: Sequence[str]) -> bool:
    """Whether the stream ``name`` of a connection that carries ``names`` (the first: L2 or L4)
    takes a message of ``owner`` (:meth:`~.core.envelope.Envelope.owner`): its own, the
    connection's notices (None), and for the first stream whatever names none of them, a
    reference without ``stream`` included (spec/posmap.md section 1). Live, recorded and
    played back, every stream gets the same messages."""
    return owner is None or owner == name or (name == names[0] and owner not in names)


async def _claimed(lanes: Sequence[Stream[Any, Any]], blocks: AsyncGenerator[Any], alone: bool) -> AsyncGenerator[Any]:
    """``blocks``, reading ``lanes``: theirs from its first block until it ends, as in Rust. Two
    readers of one state would take each other's blocks; a second one raises ValueError, and so
    does a stream's own reader (``alone``) once the stream is in a Combined, also one made before."""
    taken: list[Stream[Any, Any]] = []
    try:
        for lane in lanes:
            if alone and lane._combined:
                raise ValueError(f"the {lane.STREAM} stream is part of a Combined: read the Combined's blocks()")
            if lane._reading:
                raise ValueError(f"the {lane.STREAM} stream's blocks are being read already: read one blocks() at a time")
            lane._reading = True
            taken.append(lane)
        async for block in blocks:
            yield block
    finally:
        try:
            await blocks.aclose()  # the source cleans up while still claimed
        finally:
            for lane in taken:
                lane._reading = False


class Combined:
    """Two streams of one transport read together: ``main`` (L2 or L4) and ``pm`` (PositionMap),
    of the same markets (spec/posmap.md section 1).

        stream = Combined(L2Stream(coins=["BTC"]), PMStream(coins=["BTC"]))   # one connection
        async for block in stream.blocks():       # a Block or a PMBlock, each stream's in order
            stream.main.books["BTC"], stream.pm.account("0x...")

    Live, one connection carries both: ``main``'s address, token and settings (``pm``'s aren't
    used). A replay merges ``main``'s and ``pm``'s archives in the order they were received.
    Read the streams through :meth:`blocks` only, not each one's own."""

    def __init__(self, main: Stream[Any, Any], pm: Stream[Any, Any]) -> None:
        if main.STREAM not in WITH_POSMAP or pm.STREAM != PMKind.STREAM:
            raise ValueError(f"PositionMap comes with {' or '.join(WITH_POSMAP)}: not {pm.STREAM} with {main.STREAM}")
        if main.TRANSPORT != pm.TRANSPORT:
            raise ValueError("both streams must come from the same source (both live, or both replays)")
        if main._combined or pm._combined:  # it takes the connection's settings: of one connection only (Rust: moved in)
            raise ValueError("a stream belongs to one Combined: make new streams for another")
        if main._reading or pm._reading:  # its reader would go on under the other connection's settings
            raise ValueError("a stream being read (blocks()) can't be combined: combine it before reading")
        main._combine(pm)
        main._combined = pm._combined = True
        self.main, self.pm = main, pm
        self.STREAM = f"{main.STREAM},{pm.STREAM}"  # the streams, as ``streams=`` names them

    @property
    def streams(self) -> tuple[Stream[Any, Any], Stream[Any, Any]]:
        return self.main, self.pm

    @property
    def taps(self) -> list[Tap]:
        """What sees both streams: ``main``'s taps (the connection's, live)."""
        return self.main.taps

    def blocks(self) -> AsyncGenerator[Any]:
        """Every block of both streams: each stream's in order, a snapshot (keyframe) block first;
        between the streams, in the order they arrived. :meth:`stream_of` tells whose."""
        return _claimed(self.streams, self.main._play(self.streams), alone=False)

    def stream_of(self, block: Any) -> Stream[Any, Any]:
        """The stream a block of :meth:`blocks` is of."""
        return self.pm if isinstance(block, self.pm.BLOCK) else self.main

    @property
    def notices(self) -> dict[str, Notice]:
        """Notices from Datahose so far: they belong to the connection, not to a stream."""
        return self.main.notices


def usable(source: Any, ref: SnapshotRef, content: Any, after: Iterable[str | bytes]) -> bool | None:
    """Whether a client of ``source``'s stream and markets would use ``content`` as the snapshot
    of ``ref``, the block messages ``after`` (from its block on) buffered: tried on a fresh client
    state, the source's own unchanged. For a fetch the client didn't make (the cache process's, a
    new recording file's), judged as a tap is told for the client's own fetches. A version this
    client doesn't read is unusable too. None: it can't be tried yet (no block from its own on)."""
    if content is None:
        return False
    trial = source._rules(source.coins)
    try:
        trial.connected()
        for msg in after:
            trial.feed(msg)
        head = {"type": "snapshot_ref", "stream": source.STREAM, "block": ref.block, "time": ref.time, "sent": ref.sent, "url": ref.url}
        taken = trial.feed(json.dumps(head))
        if not isinstance(taken, SnapshotRef):
            return None  # no block from its own on yet
        for _ in trial.join(taken, content.raw if isinstance(content, _KeyframeDocument) else content):
            pass
        return bool(trial.synced)
    except Stopped:
        return False
