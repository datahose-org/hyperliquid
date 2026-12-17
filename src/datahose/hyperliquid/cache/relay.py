"""One stream of the cache process: what it holds and who it serves (spec/cache.md).

A :class:`Relay` is a :class:`~datahose.hyperliquid.stream.Tap` of one live stream. It keeps

- the **window**: the last block messages, raw, as upstream sent them, in block order and
  without gaps (an upstream gap empties it);
- the **documents**: the snapshots (L4: keyframes) it fetched at upstream's references, each
  kept for at least five minutes, as upstream promises;
- the **programs** (:class:`Session`) connected to it.

PositionMap may come on the connection of L2 or L4 (a
:class:`~datahose.hyperliquid.stream.Combined`): its relay then taps that connection and takes
only its own stream's messages; :func:`read` reads the connection once for both.

A program that joins gets the window's messages from the newest usable document's block on, then
a snapshot reference pointing at the cache process itself (without a usable document: the whole
window, and the reference once one is usable); one that resumes with ``from`` gets the messages
after its block. After that, every upstream message goes to it as it comes.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections import deque
from collections.abc import Callable, Coroutine, Sequence
from dataclasses import dataclass, field
from typing import Any, Final

from datahose.hyperliquid.core import SnapshotRef
from datahose.hyperliquid.core.envelope import Envelope
from datahose.hyperliquid.core.l2 import (
    TYPE_L2,
    Notice,
    ProtocolError,
    Snapshot,
    StreamStatus,
    parse_object,
)
from datahose.hyperliquid.core.l2 import (
    cut_frame as cut_l2_frame,
)
from datahose.hyperliquid.core.l4 import DecodeError
from datahose.hyperliquid.core.posmap import TYPE_POSMAP, cut_frame
from datahose.hyperliquid.live import LiveStream, Stopped
from datahose.hyperliquid.stream import Combined, Stream, usable

log = logging.getLogger("datahose.hyperliquid.cache")

BLOCKS_PER_S: Final[float] = 14.5  # measured 2026-12-04; the window's length in seconds follows from it
WINDOW: Final[int] = 2_000  # block messages kept


def window_text(blocks: int) -> str:
    """How long ``blocks`` blocks are, for help texts: always what BLOCKS_PER_S says."""
    return f"about {round(blocks / BLOCKS_PER_S, -1):.0f} seconds at {BLOCKS_PER_S:g} blocks per second"


DOC_KEEP_S: Final[float] = 300.0  # a document stays fetchable at least this long after its reference
QUEUE: Final[int] = 5_000  # messages waiting for one program beyond the windows it is sent at once; more: it can't keep up
CLOSE_TOO_SLOW: Final[int] = 4008
CLOSE_OVERLOADED: Final[int] = 1013
REFUSED_CHECK_S: Final[float] = 0.25  # how often a refused upstream (HTTP 401) is looked for


@dataclass(frozen=True, slots=True)
class Doc:
    """A snapshot (L4: keyframe) document of block ``ref.block``, as served."""

    ref: SnapshotRef  # upstream's reference: the block, block time and sent time are kept
    body: bytes
    at: float  # time.monotonic() when fetched

    @property
    def block(self) -> int:
        return self.ref.block


@dataclass(frozen=True, slots=True)
class Pending:
    """A document of the cache process's own fetch, not served until tried as a client would
    load it, once its block is in the window."""

    ref: SnapshotRef
    body: bytes  # as it will be served
    content: Any  # as the stream's client loads it


@dataclass(eq=False)
class Session:
    """A program connected to the cache process."""

    host: str  # the address it used (Host header): the references we send point back to it
    secure: bool  # connected over wss://
    coins: frozenset[str] | None  # None: everything the cache process serves
    close: Callable[[int, str], None]  # close its connection with this code and reason
    queue: asyncio.Queue[str | bytes] = field(default_factory=lambda: asyncio.Queue(QUEUE))
    ready: bool = False  # has been given its first messages (joined or resumed)
    acked: int | None = None  # last block it acked
    first_block: float | None = None  # time.monotonic() of the first block message queued for it
    second: bool = False  # the second stream of a connection with two: the first one's relay sends the notices

    def put(self, item: str | bytes, block: bool = False) -> None:
        """Queue a message for the program; ``block``: a block message (it starts the first-ack
        deadline: before one, the program has no block to ack)."""
        if block and self.first_block is None:
            self.first_block = time.monotonic()
        try:
            self.queue.put_nowait(item)
        except asyncio.QueueFull:
            log.warning("a program can't keep up; disconnecting it")
            self.close(CLOSE_TOO_SLOW, "too slow: can't keep up with the stream")


def limit_snapshot(body: bytes, coins: frozenset[str]) -> bytes:
    """An L2 snapshot document with only ``coins``' markets. Upstream's snapshot always has every
    market; a cache process serves only its own, since the others get no updates here and a
    program that loaded them would show stale books."""
    return Snapshot.from_document(body, coins).document()


def cut_message(stream: str, msg: str | bytes, coins: frozenset[str]) -> str | bytes:
    """A block message as a program that asked for ``coins`` gets it (spec/cache.md section 5)."""
    if stream == TYPE_L2 and isinstance(msg, bytes):
        try:
            return cut_l2_frame(msg, coins)
        except ProtocolError:
            return msg  # unreadable as upstream sent it: the program sees it so too, and resyncs
    if stream == TYPE_POSMAP and isinstance(msg, bytes):
        try:
            return cut_frame(msg, coins)
        except DecodeError:
            return msg  # unreadable as upstream sent it: the program sees it so too, and resyncs
    return msg


def recovered_status(stream: str, delayed: str, since: float, now: float) -> str:
    """The ``recovered`` a cache sends its programs when a delay ended with the upstream connection
    that announced it (spec/cache.md section 6): ``sent`` by its own clock, ``delayedS`` the
    delay's last one plus the seconds ``since`` the cache received it (no clock of upstream's
    compared with its own; as Rust's)."""
    head = json.loads(delayed)
    now_ms = int(now * 1000)
    lasted = int(head["delayedS"]) + int(max(0.0, since) + 0.5)
    return json.dumps(
        {"type": "stream_status", "stream": stream, "state": "recovered", "sent": now_ms, "delayedS": lasted}, separators=(",", ":")
    )


class Relay:
    """One live ``stream`` served to any number of programs. ``carrier``: the stream whose
    connection carries it, if not its own (PositionMap on the L2 or L4 connection)."""

    def __init__(
        self,
        stream: LiveStream[Any, Any],
        window: int = WINDOW,
        keep_docs_s: float = DOC_KEEP_S,
        carrier: LiveStream[Any, Any] | None = None,
    ) -> None:
        if window < 1:
            raise ValueError("a window of at least one block")
        self.stream = stream
        self.window = window
        self.carrier = carrier or stream
        self.name: str = stream.STREAM
        self.served: frozenset[str] | None = frozenset(stream.coins) if stream.coins else None  # None: every market
        self.keep_docs_s = keep_docs_s
        self.messages: deque[tuple[int, str | bytes]] = deque(maxlen=window)  # (block, raw message)
        self.docs: dict[int, Doc] = {}  # served: the client loaded them, or they were tried so
        self.pending: dict[int, Pending] = {}  # the cache's own fetches, not yet tried
        self.notices: dict[str, str] = {}  # raw, by id
        self.status: str | None = None  # raw, the newest stream_status of this upstream connection while it says delayed
        self.status_at = 0.0  # when the cache received it (monotonic)
        self.ended: tuple[str, float] | None = None  # a delay the old upstream connection left on, and when: over once blocks come again
        self.sessions: set[Session] = set()
        self.stopped: str | None = None  # why upstream ended for good
        self._announced: set[int] = set()  # documents whose reference has gone to the programs connected
        self._fetching: set[int] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self.carrier.taps.append(self)

    # -- the tap: what upstream sends

    def connected(self, received: float) -> None:
        """A new upstream connection: the window goes on if upstream resumed, else there is a gap. A
        delay announced on the old connection is over unless the new one announces it again."""
        if self.status is not None:
            self.ended = (self.status, self.status_at)
        self.status = None

    def message(self, env: Envelope, received: float) -> None:
        if env.owner(self.carrier.STREAM) not in (None, self.name):
            return  # another stream's: it serves only its own stream's blocks and documents
        if (block := env.block) is not None:
            self._block(block, env.raw)
        elif (ref := env.ref) is not None:
            self._reference(ref)
        elif isinstance(env.raw, str) and env.head is not None:
            self._notice(env.raw, env.head)

    def _held(self, s: Session) -> list[str]:
        """What a program that joins or resumes gets before the messages: every notice (on a
        connection with two streams, the first one's relay sends them), and a delay still on."""
        return [*([] if s.second else self.notices.values()), *([self.status] if self.status else [])]

    def fetched(self, ref: SnapshotRef, content: Any, received: float, stream: Stream[Any, Any]) -> None:
        """The client's own fetch, which it could use (a tap is told so)."""
        if stream is self.stream and content is not None and ref.block not in self.docs:
            self._spawn(self._ingest(ref, content, tried=True))

    # -- upstream → window → programs

    def _block(self, block: int, msg: str | bytes) -> None:
        if self.ended is not None:  # blocks again after the old connection's delay: the programs connected learn it
            delayed, at = self.ended
            recovered = recovered_status(self.name, delayed, time.monotonic() - at, time.time())
            self.ended = None
            for s in self.sessions:
                if s.ready:
                    s.put(recovered)
        if self.messages:
            last = self.messages[-1][0]
            if block <= last:
                return  # a repeat
            if block != last + 1:
                log.warning("gap upstream: block %d after %d; the window starts again", block, last)
                self.messages.clear()
        self.messages.append((block, msg))
        cuts: dict[frozenset[str] | None, str | bytes] = {}
        for s in list(self.sessions):
            if s.ready:
                s.put(self._cut(s, msg, cuts), block=True)
        self._announce()  # a document may only now have its block in the window

    def _reference(self, ref: SnapshotRef) -> None:
        """Upstream announced a snapshot: fetch it now (the stream itself only does while waiting)."""
        if ref.block in self.docs or ref.block in self.pending or ref.block in self._fetching:
            return
        self._fetching.add(ref.block)

        async def fetch() -> None:
            try:
                content = await self.stream.fetch(ref)
            finally:
                self._fetching.discard(ref.block)
            if content is not None:
                await self._ingest(ref, content, tried=False)

        self._spawn(fetch())

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _valid(self, ref: SnapshotRef, content: Any) -> bool:
        if ref.block in self.docs:
            return False
        if self.name == TYPE_L2:
            return True  # clients read the block of an L2 snapshot
        try:
            # The built-in sources already read the keyframe header. Read it here for custom fetch content.
            block = getattr(content, "block", None)
            if block is None:
                raw = content if isinstance(content, bytes) else self.stream.document(content)
                block = self.stream._content(raw).block
        except (ValueError, KeyError, OSError) as e:
            log.error("the %s document of block %d can't be read: %s; not keeping it", self.name, ref.block, e)
            return False
        if block != ref.block:
            log.error("the %s document of block %d says block %d: not keeping it", self.name, ref.block, block)
            return False
        return True

    def _body(self, content: Any) -> bytes:
        """The document as served: an L2 snapshot cut to the markets this cache process serves
        (every market if it serves them all); an L4 keyframe holds only those already."""
        body = content if isinstance(content, bytes) else self.stream.document(content)
        coins = self.stream.coins
        if self.name == TYPE_L2 and coins:
            body = limit_snapshot(body, frozenset(coins))
        return body

    async def _ingest(self, ref: SnapshotRef, content: Any, tried: bool) -> None:
        """Keep a fetched document (the cutting of a big snapshot is done off the event loop):
        ``tried``, the client loaded it, served; else pending until tried (:meth:`_try_pending`)."""
        if self._valid(ref, content):
            try:
                body = await asyncio.to_thread(self._body, content)
            except (ValueError, KeyError, OSError) as e:  # ProtocolError is a ValueError; an unreadable document
                log.error("the %s document of block %d can't be read: %s; not keeping it", self.name, ref.block, e)
                return
            if ref.block in self.docs:
                return  # served already
            if tried:  # the client loaded it: served, in place of a candidate of the cache's own fetch
                self._store(ref, body)
            elif ref.block not in self.pending:
                self.pending[ref.block] = Pending(ref, body, content)
                self._announce()  # tried now if its block is in the window already

    def _add(self, ref: SnapshotRef, content: Any) -> None:
        """:meth:`_ingest` without the thread (for a caller with no event loop), of a document
        taken as usable."""
        if self._valid(ref, content):
            self._store(ref, self._body(content))

    def _store(self, ref: SnapshotRef, body: bytes) -> None:
        self._keep(ref, body)
        self._announce()

    def _keep(self, ref: SnapshotRef, body: bytes) -> None:
        """Serve a document from now on (a candidate of the same block pending goes); the oldest go
        after :attr:`keep_docs_s`, the newest stays."""
        self.pending.pop(ref.block, None)
        self.docs[ref.block] = Doc(ref, body, time.monotonic())
        newest = max(self.docs)
        for block in [b for b, d in self.docs.items() if b != newest and time.monotonic() - d.at > self.keep_docs_s]:
            del self.docs[block]
        self._announced &= self.docs.keys()
        log.info("%s document for block %d: %.1f MB", self.name, ref.block, len(body) / 1e6)

    def _announce(self) -> None:
        """Send every document that has become usable, and wasn't yet, to the programs connected
        (for those waiting: joined without one, or after a gap). A document is usable when its
        block is in the window, which can come after the document has been fetched."""
        self._try_pending()
        for doc in sorted(self.docs.values(), key=lambda d: d.block):
            if doc.block not in self._announced and self._usable(doc):
                self._announced.add(doc.block)
                for s in self.sessions:
                    if s.ready:
                        s.put(self._reference_message(doc, s))

    def _notice(self, msg: str, head: dict[str, Any]) -> None:
        try:
            n = parse_object(head)
        except ProtocolError:
            return
        # passed on every time (the server rate-limits them), newcomers get a delay still on; a status
        # that names another stream of the connection is that stream's relay's
        if isinstance(n, StreamStatus) and n.stream == self.name:
            self.status, self.status_at = (msg if n.state == "delayed" else None), time.monotonic()
            self.ended = None  # the new connection says for itself
            for s in self.sessions:
                if s.ready:
                    s.put(msg)
        elif isinstance(n, Notice):
            fresh = n.id not in self.notices
            self.notices[n.id] = msg
            if fresh:
                for s in self.sessions:
                    if s.ready and not s.second:
                        s.put(msg)

    # -- programs

    def attach(self, s: Session, resume: int | None) -> None:
        """A program connected: resume after block ``resume``, or join from a document."""
        self.sessions.add(s)
        if self.stopped is not None:
            s.close(CLOSE_OVERLOADED, self.stopped)
        elif resume is not None and self._resumable(resume):
            for text in self._held(s):
                s.put(text)
            for block, msg in self.messages:
                if block > resume:
                    s.put(self._cut(s, msg, {}), block=True)
            s.ready = True
        else:
            self._join(s)

    def detach(self, s: Session) -> None:
        self.sessions.discard(s)

    def _resumable(self, block: int) -> bool:
        """The window continues a program at ``block``: it starts at or before the next block. One
        that ends before ``block`` gives it nothing old; it ignores the stream up to ``block``."""
        return bool(self.messages) and self.messages[0][0] <= block + 1

    def _usable(self, doc: Doc) -> bool:
        """A client that buffers the window can use a reference to ``doc``: its buffer starts at
        or before the block after the document's, and isn't empty (spec/l2.md section 5, rule 2)."""
        return bool(self.messages) and self.messages[0][0] <= doc.block + 1 and self.messages[-1][0] >= doc.block

    def _try_pending(self) -> None:
        """Try each pending document, as a client would load it with the window from its block
        on buffered: one it can use is served (from then on, kept as any other), one it can't is
        dropped, one that can't be tried yet (no readable block from its own on) waits. One the
        window has passed can never be used: dropped."""
        for block, p in list(self.pending.items()):
            if self.messages and self.messages[0][0] > block + 1:
                del self.pending[block]
                log.info("the %s document of block %d is older than the window: not kept", self.name, block)
                continue
            tried = usable(self.stream, p.ref, p.content, [m for b, m in self.messages if b >= block])
            if tried is None:
                continue
            del self.pending[block]
            if tried:
                self._keep(p.ref, p.body)  # announced by the caller
            else:
                log.error("the %s document of block %d isn't usable for a client; not keeping it", self.name, block)

    def _join(self, s: Session) -> None:
        """Give ``s`` the window from the newest usable document's block on, then a reference to
        that document. Without one, the whole window: the program buffers it and waits, kept
        alive by the stream, until :meth:`_announce` sends it the first usable document."""
        self._try_pending()
        ready = [d for d in self.docs.values() if self._usable(d)]
        doc = max(ready, key=lambda d: d.block) if ready else None
        for text in self._held(s):
            s.put(text)
        for block, msg in self.messages:
            if doc is None or block >= doc.block:
                s.put(self._cut(s, msg, {}), block=True)
        s.ready = True
        if doc is None:
            log.info("a program joined the %s stream, waiting for a document", self.name)
            return
        s.put(self._reference_message(doc, s))
        self._announced.add(doc.block)
        log.info("a program joined the %s stream at block %d", self.name, doc.block)

    def _reference_message(self, doc: Doc, s: Session) -> str:
        url = f"{'https' if s.secure else 'http'}://{s.host}/documents/{self.name}/{doc.block}"
        r = doc.ref
        ref = {"type": "snapshot_ref", "stream": self.name, "block": r.block, "time": r.time, "sent": r.sent, "url": url}
        return json.dumps(ref, separators=(",", ":"))

    def _cut(self, s: Session, msg: str | bytes, cuts: dict[frozenset[str] | None, str | bytes]) -> str | bytes:
        """``msg`` as ``s`` should get it: L2 messages and PositionMap frames with only its markets,
        or without its own choice those the cache process serves (``cuts``: the cuts of this one
        message made so far, by set of markets, so programs with the same set share one); L4
        frames as they are (their markets are the cache process's, spec/cache.md)."""
        coins = self.served if s.coins is None else s.coins
        if coins is None:
            return msg
        if coins not in cuts:
            cuts[coins] = cut_message(self.name, msg, coins)
        return cuts[coins]

    # -- upstream gone

    def stop(self, why: str) -> None:
        """Upstream is gone for good: tell the programs, and turn new ones away the same way."""
        self.stopped = f"the {self.name} stream has ended upstream: {why}"
        log.error("%s", self.stopped)
        for s in list(self.sessions):
            s.close(CLOSE_OVERLOADED, self.stopped)

    # -- documents

    def document(self, block: int) -> Doc | None:
        return self.docs.get(block)


async def read(source: LiveStream[Any, Any] | Combined, relays: Sequence[Relay]) -> None:
    """Read upstream ``source`` (one connection, its ``relays`` tapping it) until it ends for
    good (or this task is cancelled). An upstream that refuses the token (HTTP 401) is for good
    here too: the programs can't be served, and only the operator can fix the token."""
    carrier = source.main if isinstance(source, Combined) else source
    assert isinstance(carrier, LiveStream)

    async def blocks() -> None:
        try:
            async for _ in source.blocks():
                pass
        except Stopped as e:  # UnknownVersion included
            for r in relays:
                r.stop(str(e))

    reader = asyncio.create_task(blocks())
    try:
        while not reader.done():
            await asyncio.wait({reader}, timeout=REFUSED_CHECK_S)
            if carrier.refused and not reader.done():
                why = (
                    "the server refused the token (HTTP 401): check DATAHOSE_TOKEN"
                    if carrier.has_token
                    else "this stream needs a token (HTTP 401): set DATAHOSE_TOKEN"
                )
                for r in relays:
                    r.stop(why)
                break
    finally:
        reader.cancel()
        for r in relays:
            for t in list(r._tasks):
                t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reader
