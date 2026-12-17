"""Replay source: archive files played back as books and blocks (spec/archive.md section 4).

    stream = open_replay(["l4-2026-12-01T05.dharc.zst"], coins=["BTC"], speed=10)
    async for block in stream.blocks():
        stream.books["BTC"].orders(SIDE_BID)

The records go through the same client rules as live ones, so a replay gives the books and
blocks the recording client had, with their recorded times. A :class:`ReplayStream` is the
transport; :class:`L2Replay`, :class:`L4Replay` and :class:`PMReplay` add their kind of stream
(:mod:`~datahose.hyperliquid.stream`). :func:`open_replay` picks the one the files hold.
"""

from __future__ import annotations

import asyncio
import heapq
import logging
import time
from collections.abc import AsyncGenerator, Collection, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any, cast

from datahose.hyperliquid.core import Block, SnapshotRef, StreamState
from datahose.hyperliquid.core.archive import (
    K_BINARY,
    K_CONNECTED,
    K_DOCUMENT,
    K_FAILED,
    K_FILE_DOCUMENT,
    K_TEXT,
    ArchiveError,
    Header,
    NoHeader,
    Record,
    read_archive,
)
from datahose.hyperliquid.core.envelope import Envelope, envelope
from datahose.hyperliquid.core.l2 import Notice, ProtocolError, UnknownVersion
from datahose.hyperliquid.core.l4 import DecodeError
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState
from datahose.hyperliquid.core.posstate import PMBlock, PMStreamState
from datahose.hyperliquid.stream import B, L2Kind, L4Kind, PMKind, S, Stream

log = logging.getLogger("datahose.hyperliquid.replay")
KINDS_PLAYED = (K_TEXT, K_BINARY, K_DOCUMENT, K_CONNECTED, K_FAILED, K_FILE_DOCUMENT)  # the others are skipped


class ReplayStream(Stream[S, B]):
    """Plays back archive files of one stream, one after the other.

    ``speed``: 1 = at the recorded pace, 10 = ten times faster, 0 = as fast as possible. What
    comes before playback is first in sync (every stream's, on a Combined) plays at once.
    ``coins``: only these markets (None = those the recording asked for, as live: each file's
    own, so a file of other markets has its books too)."""

    TRANSPORT = "replay"

    def __init__(self, paths: Iterable[str | Path], coins: Iterable[str] | None = None, speed: float = 1.0) -> None:
        self.paths = [Path(p) for p in paths]
        if not self.paths:
            raise ValueError("no archive files given")
        path, head = first_header(self.paths)
        if head.stream != self.STREAM:
            raise ArchiveError(f"{path} holds the {head.stream} stream, not {self.STREAM}")
        self._recorded = coins is None  # the markets follow each file's header
        super().__init__(head.coins if coins is None else coins)
        self.speed = speed
        self._played = False  # a block given: playback has been in sync (a snapshot the checksums reject gives none)
        self.damaged: list[str] = []  # files played back only up to damage or a cut-off record, with why
        self._now = 0.0  # the time of the record being played
        self._tapped: tuple[int | None, str | bytes | None] = (None, None)  # the last block and reference the taps saw
        self._wanted: dict[int, list[asyncio.Future[Any]]] = {}  # fetches waiting for a document, by reference block
        self._playing = False
        self._turn = False  # give the event loop a turn after this record: a tap's fetch starts, or goes on

    async def fetch(self, ref: SnapshotRef) -> Any:
        if not self._playing:
            return None
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._wanted.setdefault(ref.block, []).append(future)
        return await future

    def clock(self) -> float:
        return self._now

    def _combine(self, rider: Stream[Any, Any]) -> None:
        """Each replay reads its own files (:meth:`_play` merges them); the notices are the
        connection's, kept once, as live: logged by the first series to play one, and all of them
        in :attr:`Combined.notices` though one series' files end before the other's."""
        rider.state.notices = self.state.notices

    async def _play(self, lanes: Sequence[Stream[Any, Any]]) -> AsyncGenerator[Any]:
        """Every record of every lane's files, merged in the order they were received (a lane's
        own in file order: by the latest time of the lane so far, so that the repeats at the start
        of an hour's file, or a clock set back, keep their place; at equal times, the first lane's
        first), each through its lane's client rules, paced by that time."""
        replays = [cast(ReplayStream[Any, Any], lane) for lane in lanes]  # all of this transport (Combined)
        self.connected_at = time.time()
        for lane in replays:
            lane.state.connected()  # a replay starts like a new connection, also when played again
            lane._played = False
            lane.damaged = []
            lane._tapped = (None, None)
            lane._playing = True
        # (the time of the record that first brought every lane in sync at once, when it was
        # played): the lead-in before it plays at once, what follows at the recorded pace from it
        clock: tuple[float, float] | None = None
        records = heapq.merge(*(lane._records() for lane in replays), key=lambda x: x[0])
        try:
            for i, (at, lane, r, path, start) in enumerate(records):
                await self._pace(clock, at, i)
                if start is not None:
                    lane._start(*start)
                self.bytes_received += len(r.data) if r.kind in (K_TEXT, K_BINARY) else 0
                for x in replays:
                    x._now = r.received
                blocks = lane._step(r, path, self)
                if clock is None and all(x.state.synced for x in replays):
                    clock = (at, time.monotonic())
                for block in blocks:
                    yield block
                if lane._turn:
                    lane._turn = False
                    await asyncio.sleep(0)
        finally:
            for lane in replays:  # what playback never reached can't be had
                lane._playing = False
                for futures in lane._wanted.values():
                    for future in futures:
                        if not future.done():
                            future.set_result(None)
                lane._wanted.clear()

    def _records(
        self,
    ) -> Iterator[tuple[float, ReplayStream[S, B], Record, Path, tuple[bool, Collection[str] | None] | None]]:
        """This replay's records, file after file, each with the latest ``received`` so far (it
        never goes back, so lanes merge by it). A file of other markets (or recorded on
        another kind of connection) starts again, as a new connection; a damaged file gives
        what comes before the damage (in :attr:`damaged`), then the next file goes on. The
        first record of a file comes with what :meth:`_start` does before it is played (not
        when it is read: the other lane's records before it come first); a file without records
        (of a kind played) changes nothing."""
        last: Header | None = None  # of the last file that gave a record
        at = float("-inf")
        for path in self.paths:
            with path.open("rb") as f:
                try:
                    head, records = read_archive(f)
                except NoHeader as e:  # nothing in it to play: the next file goes on
                    log.warning("%s: %s; skipped", path, e)
                    self.damaged.append(f"{path.name}: {e}")
                    continue
                if head.stream != self.STREAM:
                    raise ArchiveError(f"{path} holds the {head.stream} stream, not {self.STREAM}")
                again = last is not None and not head.same_markets(last)  # other markets: the books of the last file don't go on
                start: tuple[bool, Collection[str] | None] | None = (again, head.coins)
                try:
                    for r in records:
                        if r.kind not in KINDS_PLAYED:
                            continue
                        if start is not None and again:
                            log.info("%s was recorded for other markets: starting again from its first reference", path)
                        at = max(at, r.received)
                        last = head
                        yield at, self, r, path, start
                        start = None
                except ArchiveError as e:
                    log.warning("%s: %s; played back what came before", path, e)
                    self.damaged.append(f"{path.name}: {e}")

    def _start(self, again: bool, coins: Collection[str] | None) -> None:
        """A file's first record is about to be played: start again (``again``: a file of other
        markets), and follow the file's ``coins``."""
        if again:
            self.state.connected()
            self._played = False
            self._tapped = (None, None)  # a new connection: its blocks reach the taps even where they overlap the file before
        if self._recorded:  # also the first file's again: a replay played again starts there
            self._markets(coins)

    def _markets(self, coins: Collection[str] | None) -> None:
        """Follow these markets (only while waiting: a file of other markets starts again)."""
        self.coins = list(coins) if coins else None
        self.state.coins = frozenset(coins) if coins else None

    def _step(self, r: Record, path: Path, conn: ReplayStream[Any, Any]) -> Iterable[B]:
        """One record through the client rules: the blocks it gives, each buffered block applied
        once the one before it has been taken. ``conn``: the stream whose taps see the records
        as a live connection would give them (on a Combined, the first one: the other's files
        repeat the connection's notices and new connections, which it doesn't pass on)."""
        own = self is conn
        if r.kind in (K_DOCUMENT, K_FILE_DOCUMENT) and r.reference in self._wanted:
            self._deliver(r, path)
        if r.kind == K_CONNECTED:
            self._tapped = (None, None)  # a new connection may send earlier blocks again (a cache process's window)
            if own:
                for tap in conn.taps:
                    tap.connected(r.received)
            self.state.connected(resume=True)  # a resumed connection continues; otherwise the next block is a gap
        elif r.kind in (K_TEXT, K_BINARY):
            env = envelope(r.message())  # read once, for the taps and the client state
            if (own or env.owner(conn.STREAM) == self.STREAM) and self._fresh(env):
                for tap in conn.taps:
                    tap.message(env, r.received)
                self._turn = self._turn or (env.ref is not None and bool(conn.taps))  # a tap may fetch it (a recorder)
            got = self.state.feed(env, r.received)
            if got is not None and not isinstance(got, (SnapshotRef, Notice)):
                self._played = True
                return [got]
        elif (r.kind in (K_DOCUMENT, K_FAILED) or (r.kind == K_FILE_DOCUMENT and not self._played)) and (
            ref := self.state.take(r.reference)
        ) is not None:
            # the client's fetch of that reference ended (before playback was ever in sync, also
            # the recorder's): a document to load, or none; one the client can't use isn't even read
            if r.kind == K_FILE_DOCUMENT:
                blocks = self._try(ref, r, path, conn)
            else:
                content = None if r.kind == K_FAILED else self._read(r.document, path)
                blocks = self._load_for(conn.taps, ref, content, r.received, r.received)  # the taps get what the client got
            self._played = self._played or self.state.synced  # joined: its first block is the snapshot's
            return blocks
        return []

    def _fresh(self, env: Envelope) -> bool:
        """Not a copy a file starts with (the blocks from the reference's on, and the reference,
        spec/archive.md section 3): within one connection, a block message after the last one
        the taps saw, or a reference other than the last one with no new block since (a server
        sends a reference again, after new blocks)."""
        block, ref = self._tapped
        if env.owner(self.STREAM) != self.STREAM:
            return True  # another stream's: never a copy of this one's, nor taken for its block
        if (b := env.block) is not None:
            if block is not None and b <= block:
                return False
            self._tapped = (b, None)
        elif env.ref is not None:
            if env.raw == ref:
                return False
            self._tapped = (block, env.raw)
        return True

    def _deliver(self, r: Record, path: Path) -> None:
        """A document for a reference a :meth:`fetch` waits for."""
        try:
            content = self._read(r.document, path)
        except UnknownVersion as e:
            log.warning("%s: document not usable (%s)", path, e)
            content = None
        for future in self._wanted.pop(r.reference):
            if not future.done():
                future.set_result(content)
        self._turn = True

    def _try(self, ref: SnapshotRef, r: Record, path: Path, conn: ReplayStream[Any, Any]) -> Iterable[B]:
        """Load a document for the file, which the client never had: one that doesn't bring
        playback in sync (a version this client can't read, unusable, or a checksum disagrees,
        also in a buffered block applied after it) is as if it weren't there, so it can't stop
        playback or drop a later reference. Tried on a copy first: the blocks are then given
        one at a time, each with its own books. One that is used, the taps get as a fetch of
        the client's: a recording of the replay starts from it too."""
        real, self.state = self.state, self.state._fork_for_replay()
        try:
            content = self._read(r.document, path)
            for _ in self._load(ref, content, r.received):
                pass
            works = self.state.synced
        except UnknownVersion as e:
            log.warning("%s: document for the file not used (%s)", path, e)
            works = False
        finally:
            self.state = real
        if not works:
            return []
        for tap in conn.taps:
            tap.fetched(ref, content, r.received, self)
        return self._load(ref, content, r.received)

    async def _pace(self, clock: tuple[float, float] | None, received: float, i: int) -> None:
        """Wait until the record received at ``received`` is due, at :attr:`speed` times the
        recorded pace from ``clock``; before it (not yet in sync) or at speed 0, at once, but
        letting other tasks run now and then."""
        if self.speed > 0 and clock is not None:
            wait = clock[1] + (received - clock[0]) / self.speed - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
                return
        if i % 64 == 0:
            await asyncio.sleep(0)  # as fast as possible, but let other tasks run

    def _read(self, doc: bytes, path: Path) -> Any:
        """A document's content; None (logged) if it can't be read, as for a failed fetch."""
        try:
            return self._content(doc)
        except UnknownVersion:
            raise
        except (DecodeError, ProtocolError) as e:  # L4 / PositionMap, L2
            log.warning("%s: unreadable document (%s)", path, e)
            return None


class L2Replay(L2Kind, ReplayStream[StreamState, Block]):
    """L2 archive files played back."""


class L4Replay(L4Kind, ReplayStream[L4StreamState, L4Block]):
    """L4 archive files played back. ``events`` as for
    :class:`~datahose.hyperliquid.live.L4Stream`."""

    def __init__(self, paths: Iterable[str | Path], coins: Iterable[str] | None = None, speed: float = 1.0, events: bool = True) -> None:
        self.events = events
        super().__init__(paths, coins, speed)


class PMReplay(PMKind, ReplayStream[PMStreamState, PMBlock]):
    """PositionMap archive files played back."""


Replay = L2Replay | L4Replay | PMReplay
KINDS: dict[str, type[Replay]] = {L2Kind.STREAM: L2Replay, L4Kind.STREAM: L4Replay, PMKind.STREAM: PMReplay}


def open_replay(paths: Sequence[str | Path], coins: Iterable[str] | None = None, speed: float = 1.0, events: bool = True) -> Replay:
    """The replay of these files, for the stream the first one holds. ``events``: L4 only, as
    for :class:`L4Replay`."""
    if not paths:
        raise ValueError("no archive files given")
    path, head = first_header([Path(p) for p in paths])
    if head.stream not in KINDS:
        raise ArchiveError(f"{path}: unknown stream {head.stream!r}")
    if head.stream == L4Kind.STREAM:
        return L4Replay(paths, coins, speed, events)
    return KINDS[head.stream](paths, coins, speed)


def first_header(paths: Sequence[Path]) -> tuple[Path, Header]:
    """The first file of ``paths`` with a header, and its header: files without one (empty, cut
    off) are skipped in playback too."""
    for path in paths:
        try:
            return path, read_header(path)
        except NoHeader:
            continue
    raise ArchiveError(f"no archive file with a header among {', '.join(p.name for p in paths)}")


def read_header(path: Path) -> Header:
    """The header of an archive file: its stream and markets."""
    with path.open("rb") as f:
        return read_archive(f)[0]
