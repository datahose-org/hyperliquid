"""Archive sink: records a source into hourly archive files (spec/archive.md section 3).

    stream = L4Stream(coins=["BTC", "ETH"])
    with Recorder(stream, Path("archive")):
        async for block in stream.blocks():   # the source must be read for anything to arrive
            ...

Any source records: the live stream, a cache process, a replay, or a
:class:`~datahose.hyperliquid.stream.Combined` of two. The files hold the messages as they
arrived (a replay's as recorded): the source's markets (``coins``) go into the header, for the
readers to keep, but the messages aren't cut down to them (an L4 frame can't be). The
recorder is one of the source's :attr:`~datahose.hyperliquid.stream.Stream.taps`: it writes
every new connection, message and fetched snapshot the source receives. At the stream's first snapshot
reference after each full hour it starts a new file that plays back on its own: the recent
block messages from that reference's block on, the reference, and its document, which it
fetches itself (:meth:`~datahose.hyperliquid.stream.Stream.fetch`).

A :class:`~datahose.hyperliquid.stream.Combined` source (L2 or L4 with PositionMap) is recorded
into two series of files, one per stream: each gets its stream's messages and documents and
the connection's notices and new connections.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from pathlib import Path
from types import TracebackType
from typing import Any, BinaryIO, Final

from datahose.hyperliquid.core import SnapshotRef
from datahose.hyperliquid.core.archive import ArchiveWriter, file_name
from datahose.hyperliquid.core.envelope import Envelope
from datahose.hyperliquid.core.follow import shown_reference
from datahose.hyperliquid.core.l2 import ProtocolError
from datahose.hyperliquid.core.l4 import DecodeError
from datahose.hyperliquid.stream import Combined, Stream, takes, usable

log = logging.getLogger("datahose.hyperliquid.record")

RECENT: Final[int] = 2_000  # block messages kept for the start of the next file (see cache.relay.window_text)
FLUSH_EVERY_S: Final[float] = 60.0  # a file being written is readable up to its last flush
HOUR: Final[int] = 3600


class Recorder:
    """Writes what ``source`` receives into archive files in ``out``: one series of files per
    stream (a :class:`~datahose.hyperliquid.stream.Combined` source gives two, each with its own
    stream's messages and the connection's). Use it as a context manager (or call
    :meth:`close`), so the last files are complete. :attr:`files`: every file, oldest first."""

    def __init__(self, source: Stream[Any, Any] | Combined, out: Path) -> None:
        lanes = source.streams if isinstance(source, Combined) else (source,)
        self.connection = lanes[0]  # the stream whose taps see the connection
        self.out = out
        self.files: list[Path] = []
        self._tracks = {lane.STREAM: _Track(lane, out, self.files) for lane in lanes}
        out.mkdir(parents=True, exist_ok=True)
        self.connection.taps.append(self)

    # -- the tap

    def connected(self, received: float) -> None:
        for t in self._tracks.values():
            t.connected(received)

    def message(self, env: Envelope, received: float) -> None:
        owner = env.owner(self.connection.STREAM)  # None: a notice, the connection's
        names = list(self._tracks)
        for name, t in self._tracks.items():
            if takes(owner, name, names):
                t.message(env, received)

    def fetched(self, ref: SnapshotRef, content: Any, received: float, stream: Stream[Any, Any]) -> None:
        self._tracks[stream.STREAM].fetched(ref, content, received)

    # --

    def close(self) -> None:
        for t in self._tracks.values():
            t.close()
        if self in self.connection.taps:
            self.connection.taps.remove(self)

    def __enter__(self) -> Recorder:
        return self

    def __exit__(self, *exc: type[BaseException] | BaseException | TracebackType | None) -> None:
        self.close()


class _Track:
    """The files of one stream: a new one at its first snapshot reference after each full hour."""

    def __init__(self, stream: Stream[Any, Any], out: Path, files: list[Path]) -> None:
        self.stream = stream
        self.out = out
        self.files = files
        self._writer: ArchiveWriter | None = None
        self._coins: list[str] | None = None  # the markets in the current file's header
        self._hour = -1
        self._flushed = 0.0
        self._recent: deque[tuple[int, str | bytes, float]] = deque(maxlen=RECENT)  # (block, message, received)
        self._fetches: set[asyncio.Task[None]] = set()

    def connected(self, received: float) -> None:
        self._current(received).connected(received)

    def message(self, env: Envelope, received: float) -> None:
        own = env.owner(self.stream.STREAM) == self.stream.STREAM  # else recorded, but never a file's start
        msg, ref, block = env.raw, env.ref if own else None, env.block if own else None
        # a later hour only: a clock set back doesn't start a file named before this one
        if ref is not None and self._writer is not None and int(received // HOUR) > self._hour:
            self._writer.message(msg, received)  # the old file ends with it
            self._start(received, ref)
        self._current(received).message(msg, received)
        if block is not None:
            self._recent.append((block, msg, received))
        if received - self._flushed >= FLUSH_EVERY_S:
            self._flushed = received
            self._current(received).flush()

    def fetched(self, ref: SnapshotRef, content: Any, received: float) -> None:
        doc = None if content is None else self._document(ref, content)
        if doc is None:  # the client can't use it either: it takes it as a failed fetch
            self._current(received).failed(ref.block, received)
        else:
            self._current(received).document(ref.block, doc, received)

    def _document(self, ref: SnapshotRef, content: Any) -> bytes | None:
        """The fetched content as the file's document; None (logged) if it can't be read."""
        try:
            return self.stream.document(content)
        except (ProtocolError, DecodeError) as e:
            log.warning("unreadable document %s (%s)", shown_reference(ref.url), e)
            return None

    def _current(self, received: float) -> ArchiveWriter:
        if self._writer is not None and self._coins != self.stream.coins:
            # a replay reached a file of other markets (spec/archive.md section 5): its records
            # go under their own header, not under the markets of the file before
            self._writer.close()
            self._writer = None
            self._recent.clear()  # the old markets' blocks: never the new file's
        if self._writer is None:
            self._open(received)
        assert self._writer is not None
        return self._writer

    def _open(self, received: float) -> None:
        path, f = _create(self.out / file_name(self.stream.STREAM, received), int(received))
        self._coins = self.stream.coins
        self._writer = ArchiveWriter(f, self.stream.STREAM, self._coins, received)
        self._hour = int(received // HOUR)
        self.files.append(path)
        log.info("recording into %s", path)

    def _start(self, received: float, ref: SnapshotRef) -> None:
        """A new file at reference ``ref``: the block messages from its block on, the reference
        (written by the caller), then its document once fetched."""
        assert self._writer is not None
        self._writer.close()
        self._open(received)
        writer = self._writer
        assert writer is not None
        for block, msg, at in self._recent:
            if block >= ref.block:  # its own block too: without a later one yet, the reference is still usable
                writer.message(msg, at)

        async def fetch() -> None:
            content = await self.stream.fetch(ref)
            # the client's own fetches reach fetched() only if it could use them; this one is tried the same
            # way (one that can't be tried yet is written: playback tries a file's document itself)
            tried = usable(self.stream, ref, content, [m for b, m, _ in self._recent if b >= ref.block])
            doc = None if content is None or tried is False else self._document(ref, content)
            if writer is self._writer and doc is not None:  # a failure leaves nothing to play back
                writer.file_document(ref.block, doc, self.stream.clock())

        task = asyncio.get_running_loop().create_task(fetch())
        self._fetches.add(task)
        task.add_done_callback(self._fetches.discard)

    def close(self) -> None:
        for t in self._fetches:
            t.cancel()
        if self._writer is not None:
            self._writer.close()
            self._writer = None


def _create(path: Path, start: int) -> tuple[Path, BinaryIO]:
    """A new file, never one that exists (another recorder's, or this one's restarted within the
    hour): ``path``, else the name with the start second, else with the next free second, which
    keeps the files in the order they were started (spec/archive.md section 1)."""
    try:
        return path, path.open("xb")
    except FileExistsError:
        pass
    while True:
        other = path.with_name(path.name.replace(".dharc.zst", f"-{start}.dharc.zst"))
        try:
            return other, other.open("xb")
        except FileExistsError:
            start += 1
