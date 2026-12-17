"""Stream rules every stream shares (spec/l2.md section 5, which spec/l4.md section 5 applies to
L4), without I/O.

A :class:`Follower` buffers messages by block while waiting, takes a usable snapshot reference
(L4: keyframe reference; one that comes while a fetch runs is kept, for when that fetch brings
no snapshot), and once the snapshot is loaded applies messages in block order. A
gap, an unreadable message or a checksum that disagrees with the server's sends it back to
waiting (resync). Notices are logged once per id, whatever the state.

A reconnect that resumes (the source asked the server for the blocks after :attr:`Follower.block`)
keeps the books: the next block continues them, or is a gap. Blocks lost between losing sync
and the next snapshot are counted (:attr:`Follower.missed`) and logged with their range.

Joining gives the snapshot block, then the buffered blocks, each applied only when the one
before it has been taken: while a consumer holds a block, the books are those after it.

Subclasses parse their stream's messages and keep its books: :class:`~.state.StreamState`
(L2), :class:`~.l4state.L4StreamState` and :class:`~.posstate.PMStreamState`. They take each
message as an :class:`~.envelope.Envelope` (its JSON read once, also for the other stream of a
connection and for a recorder), call :meth:`Follower._message` with each block's message, and
implement :meth:`Follower._apply` to apply one in sync.
"""

from __future__ import annotations

import copy
import logging
import time
from collections import deque
from collections.abc import Iterator
from typing import TYPE_CHECKING, ClassVar, Final, Generic, Self, TypeVar

from datahose.hyperliquid.core import l2, l4, posmap
from datahose.hyperliquid.core.envelope import Envelope, SnapshotRef, envelope
from datahose.hyperliquid.core.l2 import TYPE_SNAPSHOT_REF, Message, Notice, StreamStatus, printable

__all__ = ["MAX_BUFFER", "Diverged", "Follower", "SnapshotRef", "Unreadable"]

log = logging.getLogger("datahose.hyperliquid.core")
notice_log = logging.getLogger("datahose.hyperliquid.notice")  # its own logger, so programs can route notices elsewhere
status_log = logging.getLogger("datahose.hyperliquid.status")  # stream_status messages
_NOTICE_LOG_LEVEL: Final = {"info": logging.INFO, "warning": logging.WARNING, "error": logging.ERROR}

MAX_BUFFER: Final[int] = 10_000  # messages kept while waiting (about 14 minutes of blocks)

M = TypeVar("M")  # a block's message, as buffered
B = TypeVar("B")  # an applied block, as returned


def shown_reference(url: str) -> str:
    """A reference's address for a log: without its query or fragment, where a signature goes
    (as the HTTP fetches log it; Rust's ``shown_reference``)."""
    return url.split("#", 1)[0].split("?", 1)[0]


class Diverged(Exception):
    """A checksum disagreed with ours: the books differ from the server's (already logged)."""


class Unreadable(Exception):
    """A block's message that can't be applied: the books can't be trusted after it."""


def now(received: float | None) -> float:
    return time.time() if received is None else received


def reads(stream: str) -> tuple[int, ...]:
    """The format versions this client reads in ``stream`` (none for a stream it doesn't know)."""
    return {"l2": l2.READS, "l4": l4.READS, "posmap": posmap.READS}.get(stream, ())


class ClientState(Generic[B]):
    """Common client-state interface and handling of notices on a shared connection."""

    _rust_backend: ClassVar[bool] = False
    STREAM: ClassVar[str]  # its name: the references and statuses that name it are its own
    SNAPSHOT: str = "snapshot"
    LOST: str = "trades"
    coins: frozenset[str] | None
    notices: dict[str, Notice]
    status: StreamStatus | None

    if TYPE_CHECKING:

        @property
        def block(self) -> int | None:
            raise NotImplementedError

        @property
        def received(self) -> int | None:
            raise NotImplementedError

        @property
        def synced(self) -> bool:
            raise NotImplementedError

        @property
        def fetching(self) -> SnapshotRef | None:
            raise NotImplementedError

        @property
        def gaps(self) -> int:
            raise NotImplementedError

        @property
        def snapshots(self) -> int:
            raise NotImplementedError

        @property
        def failed_snapshots(self) -> int:
            raise NotImplementedError

        @property
        def errors(self) -> int:
            raise NotImplementedError

        @property
        def mismatches(self) -> int:
            raise NotImplementedError

        @property
        def unknown(self) -> int:
            raise NotImplementedError

        @property
        def missed(self) -> int:
            raise NotImplementedError

        @property
        def last_missed(self) -> tuple[int, int] | None:
            raise NotImplementedError

        @property
        def buffered(self) -> list[int]:
            raise NotImplementedError

    def connected(self, resume: bool = False) -> None:
        raise NotImplementedError

    def feed(self, msg: str | bytes | Envelope, received: float | None = None) -> B | SnapshotRef | Notice | None:
        raise NotImplementedError

    def take(self, block: int) -> SnapshotRef | None:
        raise NotImplementedError

    def _fork_for_replay(self) -> Self:
        raise NotImplementedError

    def _notice(self, n: Notice) -> Notice | None:
        """Log a notice the first time its id arrives; it changes no book, in sync or not."""
        if n.id in self.notices:
            return None  # the server resends notices, e.g. to every new connection
        self.notices[n.id] = n
        level, about = _NOTICE_LOG_LEVEL[n.level], ""
        if n.switch is not None:
            sw = n.switch
            stream = printable(sw.stream)
            if sw.v in reads(sw.stream):  # nothing to do: say so, quietly
                level, about = logging.INFO, f" (this version already reads {stream} version {sw.v})"
            else:
                when = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(sw.at / 1000))
                level = max(level, logging.WARNING)
                about = f" (this version can't read {stream} version {sw.v}, sent from {when} on: update it)"
        notice_log.log(level, "notice from Datahose%s: %s", about, printable(n.text))
        return n

    def _stream_status(self, st: StreamStatus) -> None:
        """Keep the newest status and log it; the connection stays up, the data catches up by itself."""
        self.status = st
        if st.state == "delayed":
            status_log.warning("stream delayed for %d s upstream of Datahose; data will catch up", st.delayed_s)
        elif st.state == "recovered":
            status_log.info("stream flowing again after %d s", st.delayed_s)


class Follower(ClientState[B], Generic[M, B]):
    """The Python client rules for buffering, joining and following blocks."""

    def __init__(self, max_buffer: int = MAX_BUFFER) -> None:
        self.block: int | None = None
        self.received: int | None = None  # highest block received, including blocks still buffered for the ack
        self.synced: bool = False
        self.fetching: SnapshotRef | None = None  # reference awaiting the source's fetch result
        self.gaps: int = 0
        self.snapshots: int = 0
        self.failed_snapshots: int = 0  # after a failed fetch, use the reference kept during it or wait for another
        self.errors: int = 0  # unreadable messages, treated like a gap
        self.mismatches: int = 0  # checksums that disagree with the server's, treated like a gap
        self.unknown: int = 0  # ignored messages of an unknown type
        self.missed: int = 0  # blocks after the last one applied, up to and including the next snapshot
        self.last_missed: tuple[int, int] | None = None  # first and last block of the latest missed range
        self._kept: SnapshotRef | None = None  # latest usable reference received during the current fetch (see _instead)
        self._usable: dict[int, SnapshotRef] = {}  # usable references by block, for matching recorded fetches in take()
        self._lost_after: int | None = None  # last block applied before sync was lost
        self.notices = {}  # keyed by id in arrival order, with each notice logged once
        self.status = None  # newest status of this connection, or None when no status has arrived
        self._buffer: deque[tuple[int, M, float]] = deque(maxlen=max_buffer)

    def _fork_for_replay(self) -> Self:
        return copy.deepcopy(self)

    @property
    def buffered(self) -> list[int]:
        """Blocks of the buffered messages while waiting."""
        return [block for block, _, _ in self._buffer]

    def connected(self, resume: bool = False) -> None:
        """Start a connection and clear the old connection's status.

        With ``resume``, the source asked for blocks after :attr:`block` under spec/l2.md
        section 5, rule 10. An in-sync follower keeps its books across that connection.
        """
        self.status = None
        if not (resume and self.synced):
            self._resync()

    def feed(self, msg: str | bytes | Envelope, received: float | None = None) -> B | SnapshotRef | Notice | None:
        """Return an applied block, a reference to fetch, a new notice or None."""
        return self._feed(msg if isinstance(msg, Envelope) else envelope(msg), now(received))

    def _feed(self, env: Envelope, received: float) -> B | SnapshotRef | Notice | None:
        raise NotImplementedError

    def _apply(self, m: M, received: float) -> B:
        """Apply the message of block :attr:`block` + 1. Raises :class:`Diverged` or :class:`Unreadable`."""
        raise NotImplementedError

    # -- what subclasses call

    def _resync(self) -> None:
        if self.synced and self._lost_after is None:
            self._lost_after = self.block
        self.synced = False
        self.fetching = None
        self._kept = None
        self._usable.clear()  # a late result for one of them mustn't revive an abandoned fetch
        self._buffer.clear()

    def _unreadable(self, e: Exception, msg: str | bytes) -> None:
        self.errors += 1
        log.error("unreadable message (%s), resyncing: %.200r", e, msg)
        self._resync()

    def _other_stream(self, env: Envelope) -> bool:
        """A message of another stream (:meth:`~.envelope.Envelope.owner`): a binary frame whose
        header line names another ``type``, a reference or stream status that names another
        stream, on a connection that carries two or of a stream a newer server adds (spec/posmap.md
        section 1). Ignored like a message of an unknown type, before anything else of it is read
        (its ``v`` is its stream's). A frame without a readable header line, or a reference
        without ``stream``, is left to the stream to judge."""
        owner = env.owner(self.STREAM)
        if owner is None or owner == self.STREAM:
            return False
        self.unknown += 1
        return True

    def _text(self, env: Envelope) -> SnapshotRef | Notice | None:
        """A text message on a stream of frames: a reference, a notice, a stream status (as in
        L2, without a ``v`` to check), or one to ignore."""
        try:
            if env.head is None:
                raise l2.ProtocolError(env.error)
            m = l2.parse_object(env.head)
        except l2.ProtocolError as e:
            self._unreadable(e, env.raw)
            return None
        return self._other(m)

    def _other(self, m: Message | Notice | StreamStatus | None) -> SnapshotRef | Notice | None:
        """A message that isn't a block: a reference, a notice, a stream status, or one to ignore."""
        if isinstance(m, Notice):
            return self._notice(m)
        if isinstance(m, StreamStatus) and m.stream == self.STREAM:
            self._stream_status(m)
            return None
        # unknown, a snapshot (those come over HTTPS), or another stream's reference or status
        if not isinstance(m, Message) or m.type != TYPE_SNAPSHOT_REF or m.stream != self.STREAM:
            self.unknown += 1
            return None
        # usable while waiting if the buffer reaches back to the block after it
        if self.synced or not self._buffer or self._buffer[0][0] > m.block + 1:
            return None
        ref, first = SnapshotRef(m.block, m.time, m.sent, m.url), self._buffer[0][0]
        self._usable = {b: r for b, r in self._usable.items() if b + 1 >= first}
        self._usable[m.block] = ref
        if self.fetching is not None:
            self._kept = ref  # fetched if this fetch brings no snapshot
            return None
        self.fetching = ref
        return ref

    def take(self, block: int) -> SnapshotRef | None:
        """Playing back (spec/archive.md section 4): the client's fetch for the reference of
        ``block`` ended, so it was the one fetched. That reference, if it came while waiting (since
        the last resync) and the buffer still reaches back to it; None (ignore the fetch) otherwise."""
        ref = self._usable.get(block)
        if self.synced or ref is None or not self._buffer or self._buffer[0][0] > block + 1:
            return None
        self.fetching = ref
        return ref

    def _message(self, block: int, m: M, received: float) -> B | None:
        self.received = block if self.received is None else max(self.received, block)
        return self._next(block, m, received)

    def _next(self, block: int, m: M, received: float) -> B | None:
        if not self.synced:
            if self._buffer and block <= self._buffer[-1][0]:
                return None  # repeated block
            if self._buffer and block != self._buffer[-1][0] + 1:
                self._buffer.clear()  # gap in the buffer: start again from this message
            self._buffer.append((block, m, received))
            if self.fetching is not None and self._buffer[0][0] > self.fetching.block + 1:
                self._instead(self.fetching)  # its snapshot can't be used any more (a gap, or the cap)
            return None
        assert self.block is not None
        if block <= self.block:
            return None  # repeated block
        if block != self.block + 1:
            self.gaps += 1
            log.warning("gap: block %d after %d, resyncing", block, self.block)
            self._resync()
            self._buffer.append((block, m, received))
            return None
        try:
            applied = self._apply(m, received)
        except Diverged:
            self._resync()
        except Unreadable as e:
            self._unreadable(e, f"block {block}")
        else:
            self.block = block  # only now: a block that fails never reached the user (missed)
            return applied
        return None

    def _take(self, ref: SnapshotRef) -> bool:
        """The fetched reference is still the one wanted (not after a resync or a reconnect)."""
        if ref != self.fetching:
            return False
        self.fetching = None
        return True

    def _failed(self, ref: SnapshotRef, e: Exception | None) -> list[B]:
        self.failed_snapshots += 1
        self._instead(ref)
        then = "waiting for the next one" if self.fetching is None else f"fetching the one of block {self.fetching.block}"
        shown = shown_reference(ref.url)
        if e is not None:
            log.error("unusable %s %s (%s), %s", self.SNAPSHOT, shown, e, then)
        else:
            log.info("no %s from %s, %s", self.SNAPSHOT, shown, then)
        return []

    def _instead(self, ref: SnapshotRef) -> None:
        """The fetch of ``ref`` ended without a snapshot, or can't be used any more: take the last
        reference that came while it ran, if the buffer still reaches back to it (spec/l2.md
        section 5, rules 2 and 3). The source fetches :attr:`fetching`."""
        self._usable.pop(ref.block, None)
        kept, self._kept = self._kept, None
        self.fetching = kept if kept is not None and self._buffer and self._buffer[0][0] <= kept.block + 1 else None

    def _joined(self, block: int) -> None:
        lost, self._lost_after = self._lost_after, None
        if lost is not None and block > lost:
            self.missed += block - lost
            self.last_missed = (lost + 1, block)
            log.warning(
                "missed blocks %d..%d (%d): their changes are in the %s, their %s are lost",
                lost + 1,
                block,
                block - lost,
                self.SNAPSHOT,
                self.LOST,
            )
        self.block, self.synced, self._kept = block, True, None
        self.snapshots += 1

    def _replay(self, first: B) -> Iterator[B]:
        """After :meth:`_joined`: the snapshot block, then the buffered blocks, each applied when
        the one before it has been taken (so the books are those of the block just taken)."""
        buffered = list(self._buffer)
        self._buffer.clear()
        return self._catch_up(first, buffered)

    def _catch_up(self, first: B, buffered: list[tuple[int, M, float]]) -> Iterator[B]:
        yield first
        for block, m, received in buffered:
            if (b := self._next(block, m, received)) is not None:
                yield b
