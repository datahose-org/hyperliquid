"""Client-state adapter for the optional Rust extension."""

from __future__ import annotations

import copy
from collections.abc import Callable, Iterable, Iterator
from typing import Any, Generic, Self, TypeVar

from datahose.hyperliquid.core._native import NativeState, native_core
from datahose.hyperliquid.core.envelope import Envelope, SnapshotRef
from datahose.hyperliquid.core.follow import ClientState, now
from datahose.hyperliquid.core.l2 import Notice, StreamStatus

B = TypeVar("B")
V = TypeVar("V")


class RustFollower(ClientState[B], Generic[B, V]):
    _rust_backend = True
    WRAP: Callable[[Any], V]

    def __init__(self, coins: Iterable[str] | None, max_buffer: int, events: bool = True) -> None:
        native = native_core()
        assert native is not None
        self._new_envelope = native.Envelope
        self._state: NativeState[B] = native.State(self.STREAM, max_buffer, events)
        self.coins = frozenset(coins) if coins else None
        self.notices = {}
        self.status = None
        self._fetching: SnapshotRef | None = None
        self._fetch_revision = -1
        self._views: dict[str, V] = {}
        self._books_revision = -1
        self._settings: frozenset[str] | None = None

    @property
    def fetching(self) -> SnapshotRef | None:
        revision = self._state.fetch_revision
        if revision != self._fetch_revision:
            self._fetching = self._state.fetching
            self._fetch_revision = revision
        return self._fetching

    @property
    def buffered(self) -> list[int]:
        return self._state.buffered

    @property
    def block(self) -> int | None:
        return self._state.block

    @property
    def received(self) -> int | None:
        return self._state.received

    @property
    def synced(self) -> bool:
        return self._state.synced

    @property
    def gaps(self) -> int:
        return self._state.gaps

    @property
    def snapshots(self) -> int:
        return self._state.snapshots

    @property
    def failed_snapshots(self) -> int:
        return self._state.failed_snapshots

    @property
    def errors(self) -> int:
        return self._state.errors

    @property
    def mismatches(self) -> int:
        return self._state.mismatches

    @property
    def unknown(self) -> int:
        return self._state.unknown

    @property
    def missed(self) -> int:
        return self._state.missed

    @property
    def last_missed(self) -> tuple[int, int] | None:
        return self._state.last_missed

    def connected(self, resume: bool = False) -> None:
        self._state.connected(resume)
        self.status = None

    def _configure(self) -> None:
        if self.coins != self._settings:
            self._state.configure(self.coins)
            self._settings = self.coins

    def feed(self, msg: str | bytes | Envelope, received: float | None = None) -> B | SnapshotRef | Notice | None:
        self._configure()
        if isinstance(msg, Envelope):
            parsed = msg._native if msg._native is not None else self._new_envelope(msg.raw)
        else:
            parsed = self._new_envelope(msg)
        result = self._state.feed(parsed, now(received))
        if isinstance(result, Notice):
            return self._notice(result)
        if isinstance(result, StreamStatus):
            self._stream_status(result)
            return None
        if isinstance(result, SnapshotRef):
            self._fetching = result
            self._fetch_revision = self._state.fetch_revision
        return result

    def take(self, block: int) -> SnapshotRef | None:
        if self._state.take(block) is not None:
            return self.fetching
        return None

    def _join_document(self, ref: SnapshotRef, content: Any, received: float | None) -> Iterator[B]:
        self._configure()
        raw = getattr(content, "raw", content)  # a whole document a live fetch checked (stream._KeyframeDocument)
        return self._state.begin_join(ref, raw, now(received))

    def _join_parts(self, ref: SnapshotRef, parts: Any, global_part: bytes | None, received: float | None) -> Iterator[B]:
        """Join on parts handed over as an object (a Snapshot or keyframe), its values as they
        are: the Rust state judges them as a document (what it can't take as given too)."""
        self._configure()
        return self._state.begin_join_parts(ref, (parts.block, parts.time, parts.v), global_part, parts.markets, now(received))

    def _book_views(self) -> dict[str, V]:
        self._configure()
        revision = self._state.books_revision
        if revision != self._books_revision:
            current = self._views
            self._views = {name: current[name] if name in current else self.WRAP(view) for name, view in self._state.books().items()}
            self._books_revision = revision
        return self._views

    def _fork_for_replay(self) -> Self:
        trial = copy.copy(self)
        trial._state = self._state.fork()
        trial.notices = dict(self.notices)
        trial._views = {}
        trial._books_revision = -1
        return trial
