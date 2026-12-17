"""What a stream message is, read once for everybody who handles it, without I/O.

A connection's messages are JSON text (snapshot references, notices, stream statuses) or binary
frames (L2, L4, PositionMap) whose first line is a JSON header. :func:`envelope` reads that JSON
once. Everybody who handles the message (the client state of each stream the
connection carries, a recorder, a cache process) takes from the :class:`Envelope` what it needs
to route it: its type, the stream it belongs to, its block, a snapshot reference. They decode
the rest of the payload only if they need it (``l2.parse_object``, ``l4.frame_header_of``,
``posmap.frame_header_of``).

The envelope checks only what routing needs. Whether a message is valid, and of a version this
client reads, is for the stream's decoder to say.

A message is a stream's own when :meth:`Envelope.owner` names that stream. Its :attr:`~Envelope.block`
and :attr:`~Envelope.ref` are only those of a well-formed block message or reference, so a
stream's own block message is ``owner(s) == s`` with a block, its own reference the same with a
``ref``: the one rule the cache process, the recorder and a replay go by (spec/posmap.md
section 1).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from datahose.hyperliquid.core._native import NativeEnvelope, native_core
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_NOTICE, TYPE_SNAPSHOT_REF, TYPE_STREAM_STATUS
from datahose.hyperliquid.core.l4 import TYPE_L4
from datahose.hyperliquid.core.posmap import TYPE_POSMAP


@dataclass(frozen=True, slots=True)
class SnapshotRef:
    """A snapshot (L4: keyframe) to fetch from ``url``, then pass to the follower's loader."""

    block: int
    time: str
    sent: int
    url: str


@dataclass(frozen=True, slots=True, init=False)
class Envelope:
    """A message as it arrived (``raw``) and its JSON: the text's object, or a frame's header
    line (its encoded block starts at ``body``). ``head`` None: no readable JSON (``error`` says why)."""

    raw: str | bytes
    _head: dict[str, Any] | None = field(repr=False, compare=False)
    body: int = 0
    error: str = ""
    _native: NativeEnvelope | None = field(default=None, repr=False, compare=False)
    _head_loaded: bool = field(default=True, repr=False, compare=False)

    def __init__(
        self,
        raw: str | bytes,
        head: dict[str, Any] | None,
        body: int = 0,
        error: str = "",
        *,
        _native: NativeEnvelope | None = None,
    ) -> None:
        object.__setattr__(self, "raw", raw)
        object.__setattr__(self, "_head", head)
        object.__setattr__(self, "body", body)
        object.__setattr__(self, "error", error)
        object.__setattr__(self, "_native", _native)
        object.__setattr__(self, "_head_loaded", _native is None)

    @property
    def head(self) -> dict[str, Any] | None:
        if not self._head_loaded and self._native is not None:
            object.__setattr__(self, "_head", self._native.head())
            object.__setattr__(self, "_head_loaded", True)
        return self._head

    @property
    def binary(self) -> bool:
        return isinstance(self.raw, bytes)

    @property
    def type(self) -> str | None:
        """``type``: ``l2``, ``snapshot_ref``, ``notice``, ``stream_status`` or a frame's
        ``l4``, ``posmap``; None if it has none (or isn't readable)."""
        if self._native is not None:
            return self._native.kind
        t = self.head.get("type") if self.head is not None else None
        return t if isinstance(t, str) else None

    def owner(self, main: str) -> str | None:
        """Which stream of a connection it is of: a frame by its ``type``, a snapshot
        reference or stream status by its ``stream``; None for a notice, which is the
        connection's. Anything else, unreadable included: ``main``, the connection's first stream."""
        if self._native is not None:
            return self._native.owner(main)
        kind = self.type
        if self.binary:
            return kind if kind is not None else main
        if kind == TYPE_NOTICE:
            return None
        stream = self.head.get("stream") if self.head is not None else None
        if kind in (TYPE_SNAPSHOT_REF, TYPE_STREAM_STATUS) and isinstance(stream, str):
            return stream
        return main

    @property
    def block(self) -> int | None:
        """The block of a block message (an L2, L4 or PositionMap frame); None for what isn't one, a
        binary frame of no stream's ``type`` included."""
        if self._native is not None:
            return self._native.block
        if self.head is None or not self.binary or self.type not in (TYPE_L2, TYPE_L4, TYPE_POSMAP):
            return None
        b = self.head.get("block")
        return b if type(b) is int else None

    @property
    def ref(self) -> SnapshotRef | None:
        """The reference of a snapshot reference with every field it needs, ``stream`` included;
        None otherwise."""
        if self._native is not None:
            return self._native.reference()
        h = self.head
        if self.binary or h is None or self.type != TYPE_SNAPSHOT_REF:
            return None
        block, time, sent, url = h.get("block"), h.get("time"), h.get("sent"), h.get("url")
        if not isinstance(h.get("stream"), str):
            return None
        if type(block) is not int or not isinstance(time, str) or type(sent) is not int or not isinstance(url, str):
            return None
        return SnapshotRef(block, time, sent, url)


def envelope(raw: str | bytes) -> Envelope:
    """Read a message's JSON: all of a text, the header line of a binary frame."""
    if (native := native_core()) is not None:
        parsed = native.Envelope(raw)
        return Envelope(raw, None, parsed.body, parsed.error, _native=parsed)
    if isinstance(raw, bytes):
        nl = raw.find(b"\n")
        if nl < 0:
            return Envelope(raw, None, error="frame without header line")
        head, error = _object(raw[:nl], "frame header")
        return Envelope(raw, head, nl + 1, error)
    head, error = _object(raw, "message")
    return Envelope(raw, head, error=error)


def _object(text: str | bytes, what: str) -> tuple[dict[str, Any] | None, str]:
    try:
        m = json.loads(text)
    except ValueError as e:
        return None, f"{what} not JSON: {e}"
    if not isinstance(m, dict):
        return None, f"{what} must be a JSON object"
    return m, ""
