"""Header lines of L4 frames and keyframe documents: readable without any decoder state
(spec/l4.md section 2)."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Final

from datahose.hyperliquid.core import l2
from datahose.hyperliquid.core.wire import DecodeError, FrameHeader, check_version, field, header_line

VERSION: Final[int] = 6
# versions read, the newest last. During a switch a stream mixes the last two (spec/l4.md section 6)
READS: Final[tuple[int, ...]] = (VERSION,)
TYPE_L4: Final[str] = "l4"
TYPE_KEYFRAME: Final[str] = "l4_keyframe"


def frame_header(msg: bytes) -> tuple[FrameHeader, int]:
    """Header of a frame and the offset of its encoded block. Raises :class:`UnknownVersion`
    for a version this client doesn't know, :class:`DecodeError` for anything unreadable."""
    head, body = header_line(msg, "frame")
    return frame_header_of(head), body


def frame_header_of(head: dict[str, Any]) -> FrameHeader:
    """As :func:`frame_header`, for a header line read already (an
    :class:`~.envelope.Envelope`'s ``head``)."""
    if head.get("type") != TYPE_L4:
        raise DecodeError("not an l4 frame")
    check_version(head, READS)
    return FrameHeader(field(head, "block", int), field(head, "time", str), field(head, "sent", int), head["v"])


def keyframe_header(doc: bytes) -> tuple[dict[str, Any], int]:
    """Header of a keyframe document and the offset of its body."""
    head, body = header_line(doc, "keyframe document")
    if head.get("type") != TYPE_KEYFRAME:
        raise DecodeError("not a keyframe document")
    check_version(head, READS)  # the same document in every version read
    if head.get("enc") != "zstd":
        raise DecodeError(f"unknown keyframe encoding {head.get('enc')!r}")
    field(head, "block", int)
    field(head, "time", str)
    if not _is_range(head.get("global")):
        raise DecodeError("keyframe header without its global part's byte range")
    l2.check_index(head.get("idx"), DecodeError)
    return head, body


def _is_range(r: Any) -> bool:
    return isinstance(r, list) and len(r) == 2 and all(type(x) is int for x in r) and 0 <= r[0] <= r[1]


def keyframe_ranges(head: dict[str, Any], coins: Iterable[str] | None = None) -> list[tuple[str, int, int]]:
    """Body byte ranges ``[start, end)`` a client needs, with their names: the global part
    (named ``""``), then the parts of the markets in ``coins`` (None = all), in document order."""
    want = None if coins is None else set(coins)
    g = head["global"]
    return [("", g[0], g[1])] + [(name, a, b) for name, a, b in head["idx"] if want is None or name in want]
