"""PositionMap wire format, as a client receives it (spec/posmap.md section 7).

Server → client: one binary WebSocket message per block, a JSON header line and the sections
of the markets whose positions changed in it::

    {"type":"posmap","v":2,"block":N,"time":"...","sent":<ms>}\\n<section><section>..

and ``snapshot_ref`` text messages whose ``url`` points to a keyframe document. A section
lists positions' values after the block, so frames apply on any keyframe of an earlier block;
:class:`Positions` is the whole client state.
"""

from __future__ import annotations

import json
import struct
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Final

from datahose.hyperliquid.core.l2 import check_index
from datahose.hyperliquid.core.wire import (
    ChecksumMismatch,
    DecodeError,
    FrameHeader,
    Reader,
    check_version,
    field,
    h32,
    header_line,
    unzstd,
)

VERSION: Final[int] = 2
READS: Final[tuple[int, ...]] = (VERSION,)  # versions read (spec/l4.md section 6)
TYPE_POSMAP: Final[str] = "posmap"
TYPE_KEYFRAME: Final[str] = "posmap_keyframe"
SIZE_UNIT: Final[int] = 10**8  # s8: units of 10⁻⁸ of the base asset
COST_UNIT: Final[int] = 10**6  # e: units of 10⁻⁶ of the collateral
_M32: Final[int] = 0xFFFFFFFF

Entry = tuple[bytes, int, int]  # (address, s8, e)


def item(addr: bytes, s8: int, e: int) -> bytes:
    """The 36 bytes a position's checksum hashes (section 4)."""
    return addr + struct.pack("<qQ", s8, e)


def position_hash(addr: bytes, s8: int, e: int) -> int:
    return h32(item(addr, s8, e))


@dataclass(frozen=True, slots=True)
class Section:
    """One market's positions in a frame or a keyframe part, and its checksum after them."""

    market: str
    entries: list[Entry]  # by address; in a frame s8 = 0 means closed
    checksum: int


def read_section(r: Reader) -> Section:
    """Raises :class:`DecodeError` for what the format rules out, as the Rust decoder does:
    addresses out of order or twice, a closed position with a cost basis (spec/posmap.md
    section 7.2)."""
    market = r.str()
    entries: list[Entry] = []
    for _ in range(r.uv()):
        addr = r.take(20)
        s8 = r.sv()
        e = r.uv()
        if entries and entries[-1][0] >= addr:
            raise DecodeError("position addresses out of order")
        if s8 == 0 and e != 0:
            raise DecodeError("closed position has a cost basis")
        entries.append((addr, s8, e))
    return Section(market, entries, struct.unpack(">I", r.take(4))[0])


def read_sections(body: bytes | memoryview) -> list[Section]:
    r = Reader(body)
    out: list[Section] = []
    while not r.empty():
        section = read_section(r)
        if out and out[-1].market >= section.market:  # code point order: the bytes' UTF-8 order
            raise DecodeError("position markets out of order")
        out.append(section)
    return out


class Positions:
    """Every position of the markets loaded so far: market → address → (s8, e), and each
    market's checksum."""

    __slots__ = ("markets", "sums")

    def __init__(self) -> None:
        self.markets: dict[str, dict[bytes, tuple[int, int]]] = {}
        self.sums: dict[str, int] = {}

    def apply(self, s: Section) -> None:
        """A frame's section (section 7.3). Raises :class:`ChecksumMismatch`."""
        held = self.markets.setdefault(s.market, {})
        total = self.sums.get(s.market, 0)
        for addr, s8, e in s.entries:
            old = held.pop(addr, None)
            if old is not None:
                total -= position_hash(addr, *old)
            if s8 != 0:
                held[addr] = (s8, e)
                total += position_hash(addr, s8, e)
        self.sums[s.market] = total = total & _M32
        if not held:
            del self.markets[s.market]
        if total != s.checksum:
            raise ChecksumMismatch(f"{s.market}: checksum {total:#010x}, server {s.checksum:#010x}")

    def load(self, s: Section) -> None:
        """A keyframe part: the market's positions, replacing any it had."""
        if any(s8 == 0 for _, s8, _ in s.entries):
            raise DecodeError(f"{s.market}: keyframe position of size 0")
        self.markets.pop(s.market, None)
        self.sums.pop(s.market, None)
        self.apply(s)


# ---- frames, keyframe documents -------------------------------------------------------------


def frame_header(msg: bytes) -> tuple[FrameHeader, int]:
    """Header of a frame and the offset of its sections. Raises :class:`UnknownVersion` for a
    version this client doesn't know, :class:`DecodeError` for anything unreadable."""
    head, body = header_line(msg, "frame")
    return frame_header_of(head), body


def frame_header_of(head: dict[str, Any]) -> FrameHeader:
    """As :func:`frame_header`, for a header line read already (an
    :class:`~.envelope.Envelope`'s ``head``)."""
    if head.get("type") != TYPE_POSMAP:
        raise DecodeError("not a posmap frame")
    check_version(head, READS)
    return FrameHeader(field(head, "block", int), field(head, "time", str), field(head, "sent", int), head["v"])


def decode_frame(msg: bytes) -> tuple[FrameHeader, list[Section]]:
    """A whole frame, every section read before any is applied."""
    head, body = frame_header(msg)
    return head, read_sections(memoryview(msg)[body:])


def cut_frame(msg: bytes, coins: frozenset[str]) -> bytes:
    """A frame with only the sections of ``coins``' markets, its header line and their bytes
    unchanged (the frame itself if it has no others): what a server sends a client that asked
    for those markets."""
    _, body = frame_header(msg)
    r = Reader(memoryview(msg)[body:])
    keep, cut = [], False
    while not r.empty():
        start = r.pos
        if read_section(r).market in coins:
            keep.append(bytes(r.data[start : r.pos]))
        else:
            cut = True
    return msg[:body] + b"".join(keep) if cut else msg


def keyframe_header(doc: bytes) -> tuple[dict[str, Any], int]:
    """Header of a keyframe document and the offset of its body."""
    head, body = header_line(doc, "keyframe document")
    if head.get("type") != TYPE_KEYFRAME:
        raise DecodeError("not a posmap keyframe document")
    check_version(head, READS)
    if head.get("enc") != "zstd":
        raise DecodeError(f"unknown keyframe encoding {head.get('enc')!r}")
    field(head, "block", int)
    field(head, "time", str)
    check_index(head.get("idx"), DecodeError)
    return head, body


def keyframe_ranges(head: dict[str, Any], coins: Iterable[str] | None = None) -> list[tuple[str, int, int]]:
    """Body byte ranges ``[start, end)`` of the parts of the markets in ``coins`` (None = all),
    with their names, in document order. A market without a part has no positions."""
    want = None if coins is None else set(coins)
    return [(name, a, b) for name, a, b in head["idx"] if want is None or name in want]


@dataclass(frozen=True, slots=True)
class Keyframe:
    """The market parts of a keyframe document a client loads, still compressed (section 2)."""

    block: int
    time: str
    markets: tuple[tuple[str, bytes], ...]  # (market, part)
    v: int = VERSION  # the document's encoding version, kept when it is written again

    @staticmethod
    def header(doc: bytes) -> tuple[dict[str, Any], int]:
        return keyframe_header(doc)

    @staticmethod
    def ranges(head: dict[str, Any], coins: Iterable[str] | None = None) -> list[tuple[str, int, int]]:
        return keyframe_ranges(head, coins)

    @classmethod
    def from_parts(cls, head: dict[str, Any], parts: list[tuple[str, bytes]]) -> Keyframe:
        """``parts``: the named bodies of :func:`keyframe_ranges`, in that order."""
        return cls(head["block"], head["time"], tuple(parts), head["v"])

    @classmethod
    def from_document(cls, doc: bytes, coins: Iterable[str] | None = None) -> Keyframe:
        """From a whole keyframe document."""
        head, body = keyframe_header(doc)
        return cls.from_parts(head, [(name, doc[body + a : body + b]) for name, a, b in keyframe_ranges(head, coins)])

    def document(self) -> bytes:
        """A keyframe document holding just these parts (what an archive stores)."""
        idx, at = [], 0
        for name, part in self.markets:
            idx.append([name, at, at + len(part)])
            at += len(part)
        head = {"type": TYPE_KEYFRAME, "block": self.block, "time": self.time, "v": self.v, "enc": "zstd", "idx": idx}
        return json.dumps(head, separators=(",", ":")).encode() + b"\n" + b"".join(part for _, part in self.markets)

    def check(self) -> None:
        """What loading these parts takes, however they came (a document, ranges, made by hand):
        a version this client reads (:class:`UnknownVersion`), every part named, each market once
        (:class:`DecodeError`). All parts, before any are left out as unwanted."""
        check_version({"v": self.v}, READS)
        names = [name for name, _ in self.markets]
        if not all(names) or len(set(names)) != len(names):
            raise DecodeError("a part without a name, or a market with two parts")

    def positions(self, coins: Iterable[str] | None = None) -> Positions:
        """The positions after :attr:`block` of the markets in ``coins`` (None = all), every
        part's checksum verified."""
        self.check()
        want = None if coins is None else set(coins)
        p = Positions()
        for name, part in self.markets:
            if want is not None and name not in want:
                continue
            r = Reader(unzstd(part))
            s = read_section(r)
            if s.market != name or not r.empty():
                raise DecodeError(f"keyframe part of {name} holds more or other than its section")
            try:
                p.load(s)
            except ChecksumMismatch as e:
                raise DecodeError(f"keyframe {e}") from None  # an unusable keyframe, not a diverged client
        return p
