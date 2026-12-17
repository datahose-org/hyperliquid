"""What the binary streams (L4, PositionMap) share: decode errors, the byte reader, hashes,
header lines and zstd parts (spec/l4.md sections 2 and 7.1, spec/posmap.md)."""

from __future__ import annotations

import json
import sys
import zlib
from dataclasses import dataclass
from typing import Any, Final

from datahose.hyperliquid.core import l2

if sys.version_info >= (3, 14):
    from compression import zstd
else:  # pragma: no cover - the backport, same interface
    from backports import zstd

M64: Final[int] = (1 << 64) - 1


class DecodeError(ValueError):
    """The frame or keyframe can't be decoded: the client resyncs (spec/l4.md section 5)."""


class UnknownVersion(DecodeError, l2.UnknownVersion):
    """A frame or keyframe of an encoding version this client doesn't know: update the client."""


class ChecksumMismatch(DecodeError):
    """A market's checksum disagrees with the decoded state: the books differ from the server's."""


def h32(b: bytes) -> int:
    """32-bit hash: CRC-32 (zlib), then a 32-bit finalizer (spec/posmap.md section 4)."""
    h = zlib.crc32(b)
    h ^= h >> 16
    h = (h * 0x85EBCA6B) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * 0xC2B2AE35) & 0xFFFFFFFF
    h ^= h >> 16
    return h


def h16(b: bytes) -> int:
    """16-bit hash: the low 16 bits of :func:`h32`."""
    return h32(b) & 0xFFFF


class Reader:
    __slots__ = ("data", "pos")

    def __init__(self, data: bytes | memoryview) -> None:
        self.data = data
        self.pos = 0

    def empty(self) -> bool:
        return self.pos >= len(self.data)

    def uv(self) -> int:
        v = shift = 0
        data, pos = self.data, self.pos
        while shift < 64:
            if pos >= len(data):
                raise DecodeError("truncated varint")
            b = data[pos]
            pos += 1
            v |= (b & 0x7F) << shift
            if b < 0x80:
                self.pos = pos
                return v & M64
            shift += 7
        raise DecodeError("varint too long")

    def sv(self) -> int:
        v = self.uv()
        return (v >> 1) ^ -(v & 1)

    def byte(self) -> int:
        if self.pos >= len(self.data):
            raise DecodeError("truncated byte")
        self.pos += 1
        return self.data[self.pos - 1]

    def take(self, n: int) -> bytes:
        if len(self.data) - self.pos < n:
            raise DecodeError("truncated bytes")
        self.pos += n
        return bytes(self.data[self.pos - n : self.pos])

    def bytes(self) -> bytes:
        return self.take(self.uv())

    def str(self) -> str:
        try:
            return self.bytes().decode()
        except UnicodeDecodeError:
            raise DecodeError("invalid utf-8") from None

    def end(self) -> None:
        """Everything is read to its end (spec/l4.md section 7.1)."""
        if self.pos != len(self.data):
            raise DecodeError("bytes left over")


def ended(cols: list[Reader]) -> None:
    for c in cols:
        c.end()


@dataclass(frozen=True, slots=True)
class FrameHeader:
    """The header line of a frame: readable without any decoder state (spec/l4.md section 2, spec/posmap.md section 2)."""

    block: int
    time: str
    sent: int
    v: int  # encoding version of the frame's stream


def header_line(data: bytes, what: str) -> tuple[dict[str, Any], int]:
    nl = data.find(b"\n")
    if nl < 0:
        raise DecodeError(f"{what} without header line")
    try:
        head = json.loads(data[:nl])
    except ValueError:
        raise DecodeError(f"unreadable {what} header") from None
    if not isinstance(head, dict):
        raise DecodeError(f"unreadable {what} header")
    return head, nl + 1


def field(head: dict[str, Any], key: str, kind: type) -> Any:
    v = head.get(key)
    if type(v) is not kind:  # not bool for int
        raise DecodeError(f"header field {key!r} missing or not {kind.__name__}")
    return v


def check_version(head: dict[str, Any], reads: tuple[int, ...]) -> None:
    """A header's ``v``: an integer this client reads (:class:`UnknownVersion` for another one;
    missing or not an integer, the header is unreadable, as an L2 message's, spec/l2.md rule 7)."""
    v = head.get("v")
    if type(v) is not int:  # 2.0 isn't 2
        raise DecodeError(f"header field 'v' missing or not an integer: {v!r}")
    if v not in reads:
        raise UnknownVersion(f"encoding version {v}")


def unzstd(part: bytes) -> bytes:
    try:
        return bytes(zstd.decompress(part))
    except zstd.ZstdError as e:
        raise DecodeError(f"zstd: {e}") from None
