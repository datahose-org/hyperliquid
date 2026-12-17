"""Archive files: one stream recorded as a client received it (spec/archive.md),
without network I/O.

:class:`ArchiveWriter` writes the records of a file, :func:`read_archive` reads them back. What
a record means for the client is the job of the source playing it back
(:mod:`datahose.hyperliquid.replay`) and of the recorder (:mod:`datahose.hyperliquid.record`).
"""

from __future__ import annotations

import json
import re
import struct
import sys
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import IO, Any, Final

if sys.version_info >= (3, 14):
    from compression import zstd
else:  # pragma: no cover - the backport, same interface
    from backports import zstd

TYPE: Final[str] = "datahose_archive"
VERSION: Final[int] = 3
READS: Final[tuple[int, ...]] = (2, 3)  # 2: references and statuses without ``stream`` are the file's stream's
SUFFIX: Final[str] = ".dharc.zst"

K_HEADER: Final[int] = 0
K_TEXT: Final[int] = 1
K_BINARY: Final[int] = 2
K_DOCUMENT: Final[int] = 3
K_CONNECTED: Final[int] = 4
K_FAILED: Final[int] = 5
K_FILE_DOCUMENT: Final[int] = 6  # fetched by the recorder for a new file, to play it back on its own

_REF = struct.Struct("<Q")  # a document or failed fetch: the block of its reference

_HEAD = struct.Struct("<BQI")  # kind, received (ns), length
_NS: Final[int] = 1_000_000_000


class ArchiveError(ValueError):
    """Not an archive this version can read, or a damaged one."""


class NoHeader(ArchiveError):
    """A file without a readable header record: empty, cut off or damaged inside it (a recording
    stopped right after it opened the file, for example)."""


@dataclass(frozen=True, slots=True)
class Header:
    stream: str
    coins: tuple[str, ...] | None  # None: all markets

    def same_markets(self, other: Header) -> bool:
        """The same stream and markets, in whatever order the header names them (as Rust)."""

        def markets(h: Header) -> frozenset[str] | None:
            return None if h.coins is None else frozenset(h.coins)

        return self.stream == other.stream and markets(self) == markets(other)


@dataclass(frozen=True, slots=True)
class Record:
    kind: int
    received_ns: int  # when the client received it: nanoseconds since 1970-01-01 UTC
    data: bytes

    @property
    def received(self) -> float:
        """As time.time() gives it."""
        return self.received_ns / _NS

    def message(self) -> str | bytes:
        """A text record as text, a binary one as bytes: what a WebSocket client receives."""
        return self.data.decode() if self.kind == K_TEXT else self.data

    @property
    def reference(self) -> int:
        """A document's or failed fetch's reference block. Raises :class:`ArchiveError` if the
        record is too short."""
        if len(self.data) < _REF.size:
            raise ArchiveError("document record without its reference block")
        return int(_REF.unpack_from(self.data)[0])

    @property
    def document(self) -> bytes:
        """A document record's document."""
        return self.data[_REF.size :]


def file_name(stream: str, started: float) -> str:
    """``<stream>-<YYYY-MM-DD>T<HH>.dharc.zst`` for the UTC hour of ``started`` (time.time())."""
    return f"{stream}-{time.strftime('%Y-%m-%dT%H', time.gmtime(started))}{SUFFIX}"


_RESTARTED = re.compile(r"(.*T\d\d)-(\d+)" + re.escape(SUFFIX))


def file_order(name: str) -> tuple[str, int]:
    """Sort key for file names, oldest first: by hour, then a file of a restart within the hour
    (``<stream>-<YYYY-MM-DD>T<HH>-<seconds>.dharc.zst``) after the hour's first."""
    m = _RESTARTED.fullmatch(name)
    return (m[1], int(m[2])) if m else (name.removesuffix(SUFFIX), 0)


class ArchiveWriter:
    """Writes one archive file. ``f``: a binary file open for writing; closed by :meth:`close`."""

    def __init__(self, f: IO[bytes], stream: str, coins: Iterable[str] | None, received: float, level: int = 19) -> None:
        self._z = zstd.ZstdFile(f, "wb", level=level)
        self._f = f
        head: dict[str, Any] = {"type": TYPE, "v": VERSION, "stream": stream, "coins": None if coins is None else list(coins)}
        self._write(K_HEADER, received, json.dumps(head, separators=(",", ":")).encode())

    def connected(self, received: float) -> None:
        self._write(K_CONNECTED, received, b"")

    def message(self, msg: str | bytes, received: float) -> None:
        if isinstance(msg, str):
            self._write(K_TEXT, received, msg.encode())
        else:
            self._write(K_BINARY, received, msg)

    def document(self, reference: int, doc: bytes, received: float) -> None:
        """The document fetched for the reference of block ``reference``."""
        self._write(K_DOCUMENT, received, _REF.pack(reference) + doc)

    def file_document(self, reference: int, doc: bytes, received: float) -> None:
        """The document the recorder fetched for the reference of block ``reference`` that
        starts this file, so that it plays back on its own."""
        self._write(K_FILE_DOCUMENT, received, _REF.pack(reference) + doc)

    def failed(self, reference: int, received: float) -> None:
        """The fetch for the reference of block ``reference`` failed."""
        self._write(K_FAILED, received, _REF.pack(reference))

    def flush(self) -> None:
        """End the current zstd frame, so that the file can be read up to here."""
        self._z.flush(mode=2)  # ZstdFile.FLUSH_FRAME
        self._f.flush()

    def close(self) -> None:
        self._z.close()
        self._f.close()

    def _write(self, kind: int, received: float, data: bytes) -> None:
        self._z.write(_HEAD.pack(kind, round(received * _NS), len(data)) + data)


def read_archive(f: IO[bytes]) -> tuple[Header, Iterator[Record]]:
    """The header of an archive file and an iterator over its other records. Raises
    :class:`ArchiveError` for a file that isn't an archive this version can read; the iterator
    raises it where the file is damaged or ends inside a record, or at a record whose content
    can't be what its kind says (text that isn't UTF-8, a document without its reference
    block): the records before are good. A version 2 file's references and stream statuses
    without ``stream`` come with the file's stream added, as a version 3 file holds them."""
    z = zstd.ZstdFile(f, "rb")
    try:
        first = _next(z)
    except ArchiveError:
        first = None
    if first is None or first.kind != K_HEADER:
        raise NoHeader("not an archive file, or one cut off before its header (no header)")
    try:
        head = json.loads(first.data)
    except ValueError:
        raise ArchiveError("unreadable archive header") from None
    if not isinstance(head, dict) or head.get("type") != TYPE:
        raise ArchiveError("not an archive file")
    v = head.get("v")
    if type(v) is not int or v not in READS:
        raise ArchiveError(f"archive version {v!r}: this version of datahose-hyperliquid can't read it")
    stream, coins = head.get("stream" if v >= 3 else "channel"), head.get("coins")
    if not isinstance(stream, str) or not (coins is None or (isinstance(coins, list) and all(isinstance(c, str) for c in coins))):
        raise ArchiveError("bad archive header")

    def records() -> Iterator[Record]:
        while (r := _next(z)) is not None:
            yield r if v >= 3 else _labeled(r, stream)

    return Header(stream, None if coins is None else tuple(coins)), records()


# what a record to relabel holds: one of the types, or an escape that may spell one
_V2_TYPES: Final[tuple[bytes, ...]] = (b'"snapshot_ref"', b'"stream_status"', b'"notice"', b"\\u")


def _labeled(r: Record, stream: str) -> Record:
    """A version 2 record as version 3 holds it (spec/archive.md section 2): a reference or stream
    status without ``stream`` (or with ``null``) is the file's stream's, and a notice's ``switch``
    names its stream in ``stream`` instead of ``channel``."""
    if r.kind != K_TEXT or not any(t in r.data for t in _V2_TYPES):
        return r
    try:
        m = json.loads(r.data)
    except ValueError:
        return r
    if not isinstance(m, dict):
        return r
    if m.get("type") in ("snapshot_ref", "stream_status") and m.get("stream") is None:
        m = {"type": m["type"], **m, "stream": stream}
    elif m.get("type") == "notice" and isinstance(sw := m.get("switch"), dict) and "channel" in sw and "stream" not in sw:
        m = {**m, "switch": {("stream" if k == "channel" else k): x for k, x in sw.items()}}
    else:
        return r
    return Record(r.kind, r.received_ns, json.dumps(m, separators=(",", ":")).encode())  # ASCII: an escaped lone surrogate stays one


def _next(z: Any) -> Record | None:
    try:
        head = z.read(_HEAD.size)
        if not head:
            return None
        if len(head) < _HEAD.size:
            raise ArchiveError("the file ends inside a record")
        kind, ns, length = _HEAD.unpack(head)
        data = z.read(length)
    except (zstd.ZstdError, EOFError) as e:
        raise ArchiveError(f"damaged file: {e}") from None
    if len(data) < length:
        raise ArchiveError("the file ends inside a record")
    if kind == K_TEXT:
        try:
            data.decode()
        except UnicodeDecodeError:
            raise ArchiveError("damaged file: a text record that isn't UTF-8") from None
    elif kind in (K_DOCUMENT, K_FAILED, K_FILE_DOCUMENT) and len(data) < _REF.size:
        raise ArchiveError("damaged file: document record without its reference block")
    return Record(kind, ns, data)
