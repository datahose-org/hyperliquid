"""L2 wire format, as a client receives it (spec/l2.md).

Server → client: one binary frame per block (:func:`parse_frame`), a JSON header line, then one
part per market, each market entry's JSON compressed on its own with zstd and the built-in
dictionary. Decoded, it is the L2 message::

    {"type":"l2","v":2,"block":N,"time":"...","sent":<ms>,"coins":{"BTC":{"b":[[px,sz,n],..],"a":[..],"c":12345,"t":[..]}}}

- ``l2``: one frame per block with the levels that changed; ``sz`` "0" means the level is
  gone. ``c`` (checksum of the market's whole book after the block) whenever its book changed,
  ``t`` (optional) the market's trades.

Text frames, one JSON message each:

- ``snapshot_ref``: ``url`` of the snapshot after block N, fetched over HTTPS.
- ``notice``: a message for the people running the client (``id``, ``level``, ``text``), e.g.
  an upcoming format change; no block.

The snapshot document (:class:`Snapshot`): a header line, then every market's complete entry
after block N (``c`` on every market), each its own zstd frame, fetched whole or by ranges.

Client → server: :func:`ack` reports the last block received.
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections.abc import Iterable
from dataclasses import dataclass, field
from importlib.resources import files
from typing import Any, Final

if sys.version_info >= (3, 14):
    from compression import zstd
else:  # pragma: no cover - the backport, same interface
    from backports import zstd

TYPE_L2: Final[str] = "l2"
TYPE_SNAPSHOT_REF: Final[str] = "snapshot_ref"
TYPE_SNAPSHOT: Final[str] = "snapshot"
TYPE_NOTICE: Final[str] = "notice"
TYPE_STREAM_STATUS: Final[str] = "stream_status"
TYPE_SNAPSHOT_DOC: Final[str] = "l2_snapshot"  # a snapshot document's header (version 2)
VERSION: Final[int] = 2
# versions of the l2 format read (`v` of frames and snapshot documents, spec/l2.md section 6)
READS: Final[tuple[int, ...]] = (VERSION,)
ZSTD_MAGIC: Final[bytes] = b"\x28\xb5\x2f\xfd"
MAX_ENTRY: Final[int] = 1 << 28  # largest decompressed market entry accepted
NOTICE_LEVELS: Final = ("info", "warning", "error")
STREAM_STATES: Final = ("delayed", "recovered")
# client -> server, every ACK_EVERY_S: last block received. The server closes (4008) a client
# whose acks fall too far behind, or that sent no ack within 60 s of its first block message
ACK: Final[str] = "ack"
ACK_EVERY_S: Final[float] = 1.0
# close code: this client version can no longer read the stream; the close reason says what to do
CLOSE_TOO_OLD: Final[int] = 4010

SIDE_BID: Final[int] = 0
SIDE_ASK: Final[int] = 1

# (px, sz, n): price and size as the wire strings, n = number of orders
Level = tuple[str, str, int]
Trade = dict[str, Any]

CHECKSUM_MOD: Final[int] = 1 << 16
_SIDE_TAG: Final = ("b", "a")


class ProtocolError(ValueError):
    pass


class Stopped(Exception):
    """The stream ends in a way that reconnecting won't change. The message says why, for the
    user."""


class UnknownVersion(Stopped):
    """A message, frame or keyframe of a format version this client doesn't read: resyncing won't
    help, update the client. Not a :class:`ProtocolError`, which only makes a client resync.
    ``args[0]`` says which version, e.g. ``"encoding version 7"``."""

    def __str__(self) -> str:
        which = self.args[0] if self.args else "a newer version"
        return f"this version of datahose-hyperliquid can't read the stream ({which}); please update it"


def ack(block: int) -> str:
    """Ack message for the last block received."""
    return f"{ACK} {block}"


def level_hash(side: int, px: str, sz: str, n: int) -> int:
    """16-bit hash of one level: BLAKE2b with a 2-byte digest of ``"<b|a> <px> <sz> <n>"``
    (ASCII, the wire strings), read big-endian."""
    return int.from_bytes(hashlib.blake2b(f"{_SIDE_TAG[side]} {px} {sz} {n}".encode(), digest_size=2).digest(), "big")


def book_checksum(bids: Iterable[Level], asks: Iterable[Level]) -> int:
    """Checksum ``c`` of a full book: sum of its level hashes mod 2^16.

    A sum, so a client keeps it up to date per changed level (subtract the old level's hash,
    add the new one) instead of rehashing the book.
    """
    total = sum(level_hash(SIDE_BID, px, sz, n) for px, sz, n in bids) + sum(level_hash(SIDE_ASK, px, sz, n) for px, sz, n in asks)
    return total % CHECKSUM_MOD


@dataclass(slots=True)
class CoinChange:
    bids: list[Level] = field(default_factory=list)
    asks: list[Level] = field(default_factory=list)
    trades: list[Trade] = field(default_factory=list)
    checksum: int | None = None


@dataclass(slots=True)
class Message:
    type: str
    block: int
    time: str
    sent: int
    coins: dict[str, CoinChange]
    url: str = ""  # snapshot_ref only
    v: int = 1  # format version (missing in the message: 1)
    stream: str = ""  # snapshot_ref only: the stream it belongs to


@dataclass(frozen=True, slots=True)
class Switch:
    """A switch to a new format version that a notice announces (spec/l2.md section 6)."""

    stream: str
    v: int  # the new version
    at: int  # earliest switch, milliseconds since 1970 UTC; producers switch from then on


@dataclass(frozen=True, slots=True)
class Notice:
    """A message from Datahose for the people running the client, e.g. an upcoming change."""

    id: str  # the same notice is resent with the same id
    level: str  # one of NOTICE_LEVELS
    text: str  # plain text, as sent: pass it through :func:`printable` before showing it
    sent: int
    switch: Switch | None = None  # the switch it announces, if any


@dataclass(frozen=True, slots=True)
class StreamStatus:
    """The stream is delayed (no data for ``delayed_s`` seconds, upstream of Datahose's clients) or
    flows again. Informs, changes no book; the missed data follows as a burst through the normal
    resume path."""

    state: str  # one of STREAM_STATES
    delayed_s: int  # seconds without data so far (``recovered``: how long it lasted)
    sent: int
    stream: str  # the stream it is about


def printable(text: str, limit: int = 1000) -> str:
    """Server text made safe for a terminal or a log: control characters become spaces, cut at
    ``limit`` characters (a cut text ends in ``...``)."""
    cut = len(text) > limit
    out = "".join(c if c.isprintable() else " " for c in text[: limit - 3 if cut else limit])
    return out + "..." if cut else out


def _notice(m: dict[str, Any]) -> Notice | None:
    """None if a field is missing or of the wrong type: a notice changes no book, so a broken
    one is dropped, not a reason to resync. An unknown level counts as a warning."""
    nid, level, text, sent = m.get("id"), m.get("level"), m.get("text"), m.get("sent")
    if not (isinstance(nid, str) and nid and isinstance(level, str) and isinstance(text, str) and type(sent) is int):
        return None
    return Notice(nid, level if level in NOTICE_LEVELS else "warning", text, sent, _switch(m.get("switch")))


def _switch(sw: Any) -> Switch | None:
    """A notice's ``switch``; None if it has none, or one with a field missing or of the wrong
    type (the notice stays: it is then shown like any other)."""
    if not isinstance(sw, dict):
        return None
    stream, v, at = sw.get("stream"), sw.get("v"), sw.get("at")
    if not (isinstance(stream, str) and type(v) is int and type(at) is int):
        return None
    return Switch(stream, v, at)


def _stream_status(m: dict[str, Any]) -> StreamStatus | None:
    """None if a field is missing, of the wrong type or the state unknown (a newer server may add
    states): like a notice it changes no book, so it is dropped, never a reason to resync. Which
    stream it is about (``stream``) is for the stream to judge."""
    state, delayed, sent, stream = m.get("state"), m.get("delayedS"), m.get("sent"), m.get("stream")
    if not (state in STREAM_STATES and type(delayed) is int and delayed >= 0 and type(sent) is int and isinstance(stream, str)):
        return None
    return StreamStatus(state, delayed, sent, stream)


def _int(v: Any, what: str) -> int:
    if type(v) is not int:  # not bool, not float
        raise ProtocolError(f"{what} must be an integer, got {v!r}")
    return v


def _str(v: Any, what: str) -> str:
    if not isinstance(v, str):
        raise ProtocolError(f"{what} must be a string, got {v!r}")
    return v


def _levels(raw: Any) -> list[Level]:
    if not isinstance(raw, list):
        raise ProtocolError(f"levels must be a list, got {raw!r}")
    out = []
    for lv in raw:
        if not isinstance(lv, list) or len(lv) != 3:
            raise ProtocolError(f"bad level {lv!r}")
        out.append((_str(lv[0], "px"), _str(lv[1], "sz"), _int(lv[2], "n")))
    return out


def _checksum(raw: Any) -> int | None:
    if raw is None:
        return None
    c = _int(raw, "checksum")
    if not 0 <= c < CHECKSUM_MOD:
        raise ProtocolError(f"bad checksum {raw!r}")
    return c


def _coin(raw: Any) -> CoinChange:
    if not isinstance(raw, dict):
        raise ProtocolError(f"market entry must be an object, got {raw!r}")
    trades = raw.get("t", [])
    if not isinstance(trades, list) or not all(isinstance(t, dict) for t in trades):
        raise ProtocolError(f"trades must be a list of objects, got {trades!r}")
    return CoinChange(_levels(raw.get("b", [])), _levels(raw.get("a", [])), trades, _checksum(raw.get("c")))


def parse_message(text: str | bytes) -> Message | Notice | StreamStatus | None:
    """Text server message → :class:`Message` (a snapshot reference), :class:`Notice` or
    :class:`StreamStatus`; None for a message type this client doesn't know (ignore it, it may
    come from a newer format version, spec/l2.md section 5 rule 7) and a broken notice or status.
    Raises :class:`ProtocolError`. A snapshot reference carries no ``v`` (its document says its
    own)."""
    try:
        m = json.loads(text)
    except ValueError as e:
        raise ProtocolError(f"not JSON: {e}") from e
    return parse_object(m)


def parse_object(m: Any) -> Message | Notice | StreamStatus | None:
    """As :func:`parse_message`, for a message whose JSON has been read already (an
    :class:`~.envelope.Envelope`'s ``head``)."""
    if not isinstance(m, dict):
        raise ProtocolError("message must be a JSON object")
    try:
        kind = _str(m["type"], "type")
        if kind == TYPE_NOTICE:
            return _notice(m)
        if kind == TYPE_STREAM_STATUS:
            return _stream_status(m)
        if kind != TYPE_SNAPSHOT_REF:
            return None
        # which stream's it is: for the stream to judge; no `v`, the document says its own
        stream = _str(m["stream"], "stream")
        block, time, sent = _int(m["block"], "block"), _str(m["time"], "time"), _int(m["sent"], "sent")
        return Message(kind, block, time, sent, {}, _str(m["url"], "url"), stream=stream)
    except KeyError as e:
        raise ProtocolError(f"missing field {e}") from e


def _coins(kind: str, entries: Iterable[tuple[str, Any]]) -> dict[str, CoinChange]:
    """Market entries read; every snapshot market, and every market whose levels change, carries
    its checksum. A market twice (two parts) is unreadable, however the entries came."""
    parsed = {}
    for c, raw in entries:
        if c in parsed:
            raise ProtocolError(f"{c} with two parts")
        x = parsed[c] = _coin(raw)
        if x.checksum is None and (kind == TYPE_SNAPSHOT or x.bids or x.asks):
            raise ProtocolError(f"{c} without its checksum c")
    return parsed


# ---- version 2: binary frames and snapshot documents (spec/l2.md section 2)

_DICT: list[Any] = []


def _frame_dict() -> Any:
    if not _DICT:
        _DICT.append(zstd.ZstdDict(files("datahose.hyperliquid.core").joinpath("l2dict", "l2.zdict").read_bytes()))
    return _DICT[0]


def _unzstd(frame: bytes, zd: Any = None) -> Any:
    """A zstd frame (with its magic) → the JSON object it holds. Raises :class:`ProtocolError`."""
    try:
        size = zstd.get_frame_info(frame).decompressed_size
        if size is None or size > MAX_ENTRY:
            raise ProtocolError("zstd entry without valid content size")
        out = zstd.decompress(frame, zstd_dict=zd) if zd is not None else zstd.decompress(frame)
    except zstd.ZstdError as e:
        raise ProtocolError(f"zstd: {e}") from None
    if len(out) != size:
        raise ProtocolError("zstd entry size mismatch")
    try:
        m = json.loads(out)
    except ValueError as e:
        raise ProtocolError(f"market entry not JSON: {e}") from None
    if not isinstance(m, dict):
        raise ProtocolError("market entry must be a JSON object")
    return m


def _version(head: dict[str, Any], what: str) -> int:
    """A binary header's ``v``: required, an integer this client reads (:class:`UnknownVersion`
    for another one; missing or not an integer, the header is unreadable)."""
    v = head.get("v")
    if type(v) is not int:
        raise ProtocolError(f"{what} header field 'v' missing or not an integer: {v!r}")
    if v not in READS:
        raise UnknownVersion(f"format version {v}")
    return v


def frame_parts(raw: bytes, body: int) -> list[tuple[str, bytes]]:
    """The (market, entry) parts of a frame's body (from offset ``body``), entries still
    compressed and without their zstd magic. Raises :class:`ProtocolError`."""
    return [(name, raw[entry:end]) for name, _, entry, end in _part_spans(raw, body)]


def cut_frame(msg: bytes, coins: frozenset[str]) -> bytes:
    """A frame with only the parts of ``coins``' markets, its header line and their bytes
    unchanged (the frame itself if it has no others): what a server sends a client that asked
    for those markets. Raises :class:`ProtocolError`."""
    body = msg.find(b"\n") + 1
    if body == 0:
        raise ProtocolError("frame without header line")
    spans = _part_spans(msg, body)
    if all(name in coins for name, *_ in spans):
        return msg
    return msg[:body] + b"".join(msg[start:end] for name, start, _, end in spans if name in coins)


def _part_spans(raw: bytes, body: int) -> list[tuple[str, int, int, int]]:
    """Each part of a frame's body: its market, where it starts, where its entry starts and where
    it ends."""
    parts: list[tuple[str, int, int, int]] = []
    seen: set[str] = set()
    pos, end = body, len(raw)
    while pos < end:
        start = pos
        n = raw[pos]
        name_end = pos + 1 + n
        if n == 0 or name_end > end:
            raise ProtocolError("part with an empty or cut name")
        try:
            name = raw[pos + 1 : name_end].decode()
        except UnicodeDecodeError:
            raise ProtocolError("market name not UTF-8") from None
        size = shift = 0
        pos = name_end
        while True:
            if pos >= end or shift > 35:
                raise ProtocolError("part length cut short")
            b = raw[pos]
            pos += 1
            size |= (b & 0x7F) << shift
            if b < 0x80:
                break
            shift += 7
        if pos + size > end:
            raise ProtocolError(f"entry of {name} cut short")
        if name in seen:
            raise ProtocolError(f"{name} with two parts")
        seen.add(name)
        parts.append((name, start, pos, pos + size))
        pos += size
    return parts


def parse_frame(head: dict[str, Any], raw: bytes, body: int, coins: frozenset[str] | None = None) -> Message:
    """An L2 frame (its header line read already, ``body`` the offset after it) → its
    :class:`Message`, only the parts of the markets in ``coins`` (None = all) decompressed. Raises
    :class:`ProtocolError`, and :class:`UnknownVersion` for a ``v`` this client doesn't read,
    before anything else of it is read."""
    if head.get("type") != TYPE_L2:
        raise ProtocolError("not an l2 frame")
    v = _version(head, "frame")
    try:
        block, time, sent = _int(head["block"], "block"), _str(head["time"], "time"), _int(head["sent"], "sent")
    except KeyError as e:
        raise ProtocolError(f"missing field {e}") from e
    zd = _frame_dict()
    entries = ((name, _unzstd(ZSTD_MAGIC + part, zd)) for name, part in frame_parts(raw, body) if coins is None or name in coins)
    return Message(TYPE_L2, block, time, sent, _coins(TYPE_L2, entries), v=v)


def snapshot_header(doc: bytes) -> tuple[dict[str, Any], int]:
    """Header of a snapshot document and the offset of its body. Raises :class:`ProtocolError`,
    :class:`UnknownVersion` for a ``v`` this client doesn't read."""
    nl = doc.find(b"\n")
    if nl < 0:
        raise ProtocolError("snapshot document without header line")
    try:
        head = json.loads(doc[:nl])
    except ValueError:
        raise ProtocolError("unreadable snapshot document header") from None
    if not isinstance(head, dict) or head.get("type") != TYPE_SNAPSHOT_DOC:
        raise ProtocolError("not an l2 snapshot document")
    _version(head, "snapshot document")
    if head.get("enc") != "zstd":
        raise ProtocolError(f"unknown snapshot encoding {head.get('enc')!r}")
    if type(head.get("block")) is not int or not isinstance(head.get("time"), str):
        raise ProtocolError("snapshot document header without block or time")
    check_index(head.get("idx"), ProtocolError)
    return head, nl + 1


def check_index(idx: Any, error: type[Exception]) -> None:
    """A document's ``idx`` as every document type has it (L2 snapshots, L4 and PositionMap
    keyframes): a list of ``[market, start, end]``, every market named and once, ``0 <= start <=
    end``. Raises ``error``: one rule for all three, checked before any range is selected."""
    if not isinstance(idx, list):
        raise error("document header without byte ranges")
    names: set[str] = set()
    for e in idx:
        if not (
            isinstance(e, list) and len(e) == 3 and isinstance(e[0], str) and e[0]
            and type(e[1]) is int and type(e[2]) is int and 0 <= e[1] <= e[2]
        ):  # fmt: skip
            raise error(f"bad document index entry {e!r}")
        if e[0] in names:
            raise error(f"{e[0]} with two parts")
        names.add(e[0])


def snapshot_ranges(head: dict[str, Any], coins: Iterable[str] | None = None) -> list[tuple[str, int, int]]:
    """Body byte ranges ``[start, end)`` of the parts of the markets in ``coins`` (None = all),
    with their names, in document order. A market without a part has an empty book."""
    want = None if coins is None else set(coins)
    return [(name, a, b) for name, a, b in head["idx"] if want is None or name in want]


@dataclass(frozen=True, slots=True)
class Snapshot:
    """The market parts of a snapshot document a client loads, still compressed (spec/l2.md
    section 2): what a live fetch of some markets gets, and what an archive holds."""

    block: int
    time: str
    markets: tuple[tuple[str, bytes], ...]  # (market, part)
    v: int = VERSION  # the document's version, kept when it is written again

    @staticmethod
    def header(doc: bytes) -> tuple[dict[str, Any], int]:
        return snapshot_header(doc)

    @staticmethod
    def ranges(head: dict[str, Any], coins: Iterable[str] | None = None) -> list[tuple[str, int, int]]:
        return snapshot_ranges(head, coins)

    @classmethod
    def from_parts(cls, head: dict[str, Any], parts: list[tuple[str, bytes]]) -> Snapshot:
        """``parts``: the named bodies of :func:`snapshot_ranges`, in that order."""
        return cls(head["block"], head["time"], tuple(parts), head["v"])

    @classmethod
    def from_document(cls, doc: bytes, coins: Iterable[str] | None = None) -> Snapshot:
        """From a whole snapshot document (of the markets in ``coins``). Raises :class:`ProtocolError`."""
        head, body = snapshot_header(doc)
        ranges = snapshot_ranges(head, coins)
        if any(body + b > len(doc) for _, _, b in ranges):
            raise ProtocolError("snapshot document cut short")
        return cls.from_parts(head, [(name, doc[body + a : body + b]) for name, a, b in ranges])

    def document(self) -> bytes:
        """A snapshot document holding just these parts (what an archive stores)."""
        idx, at = [], 0
        for name, part in self.markets:
            idx.append([name, at, at + len(part)])
            at += len(part)
        head = {"type": TYPE_SNAPSHOT_DOC, "block": self.block, "time": self.time, "v": self.v, "enc": "zstd", "idx": idx}
        return json.dumps(head, separators=(",", ":")).encode() + b"\n" + b"".join(part for _, part in self.markets)

    def check(self) -> None:
        """What loading these parts takes, however they came (a document, ranges, made by hand):
        a version this client reads (:class:`UnknownVersion`), every part named, each market once
        (:class:`ProtocolError`). All parts, before any are left out as unwanted."""
        _version({"v": self.v}, "snapshot document")
        names = [name for name, _ in self.markets]
        if not all(names) or len(set(names)) != len(names):
            raise ProtocolError("a part without a name, or a market with two parts")

    def entries(self, coins: Iterable[str] | None = None) -> dict[str, CoinChange]:
        """Every market's book (of those in ``coins``, None = all), each with its checksum, the
        parts checked first (:meth:`check`). Raises :class:`ProtocolError`."""
        self.check()
        want = None if coins is None else set(coins)
        return _coins(TYPE_SNAPSHOT, ((name, _unzstd(part)) for name, part in self.markets if want is None or name in want))
