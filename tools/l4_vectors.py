"""Rebuild the L4 vectors derived from spec/vectors/l4/stream.json (development tool).

    python tools/l4_vectors.py

- Every L4 frame header in stream.json and in the binary steps of client.json gets a `sent`
  as on the live stream: SENT_AFTER_MS after its block time. Only the header line changes;
  the encoded block doesn't.
- spec/vectors/archive/l4.dharc.zst and l4.json are written from stream.json as a recorder
  would have received it (spec/archive.md section 5): frames arrive RECEIVED_AFTER_MS after
  their block time, the keyframe reference after the third frame, a failed fetch FETCH_MS
  later, the reference again, and the keyframe document FETCH_MS after that. Records are
  written in the order they arrive, so frames that arrive during a fetch come before its end.
- spec/vectors/l4/frames.json is written by hand from spec/l4.md section 7: frames and
  keyframes at the edges of the encoding, each read by a client joined at the keyframe of
  stream.json. A case that decodes gives its content, written here from the spec, not by a
  decoder.

Run it after changing stream.json, then run the tests.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import sys
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from datahose.hyperliquid.core.archive import (
    K_BINARY,
    K_CONNECTED,
    K_DOCUMENT,
    K_FAILED,
    K_TEXT,
    TYPE,
    VERSION,
    ArchiveWriter,
    read_archive,
)
from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l4 import Keyframe, dec_str, keyframe_header
from datahose.hyperliquid.core.l4.frame import Decoder
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState
from datahose.hyperliquid.core.wire import ChecksumMismatch, Reader

if sys.version_info >= (3, 14):
    from compression import zstd
else:  # the backport, same interface
    from backports import zstd

VECTORS = Path(__file__).resolve().parent.parent / "spec" / "vectors"
SENT_AFTER_MS = 240  # our server sends a frame this long after the block time
RECEIVED_AFTER_MS = 300  # ... and the recorder receives it this long after the block time
CONNECTED_BEFORE_MS = 500  # the recorder connected this long before the first frame arrived
REF_AFTER_FRAME = 2  # the reference arrives just after this frame
FETCH_MS = 790  # fetching the keyframe took this long
ARCHIVE_FRAMES = 40


class Kept(io.BytesIO):
    def close(self) -> None:  # keep the bytes after the writer closes
        pass


def block_ns(time: str) -> int:
    """A frame's block time (``YYYY-MM-DDTHH:MM:SS.fffffffff``, UTC) in nanoseconds since 1970."""
    whole, _, frac = time.partition(".")
    secs = int(datetime.strptime(whole, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp())
    return secs * 1_000_000_000 + int(frac.ljust(9, "0")[:9])


def with_sent(frame: bytes) -> bytes:
    """The frame with `sent` set from its block time; anything without an L4 header as it is."""
    line, nl, body = frame.partition(b"\n")
    try:
        head = json.loads(line)
    except ValueError:
        return frame
    if not nl or not isinstance(head, dict) or head.get("type") != "l4" or "time" not in head:
        return frame
    head["sent"] = block_ns(head["time"]) // 1_000_000 + SENT_AFTER_MS
    return json.dumps(head, separators=(",", ":")).encode() + nl + body


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def update_sent() -> None:
    path = VECTORS / "l4" / "stream.json"
    text = path.read_text()
    stream = json.loads(text)
    stream["frames"] = [b64(with_sent(base64.b64decode(f))) for f in stream["frames"]]
    path.write_text(one_per_line(stream))
    path = VECTORS / "l4" / "client.json"
    text = path.read_text()
    client = json.loads(text)
    for case in client["cases"]:
        for step in case["steps"]:
            if "binary" in step:
                step["binary"] = b64(with_sent(base64.b64decode(step["binary"])))
    write_json(path, client, text)


def build_archive() -> None:
    stream = json.loads((VECTORS / "l4" / "stream.json").read_text())
    frames = [base64.b64decode(f) for f in stream["frames"][:ARCHIVE_FRAMES]]
    doc = base64.b64decode(stream["keyframe"])
    head = keyframe_header(doc)[0]

    events: list[tuple[int, str, Any]] = []  # (received ns, what, data)
    for f in frames:
        events.append((block_ns(json.loads(f.partition(b"\n")[0])["time"]) + RECEIVED_AFTER_MS * 1_000_000, "message", f))
    ref_at = events[REF_AFTER_FRAME][0] + 10_000_000
    ref = {
        "type": "snapshot_ref",
        "stream": "l4",
        "block": head["block"],
        "time": head["time"],
        "sent": ref_at // 1_000_000 - (RECEIVED_AFTER_MS - SENT_AFTER_MS),
        "url": f"https://snapshots.example/l4/v6/{head['block']:012d}.bin",
    }
    ref_text = json.dumps(ref, separators=(",", ":"))
    events.append((ref_at, "message", ref_text))
    failed_at = ref_at + FETCH_MS * 1_000_000
    events.append((failed_at, "failed", head["block"]))  # the first fetch fails ...
    events.append((failed_at + 10_000_000, "message", ref_text))  # ... the reference comes again
    events.append((failed_at + 10_000_000 + FETCH_MS * 1_000_000, "document", (head["block"], doc)))
    events.sort(key=lambda e: e[0])  # as they arrive
    start = events[0][0] - CONNECTED_BEFORE_MS * 1_000_000

    out = Kept()
    w = ArchiveWriter(out, "l4", None, start / 1e9)
    w.connected(start / 1e9)
    for at, what, data in events:
        if what == "message":
            w.message(data, at / 1e9)
        elif what == "failed":
            w.failed(data, at / 1e9)
        else:
            w.document(*data, at / 1e9)
    w.close()
    (VECTORS / "archive" / "l4.dharc.zst").write_bytes(out.getvalue())

    path = VECTORS / "archive" / "l4.json"
    text = path.read_text()
    vector = json.loads(text)
    head, records = read_archive(io.BytesIO(out.getvalue()))
    recs = list(records)
    vector["header"] = {"type": TYPE, "v": VERSION, "stream": head.stream, "coins": head.coins}
    vector["records"] = [
        {"kind": r.kind, "received": r.received_ns, "length": len(r.data), "sha256": hashlib.sha256(r.data).hexdigest()} for r in recs
    ]
    vector["blocks"] = played_back(recs)
    write_json(path, vector, text)


def played_back(records: list[Any]) -> list[int]:
    """The blocks a client gets from the records (spec/archive.md section 4)."""
    s = L4StreamState()
    blocks: list[int] = []
    for r in records:
        if r.kind == K_CONNECTED:
            s.connected()
        elif r.kind in (K_TEXT, K_BINARY):
            if isinstance(got := s.feed(r.message(), r.received), L4Block):
                blocks.append(got.block)
        elif r.kind in (K_DOCUMENT, K_FAILED) and (ref := s.take(r.reference)) is not None:
            kf = Keyframe.from_document(r.document) if r.kind == K_DOCUMENT else None
            blocks += [b.block for b in s.keyframe(ref, kf, r.received)]
    assert s.errors == s.gaps == s.mismatches == 0, "the archive doesn't play back cleanly"
    return blocks


def uv(n: int) -> bytes:
    """A varint (spec/l4.md section 7.1)."""
    out = bytearray()
    while True:
        out.append(n & 0x7F | (0x80 if n > 0x7F else 0))
        n >>= 7
        if not out[-1] & 0x80:
            return bytes(out)


def zz(n: int) -> int:
    return n << 1 if n >= 0 else (-n << 1) - 1


def sv(n: int) -> bytes:
    return uv(zz(n))


def text(b: bytes) -> bytes:
    return uv(len(b)) + b


def columns(cols: dict[int, bytes], extra: bytes = b"") -> bytes:
    """A section's columns (spec/l4.md section 7.3), ``extra`` after their bytes."""
    present = sum(1 << i for i in cols)
    return uv(present) + b"".join(uv(len(cols[i])) for i in sorted(cols)) + b"".join(cols[i] for i in sorted(cols)) + extra


def section(market: int, kind: int, content: bytes, enc: int = 0) -> bytes:
    return uv(market << 3 | kind) + bytes([enc]) + text(content)


def longer_last_column(part: bytes) -> bytes:
    """A keyframe market part (decompressed) with a byte more in its last column (spec/l4.md
    section 7.14)."""
    r = Reader(part)
    r.take(6)  # DHL4C, 4
    r.str()
    for _ in range(5):  # block, price memories
        r.uv()
    r.take(7)
    for _ in range(2):  # address tables
        for _ in range(r.uv()):
            r.uv(), r.take(20), r.uv()
            if r.byte():
                r.take(16)
    for _ in range(r.uv()):
        r.str()
    r.take(20 * r.uv())
    for _ in range(3):
        r.uv()
    for _ in range(26):
        r.bytes()
    start = r.pos
    last = r.bytes()
    r.end()
    return part[:start] + text(last + b"\0")


def compress(part: bytes) -> bytes:
    return bytes(zstd.compress(part))


def build_frames() -> None:
    stream = json.loads((VECTORS / "l4" / "stream.json").read_text())
    kf = Keyframe.from_document(base64.b64decode(stream["keyframe"]))
    block = kf.block + 1
    time = "2026-11-13T18:00:51.475405351"
    ns = block_ns(time)
    w_sum = (2660).to_bytes(2, "big")  # W's book checksum at the keyframe (its keyframe part)
    w_fields = (25315).to_bytes(2, "big")  # its order fields checksum
    w = b"\x01\x00" + text(b"W")  # header additions naming market W (id 1)

    def frame(
        flags: int,
        body: bytes = b"",
        fmt: int = 10,
        adds: bytes = w,
        blk: int = block,
        dt: bytes = sv(ns),
        doid: bytes = b"\0",
        cut: int | None = None,
        head_block: int = block,
    ) -> str:
        """A frame of market W after the keyframe, its encoded block cut after ``cut`` bytes."""
        head = {"type": "l4", "v": 6, "block": head_block, "time": time, "sent": ns // 1_000_000 + SENT_AFTER_MS}
        encoded = bytes([flags]) + uv(blk) + dt + bytes([fmt]) + doid + adds + body
        return b64(json.dumps(head, separators=(",", ":")).encode() + b"\n" + encoded[:cut])

    def decoded(t: str = time, diffs: list[Any] | None = None) -> dict[str, Any]:
        return {"block": block, "time": t, "diffs": diffs, "statuses": None, "trades": None}

    def new_bid(px: bytes, sz: bytes) -> bytes:
        """A book diff section of W adding one bid (decoding fails before its checksum)."""
        return section(1, 0, columns({0: uv(0), 1: b"\0", 2: sv(1000), 3: uv(0), 4: bytes(range(1, 21)), 5: px, 6: sz, 9: b"\0\0"}))

    ten_bytes = uv(zz(ns) + (1 << 64))
    assert len(ten_bytes) == 10
    cases = [
        ("a block without events", frame(0), decoded()),
        ("time format 0: no point", frame(0, fmt=0), decoded("2026-11-13T18:00:51")),
        ("time format 1: the point alone", frame(0, fmt=1), decoded("2026-11-13T18:00:51.")),
        ("time format 11", frame(0, fmt=11), None),
        ("a varint of ten bytes, taken modulo 2^64", frame(0, dt=ten_bytes), decoded()),
        ("a varint of eleven bytes", frame(0, doid=b"\x80" * 10 + b"\0"), None),
        ("a message that ends inside its header", frame(0, cut=4), None),
        ("a block number other than the header's", frame(0, head_block=block + 1), None),
        ("an addition to table 6", frame(0, adds=b"\x01\x06" + text(b'"x"')), None),
        ("a table text that isn't JSON", frame(0, adds=b"\x02\x00" + text(b"W") + b"\x01" + text(b"x")), None),
        ("a market name twice in table 0", frame(0, adds=b"\x02\x00" + text(b"W") + b"\x00" + text(b"W")), None),
        ("an empty book diff section", frame(1, section(1, 0, columns({9: w_sum}))), decoded(diffs=[])),
        # a market id the table doesn't have, each with content that a new market would accept
        ("book diffs of a market id the table doesn't have", frame(1, section(2, 0, columns({9: b"\0\0"}))), None),
        ("order statuses of a market id the table doesn't have", frame(2, section(2, 1, columns({15: b"\0\0"}))), None),
        ("a hash section of a market id the table doesn't have", frame(0, section(2, 2, b"")), None),
        ("trades of a market id the table doesn't have", frame(16, section(2, 3, columns({}))), None),
        ("a reserved kind, skipped", frame(0, section(1, 5, b"anything")), decoded()),
        ("a reserved kind compressed", frame(0, section(1, 5, compress(b"anything")[4:], enc=1)), None),
        ("a reserved kind of a market id the table doesn't have", frame(0, section(2, 5, b"")), None),
        ("two hash sections of one market", frame(0, section(1, 2, b"") + section(1, 2, b"")), None),
        ("a hash section with bytes left", frame(0, section(1, 2, bytes(32))), None),
        ("a hash section compressed", frame(0, section(1, 2, b"", enc=1)), None),
        ("section encoding 2", frame(1, section(1, 0, columns({9: w_sum}), enc=2)), None),
        ("a column bit past the section's columns", frame(1, section(1, 0, uv(1 << 9 | 1 << 10) + uv(2) + w_sum)), None),
        ("bytes after a section's columns", frame(1, section(1, 0, columns({9: w_sum}, extra=b"\0"))), None),
        ("bytes left in a column", frame(1, section(1, 0, columns({9: w_sum + b"\0"}))), None),
        ("bytes left in an order status column", frame(2, section(1, 1, columns({0: b"\0", 15: w_fields}))), None),
        ("bytes left in a trade column", frame(16, section(1, 3, columns({1: b"\0"}))), None),
        ("a price of format 20", frame(1, new_bid(uv(zz(5) << 1 | 1) + bytes([20]), uv(zz(1) << 1 | 1) + b"\x01")), None),
        (
            "a size as exact text with a delta",
            frame(1, new_bid(uv(zz(5) << 1 | 1) + b"\x03", uv(zz(1) << 1 | 1) + b"\xff" + text(b"1"))),
            None,
        ),
    ]

    glob, parts = kf.parts()

    def global_part(names: list[bytes]) -> bytes:
        """A global part at the keyframe's block with these market names, the other tables empty."""
        return compress(b"DHL4G\x04" + uv(kf.block) + sv(0) + uv(0) + uv(len(names)) + b"".join(text(n) for n in names) + b"\0" * 5)

    def document(**changes: Any) -> str:
        return b64(replace(kf, **changes).document())

    Keyframe.from_document(base64.b64decode(document(glob=global_part([b""])))).decoder()  # well formed: each case breaks one thing
    keyframes = [
        ("bytes after the global part", document(glob=compress(glob + b"\0"))),
        ("a market name twice in the global part", document(glob=global_part([b"", b"W", b"W"]))),
        ("a market table without the empty name first", document(glob=global_part([b"W"]))),
        (
            "bytes left in a market part's column",
            document(markets=((kf.markets[0][0], compress(longer_last_column(parts[0]))), *kf.markets[1:])),
        ),
        ("bytes after a market part", document(markets=((kf.markets[0][0], compress(parts[0] + b"\0")), *kf.markets[1:]))),
    ]
    path = VECTORS / "l4" / "frames.json"
    vector = {
        "description": FRAMES_DESCRIPTION,
        "cases": [{"name": n, "frame": f, "decoded": d} for n, f, d in cases],
        "keyframes": [{"name": n, "document": d} for n, d in keyframes],
    }
    write_json(path, vector, path.read_text() if path.exists() else "\n")


def build_moved() -> None:
    """spec/vectors/l4/moved.json: the first frame of stream.json, then a frame whose new order
    has the oid of a resting bid of W at another price (spec/l4.md section 7.10). Its checksum
    is the one this client computes; the vector checks where the order went, not the sum."""
    stream = json.loads((VECTORS / "l4" / "stream.json").read_text())
    kf = Keyframe.from_document(base64.b64decode(stream["keyframe"]))
    first = base64.b64decode(stream["frames"][0])

    def after_first() -> Decoder:
        dec = kf.decoder()
        dec.decode(memoryview(first)[envelope(first).body :])
        return dec

    dec = after_first()
    cs = dec.book("W")
    assert cs is not None
    oid, order = next((k, v) for k, v in cs.orders.items() if v[1] == 0)  # a resting bid
    time = json.loads(base64.b64decode(stream["frames"][1]).split(b"\n")[0])["time"]
    ns, block = block_ns(time), dec.block + 1

    def frame(checksum: int) -> bytes:
        diff = {0: uv(0), 1: b"\0", 2: sv(oid - dec.oid_base), 3: uv(0), 4: cs.dict.addr(order[0])}
        diff |= {5: uv(zz(5) << 1 | 1) + b"\x03", 6: uv(zz(1) << 1 | 1) + b"\x01", 9: checksum.to_bytes(2, "big")}
        head = {"type": "l4", "v": 6, "block": block, "time": time, "sent": ns // 1_000_000 + SENT_AFTER_MS}
        body = section(dec.coin_ids["W"], 0, columns(diff))
        encoded = bytes([1]) + uv(block) + sv(ns - dec.block_ns) + bytes([10]) + b"\0" + b"\0" + body
        return json.dumps(head, separators=(",", ":")).encode() + b"\n" + encoded

    try:
        after_first().decode(memoryview(frame(0))[envelope(frame(0)).body :])
        raise AssertionError("checksum 0 accepted")
    except ChecksumMismatch as e:
        checksum = int(str(e).rsplit("ours ", 1)[1])
    moved = frame(checksum)
    decoded = after_first().decode(memoryview(moved)[envelope(moved).body :])
    assert decoded.moved == [("W", 0, dec_str(order[2]))], decoded.moved
    path = VECTORS / "l4" / "moved.json"
    vector = {
        "description": MOVED_DESCRIPTION,
        "keyframe": stream["keyframe"],
        "frames": [stream["frames"][0], b64(moved)],
        "moved": [[m, side, px] for m, side, px in decoded.moved],
    }
    write_json(path, vector, path.read_text() if path.exists() else "\n")


MOVED_DESCRIPTION = (
    "A new order with the oid of a resting one at another price (spec/l4.md section 7.10): the "
    "order leaves its old level without a book diff there. A client joined at `keyframe` reads "
    "`frames` (the first is buffered before the keyframe, as in stream.json); the second block's "
    "`moved` lists the level it left (market, side 0 bid / 1 ask, price), and the books show "
    "the order only at its new price."
)


FRAMES_DESCRIPTION = (
    "Frames and keyframes at the edges of the encoding (spec/l4.md section 7). Each case starts "
    "from a client joined at the keyframe of stream.json and reads the case's `frame`: `decoded` "
    "is its content, as in stream.json's `blocks`, or null: the frame can't be decoded. Every frame "
    "names market W (id 1) in its additions; a book diff section of W ends with W's book checksum "
    "at the keyframe. Each `keyframes` document can't be decoded."
)


def one_per_line(data: dict[str, Any]) -> str:
    """stream.json's layout: a key per line, a list item per line."""
    out = ["{"]
    for i, (k, v) in enumerate(data.items()):
        end = "," if i < len(data) - 1 else ""
        if isinstance(v, list):
            out.append(json.dumps(k) + ": [")
            out += [json.dumps(x, separators=(",", ":")) + ("," if j < len(v) - 1 else "") for j, x in enumerate(v)]
            out.append("]" + end)
        else:
            out.append(f"{json.dumps(k)}: {json.dumps(v)}{end}")
    return "\n".join(out) + "\n}\n"


def write_json(path: Path, data: Any, old: str) -> None:
    """In the file's layout: one-space indent, ending with a newline if it did."""
    path.write_text(json.dumps(data, indent=1) + ("\n" if old.endswith("\n") else ""))


if __name__ == "__main__":
    update_sent()
    build_archive()
    build_frames()
    build_moved()
