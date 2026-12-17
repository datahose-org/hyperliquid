"""Builds spec/vectors/archive/playback.json: L2 archive files as records, and the blocks a
player must give for them (spec/archive.md section 4). The expected blocks are written here by
hand from the spec, not computed by our player; tests/test_vectors.py checks our player
against them.

    python tools/archive_vectors.py
"""

from __future__ import annotations

import base64
import calendar
import io
import json
import sys
from pathlib import Path
from typing import Any

from l2_vectors import b64, decoded_frame, decoded_snapshot, frame
from l2_vectors import document as snapshot_doc

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

OUT = Path(__file__).resolve().parent.parent / "spec" / "vectors" / "archive" / "playback.json"
EPOCH_MS = calendar.timegm((2026, 11, 13, 18, 0, 0)) * 1000


def _time(block: int) -> tuple[str, int]:
    s = block % 60
    return f"2026-11-13T18:{block // 60 % 60:02d}:{s:02d}.100000000", EPOCH_MS + block * 1000 + 100


def _text(m: dict[str, Any]) -> str:
    return json.dumps(m, separators=(",", ":"))


def l2(block: int, btc: int | None = None) -> dict[str, Any]:
    """The L2 frame of ``block`` (a binary message, kind 2); ``btc``: with a BTC level change carrying that checksum."""
    t, ms = _time(block)
    coins = {} if btc is None else {"BTC": {"b": [["100.0", "1.0", 1]], "a": [], "c": btc}}
    m = {"block": block, "time": t, "sent": ms + 40, "coins": coins}
    return {"binary": b64(frame(m)), "decoded": decoded_frame(m)}


def ref(block: int, stream: str | None = "l2") -> dict[str, Any]:
    """The reference to the snapshot of ``block``; ``stream`` None: without the field, as a version 2 file holds it."""
    t, ms = _time(block)
    url = f"https://snapshots.example/l2/v2/{block:012d}.bin"
    m: dict[str, Any] = {"type": "snapshot_ref", "block": block, "time": t, "sent": ms + 3000, "url": url}
    return {"message": _text(m if stream is None else {"type": "snapshot_ref", "stream": stream, **m})}


GOOD_C = 49022  # the checksum of a book with the one bid 100.0 × 1.0 (vectors/l2/startup.json)


def snapshot(block: int, c: int = GOOD_C, v: int = 2) -> dict[str, str]:
    """The snapshot document of ``block`` (base64), and what it holds."""
    t, _ = _time(block)
    m = {"block": block, "time": t, "v": v, "coins": {"BTC": {"b": [["100.0", "1.0", 1]], "a": [], "c": c}}}
    return {"binary": b64(snapshot_doc(m)), "decoded": decoded_snapshot(m)}


def document(block: int, doc: dict[str, str] | None = None) -> dict[str, Any]:
    return {"document": {"reference": block, **(snapshot(block) if doc is None else doc)}}


def file_document(block: int, doc: dict[str, str] | None = None) -> dict[str, Any]:
    return {"file_document": {"reference": block, **(snapshot(block) if doc is None else doc)}}


def failed(block: int) -> dict[str, Any]:
    return {"failed": block}


CONNECTED = {"connected": True}


def raw(kind: int, data: bytes) -> dict[str, Any]:
    """A record of ``kind`` with these bytes, whatever they are (to damage a file)."""
    return {"record": {"kind": kind, "data": base64.b64encode(data).decode()}}


def partial(data: bytes) -> dict[str, Any]:
    """Bytes that don't make a whole record: the file's content ends inside one."""
    return {"partial": base64.b64encode(data).decode()}


def f(*records: dict[str, Any], coins: list[str] | None = None, v: int = 3) -> dict[str, Any]:
    return {"coins": coins, **({"v": v} if v != 3 else {}), "records": list(records)}


def exactly(data: bytes) -> dict[str, Any]:
    """A file of exactly these bytes (an empty one, or one cut inside its header)."""
    return {"bytes": base64.b64encode(data).decode()}


def zstd_frame(content: bytes) -> bytes:
    """``content`` as one zstd frame: what a file of that content holds."""
    out = io.BytesIO()
    with zstd.ZstdFile(out, "wb") as z:
        z.write(content)
    return out.getvalue()


def play(files: list[int], blocks: list[int], stop: bool = False, damaged: list[int] | None = None) -> dict[str, Any]:
    return {"files": files, "blocks": blocks, **({"stop": True} if stop else {}), **({"damaged": damaged} if damaged else {})}


# after damage in the first file (its last block played: 12), the second file goes on: 14 is a gap,
# the reference to 13 is usable (l2.md rule 2) and its document joins
AFTER = f(l2(14), ref(13), document(13), l2(15))
HEADER_START = bytes([0]) + (1_000_000_000).to_bytes(8, "little")  # kind 0 and part of its time: cut inside the header


CASES = [
    {
        "name": "a fetch, a failed fetch, the next reference",
        "note": "The fetch of 10 fails; the client takes the next reference, and its document joins.",
        "files": [f(l2(11), ref(10), failed(10), l2(12), ref(11), document(11), l2(13))],
        "play": [play([0], [11, 12, 13])],
    },
    {
        "name": "a reference kept during a failed fetch",
        "note": "The reference to 11 comes while 10 is fetched (l2.md rule 2); the fetch fails, and the client "
        "fetches 11 at once (rule 3). The document of 11 is loaded: the client found 11 usable.",
        "files": [f(l2(11), ref(10), l2(12), ref(11), failed(10), document(11), l2(13))],
        "play": [play([0], [11, 12, 13])],
    },
    {
        "name": "a document for a dropped fetch",
        "note": "A gap in the buffer (31 after 21) makes the reference to 20 useless; its late document, of a "
        "version this player can't read, is ignored unread. The next reference joins.",
        "files": [f(l2(21), ref(20), l2(31), document(20, snapshot(20, v=3)), ref(30), document(30), l2(32))],
        "play": [play([0], [30, 31, 32])],
    },
    {
        "name": "a document of a version the player doesn't read",
        "note": "The client's own fetch brought it: playback stops, as the client did.",
        "files": [f(l2(11), ref(10), document(10, snapshot(10, v=3)), l2(12))],
        "play": [play([0], [], stop=True)],
    },
    {
        "name": "a file on its own: the client's fetch of a later reference",
        "note": "A new file starts waiting at its reference (20), where the client was in sync. The client found a "
        "checksum mismatch (23) and fetched 23; the recorder's fetch of 20 failed (no record). On its own, the "
        "file loads 23, which came while 20 was pending; the checksum of 23 is in the snapshot, not checked again.",
        "files": [f(l2(21), ref(20), l2(22), l2(23, btc=1), l2(24), ref(23), document(23), l2(25))],
        "play": [play([0], [23, 24, 25])],
    },
    {
        "name": "a new file starts with its reference's own block",
        "note": "The reference to 20 came before the message of 21 (as from a cache process): the new file holds the "
        "message of 20, so the reference is usable on its own. Played after the first file, the copy of 20 is "
        "a repeat; the first file never got in sync, so the second file's document starts playback there too.",
        "files": [f(CONNECTED, l2(19), l2(20)), f(l2(20), ref(20), file_document(20), l2(21), l2(22))],
        "play": [play([1], [20, 21, 22]), play([0, 1], [20, 21, 22])],
    },
    {
        "name": "a document for the file, once in sync",
        "note": "Playback was in sync in the first file, then lost it (a gap, 15 after 12). The second file's "
        "document is the recorder's: the client didn't have it, so it is ignored. On its own the file starts with it.",
        "files": [
            f(l2(11), ref(10), document(10), l2(12), l2(15)),
            f(l2(16), ref(15), file_document(15), l2(17)),
        ],
        "play": [play([0, 1], [10, 11, 12]), play([1], [15, 16, 17])],
    },
    {
        "name": "a document for the file, never in sync",
        "note": "The first file's fetch failed without a record; its only snapshot fails its checksum. Playback "
        "never got in sync, so the second file's document starts it, as on its own.",
        "files": [
            f(l2(11), ref(10), document(10, snapshot(10, c=1)), *(l2(b) for b in range(12, 21))),
            f(l2(21), ref(20), l2(22), file_document(20), l2(23)),
        ],
        "play": [play([0, 1], [20, 21, 22, 23]), play([1], [20, 21, 22, 23])],
    },
    {
        "name": "a document for the file that doesn't bring playback in sync",
        "note": "The recorder's snapshot of 20 fails its checksum: playback goes on as without it. The reference "
        "to 21 that came before it is still usable, and the client's document of 21 joins.",
        "files": [f(l2(21), ref(20), l2(22), ref(21), file_document(20, snapshot(20, c=1)), document(21), l2(23))],
        "play": [play([0], [21, 22, 23])],
    },
    {
        "name": "a document for the file of a version the player doesn't read",
        "note": "The recorder's: playback goes on as without it, and loads the client's.",
        "files": [f(l2(21), ref(20), l2(22), ref(21), file_document(20, snapshot(20, v=3)), document(21), l2(23))],
        "play": [play([0], [21, 22, 23])],
    },
    {
        "name": "a resync forgets the references before it",
        "note": "A new connection while waiting starts again: the buffer starts at 21 again, but the reference to 20 "
        "came before the new connection, so its document is ignored.",
        "files": [f(l2(21), ref(20), CONNECTED, l2(21), file_document(20), l2(22))],
        "play": [play([0], [])],
    },
    {
        "name": "files of other markets start again",
        "note": "The second file was recorded for BTC only: it starts as a new connection, from its own reference, "
        "though its blocks continue the first file's.",
        "files": [
            f(l2(11), ref(10), document(10), l2(12), coins=["BTC", "ETH"]),
            f(l2(13), ref(12), document(12), l2(14), coins=["BTC"]),
        ],
        "play": [play([0, 1], [10, 11, 12, 12, 13, 14])],
    },
    {
        "name": "a file of other markets without records",
        "note": "A file of other markets that holds only its header, or only a record of a kind the player doesn't "
        "know (skipped), changes nothing: the next file, of the first file's markets, goes on from the first.",
        "files": [
            f(l2(11), ref(10), document(10), l2(12), coins=["BTC"]),
            f(coins=["ETH"]),
            f(l2(13), l2(14), coins=["BTC"]),
            f(raw(9, b"later"), coins=["ETH"]),
        ],
        "play": [play([0, 1, 2], [10, 11, 12, 13, 14]), play([0, 3, 2], [10, 11, 12, 13, 14])],
    },
    {
        "name": "a text record that isn't UTF-8",
        "note": "Damage inside a record is read like damage of the file itself: playback keeps what came before (up to "
        "12), says the file is damaged, and goes on with the next file as if the damaged one ended there.",
        "files": [f(l2(11), ref(10), document(10), l2(12), raw(1, b'{"type":"snapshot_ref","block":13,\xff}'), l2(13)), AFTER],
        "play": [play([0, 1], [10, 11, 12, 13, 14, 15], damaged=[0])],
    },
    {
        "name": "a document record without its reference block",
        "note": "A document record shorter than its 8-byte reference block is damage, as a text that isn't UTF-8.",
        "files": [f(l2(11), ref(10), document(10), l2(12), raw(3, b"\x01\x02"), l2(13)), AFTER],
        "play": [play([0, 1], [10, 11, 12, 13, 14, 15], damaged=[0])],
    },
    {
        "name": "a file that ends inside a record",
        "note": "The recorder stopped while writing: the file's content ends inside a record. Playback keeps what came "
        "before, says so, and goes on with the next file.",
        "files": [f(l2(11), ref(10), document(10), l2(12), partial(bytes([1]) + (5).to_bytes(8, "little"))), AFTER],
        "play": [play([0, 1], [10, 11, 12, 13, 14, 15], damaged=[0])],
    },
    {
        "name": "files without a header",
        "note": "A recording that stopped right after opening its file leaves it empty, or cut inside its header: "
        "nothing to play. The player says so and goes on with the next file; the stream comes from the first file "
        "with a header.",
        "files": [exactly(b""), f(l2(11), ref(10), document(10), l2(12)), exactly(zstd_frame(HEADER_START)), AFTER],
        "play": [play([0, 1, 2, 3], [10, 11, 12, 13, 14, 15], damaged=[0, 2])],
    },
    {
        "name": "a version 2 file",
        "note": "A version 2 file is read too: its references have no stream, and are the file's stream's. Played "
        "after it, a version 3 file of the same stream and markets goes on with the same books.",
        "files": [f(l2(11), ref(10, None), document(10), l2(12), v=2), f(l2(13), ref(12), l2(14))],
        "play": [play([0], [10, 11, 12]), play([0, 1], [10, 11, 12, 13, 14])],
    },
]

DEFINITION = (
    "Cases of L2 archive files (spec/archive.md), and the blocks a player gives for them. Each case "
    'has "files", each with the "coins" of its header and its "records" after the header, in order (a '
    'file\'s "v", 3 if absent, is its header\'s version: 2 has "channel" where 3 has "stream"): '
    '"message" (a text message, kind 1), "binary" (a binary message, kind 2: an L2 frame, base64; "decoded" shows '
    'what it holds), "connected" (kind 4), "document" (kind 3) and "file_document" (kind 6), each with the block of '
    'its "reference" and the document, base64, in "binary" ("decoded" shows what it holds), and "failed" (kind 5, '
    'the reference\'s block). A record\'s time doesn\'t matter here. "play" lists playbacks: "files" (indexes '
    'into "files", played one after the other) and the "blocks" the player gives, in order; with "stop", '
    'the player then stops: a version it doesn\'t read. A "record" of a "kind" with any "data" (base64): '
    'damage, or a kind the player doesn\'t know. Damaged files: "partial" bytes (base64) with which the '
    'content ends inside a record, and files of exactly some "bytes" (base64; no header). "damaged": the '
    'files a playback could only play in part, or not at all (indexes into "files"), which a player tells '
    "its user."
)


def main() -> None:
    OUT.write_text(json.dumps({"definition": DEFINITION, "cases": CASES}, indent=1) + "\n")


if __name__ == "__main__":
    main()
