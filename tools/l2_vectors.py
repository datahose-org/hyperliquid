"""Encode the L2 messages and snapshots of the client-rule vectors as version 2 binary frames and
snapshot documents (spec/l2.md section 2).

The vectors are written by hand, readable: next to each frame or document its ``decoded`` JSON
text says what it holds. This tool (re)encodes every one from that text, so a case is edited in
its ``decoded`` form and the tool run again; a JSON text message of type ``l2`` (as a case may be
written first) is turned into a frame the same way. Run from the repository root:

    python tools/l2_vectors.py

It rewrites spec/vectors/l2/stream.json and l2/startup.json in place. Deterministic: the same files
for the same dictionary. tools/archive_vectors.py and tools/combined_vectors.py, which write
their L2 frames and documents with the functions here, are run after it.
"""

from __future__ import annotations

import base64
import json
import re
import sys
from pathlib import Path
from typing import Any

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

ROOT = Path(__file__).resolve().parent.parent
VECTORS = ROOT / "spec" / "vectors"
DICT = zstd.ZstdDict((ROOT / "spec" / "l2dict" / "l2.zdict").read_bytes())
MAGIC = b"\x28\xb5\x2f\xfd"
OPTIONS = {
    zstd.CompressionParameter.compression_level: 3,
    zstd.CompressionParameter.checksum_flag: 0,
    zstd.CompressionParameter.dict_id_flag: 0,
}


def dumps(v: Any) -> str:
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False)


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def uvarint(n: int) -> bytes:
    out = bytearray()
    while n >= 0x80:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def part(name: str, entry: bytes) -> bytes:
    raw = name.encode()
    return bytes([len(raw)]) + raw + uvarint(len(entry)) + entry


def compressed(entry: Any) -> bytes:
    z = zstd.compress(dumps(entry).encode(), options=OPTIONS, zstd_dict=DICT)
    assert z.startswith(MAGIC)
    return z[4:]


def header(m: dict[str, Any]) -> bytes:
    head = {"type": "l2", "v": 2, "block": m["block"], "time": m["time"], "sent": m["sent"]}
    return dumps(head).encode() + b"\n"


def frame(m: dict[str, Any]) -> bytes:
    """An L2 message (decoded form) as a frame: its header line, then a part per market."""
    return header(m) + b"".join(part(name, compressed(e)) for name, e in m["coins"].items())


def document(m: dict[str, Any]) -> bytes:
    """A snapshot (decoded form: ``block``, ``time``, ``coins``) as a snapshot document: one
    complete zstd frame per market, in name order."""
    parts, idx, at = [], [], 0
    for name in sorted(m["coins"], key=lambda n: n.encode()):
        p = zstd.compress(dumps(m["coins"][name]).encode(), level=3)
        idx.append([name, at, at + len(p)])
        at += len(p)
        parts.append(p)
    head = {"type": "l2_snapshot", "block": m["block"], "time": m["time"], "v": m.get("v", 2), "enc": "zstd", "idx": idx}
    return dumps(head).encode() + b"\n" + b"".join(parts)


def decoded_frame(m: dict[str, Any]) -> str:
    return dumps({"type": "l2", "v": 2, "block": m["block"], "time": m["time"], "sent": m["sent"], "coins": m["coins"]})


def decoded_snapshot(m: dict[str, Any]) -> str:
    return dumps({"type": "l2_snapshot", "block": m["block"], "time": m["time"], "v": m.get("v", 2), "coins": m["coins"]})


def l2_message(text: str) -> dict[str, Any] | None:
    """A JSON text L2 message (the shorthand a case may be written in, to be encoded), or None for
    any other text."""
    try:
        m = json.loads(text)
    except ValueError:
        return None
    if isinstance(m, dict) and m.get("type") == "l2" and isinstance(m.get("coins"), dict) and "v" not in m:
        return m
    return None


def url(text: str) -> str:
    """References name version 2 documents."""
    return re.sub(r"/l2/(\d{12})\.json\.gz", r"/l2/v2/\1.bin", text)


def frame_step(step: dict[str, Any]) -> dict[str, Any]:
    """A step of a text L2 message, or of a frame given by its ``decoded`` text, as a binary step."""
    if "decoded" in step and "binary" in step:
        m = json.loads(step["decoded"])
    elif isinstance(step.get("message"), str) and (m := l2_message(step["message"])) is not None:  # type: ignore[assignment]
        pass
    else:
        if isinstance(step.get("message"), str):
            step["message"] = url(step["message"])
        return step
    rest = {k: v for k, v in step.items() if k not in ("message", "binary", "decoded")}
    return {"binary": b64(frame(m)), "decoded": decoded_frame(m), **rest}


def snapshot(text_or_decoded: str) -> tuple[str, str | None]:
    """A snapshot's text (JSON with ``coins``, or the ``decoded`` text of a document) → the document
    (base64) and its decoded text; anything else (a document a client can't read) as its bytes."""
    try:
        m = json.loads(text_or_decoded)
    except ValueError:
        m = None
    if isinstance(m, dict) and m.get("type") in ("snapshot", "l2_snapshot") and isinstance(m.get("coins"), dict):
        return b64(document(m)), decoded_snapshot(m)
    return b64(text_or_decoded.encode()), None


def fetched_step(step: dict[str, Any], key: str = "fetched") -> dict[str, Any]:
    body = step[key]
    if body is None:
        return step
    if "decoded" in step:
        doc, dec = snapshot(step["decoded"])
    elif step.get("raw"):  # a document given by its bytes: kept
        return step
    else:
        doc, dec = snapshot(body)
    rest = {k: v for k, v in step.items() if k not in (key, "decoded", "raw")}
    out = {key: doc, **({"decoded": dec} if dec is not None else {"raw": True}), **rest}
    return out


T = "2026-11-13T18:00:%02d.100000000"


def rewrite_cases(cases: list[dict[str, Any]], stream: bool) -> list[dict[str, Any]]:
    """The cases about the binary format itself, written out here; ``stream``: stream.json, which
    also gets the text message case."""
    btc = {"BTC": {"b": [["100.0", "1.0", 1]], "a": [], "c": 49022}}
    books = {"BTC": {"b": [["100.0", "1.0", 1]], "a": [], "c": 49022}}

    def f(block: int, **head: Any) -> dict[str, Any]:
        return {"block": block, "time": T % (block % 60), "sent": 1794592828000 + block, "coins": {}, **head}

    def ref(block: int) -> str:
        return dumps({"type": "snapshot_ref", "stream": "l2", "block": block, "time": T % (block % 60), "sent": 1794592831000 + block,
                      "url": f"https://snapshots.example/l2/v2/{block:012d}.bin"})  # fmt: skip

    def raw_frame(head: str, body: bytes = b"") -> str:
        return b64(head.encode() + b"\n" + body)

    good = part("ETH", compressed({"b": [["3500.5", "10.0", 4]], "a": [], "c": 1}))
    for c in cases:
        if c["name"] == "malformed":
            c["note"] = (
                "A frame whose part is cut short makes the books untrustworthy: resync with an empty buffer, then wait for a usable "
                "reference."
            )
            for s in c["steps"]:
                if s.get("message") == '{"type":"l2","block":402,':
                    s.pop("message")
                    s["binary"] = raw_frame(dumps({"type": "l2", "v": 2, "block": 402, "time": T % 2, "sent": 1794592828140}), good[:-3])
        if c["name"] == "format versions":
            c["note"] = (
                'Every frame says its "v". One that isn\'t an integer, or a frame without "v", is unreadable (resync). A version the '
                'client doesn\'t read stops it, whatever else the frame holds (only the header line, with "type" and "v", stays the same '
                'in every version): resyncing won\'t help, the client must be updated (section 6). After "stop" the client sees nothing '
                "more."
            )
            c["steps"] = [
                {"binary": b64(frame(f(501))), "decoded": decoded_frame(f(501)), "action": "buffer", "buffer": [501]},
                {"message": ref(500), "action": "fetch", "buffer": [501]},
                {
                    "fetched": b64(document({"block": 500, "time": T % 40, "coins": btc})),
                    "decoded": decoded_snapshot({"block": 500, "time": T % 40, "coins": btc}),
                    "action": "snapshot",
                    "applied": [501],
                    "block": 501,
                    "books": books,
                },
                {"binary": b64(frame(f(502))), "decoded": decoded_frame(f(502)), "action": "apply", "block": 502, "books": books},
                {
                    "binary": raw_frame('{"type":"l2","v":"2","block":503,"time":"2026-11-13T18:00:43.1","sent":1794592828503}'),
                    "action": "resync",
                    "buffer": [],
                },
                {
                    "binary": raw_frame('{"type":"l2","block":504,"time":"2026-11-13T18:00:44.1","sent":1794592828504}'),
                    "action": "resync",
                    "buffer": [],
                },
                {"binary": raw_frame('{"type":"l2","v":3,"height":505}', b"\x00\x01anything"), "action": "stop"},
            ]
        if c["name"] in (
            "a reference of a format version the client doesn't read",
            "a snapshot of a format version the client doesn't read",
        ):
            c["name"] = "a snapshot of a format version the client doesn't read"
            c["note"] = (
                "A snapshot reference carries no version; the snapshot document says its own. One the client doesn't read stops it, "
                "whatever else it holds."
            )
            doc = document({"block": 500, "time": T % 40, "coins": btc, "v": 3})
            c["steps"] = [
                {"binary": b64(frame(f(501))), "decoded": decoded_frame(f(501)), "action": "buffer", "buffer": [501]},
                {"message": ref(500), "action": "fetch", "buffer": [501]},
                {"fetched": b64(doc), "raw": True, "action": "stop"},
            ]
    name = "a text message of a type the client doesn't know"
    cases[:] = [c for c in cases if c["name"] != name]
    if not stream:
        return cases
    emptied = {"BTC": {"b": [], "a": [], "c": 0}}
    text_block = dumps({"type": "l2", "v": 1, "block": 602, "time": T % 2, "sent": 1794592828602, "coins": emptied})
    # what a version 1 snapshot held, all of it: only that it isn't a snapshot document makes it fail
    text_snapshot = dumps({"type": "snapshot", "v": 1, "block": 600, "time": T % 0, "sent": 1794592830600, "coins": btc})
    in_sync = {"block": 601, "books": books}
    cases.append({
        "name": name,
        "note": (
            "Only references, notices and stream statuses come as text: a text message that is a JSON object with a \"type\" "
            "the client doesn't know (here \"l2\") is ignored, waiting or in sync; it never enters the buffer or touches the "
            "books (one that isn't a JSON object is unreadable, rule 7). "
            "A fetched body that isn't a snapshot document is a failed fetch (rule 3): the client waits for the next reference."
        ),
        "steps": [
            {"binary": b64(frame(f(601))), "decoded": decoded_frame(f(601)), "action": "buffer", "buffer": [601]},
            {"message": text_block, "action": "ignore", "buffer": [601]},
            {"message": ref(600), "action": "fetch", "buffer": [601]},
            {"fetched": b64(text_snapshot.encode()), "raw": True, "action": "ignore", "buffer": [601]},
            {"message": ref(600), "action": "fetch", "buffer": [601]},
            {
                "fetched": b64(document({"block": 600, "time": T % 0, "coins": btc})),
                "decoded": decoded_snapshot({"block": 600, "time": T % 0, "coins": btc}),
                "action": "snapshot",
                "applied": [601],
                **in_sync,
            },
            {"message": text_block, "action": "ignore", **in_sync},
            {"binary": b64(frame(f(602))), "decoded": decoded_frame(f(602)), "action": "apply", "block": 602, "books": books},
        ],
    })  # fmt: skip
    return cases


def client_vectors(name: str) -> None:
    p = VECTORS / "l2" / name
    d = json.loads(p.read_text())
    for c in d["cases"]:
        c["steps"] = [fetched_step(s) if "fetched" in s else frame_step(s) for s in c["steps"]]
    rewrite_cases(d["cases"], name == "stream.json")
    p.write_text(json.dumps(d, indent=1, ensure_ascii=False) + "\n")


def main() -> None:
    client_vectors("stream.json")
    client_vectors("startup.json")


if __name__ == "__main__":
    main()
