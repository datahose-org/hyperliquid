"""Builds client.json: the rules of spec/posmap.md section 5 (l2.md section 5 as l4.md section 5
applies them) run on the keyframe and frames of stream.json, by a reference model written from
the spec with reference_decoder.py, not from our client. Same format as vectors/l4/client.json.

    python make_client_vectors.py
"""

import base64
import json
import struct
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from reference_decoder import h32, hdr, item, keyframe, sections, zstd  # noqa: E402 (after the path is set)

S = json.loads((HERE / "stream.json").read_text())
KF = base64.b64decode(S["keyframe"])
FR = [base64.b64decode(f) for f in S["frames"]]
KH, KBOOK = keyframe(KF)
KB = KH["block"]


class Stop(Exception):
    """A frame of an unknown version: the client stops."""


class Client:
    def __init__(s):
        s.B = s.book = s.fetching = s.kept = s.lost = None
        s.buf = []
        s.notices = set()
        s.status = None  # the newest stream status of this connection

    def resync(s, first=None):  # rule 8: empty buffer, except after a gap
        if s.B is not None and s.lost is None:
            s.lost = s.B
        s.B = s.book = s.fetching = s.kept = None
        s.buf = [] if first is None else [first]

    def connected(s, how):  # rule 10
        s.status = None  # a status belongs to its connection
        if not (how == "resume" and s.B is not None):
            s.resync()
        return "keep" if s.B is not None else "resync"

    def text(s, t):
        try:
            m = json.loads(t)
            assert isinstance(m, dict)
        except (ValueError, AssertionError):
            s.resync()
            return "resync"
        if m.get("type") == "notice":
            if m["id"] in s.notices:
                return "ignore"
            s.notices.add(m["id"])
            return "notice"
        if m.get("type") == "stream_status":  # l2.md section 2
            st, d, sent = m.get("state"), m.get("delayedS"), m.get("sent")
            if m.get("stream") != "posmap" or st not in ("delayed", "recovered") or type(d) is not int or d < 0 or type(sent) is not int:
                return "ignore"
            s.status = st
            return "status"
        if m.get("type") != "snapshot_ref":
            return "ignore"
        if not isinstance(m.get("stream"), str):  # l2.md section 2: unreadable
            s.resync()
            return "resync"
        if m["stream"] != "posmap" or s.B is not None:
            return "ignore"
        if not s.buf or s.buf[0][0] > m["block"] + 1:
            return "ignore"  # rule 2
        if s.fetching is not None:
            s.kept = m["block"]  # rule 2: usable during a fetch, kept (the last one)
            return "ignore"
        s.fetching = m["block"]
        return "fetch"

    def instead(s):  # rules 2 and 3: the fetch brought nothing, or is of no use; fetch the one kept if usable
        k, s.kept = s.kept, None
        s.fetching = k if k is not None and s.buf and s.buf[0][0] <= k + 1 else None
        return s.fetching is not None

    def binary(s, raw):
        try:
            h, _ = hdr(raw)
            if h.get("type") != "posmap":
                raise ValueError("not a posmap frame")
            if type(h.get("v")) is not int:  # missing, or 2.0: unreadable
                raise ValueError("bad v")
            if h["v"] != 2:
                raise Stop
            b = h["block"]
            if type(b) is not int:
                raise ValueError("bad block")
        except ValueError:
            s.resync()
            return "resync"
        return s.frame(b, raw)

    def frame(s, b, raw):
        if s.B is None:  # rule 1
            if s.buf and b <= s.buf[-1][0]:
                return "ignore"
            if s.buf and b != s.buf[-1][0] + 1:
                s.buf = []
            s.buf.append((b, raw))
            if s.fetching is not None and s.buf[0][0] > s.fetching + 1 and s.instead():  # rule 2: dropped
                return "fetch"
            return "buffer"
        if b <= s.B:
            return "ignore"
        if b > s.B + 1:
            s.resync((b, raw))
            return "resync"
        try:
            secs = sections(hdr(raw)[1])
        except ValueError:
            s.resync()
            return "resync"
        for m, ents, ck in secs:
            if not s.book.apply(m, ents, ck):
                s.resync()
                return "resync"
        s.B = b
        return "apply"

    def fetched(s, doc):  # rule 3
        if s.fetching is None:
            return {"action": "ignore"}
        ref, s.fetching = s.fetching, None
        try:
            if doc is None:
                raise ValueError("fetch failed")
            h, book = keyframe(doc)
            if h["block"] != ref:
                raise ValueError("not the reference's block")
        except ValueError:
            return {"action": "fetch" if s.instead() else "ignore"}
        out = {"action": "keyframe"}
        s.kept = None
        lost, s.lost = s.lost, None
        s.B, s.book = h["block"], book
        buf, s.buf = s.buf, []
        out["applied"] = [b for b, raw in buf if s.frame(b, raw) == "apply"]
        if lost is not None and h["block"] > lost:
            out["missed"] = [lost + 1, h["block"]]
        return out

    def state(s):
        if s.B is None:
            out = {"buffer": [b for b, _ in s.buf]}
        else:
            out = {"block": s.B, "markets": {m: {"positions": len(p), "c": s.book.sum[m]} for m, p in sorted(s.book.p.items()) if p}}
        return out if s.status is None else {**out, "status": s.status}


def b64(b):
    return base64.b64encode(b).decode()


def ref_text(block):
    return json.dumps(
        {
            "type": "snapshot_ref",
            "stream": "posmap",
            "block": block,
            "time": KH["time"],
            "sent": 1796342516900,
            "url": f"https://snapshots.example/posmap/v2/{block:012d}.bin",
        },
        separators=(",", ":"),
    )


def with_header(raw, **kw):
    h, body = hdr(raw)
    return json.dumps({**h, **kw}, separators=(",", ":")).encode() + b"\n" + body


def enc_varint(v):
    out = bytearray()
    while v >= 0x80:
        out.append(v & 0x7F | 0x80)
        v >>= 7
    return bytes(out + bytes([v]))


def enc_section(m, ents, ck, in_order=True):
    out = enc_varint(len(m.encode())) + m.encode() + enc_varint(len(ents))
    for a, s, e in sorted(ents) if in_order else ents:
        out += a + enc_varint(s << 1 if s >= 0 else (-s << 1) - 1) + enc_varint(e)
    return out + struct.pack(">I", ck)


def after(m, ents):  # a market's checksum after these changes on the keyframe
    p = dict(KBOOK.p[m])
    for a, s, e in ents:
        p.pop(a, None)
        if s != 0:
            p[a] = (s, e)
    return sum(h32(item(a, *v)) for a, v in p.items()) & 0xFFFFFFFF


# the first frame with sections, as the block after frame 0: the frames between change nothing, so its
# checksums hold there too
first = with_header(FR[next(i for i, f in enumerate(FR) if hdr(f)[1])], block=KB + 2)
bad_ck = bytearray(first)
bad_ck[-1] ^= 1
damaged = with_header(first, block=KB + 3)[:-2]
# a frame of the first block after the keyframe (frame 0 is empty) that opens and closes positions:
# two io:SOXL positions close, a new account opens a long; a para:SMCI position's cost basis becomes unknown
soxl, smci = sorted(KBOOK.p["io:SOXL"].items()), sorted(KBOOK.p["para:SMCI"].items())
new = bytes(19) + b"\x01"
ch_soxl = [(soxl[0][0], 0, 0), (soxl[1][0], 0, 0), (new, 100_000_000, 25_000_000)]
ch_smci = [(smci[0][0], smci[0][1][0], 0)]
opens = FR[0] + enc_section("io:SOXL", ch_soxl, after("io:SOXL", ch_soxl)) + enc_section("para:SMCI", ch_smci, after("para:SMCI", ch_smci))


def ruled_out(m, ents):
    """A section the format rules out, with the checksum a client that read it anyway would
    compute: only the format checks can refuse it."""
    return enc_section(m, ents, after(m, ents), in_order=False)


h0, b0 = hdr(KF)
idx = []
body = b""
for i, (m, a, e) in enumerate(h0["idx"]):
    d = bytearray(zstd.decompress(b0[a:e]))
    if i == 0:
        d[-1] ^= 1  # first part: wrong checksum
    c = zstd.compress(bytes(d))
    idx.append([m, len(body), len(body) + len(c)])
    body += c
BAD_KF = json.dumps({**h0, "idx": idx}, separators=(",", ":")).encode() + b"\n" + body
NOTICE = json.dumps(
    {
        "type": "notice",
        "id": "format-3",
        "level": "warning",
        "sent": 1796342517000,
        "text": "Format 3 starts on 2027-01-15; update your client.",
    },
    separators=(",", ":"),
)


def status(state, delayed, sent):
    return json.dumps(
        {"type": "stream_status", "stream": "posmap", "state": state, "sent": sent, "delayedS": delayed}, separators=(",", ":")
    )


DOCS = {"keyframe": KF, "bad_keyframe": BAD_KF, None: None}


def run(name, note, steps):
    c = Client()
    out = []
    for n, st in enumerate(steps):
        try:
            if "connected" in st:
                r = {"action": c.connected(st["connected"])}
            elif "frame" in st:
                r = {"action": c.binary(FR[st["frame"]])}
            elif "binary" in st:
                r = {"action": c.binary(base64.b64decode(st["binary"]))}
            elif "message" in st:
                r = {"action": c.text(st["message"])}
            else:
                r = c.fetched(DOCS[st["fetched"]])
        except Stop:
            assert n == len(steps) - 1, "a client that stopped sees nothing more"
            out.append({**st, "action": "stop"})
            break
        out.append({**st, **r, **c.state()})
    return {"name": name, "note": note, "steps": out}


def F(*ix):
    return [{"frame": i} for i in ix]


REF = {"message": ref_text(KB)}
JOIN = [*F(0), REF, {"fetched": "keyframe"}]
cases = [
    run(
        "join and follow",
        "Frames 0-2 are buffered; the reference to the keyframe of the block before frame 0 is usable, the "
        "keyframe loads and the buffered frames are applied after it; frame 3 is applied, its repeat ignored; a reference "
        "while in sync is ignored.",
        [*F(0, 1, 2), REF, {"fetched": "keyframe"}, *F(3, 3), REF, *F(4)],
    ),
    run(
        "gap",
        "After frame 1, frame 3 arrives: a gap. The client resyncs and keeps frame 3 as the first of a new buffer; the "
        "old reference no longer reaches back to it, so it waits.",
        JOIN + F(1, 3, 4) + [REF],
    ),
    run(
        "unreadable",
        "The first frame of stream.json with sections, sent as the block after frame 0 (the frames between "
        "change nothing), applies; the same cut short as the next block can't be read: resync with an empty buffer. Text that "
        "isn't JSON and a binary message without a header line do the same.",
        [*JOIN, {"binary": b64(first)}, {"binary": b64(damaged)}, *F(3), {"message": "garbage"}, {"binary": b64(b"no header line")}],
    ),
    *[
        run(
            f"ruled out by the format: {why}",
            f"A frame of the block after frame 0 whose sections section 7.2 rules out ({why}) can't be read: "
            "resync with an empty buffer. Its checksums are those of the positions read anyway: only the format "
            "refuses it.",
            [*JOIN, {"binary": b64(with_header(FR[0] + body, block=KB + 2))}],
        )
        for why, body in (
            ("addresses out of order", ruled_out("io:SOXL", [(bytes(19) + b"\x02", 1, 1), (bytes(19) + b"\x01", 1, 1)])),
            ("an address twice", ruled_out("io:SOXL", [(bytes(19) + b"\x01", 1, 1), (bytes(19) + b"\x01", 2, 1)])),
            ("a closed position with a cost basis", ruled_out("io:SOXL", [(soxl[0][0], 0, 5)])),
            ("markets out of order", ruled_out("para:SMCI", []) + ruled_out("io:SOXL", [])),
        )
    ],
    run(
        "checksum mismatch",
        "A section whose checksum differs from the client's (the first frame of stream.json with sections, sent as the "
        "block after frame 0, its last byte flipped) means the "
        "positions differ: resync with an empty buffer, the frame isn't kept (l2.md rule 8). The next frame starts a new buffer.",
        [*JOIN, {"binary": b64(bytes(bad_ck))}, *F(2)],
    ),
    run(
        "waiting",
        "A reference with nothing buffered is ignored, so is one older than the buffer's first block - 1. A "
        "reference to a later block is usable, but the keyframe it gets is for another block: wait. A failed fetch: wait. "
        "Then the right keyframe joins.",
        [
            REF,
            *F(0, 1),
            {"message": ref_text(KB - 360)},
            {"message": ref_text(KB + 1)},
            {"fetched": "keyframe"},
            REF,
            {"fetched": None},
            REF,
            {"fetched": "keyframe"},
        ],
    ),
    run(
        "keyframe checksum mismatch",
        'A keyframe whose first part\'s checksum differs from its positions ("bad_keyframe") is unreadable: wait for the next reference.',
        [*F(0), REF, {"fetched": "bad_keyframe"}, REF, {"fetched": "keyframe"}],
    ),
    run(
        "positions open and close",
        "A frame (made up for this vector, on the real keyframe) closes two io:SOXL positions "
        "(s8 = 0), opens a new one, and sets a para:SMCI position's cost basis to unknown (e = 0); the checksums agree.",
        [{"binary": b64(opens)}, REF, {"fetched": "keyframe"}, *F(1, 2)],
    ),
    run(
        "notices and versions",
        "A notice is shown once per id and changes nothing; a text message of an unknown type is "
        "ignored. A frame whose v isn't an integer (2.0) is unreadable: resync. A frame of an encoding version the "
        "client doesn't know stops it: resyncing won't help.",
        [
            {"message": NOTICE},
            *F(0),
            {"message": NOTICE},
            {"message": '{"type":"news","text":"x"}'},
            REF,
            {"fetched": "keyframe"},
            {"binary": b64(with_header(FR[1], v=2.0))},
            {"binary": b64(with_header(FR[1], v=3))},
        ],
    ),
    run(
        "stream statuses",
        "A stream status changes nothing but the client's status, waiting or in sync; a state the client doesn't "
        "know, a status of another stream and one without `stream` are dropped. A new connection starts with none, "
        "also one that resumes.",
        [
            {"message": status("delayed", 12, 1796342517000)},
            *F(0),
            {"message": status("recovered", 14, 1796342517100)},
            REF,
            {"fetched": "keyframe"},
            {"message": status("delayed", 5, 1796342520000)},
            {"message": status("paused", 6, 1796342521000)},
            {"message": status("recovered", 6, 1796342521100).replace('"stream":"posmap"', '"stream":"l4"')},
            {"message": status("recovered", 6, 1796342521200).replace('"stream":"posmap",', "")},
            {"connected": "resume"},
            *F(1),
        ],
    ),
    run(
        "references of other streams",
        "A reference names its stream (l2.md section 2): one of another stream is ignored, even when its block would be "
        "usable, and before anything else of it is read (it may have other fields), as is an L2 message; one without "
        "`stream` is "
        "unreadable: resync with an empty buffer.",
        [
            *F(0),
            {"message": ref_text(KB).replace('"stream":"posmap"', '"stream":"l4"')},
            {"message": '{"type":"snapshot_ref","stream":"future","height":"x"}'},
            {"message": '{"type":"l2","v":9,"block":"x"}'},
            {"message": ref_text(KB).replace('"stream":"posmap",', "")},
        ],
    ),
    run(
        "resume",
        "In sync after frame 3, the client reconnects asking for the frames after it: it keeps its positions, the "
        "repeated frame 3 is ignored and frame 4 applies. A connection that doesn't resume drops the positions.",
        [*F(0, 1, 2), REF, {"fetched": "keyframe"}, *F(3), {"connected": "resume"}, *F(3, 4), {"connected": "new"}],
    ),
    run(
        "a reference during a failed fetch",
        "The reference is sent again while its keyframe is fetched: usable, so kept (l2.md rule 2). The fetch fails: "
        "the reference kept is fetched at once, instead of waiting for the next one, and joins.",
        [*F(0), REF, *F(1), REF, {"fetched": None}, {"fetched": "keyframe"}, *F(2)],
    ),
    run(
        "a reference during an unusable keyframe",
        'The same when the keyframe fetched can\'t be used ("bad_keyframe"); a failure of the second fetch, with '
        "nothing kept, waits for the next reference.",
        [*F(0), REF, REF, {"fetched": "bad_keyframe"}, {"fetched": None}, REF, {"fetched": "keyframe"}],
    ),
    run(
        "a gap during the fetch drops the reference kept",
        "A gap in the buffer (frame 2 after frame 0) drops the fetch and the reference kept with it: neither reaches "
        "back to frame 2. The dropped fetch's keyframe is ignored.",
        [*F(0), REF, REF, *F(2), {"fetched": "keyframe"}],
    ),
]
d = {
    "definition": "Steps in the order the client sees them, on the keyframe and frames of stream.json. A step is a stream "
    'message: "frame" (the index of a frame in stream.json), "binary" (a binary message, base64) or "message" (a text '
    'message); or the result of fetching the keyframe the last "fetch" step referred to: "fetched" ("keyframe": the '
    'keyframe of stream.json; "bad_keyframe": the document in this file\'s "bad_keyframe", base64; null: the fetch '
    'failed); or a new connection: "connected" ("resume" or "new", as in the L2 vectors; action "keep" or "resync"). '
    "Then the client's action and its state afterwards: while in sync its block and every market with positions "
    "(the number of positions and the checksum c of section 4); while waiting the blocks of its buffered frames. A "
    '"keyframe" step lists the buffered blocks it applied after the keyframe, and the blocks it leaves missed ("missed": '
    'first and last) if there are any; and "status" as in the L2 vectors. After "stop" the client sees nothing more.',
    "bad_keyframe": b64(BAD_KF),
    "cases": cases,
}
(HERE / "client.json").write_text(json.dumps(d, indent=1) + "\n")
for c in cases:
    print(c["name"], [s["action"] for s in c["steps"]])
