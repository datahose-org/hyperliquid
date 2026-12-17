"""Independent PositionMap decoder written from spec/posmap.md only.

    python reference_decoder.py stream.json   # decode the vector, compare with its expected blocks
    python reference_decoder.py example       # the worked example of section 7.4

Needs Python 3.14 (compression.zstd) or the backports.zstd package.
"""

import base64
import json
import struct
import sys
import zlib

try:
    from compression import zstd
except ImportError:
    from backports import zstd
M = 0xFFFFFFFF


def h32(b):
    h = zlib.crc32(b) & M
    h ^= h >> 16
    h = h * 0x85EBCA6B & M
    h ^= h >> 13
    h = h * 0xC2B2AE35 & M
    h ^= h >> 16
    return h


def item(a, s, e):
    return a + struct.pack("<q", s) + struct.pack("<Q", e)


def varint(b, i):
    v = sh = 0
    while True:
        if i >= len(b) or sh > 63:
            raise ValueError("bad varint")
        c = b[i]
        i += 1
        v |= (c & 0x7F) << sh
        sh += 7
        if c < 0x80:
            return v, i


def take(b, i, n):
    if i + n > len(b):
        raise ValueError("truncated")
    return b[i : i + n], i + n


def section(b, i):  # ValueError if unreadable
    n, i = varint(b, i)
    m, i = take(b, i, n)
    m = m.decode()
    cnt, i = varint(b, i)
    ents = []
    for _ in range(cnt):
        a, i = take(b, i, 20)
        z, i = varint(b, i)
        s = (z >> 1) ^ -(z & 1)
        e, i = varint(b, i)
        if not -(2**63) <= s < 2**63 or e >= 2**64:
            raise ValueError("out of range")
        if ents and ents[-1][0] >= a:  # section 7.2: by address, none twice
            raise ValueError("addresses out of order")
        if s == 0 and e != 0:  # a closed position has no cost basis
            raise ValueError("closed with a cost basis")
        ents.append((a, s, e))
    ck, i = take(b, i, 4)
    return m, ents, struct.unpack(">I", ck)[0], i


class Book:
    def __init__(s):
        s.p = {}
        s.sum = {}

    def apply(s, m, ents, ck):
        d = s.p.setdefault(m, {})
        t = s.sum.get(m, 0)
        for a, sz, e in ents:
            if a in d:
                t -= h32(item(a, *d.pop(a)))
            if sz != 0:
                d[a] = (sz, e)
                t += h32(item(a, sz, e))
        t &= M
        s.sum[m] = t
        return t == ck


def hdr(doc):
    nl = doc.index(b"\n")
    h = json.loads(doc[:nl])
    if not isinstance(h, dict):
        raise ValueError("bad header")
    return h, doc[nl + 1 :]


def keyframe(doc):  # header and positions; ValueError if unreadable or a part's checksum disagrees
    h, body = hdr(doc)
    if h.get("type") != "posmap_keyframe" or type(h.get("v")) is not int or h.get("v") != 2 or h.get("enc") != "zstd":
        raise ValueError("not a v2 keyframe")
    bk = Book()
    for m, a, b in h["idx"]:
        try:
            d = zstd.decompress(body[a:b])
        except zstd.ZstdError as e:
            raise ValueError(e) from None
        mm, ents, ck, end = section(d, 0)
        if mm != m or end != len(d) or any(s == 0 for _, s, _ in ents):
            raise ValueError("bad part " + m)
        if not bk.apply(m, ents, ck):
            raise ValueError("checksum of " + m)
    return h, bk


def sections(body):
    i = 0
    out = []
    while i < len(body):
        m, ents, ck, i = section(body, i)
        if out and out[-1][0].encode() >= m.encode():  # section 7.2: markets in byte order, none twice
            raise ValueError("markets out of order")
        out.append((m, ents, ck))
    return out


def main(path):
    with open(path) as f:
        S = json.load(f)
    h, bk = keyframe(base64.b64decode(S["keyframe"]))
    blk = h["block"]
    nsec = 0
    for f, want in zip(S["frames"], S["blocks"], strict=True):
        h, body = hdr(base64.b64decode(f))
        assert h["type"] == "posmap" and h["v"] == 2 and h["block"] == blk + 1
        blk = h["block"]
        for m, ents, ck in sections(body):
            nsec += 1
            assert bk.apply(m, ents, ck), (blk, m)
        assert want["block"] == blk and want["checksums"] == {m: bk.sum[m] for m in sorted(bk.sum)}, blk
        for m, ps in want["positions"].items():
            assert ps == [["0x" + a.hex(), s, e] for a, (s, e) in sorted(bk.p[m].items())], (blk, m)
    print("frames to", blk, "sections", nsec, "all as expected")


if __name__ == "__main__":
    if sys.argv[1] == "example":
        a = bytes.fromhex("00000000000dfd47d200dc26e4e5c79b7e6de984")
        b = bytes.fromhex("000000236c4916f5d00f9964af6c7018cf720000")
        i1, i2 = item(a, 10_000_000, 6_650_000_000), item(b, -51_306_000, 12_089_779_040)
        print(i1.hex(), hex(h32(i1)), hex(h32(i2)), hex((h32(i1) + h32(i2)) & M))
    else:
        main(sys.argv[1])
