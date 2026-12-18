"""Keyframe documents: their parts and the decoder state they load (spec/l4.md sections 2 and 7.14)."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Final

from datahose.hyperliquid.core.l4.book import N_FMT, AddrDict, Attrs, CoinState, Trigger
from datahose.hyperliquid.core.l4.frame import N_TABLES, T_COIN, Decoder, add_time
from datahose.hyperliquid.core.l4.header import READS, TYPE_KEYFRAME, VERSION, keyframe_header, keyframe_ranges
from datahose.hyperliquid.core.l4.text import json_text
from datahose.hyperliquid.core.l4.values import FMT_EXACT, Dec, dec_fmt, dec_key, dec_parse_sz
from datahose.hyperliquid.core.wire import DecodeError, Reader, check_version, ended, unzstd


def _magic(r: Reader, magic: bytes) -> None:
    if r.take(5) != magic:
        raise DecodeError("bad keyframe magic")
    if r.byte() != 4:
        raise DecodeError("unsupported keyframe part version")


@dataclass(frozen=True, slots=True)
class Keyframe:
    """The parts of a keyframe document a client loads, still compressed: the global part and
    the wanted markets' parts (spec/l4.md section 2)."""

    block: int
    time: str
    glob: bytes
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
        return cls(head["block"], head["time"], parts[0][1], tuple(parts[1:]), head["v"])

    @classmethod
    def from_document(cls, doc: bytes, coins: Iterable[str] | None = None) -> Keyframe:
        """From a whole keyframe document."""
        head, body = keyframe_header(doc)
        return cls.from_parts(head, [(name, doc[body + a : body + b]) for name, a, b in keyframe_ranges(head, coins)])

    def document(self) -> bytes:
        """A keyframe document holding just these parts (what an archive stores)."""
        idx, at = [], len(self.glob)
        for name, part in self.markets:
            idx.append([name, at, at + len(part)])
            at += len(part)
        head = {
            "type": TYPE_KEYFRAME,
            "block": self.block,
            "time": self.time,
            "v": self.v,
            "enc": "zstd",
            "global": [0, len(self.glob)],
            "idx": idx,
        }
        return json.dumps(head, separators=(",", ":")).encode() + b"\n" + self.glob + b"".join(part for _, part in self.markets)

    def parts(self) -> tuple[bytes, list[bytes]]:
        """Decompressed global part and market parts."""
        return unzstd(self.glob), [unzstd(p) for _, p in self.markets]

    def check(self) -> None:
        """What loading these parts takes, however they came (a document, ranges, made by hand):
        a version this client reads (:class:`UnknownVersion`), every market part named, each
        market once (:class:`DecodeError`). All parts, before any are left out as unwanted."""
        check_version({"v": self.v}, READS)
        names = [name for name, _ in self.markets]
        if not all(names) or len(set(names)) != len(names):
            raise DecodeError("a part without a name, or a market with two parts")

    def decoder(self) -> Decoder:
        """The decoder state after :attr:`block`, its parts checked first (:meth:`check`). Raises
        :class:`DecodeError` if the global part is of another block than the document (spec/l4.md
        section 5)."""
        self.check()
        d = load(*self.parts(), [name for name, _ in self.markets])
        if d.block != self.block:
            raise DecodeError(f"global part at block {d.block}, document at {self.block}")
        return d


def keyframe_parts(doc: bytes, coins: set[str] | None = None) -> tuple[bytes, list[bytes]]:
    """Decompressed global part and market parts (all, or those in ``coins``) of a whole
    keyframe document."""
    return Keyframe.from_document(doc, coins).parts()


def load(glob: bytes, coins: list[bytes], names: list[str] | None = None) -> Decoder:
    """Join after a keyframe: its global part and the parts of the wanted markets
    (decompressed). With ``names`` (the document's, part by part), each part must be of its
    named market. A market twice is unreadable, however the parts came (spec/l4.md section 2)."""
    d = Decoder()
    r = Reader(glob)
    _magic(r, b"DHL4G")
    d.block, d.block_ns, d.oid_base = r.uv(), r.sv(), r.uv()
    d.tables = [[r.str() if t == T_COIN else json_text(r.str()) for _ in range(r.uv())] for t in range(N_TABLES)]
    r.end()
    d.coin_ids = {n: i for i, n in enumerate(d.tables[T_COIN])}
    if d.tables[T_COIN][:1] != [""] or len(d.coin_ids) != len(d.tables[T_COIN]):
        raise DecodeError("keyframe market table without the empty name first, or with a name twice")
    seen: set[str] = set()
    for i, part in enumerate(coins):
        name, block, cs = read_coin_keyframe(part)
        if block != d.block:
            raise DecodeError(f"market keyframe at block {block}, global at {d.block}")
        if names is not None and names[i] != name:
            raise DecodeError(f"keyframe part for {names[i]} holds {name}")
        if name in seen:
            raise DecodeError(f"{name} with two parts")
        seen.add(name)
        cid = d.coin_ids.get(name)
        if cid is None:
            d.parked[name] = cs
        else:
            d.coins[cid] = cs
    return d


_A_TRIGGER, _A_TPSL, _A_REDUCE, _A_CLOID, _A_ORIG_SZ = 1, 2, 4, 8, 16
# coin keyframe columns
(C_LSIDE, C_LPXV, C_LPXF, C_OID, C_LVL, C_UID, C_SZV, C_SZF, C_XPX, C_XQ, C_TOID, C_TUSER, C_TSIDE, C_TLPX, C_TSZ) = range(15)
C_OATTRS: Final[int] = 15
C_TATTRS: Final[int] = 21
N_COLS: Final[int] = 27


def _kf_dec(r: Reader) -> Dec:
    v, fmt = r.uv(), r.byte()
    if fmt == FMT_EXACT:
        d = dec_parse_sz(r.str()) if v == 0 else None
        if d is None:
            raise DecodeError("invalid exact decimal")
        return d
    return (v, dec_fmt(fmt))


def _kf_dict(r: Reader) -> AddrDict:
    d = AddrDict()
    for _ in range(r.uv()):
        uid, addr = r.uv(), r.take(20)
        r.uv()  # last used
        cloid = int.from_bytes(r.take(16), "big") if r.byte() else None
        while len(d.addrs) <= uid:
            d.addrs.append(None)
            d.cloids.append(None)
        d.addrs[uid] = addr
        d.cloids[uid] = cloid
        d.ids[addr] = uid
    return d


def _kf_attrs(c: list[Reader], base: int, syms: list[str], sz: Dec, prev_ts: list[int]) -> Attrs:
    flags = c[base].byte()
    prev_ts[0] = add_time(prev_ts[0], c[base + 1].sv())
    orig = sz if flags & _A_ORIG_SZ else _kf_dec(c[base + 2])

    def sym() -> str:
        i = c[base + 3].uv()
        if i >= len(syms):
            raise DecodeError("keyframe text id out of range")
        return syms[i]

    tc, ot, tif = sym(), sym(), sym()
    tpx = _kf_dec(c[base + 4])
    cloid = int.from_bytes(c[base + 5].take(16), "big") if flags & _A_CLOID else None
    return Attrs(prev_ts[0], orig, tc, bool(flags & _A_TRIGGER), tpx, bool(flags & _A_TPSL), bool(flags & _A_REDUCE), ot, tif, cloid)


def read_coin_keyframe(data: bytes) -> tuple[str, int, CoinState]:
    """One market part of a keyframe (decompressed): its name, block and state."""
    r = Reader(data)
    _magic(r, b"DHL4C")
    name, block = r.str(), r.uv()
    cs = CoinState()
    cs.last_px = [r.uv(), r.uv()]
    cs.st_last_px = [r.uv(), r.uv()]
    cs.fmt = list(r.take(N_FMT))
    cs.dict, cs.st_dict = _kf_dict(r), _kf_dict(r)
    syms = [json_text(r.str()) for _ in range(r.uv())]
    users = [r.take(20) for _ in range(r.uv())]
    n_levels, n_orders, n_triggers = r.uv(), r.uv(), r.uv()
    c = [Reader(r.bytes()) for _ in range(N_COLS)]
    r.end()
    levels: list[tuple[int, Dec, list[int]]] = []
    prev: dict[int, int] = {}
    for _ in range(n_levels):
        side = c[C_LSIDE].byte()
        v = prev.get(side, 0) + c[C_LPXV].sv()
        prev[side] = v
        levels.append((side, (v, dec_fmt(c[C_LPXF].byte())), []))
    orders: list[list[Any]] = []
    oid, prev_ts = 0, [0]
    for i in range(n_orders):
        oid += c[C_OID].uv()
        lv = c[C_LVL].uv()
        if lv >= len(levels):
            raise DecodeError("keyframe level out of range")
        side, px, q = levels[lv]
        q.append(i)
        uid = c[C_UID].uv()
        v, f = c[C_SZV].uv(), c[C_SZF].byte()
        if f == FMT_EXACT:
            sz = dec_parse_sz(c[C_SZV].str()) if v == 0 else None
            if sz is None:
                raise DecodeError("invalid exact decimal")
        else:
            sz = (v, dec_fmt(f))
        orders.append([oid, [uid, side, px, sz], _kf_attrs(c, C_OATTRS, syms, sz, prev_ts)])
    for _ in range(c[C_XPX].uv()):
        i, px = c[C_XPX].uv(), _kf_dec(c[C_XPX])
        if i >= len(orders):
            raise DecodeError("keyframe order index out of range")
        orders[i][1][2] = px
    for _ in range(c[C_XQ].uv()):
        lv = c[C_XQ].uv()
        q = [c[C_XQ].uv() for _ in range(c[C_XQ].uv())]
        if lv >= len(levels) or sorted(q) != sorted(levels[lv][2]):
            raise DecodeError("keyframe queue does not match its level")
        levels[lv] = (levels[lv][0], levels[lv][1], q)
    for _, _, q in levels:
        for i in q:
            oid, o, a = orders[i]
            level = cs.levels.setdefault((o[1], dec_key(o[2])), [])
            level.append(oid)
            cs.orders[oid] = o
            cs.sum = (cs.sum + cs._item(level, len(level) - 1)) & 0xFFFF
            cs.set_attrs(oid, a)
    oid = 0
    for _ in range(n_triggers):
        oid += c[C_TOID].uv()
        u = c[C_TUSER].uv()
        if u & 1:
            user = cs.dict.addr(u >> 1)
        elif (u >> 1) < len(users):
            user = users[u >> 1]
        else:
            raise DecodeError("keyframe user id out of range")
        side = c[C_TSIDE].byte()
        lpx, sz = _kf_dec(c[C_TLPX]), _kf_dec(c[C_TSZ])
        cs.add_trigger(oid, Trigger(user, side, lpx, sz, _kf_attrs(c, C_TATTRS, syms, sz, prev_ts)))
    ended(c)
    return name, block, cs
