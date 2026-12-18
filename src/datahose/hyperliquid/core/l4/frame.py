"""Decoding frames: the decoder state of a client, frames in, decoded blocks out
(spec/l4.md sections 7.2 to 7.13)."""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from importlib.resources import files
from typing import Any, Final

from datahose.hyperliquid.core.l4.book import (
    FMT_NEWSZ,
    FMT_PX,
    FMT_ST_OSZ,
    FMT_ST_PX,
    FMT_ST_SZ,
    FMT_ST_TPX,
    FMT_SZ,
    AddrDict,
    Attrs,
    CoinState,
    order_fields,
)
from datahose.hyperliquid.core.l4.header import frame_header
from datahose.hyperliquid.core.l4.text import json_text, json_value, line_events, raw_status_fields, reduced_status
from datahose.hyperliquid.core.l4.values import (
    FMT_EXACT,
    SIDE_A,
    SIDE_B,
    SIDES,
    TS_FMT_MAX,
    ZERO,
    Dec,
    dec_add,
    dec_fmt,
    dec_key,
    dec_parse_sz,
    dec_str,
    hex_text,
    ts_str,
)
from datahose.hyperliquid.core.wire import M64, ChecksumMismatch, DecodeError, FrameHeader, Reader, ended

if sys.version_info >= (3, 14):
    from compression import zstd
else:  # pragma: no cover - the backport, same interface
    from backports import zstd


# after every block divisible by this, both sides replace their state by its canonical form
CANON_EVERY: Final[int] = 360

# header flags
H_DIFFS, H_STATUSES, H_DIFFS_RAW, H_STATUSES_RAW, H_FILLS = 1, 2, 4, 8, 16
# section kinds and encodings
KIND_DIFFS, KIND_STATUSES, KIND_HASH, KIND_FILLS = 0, 1, 2, 3
ENC_RAW, ENC_ZSTD = 0, 1
ZSTD_MAGIC: Final[bytes] = b"\x28\xb5\x2f\xfd"
MAX_SECTION: Final[int] = 1 << 28
# global tables
T_COIN, T_BUILDER, T_STATUS, T_TRIG, T_OTYPE, T_TIF = range(6)
N_TABLES: Final[int] = 6
# diff columns, op byte
D_POS, D_OP, D_OID, D_USER, D_ADDR, D_PX, D_SZ, D_IB, D_RAW, D_SUM = range(10)
D_COLS: Final[int] = 10
OP_NEW, OP_UPDATE, OP_REMOVE, OP_RAW = 0, 1, 2, 3
OPF_SIDE_A, OPF_KNOWN, OPF_IB = 4, 8, 16
# status columns, flags
S_POS, S_FLAGS, S_OID, S_TIME, S_USER, S_ADDR, S_BUILDER, S_STATUS, S_PX, S_SZ, S_TS, S_TPX, S_OTYPE, S_CLOID, S_RAW, S_SUM = range(16)
S_COLS: Final[int] = 16
SF_RAW, SF_SIDE_A, SF_TRIGGER, SF_TPSL, SF_REDUCE, SF_HASH, SF_BLOCK_TIME, SF_USER_P, SF_PX_P, SF_SZ_P = (1 << i for i in range(10))
CLOID_NONE, CLOID_DELTA, CLOID_RAW, CLOID_XOR = 0, 1, 2, 3
# trade columns, flags
F_FLAGS, F_TID, F_PX, F_SZ, F_TIME, F_USER, F_ADDR, F_HASH, F_RAW = range(9)
F_COLS: Final[int] = 9
TF_SIDE_A, TF_BUYER, TF_SELLER, TF_HASH, TF_RAW = 1, 2, 4, 8, 16


def add_time(base: int, delta: int) -> int:
    """A time plus its delta: times are signed 64-bit integers (spec/l4.md section 7.1)."""
    t = base + delta
    if not -(1 << 63) <= t < 1 << 63:
        raise DecodeError("timestamp out of range")
    return t


def _columns(data: bytes, n: int) -> list[Reader]:
    r = Reader(data)
    present = r.uv()
    if present >> n:
        raise DecodeError("unknown column")
    lens = [r.uv() if present >> i & 1 else 0 for i in range(n)]
    cols = [Reader(r.take(ln)) for ln in lens]
    r.end()
    return cols


_DICTS: dict[int, Any] = {}


def _decompress(kind: int, payload: bytes) -> bytes:
    if kind == KIND_FILLS:
        zd = None
    elif kind in (KIND_DIFFS, KIND_STATUSES):
        zd = _DICTS.get(kind)
        if zd is None:
            name = "diffs.zdict" if kind == KIND_DIFFS else "statuses.zdict"
            zd = _DICTS[kind] = zstd.ZstdDict(files("datahose.hyperliquid.core").joinpath("l4dict", name).read_bytes())
    else:
        raise DecodeError(f"section kind {kind} is never compressed")
    frame = ZSTD_MAGIC + payload
    try:
        size = zstd.get_frame_info(frame).decompressed_size
    except zstd.ZstdError as e:
        raise DecodeError(f"zstd: {e}") from None
    if size is None or size > MAX_SECTION:
        raise DecodeError("zstd section without valid content size")
    try:
        out = zstd.decompress(frame, zstd_dict=zd)
    except zstd.ZstdError as e:
        raise DecodeError(f"zstd: {e}") from None
    if len(out) != size:
        raise DecodeError("zstd section size mismatch")
    return bytes(out)


def _get_size(cs: CoinState, r: Reader, key: int) -> tuple[bool, Dec]:
    """(True, the size) for a size sent as exact text (a text that fits a number comes back as
    that number), or (False, (signed delta, format)) for a delta (spec/l4.md section 7.5)."""
    x = r.uv()
    if x & 1:
        f = r.byte()
        if f == FMT_EXACT:
            if x != 1:
                raise DecodeError("exact decimal with a delta")
            d = dec_parse_sz(r.str())
            if d is None:
                raise DecodeError("invalid exact decimal")
            return True, d
        cs.fmt[key] = f
    y = x >> 1
    return False, ((y >> 1) ^ -(y & 1), cs.fmt[key])


def _get_dec(cs: CoinState, r: Reader, key: int) -> tuple[int, int]:
    text, w = _get_size(cs, r, key)
    if text:
        raise DecodeError("exact decimal where a price is expected")
    return w


def _read_size(cs: CoinState, r: Reader, key: int, base: Dec, sign: int) -> Dec:
    """A size: sent as text, it is that size, whatever ``base`` is; a delta is added to
    ``base``, which then can't be an exact text."""
    text, w = _get_size(cs, r, key)
    if text:
        return w
    if base[1] == FMT_EXACT:
        raise DecodeError("size coded against an exact decimal")
    return dec_add(base[0], sign * w[0], w[1])


def _user(d: AddrDict, ucol: Reader, acol: Reader) -> tuple[int, bytes]:
    uid = ucol.uv()
    if uid == 0:
        addr = acol.take(20)
        return d.add(addr), addr
    return uid - 1, d.addr(uid - 1)


def _diff_event(user: bytes, oid: int, coin: str, side: int, px: Dec, rbd: Any) -> dict[str, Any]:
    return {"user": hex_text(user), "oid": oid, "coin": coin, "side": SIDES[side], "px": dec_str(px), "raw_book_diff": rbd}


@dataclass(slots=True)
class Decoded:
    """One block. ``diffs`` / ``statuses``: events in the node's order (None: the block has no
    such stream); ``trades``: per market, None if the frame carries no trades."""

    block: int
    time: str
    diffs: list[dict[str, Any]] | None
    statuses: list[dict[str, Any]] | None
    trades: dict[str, list[dict[str, Any]]] | None
    moved: list[tuple[str, int, str]] = field(default_factory=list)  # L4Block.moved


class Decoder:
    """Decoder state of a client: frames in, decoded blocks out."""

    def __init__(self) -> None:
        self.block = 0
        self.books_revision = 0  # tells the client state when to refresh its map of book views
        self.block_ns = 0
        self.oid_base = 0
        self.tables: list[list[str]] = [[""]] + [[] for _ in range(N_TABLES - 1)]
        self.coin_ids: dict[str, int] = {"": 0}
        self.coins: dict[int, CoinState] = {}
        self.parked: dict[str, CoinState] = {}  # markets with a book but no id since the last canonical block

    def book(self, coin: str) -> CoinState | None:
        cid = self.coin_ids.get(coin)
        return self.parked.get(coin) if cid is None else self.coins.get(cid)

    def books(self) -> dict[str, CoinState]:
        out = {self.tables[T_COIN][i]: cs for i, cs in self.coins.items() if i != 0}
        out.update(self.parked)
        return out

    # -- frames

    def decode_message(self, msg: bytes) -> Decoded:
        """A whole binary WebSocket message: header line and encoded block."""
        head, body = frame_header(msg)
        return self.decode_frame(head, msg, body)

    def decode_frame(self, head: FrameHeader, msg: bytes, body: int) -> Decoded:
        """A frame whose header has been read already: the encoded block from ``body`` on."""
        out = self.decode(memoryview(msg)[body:])
        if head.block != out.block:
            raise DecodeError(f"header block {head.block} differs from the encoded block {out.block}")
        return out

    def decode(self, body: bytes | memoryview) -> Decoded:
        """The encoded block of one frame (after the header line)."""
        r = Reader(body)
        known = len(self.tables[T_COIN])
        prev = self.block
        flags = r.byte()
        block = r.uv()
        self.block_ns = add_time(self.block_ns, r.sv())
        bt_fmt = r.byte()
        if bt_fmt > TS_FMT_MAX:
            raise DecodeError(f"timestamp format {bt_fmt} out of range")
        self.oid_base = (self.oid_base + r.sv()) & M64
        for _ in range(r.uv()):
            table = r.byte()
            text = r.str()
            if table >= N_TABLES:
                raise DecodeError(f"unknown table {table}")
            if table == T_COIN:
                if text in self.coin_ids:
                    raise DecodeError(f"market {text!r} twice in the market table")
                self.coin_ids[text] = len(self.tables[T_COIN])
            else:
                json_text(text)
            self.tables[table].append(text)
        diff_raw = r.bytes() if flags & H_DIFFS_RAW else b""
        status_raw = r.bytes() if flags & H_STATUSES_RAW else b""
        self.block = block
        if prev != 0 and block != prev + 1:
            raise DecodeError(f"gap: block {block} after {prev}")
        coin_names = self.tables[T_COIN]
        for cid in range(known, len(coin_names)):
            cs = self.parked.pop(coin_names[cid], None)
            if cs is not None:
                self.coins[cid] = cs
        bt = (self.block_ns, bt_fmt)

        sections: list[tuple[int, int, bytes]] = []
        hashes: dict[int, Reader] = {}
        while not r.empty():
            ck = r.uv()
            enc = r.byte()
            payload = r.bytes()
            coin, kind = ck >> 3, ck & 7
            self._coin_name(coin)
            if kind == KIND_HASH:
                if enc != ENC_RAW or coin in hashes:
                    raise DecodeError("hash section compressed, or two of one market")
                hashes[coin] = Reader(payload)
                continue
            if enc == ENC_ZSTD:
                payload = _decompress(kind, payload)
            elif enc != ENC_RAW:
                raise DecodeError(f"unknown section encoding {enc}")
            sections.append((coin, kind, payload))

        devs: list[tuple[int, dict[str, Any]]] = []
        moved: list[tuple[str, int, str]] = []
        sevs: list[tuple[int, dict[str, Any]]] = []
        for want in (KIND_DIFFS, KIND_STATUSES):
            for coin, kind, payload in sections:
                if kind != want:
                    continue
                name = self._coin_name(coin)
                cs = self.coins.setdefault(coin, CoinState())
                cs.block_ms = self.block_ns // 1_000_000
                cs.revision += kind == KIND_DIFFS
                empty = cs.is_empty()
                try:
                    if kind == KIND_DIFFS:
                        self._diffs(cs, name, payload, devs, moved)
                    else:
                        self._statuses(cs, name, payload, hashes.get(coin), bt, sevs)
                finally:
                    # Statuses can open or empty a market through its trigger orders alone.
                    if coin and cs.is_empty() != empty:
                        self.books_revision += 1
        ended(list(hashes.values()))
        trades: dict[str, list[dict[str, Any]]] | None = {} if flags & H_FILLS else None
        for coin, kind, payload in sections:
            if kind == KIND_FILLS:
                name = self._coin_name(coin)
                t = _trades(self.coins.setdefault(coin, CoinState()), payload, self.block_ns // 1_000_000)
                if trades is not None:
                    trades[name] = t
        for coin, kind, _ in sections:
            if kind == KIND_DIFFS:
                self.coins[coin].finish_block(self.block_ns)

        diffs: list[dict[str, Any]] | None = None
        if flags & H_DIFFS_RAW:
            diffs = line_events(diff_raw)
        elif flags & H_DIFFS:
            diffs = [e for _, e in sorted(devs, key=lambda x: x[0])]
        statuses: list[dict[str, Any]] | None = None
        if flags & H_STATUSES_RAW:
            statuses = [reduced_status(json.dumps(e)) for e in line_events(status_raw)]
        elif flags & H_STATUSES:
            statuses = [e for _, e in sorted(sevs, key=lambda x: x[0])]
        if block % CANON_EVERY == 0:
            self._canonicalize()
        return Decoded(block, ts_str(*bt), diffs, statuses, trades, moved)

    def _coin_name(self, cid: int) -> str:
        if cid >= len(self.tables[T_COIN]):
            raise DecodeError(f"unknown table id {cid}")
        return self.tables[T_COIN][cid]

    def _table(self, t: int, i: int) -> str:
        vals = self.tables[t]
        if i >= len(vals):
            raise DecodeError(f"unknown table id {i}")
        return vals[i]

    def _canonicalize(self) -> None:
        names = self.tables[T_COIN]
        for cid, cs in self.coins.items():
            if cid != 0:
                self.parked[names[cid]] = cs
        self.coins = {}
        self.parked = {n: cs for n, cs in self.parked.items() if not cs.is_empty()}
        for cs in self.parked.values():
            cs.canonicalize()
        self.block_ns = self.oid_base = 0
        self.tables = [[""]] + [[] for _ in range(N_TABLES - 1)]
        self.coin_ids = {"": 0}

    def _diffs(
        self, cs: CoinState, coin: str, payload: bytes, out: list[tuple[int, dict[str, Any]]], moved: list[tuple[str, int, str]]
    ) -> None:
        c = _columns(payload, D_COLS)
        block = self.block
        last_pos, prev_new, last_ref = -1, self.oid_base, self.oid_base
        while not c[D_OP].empty():
            last_pos += 1 + c[D_POS].uv()
            op = c[D_OP].byte()
            side = SIDE_A if op & OPF_SIDE_A else SIDE_B
            code = op & 3
            if code == OP_RAW:
                out.append((last_pos, json_value(c[D_RAW].take(c[D_RAW].uv()))))
                continue
            if code == OP_NEW:
                oid = prev_new = last_ref = (prev_new + c[D_OID].sv()) & M64
                uid, user = _user(cs.dict, c[D_USER], c[D_ADDR])
                d, fmt = _get_dec(cs, c[D_PX], FMT_PX)
                px = dec_add(cs.last_px[side], d, fmt)
                cs.last_px[side] = px[0]
                sz = _read_size(cs, c[D_SZ], FMT_SZ, ZERO, 1)
                ib = None
                if op & OPF_IB:
                    k = c[D_IB].uv()
                    if k == 0:
                        ib = (oid + c[D_IB].sv()) & M64
                    else:
                        level = cs.levels.get((side, dec_key(px)), [])
                        if not 1 <= k <= len(level):
                            raise DecodeError("insertBefore index outside level")
                        ib = level[len(level) - k]
                new: dict[str, Any] = {"sz": dec_str(sz)}
                if ib is not None:
                    new["insertBefore"] = ib
                out.append((last_pos, _diff_event(user, oid, coin, side, px, {"new": new})))
                if (o := cs.orders.get(oid)) is not None and (o[1] != side or dec_key(o[2]) != dec_key(px)):
                    moved.append((coin, o[1], dec_str(o[2])))  # it rested elsewhere: apply_new takes it out there
                cs.apply_new(oid, [uid, side, px, sz], ib, block)
                cs.pending.append(oid)
                continue
            oid = last_ref = (last_ref + c[D_OID].sv()) & M64
            if op & OPF_KNOWN:
                o = cs.orders.get(oid)
                if o is None:
                    raise DecodeError(f"known order {oid} not in book")
                user, side, px = cs.dict.addr(o[0]), o[1], o[2]
                if code == OP_UPDATE:
                    orig, newsz = o[3], _read_size(cs, c[D_SZ], FMT_NEWSZ, o[3], -1)
            else:
                _, user = _user(cs.dict, c[D_USER], c[D_ADDR])
                d, fmt = _get_dec(cs, c[D_PX], FMT_PX)
                px = dec_add(cs.last_px[side], d, fmt)
                cs.last_px[side] = px[0]
                if code == OP_UPDATE:
                    orig = _read_size(cs, c[D_SZ], FMT_SZ, ZERO, 1)
                    newsz = _read_size(cs, c[D_SZ], FMT_NEWSZ, orig, -1)
            if code == OP_UPDATE:
                out.append(
                    (last_pos, _diff_event(user, oid, coin, side, px, {"update": {"origSz": dec_str(orig), "newSz": dec_str(newsz)}}))
                )
                cs.apply_update(oid, newsz)
            else:
                out.append((last_pos, _diff_event(user, oid, coin, side, px, "remove")))
                cs.apply_remove(oid, block)
        sent = int.from_bytes(c[D_SUM].take(2), "big")
        ended(c)
        if sent != (ours := cs.sum):
            raise ChecksumMismatch(f"checksum mismatch {coin} block {block}: server {sent}, ours {ours}")

    def _statuses(
        self, cs: CoinState, coin: str, payload: bytes, hashes: Reader | None, bt: tuple[int, int], out: list[tuple[int, dict[str, Any]]]
    ) -> None:
        c = _columns(payload, S_COLS)
        block = self.block
        block_ms = bt[0] // 1_000_000
        last_pos, prev_oid = -1, self.oid_base
        while not c[S_FLAGS].empty():
            last_pos += 1 + c[S_POS].uv()
            flags = c[S_FLAGS].uv()
            if flags & SF_RAW:
                raw = c[S_RAW].str()
                out.append((last_pos, reduced_status(raw)))
                if coin:
                    f = raw_status_fields(raw)
                    if f is not None:
                        cs.apply_status(*f, block_ns=bt[0])
                continue
            side = SIDE_A if flags & SF_SIDE_A else SIDE_B
            oid = prev_oid = (prev_oid + c[S_OID].sv()) & M64
            resting = cs.lookup(oid, block)

            if flags & SF_BLOCK_TIME:
                time = bt
            else:
                tf = c[S_TIME].byte()
                if tf > TS_FMT_MAX:
                    raise DecodeError(f"timestamp format {tf} out of range")
                time = (add_time(bt[0], c[S_TIME].sv()), tf)
            if flags & SF_USER_P:
                user = cs.dict.addr(_predicted(resting, oid)[0])
                uid = cs.st_dict.get_or_add(user)
            else:
                uid, user = _user(cs.st_dict, c[S_USER], c[S_ADDR])
            if hashes is not None and flags & SF_HASH:
                hashes.take(32)  # not part of the decoded content
            self._table(T_BUILDER, c[S_BUILDER].uv())
            status = self._table(T_STATUS, c[S_STATUS].uv())
            if flags & SF_PX_P:
                limit_px = _predicted(resting, oid)[2]
            else:
                d, fmt = _get_dec(cs, c[S_PX], FMT_ST_PX)
                limit_px = dec_add(cs.st_last_px[side], d, fmt)
            cs.st_last_px[side] = limit_px[0]
            sz = _predicted(resting, oid)[3] if flags & SF_SZ_P else _read_size(cs, c[S_SZ], FMT_ST_SZ, ZERO, 1)
            orig_sz = _read_size(cs, c[S_SZ], FMT_ST_OSZ, sz, 1)
            timestamp = add_time(block_ms, c[S_TS].sv())
            trig_cond = self._table(T_TRIG, c[S_OTYPE].uv())
            order_type = self._table(T_OTYPE, c[S_OTYPE].uv())
            tif = self._table(T_TIF, c[S_OTYPE].uv())
            is_trigger = bool(flags & SF_TRIGGER)
            d, fmt = _get_dec(cs, c[S_TPX], FMT_ST_TPX)
            trigger_px = dec_add(limit_px[0] if is_trigger else 0, d, fmt)
            kind = c[S_CLOID].byte()
            if kind == CLOID_NONE:
                cloid = None
            else:
                prev = cs.st_dict.cloids[uid]
                if kind == CLOID_RAW:
                    cloid = int.from_bytes(c[S_CLOID].take(16), "big")
                elif prev is None:
                    raise DecodeError("cloid delta without previous")
                elif kind == CLOID_DELTA:
                    cloid = (prev + c[S_CLOID].sv()) & ((1 << 128) - 1)
                elif kind == CLOID_XOR:
                    mask = int.from_bytes(c[S_CLOID].take(2), "big")
                    x = bytes(c[S_CLOID].byte() if mask >> (15 - i) & 1 else 0 for i in range(16))
                    cloid = prev ^ int.from_bytes(x, "big")
                else:
                    raise DecodeError(f"unknown cloid kind {kind}")
                cs.st_dict.cloids[uid] = cloid
            a = Attrs(
                timestamp,
                orig_sz,
                trig_cond,
                is_trigger,
                trigger_px,
                bool(flags & SF_TPSL),
                bool(flags & SF_REDUCE),
                order_type,
                tif,
                cloid,
            )
            order = order_fields(coin, side, limit_px, sz, oid, a)
            ev = {"time": ts_str(*time), "user": hex_text(user), "status": json.loads(status), "order": order}
            out.append((last_pos, ev))
            cs.apply_status(oid, user, status, side, limit_px, sz, a, bt[0])
        cs.finish_block(bt[0])
        sent = int.from_bytes(c[S_SUM].take(2), "big")
        ended(c)
        if sent != cs.asum:
            raise ChecksumMismatch(f"order fields checksum mismatch {coin} block {block}: server {sent}, ours {cs.asum}")


def _predicted(resting: list[Any] | None, oid: int) -> list[Any]:
    if resting is None:
        raise DecodeError(f"status predicts from order {oid} not in book")
    return resting


def _trades(cs: CoinState, payload: bytes, block_ms: int) -> list[dict[str, Any]]:
    c = _columns(payload, F_COLS)
    out: list[dict[str, Any]] = []
    prev_tid = prev_px = 0
    while not c[F_FLAGS].empty():
        flags = c[F_FLAGS].uv()
        if flags & TF_RAW:
            out.append(json_value(c[F_RAW].take(c[F_RAW].uv())))
            continue
        tid = prev_tid = (prev_tid + c[F_TID].sv()) & M64
        prev_px = (prev_px + c[F_PX].sv()) & M64
        px = (prev_px, dec_fmt(c[F_PX].byte()))
        v, f = c[F_SZ].uv(), c[F_SZ].byte()
        if f == FMT_EXACT:
            sz = dec_parse_sz(c[F_SZ].str()) if v == 0 else None
            if sz is None:
                raise DecodeError("invalid exact decimal")
        else:
            sz = (v, dec_fmt(f))
        time = add_time(block_ms, c[F_TIME].sv())
        users: list[str | None] = [None, None]
        for i, bit in enumerate((TF_BUYER, TF_SELLER)):
            if flags & bit:
                uid = c[F_USER].uv()
                users[i] = hex_text(c[F_ADDR].take(20) if uid == 0 else cs.dict.addr(uid - 1))
        h = hex_text(c[F_HASH].take(32)) if flags & TF_HASH else None
        side = "A" if flags & TF_SIDE_A else "B"
        out.append({"side": side, "px": dec_str(px), "sz": dec_str(sz), "time": time, "hash": h, "tid": tid, "users": users})
    ended(c)
    return out
