"""The state of one market: its book, order fields, trigger orders and checksums
(spec/l4.md sections 7.4, 7.10 and 7.12)."""

from __future__ import annotations

import json
import struct
from dataclasses import dataclass
from typing import Any, Final

from datahose.hyperliquid.core.l4.values import FMT_EXACT, SIDE_B, SIDES, TPX_NONE, Dec, dec_bytes, dec_key, dec_str, hex_text
from datahose.hyperliquid.core.wire import DecodeError, h16

# Hyperliquidity (spot market maker): its orders come without order statuses
HYPERLIQUIDITY: Final[bytes] = b"\xff" * 20

# per-coin decimal format memories
FMT_PX, FMT_SZ, FMT_NEWSZ, FMT_ST_PX, FMT_ST_SZ, FMT_ST_OSZ, FMT_ST_TPX = range(7)
N_FMT: Final[int] = 7


@dataclass(slots=True)
class Attrs:
    """Order fields beyond the book core; enum fields hold raw JSON text (``"Alo"`` with its
    quotes, ``null``)."""

    timestamp: int
    orig_sz: Dec
    trig_cond: str
    is_trigger: bool
    trigger_px: Dec
    is_tpsl: bool
    reduce_only: bool
    order_type: str
    tif: str
    cloid: int | None

    def bytes(self) -> bytes:
        flags = self.is_trigger | self.is_tpsl << 1 | self.reduce_only << 2 | (self.cloid is not None) << 3
        out = [
            struct.pack("<q", self.timestamp),
            dec_bytes(self.orig_sz),
            dec_bytes(self.trigger_px),
            bytes([flags]),
            (self.cloid or 0).to_bytes(16, "little"),
        ]
        for s in (self.trig_cond, self.order_type, self.tif):
            b = s.encode()
            out.append(struct.pack("<I", len(b)) + b)
        return b"".join(out)


def order_fields(coin: str, side: int, limit_px: Dec, sz: Dec, oid: int, a: Attrs) -> dict[str, Any]:
    """An order object of spec/l4.md section 4, as order statuses carry it."""
    return {
        "coin": coin,
        "side": SIDES[side],
        "limitPx": dec_str(limit_px),
        "sz": dec_str(sz),
        "oid": oid,
        "timestamp": a.timestamp,
        "triggerCondition": json.loads(a.trig_cond),
        "isTrigger": a.is_trigger,
        "triggerPx": dec_str(a.trigger_px),
        "isPositionTpsl": a.is_tpsl,
        "reduceOnly": a.reduce_only,
        "orderType": json.loads(a.order_type),
        "origSz": dec_str(a.orig_sz),
        "tif": json.loads(a.tif),
        "cloid": None if a.cloid is None else hex_text(a.cloid.to_bytes(16, "big")),
    }


def default_attrs(block_ns: int, sz: Dec, user: bytes) -> Attrs:
    """Fields of an order that rests without an order status."""
    tif = '"Alo"' if user == HYPERLIQUIDITY else '"Gtc"'
    return Attrs(block_ns // 1_000_000, sz, '"N/A"', False, TPX_NONE, False, False, '"Limit"', tif, None)


@dataclass(slots=True)
class Trigger:
    user: bytes
    side: int
    limit_px: Dec
    sz: Dec
    attrs: Attrs


def _attrs_hash(oid: int, a: Attrs) -> int:
    return h16(struct.pack("<Q", oid) + a.bytes())


def _trigger_hash(oid: int, t: Trigger) -> int:
    return h16(b"T" + struct.pack("<Q", oid) + t.user + bytes([t.side]) + dec_bytes(t.limit_px) + dec_bytes(t.sz) + t.attrs.bytes())


def order_hash(oid: int, ahead: int, user: bytes, side: int, px: Dec, sz: Dec) -> int:
    """``ahead``: the oid of the order ahead in the queue, the order's own for the first."""
    return h16(struct.pack("<QQ", oid, ahead) + user + bytes([side]) + dec_bytes(px) + dec_bytes(sz))


class AddrDict:
    """Per-market address table: ids in the order the addresses were added."""

    __slots__ = ("addrs", "cloids", "ids")

    def __init__(self) -> None:
        self.addrs: list[bytes | None] = []
        self.ids: dict[bytes, int] = {}
        self.cloids: list[int | None] = []

    def add(self, addr: bytes) -> int:
        self.ids[addr] = len(self.addrs)
        self.addrs.append(addr)
        self.cloids.append(None)
        return len(self.addrs) - 1

    def addr(self, uid: int) -> bytes:
        a = self.addrs[uid] if 0 <= uid < len(self.addrs) else None
        if a is None:
            raise DecodeError(f"unknown address id {uid}")
        return a

    def get_or_add(self, addr: bytes) -> int:
        uid = self.ids.get(addr)
        return self.add(addr) if uid is None else uid


class CoinState:
    """Book, trigger orders and decoder state of one market."""

    def __init__(self) -> None:
        self.dict = AddrDict()  # addresses of book diffs
        self.st_dict = AddrDict()  # addresses of order statuses (and their last cloid)
        self.orders: dict[int, list[Any]] = {}  # oid -> [uid, side, px, sz]
        self.levels: dict[tuple[int, int], list[int]] = {}  # (side, price key) -> oids, front fills first
        self.last_px = [0, 0]
        self.st_last_px = [0, 0]
        self.fmt = [0] * N_FMT
        self.removed: dict[int, list[Any]] = {}
        self.removed_block = 0
        self.sum = 0
        self.attrs: dict[int, Attrs] = {}
        self.triggers: dict[int, Trigger] = {}
        self.asum = 0
        self.pending: list[int] = []
        self.block_ms = 0  # the block being applied: the time of an order whose fields aren't set yet
        self.revision = 0  # counts the blocks with book diffs for it: an L4Book.orders walk checks it

    def is_empty(self) -> bool:
        return not self.orders and not self.triggers

    def _item(self, level: list[int], i: int) -> int:
        """The book checksum item of the i-th order of a queue: it names the order ahead."""
        oid = level[i]
        o = self.orders[oid]
        return order_hash(oid, level[i - 1] if i else oid, self.dict.addr(o[0]), o[1], o[2], o[3])

    def _items(self, level: list[int], start: int, stop: int) -> int:
        return sum(self._item(level, i) for i in range(max(start, 0), min(stop, len(level))))

    def apply_new(self, oid: int, o: list[Any], ib: int | None, block: int) -> None:
        if oid in self.orders:
            self.apply_remove(oid, block)
        level = self.levels.setdefault((o[1], dec_key(o[2])), [])
        pos = _rindex(level, ib) if ib is not None else None
        if pos is None:
            pos = len(level)
        old = self._items(level, pos, pos + 1)  # the order behind gets a new one ahead
        level.insert(pos, oid)
        self.orders[oid] = o
        self.sum = (self.sum - old + self._items(level, pos, pos + 2)) & 0xFFFF

    def apply_update(self, oid: int, sz: Dec) -> None:
        old = self.orders.get(oid)
        if old is None:
            return
        level = self.levels[(old[1], dec_key(old[2]))]
        pos = _rindex(level, oid)
        assert pos is not None
        before = self._item(level, pos)
        self.orders[oid] = [old[0], old[1], old[2], sz]
        self.sum = (self.sum - before + self._item(level, pos)) & 0xFFFF

    def apply_remove(self, oid: int, block: int) -> None:
        o = self.orders.get(oid)
        if o is None:
            return
        key = (o[1], dec_key(o[2]))
        level = self.levels[key]
        pos = _rindex(level, oid)
        assert pos is not None
        old = self._items(level, pos, pos + 2)  # the order behind gets a new one ahead
        del level[pos]
        del self.orders[oid]
        self.sum = (self.sum - old + self._items(level, pos, pos + 1)) & 0xFFFF
        if not level:
            del self.levels[key]
        a = self.attrs.pop(oid, None)
        if a is not None:
            self.asum = (self.asum - _attrs_hash(oid, a)) & 0xFFFF
        if self.removed_block != block:
            self.removed.clear()
            self.removed_block = block
        self.removed[oid] = o

    def set_attrs(self, oid: int, a: Attrs) -> None:
        if oid not in self.orders:
            return
        old = self.attrs.get(oid)
        if old is not None:
            if old == a:
                return
            self.asum = (self.asum - _attrs_hash(oid, old)) & 0xFFFF
        self.asum = (self.asum + _attrs_hash(oid, a)) & 0xFFFF
        self.attrs[oid] = a

    def finish_block(self, block_ns: int) -> None:
        pending, self.pending = self.pending, []
        for oid in pending:
            o = self.orders.get(oid)
            if o is not None and oid not in self.attrs:
                self.set_attrs(oid, default_attrs(block_ns, o[3], self.dict.addr(o[0])))

    def add_trigger(self, oid: int, t: Trigger) -> None:
        self.remove_trigger(oid)
        self.asum = (self.asum + _trigger_hash(oid, t)) & 0xFFFF
        self.triggers[oid] = t

    def remove_trigger(self, oid: int) -> None:
        t = self.triggers.pop(oid, None)
        if t is not None:
            self.asum = (self.asum - _trigger_hash(oid, t)) & 0xFFFF

    def apply_status(self, oid: int, user: bytes, status: str, side: int, limit_px: Dec, sz: Dec, a: Attrs, block_ns: int) -> None:
        opened = status == '"open"'
        if opened and a.is_trigger:
            self.add_trigger(oid, Trigger(user, side, limit_px, sz, a))
            return
        self.remove_trigger(oid)
        if a.is_trigger and status == '"triggered"':
            orig = a.orig_sz
            if orig == (0, orig[1]) and orig[1] != FMT_EXACT:
                o = self.orders.get(oid)
                if o is not None:
                    orig = o[3]
            tif = '"Gtc"' if a.tif == "null" else a.tif
            self.set_attrs(
                oid,
                Attrs(block_ns // 1_000_000, orig, '"Triggered"', False, TPX_NONE, a.is_tpsl, a.reduce_only, a.order_type, tif, a.cloid),
            )
        elif opened and a.tif != '"Ioc"':
            self.set_attrs(oid, a)

    def lookup(self, oid: int, block: int) -> list[Any] | None:
        o = self.orders.get(oid)
        if o is None and self.removed_block == block:
            o = self.removed.get(oid)
        return o

    def canonicalize(self) -> None:
        live = sorted({self.dict.addr(o[0]) for o in self.orders.values()})
        old = self.dict
        self.dict = AddrDict()
        remap = {old.ids[a]: self.dict.add(a) for a in live}
        for o in self.orders.values():
            o[0] = remap[o[0]]
        self.st_dict = AddrDict()
        best: list[tuple[int, int] | None] = [None, None]
        for (side, key), oids in self.levels.items():
            b = best[side]
            if b is None or (key > b[0] if side == SIDE_B else key < b[0]):
                best[side] = (key, oids[0])
        self.last_px = [0 if b is None else self.orders[b[1]][2][0] for b in best]
        self.st_last_px = list(self.last_px)
        self.fmt = [0] * N_FMT
        self.removed.clear()
        self.removed_block = 0


def _rindex(seq: list[int], x: int) -> int | None:
    for i in range(len(seq) - 1, -1, -1):
        if seq[i] == x:
            return i
    return None
