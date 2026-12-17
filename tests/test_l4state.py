"""L4 stream rules (spec/l4.md section 5) and the L4 book, on spec/vectors/l4/stream.json."""

from __future__ import annotations

import base64
import json
from dataclasses import replace
from decimal import Decimal
from itertools import islice
from typing import Any

import pytest
from helpers import VECTORS

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID
from datahose.hyperliquid.core.follow import SnapshotRef
from datahose.hyperliquid.core.l4 import Keyframe, UnknownVersion, frame_header
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState

STREAM = json.loads((VECTORS / "l4" / "stream.json").read_text())
DOC = base64.b64decode(STREAM["keyframe"])
FRAMES = [base64.b64decode(f) for f in STREAM["frames"]]
KF = Keyframe.from_document(DOC)


def ref_text(block: int = KF.block, url: str = "https://snapshots.example/kf.bin") -> str:
    return json.dumps({"type": "snapshot_ref", "stream": "l4", "block": block, "time": KF.time, "sent": 1000, "url": url})


def joined(s: L4StreamState, buffered: int = 3) -> list[L4Block]:
    """Buffer the first frames, take the reference, load the keyframe."""
    s.connected()
    for f in FRAMES[:buffered]:
        assert s.feed(f, 0.0) is None
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    return s.keyframe(ref, KF, 0.0)


def content(b: L4Block) -> dict[str, Any]:
    return {"block": b.block, "time": b.time, "diffs": b.diffs, "statuses": b.statuses, "trades": b.trades}


def expected(i: int) -> dict[str, Any]:
    w = STREAM["blocks"][i]
    return {**w, "diffs": w["diffs"] or [], "statuses": w["statuses"] or [], "trades": {c: t for c, t in (w["trades"] or {}).items() if t}}


def test_join_and_follow() -> None:
    s = L4StreamState()
    out = joined(s)
    assert [b.block for b in out] == [KF.block, *(frame_header(f)[0].block for f in FRAMES[:3])]
    assert out[0].snapshot and out[0].changed == {"W", "xyz:PLATINUM"} and not out[0].diffs
    got = out[1:] + [b for f in FRAMES[3:] if isinstance(b := s.feed(f, 0.0), L4Block)]
    assert [content(b) for b in got] == [expected(i) for i in range(len(FRAMES))]
    assert all(b.changed == {d["coin"] for d in b.diffs} for b in got)
    assert (s.gaps, s.errors, s.mismatches, s.snapshots) == (0, 0, 0, 1) and s.block == got[-1].block


def test_repeat_gap_and_unreadable() -> None:
    s = L4StreamState()
    joined(s)
    assert s.feed(FRAMES[2], 0.0) is None  # a repeat
    assert s.feed(FRAMES[4], 0.0) is None and s.gaps == 1 and not s.synced and s.buffered == [frame_header(FRAMES[4])[0].block]
    joined(s)
    bad = bytearray(FRAMES[3])
    bad[-1] ^= 0xFF
    assert s.feed(bytes(bad), 0.0) is None and s.errors == 1 and not s.synced  # mismatch or unreadable: both resync
    assert s.feed(b"no header", 0.0) is None and s.errors == 2


def test_unknown_version_stops() -> None:
    s = L4StreamState()
    s.connected()
    head, body = FRAMES[0].split(b"\n", 1)
    with pytest.raises(UnknownVersion):
        s.feed(head.replace(b'"v":6', b'"v":7') + b"\n" + body)


def test_keyframe_fetch_results() -> None:
    s = L4StreamState()
    s.connected()
    s.feed(FRAMES[0], 0.0)
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    assert s.keyframe(ref, None) == [] and s.failed_snapshots == 1  # fetch failed: wait for the next reference
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    assert s.keyframe(ref, replace(KF, block=KF.block - 1)) == [] and s.failed_snapshots == 2  # not the reference's block
    assert s.keyframe(ref, KF) == [] and not s.synced  # not the one being fetched any more


def test_notices() -> None:
    s = L4StreamState()
    notice = '{"type":"notice","id":"n","level":"info","text":"hello","sent":1}'
    assert s.feed(notice) is not None and s.feed(notice) is None
    assert s.feed('{"type":"l2","block":1,"time":"","sent":1,"coins":{}}') is None and s.unknown == 1  # not of this stream


def test_keyframe_of_some_markets() -> None:
    kf = Keyframe.from_document(DOC, ["W", "BTC"])
    assert len(kf.markets) == 1 and set(kf.decoder().books()) == {"W"}


def test_book_view() -> None:
    s = L4StreamState()
    joined(s, 1)
    for f in FRAMES[1:]:
        s.feed(f, 0.0)
    book = s.book("W")
    assert book is not None and len(book) == sum(1 for _ in book.orders())
    for side in (SIDE_BID, SIDE_ASK):
        top = book.top(side)
        assert len(top) == book.depth()[side]
        prices = [Decimal(px) for px, _, _ in top]
        assert prices == sorted(prices, reverse=side == SIDE_BID)
        orders = list(book.orders(side))
        assert list(islice(book.orders(side), 3)) == orders[:3]  # taken one at a time, stopped early
        for px, sz, n in top:  # a level is the sum of its orders
            at = [o for o in orders if o.px == px]
            assert len(at) == n and sum(Decimal(o.sz) for o in at) == Decimal(sz)
        assert book.best(side) == top[0]
    o = next(book.orders(SIDE_ASK))
    assert book.order(o.oid) == o and book.order(-1) is None
    assert all(t.user.startswith("0x") for t in book.triggers())
    for side in (SIDE_BID, SIDE_ASK):
        assert list(book.levels(side)) == book.top(side)


def test_order_timestamps() -> None:
    """An order carries the timestamp of its order object: resting and trigger orders alike."""
    s = L4StreamState()
    joined(s, 1)
    for f in FRAMES[1:]:
        s.feed(f, 0.0)
    book = s.book("W")
    assert book is not None
    orders = list(book.orders())
    assert orders and all(o.timestamp == book.details(o.oid)["timestamp"] for o in orders)
    assert book.order(orders[0].oid) == orders[0]
    placed = {order["oid"]: order["timestamp"] for _, order in book.trigger_snapshot()}
    triggers = list(book.triggers())
    assert triggers and all(t.timestamp == placed[t.oid] for t in triggers)


def test_levels_kept_across_blocks() -> None:
    """A levels walk kept across blocks gives each later level as it is then and skips a level
    gone by then, with either backend."""
    s = L4StreamState()
    joined(s, 1)
    book = s.book("W")
    assert book is not None
    checked = 0
    for f in FRAMES[1:]:
        for side in (SIDE_BID, SIDE_ASK):
            walk, unstarted = book.levels(side), book.levels(side)
            later = [Decimal(px) for px, _, _ in book.top(side)][1:]
            if next(walk, None) is None:
                continue
            b = s.feed(f, 0.0)
            now = [level for level in book.top(side) if Decimal(level[0]) in later]
            assert list(walk) == now
            assert list(unstarted) == book.top(side)  # its prices are the book's at its first step
            checked += isinstance(b, L4Block) and "W" in b.changed
            break
    assert checked


def test_book_owners() -> None:
    s = L4StreamState()
    joined(s, 1)
    for f in FRAMES[1:]:
        s.feed(f, 0.0)
    book = s.book("W")
    assert book is not None
    owners = list(dict.fromkeys(o.user for o in book.orders()))[:2]
    assert len(owners) == 2
    assert list(book.orders(users=[owners[0].upper()])) == [x for x in book.orders() if x.user == owners[0]]
    assert list(book.orders(SIDE_ASK, users=owners)) == [x for x in book.orders(SIDE_ASK) if x.user in owners]
    assert list(book.orders(users=[])) == [] and list(book.triggers(users=[])) == []
    triggers = list(book.triggers())
    assert triggers and list(book.triggers(users={triggers[0].user})) == [t for t in triggers if t.user == triggers[0].user]
    with pytest.raises(TypeError):
        book.orders(users=owners[0])  # one address is a collection of one
    spaced = (owners[0][:4] + " " + owners[0][4:], owners[0][:4] + " " + owners[0][5:])
    for bad in ("0x12", owners[0][2:], "0x" + "g" * 40, *spaced):
        with pytest.raises(ValueError, match="not an address"):
            book.triggers(users=[bad])


def test_orders_of_one_block() -> None:
    """An orders walk shows the orders of the block it started in: a block that changes them (the
    market is in ``changed``) ends it with RuntimeError, never a mix of two blocks; one that leaves
    them as they are (trigger orders only, say) doesn't. A finished walk stays finished."""
    s = L4StreamState()
    joined(s, 1)
    seen = set()
    for f in FRAMES[1:]:
        walks = {c: s.book(c).orders() for c in ("W", "xyz:PLATINUM")}  # type: ignore[union-attr]
        for w in walks.values():
            next(w)
        finished = s.book("W").orders()  # type: ignore[union-attr]
        list(finished)
        unstarted = s.book("W").orders()  # type: ignore[union-attr]
        b = s.feed(f, 0.0)
        assert isinstance(b, L4Block)
        if "W" in b.changed:  # a walk is of the block it was made in, not of its first step
            with pytest.raises(RuntimeError, match="changed during iteration"):
                next(unstarted)
        for c, w in walks.items():
            if c in b.changed:
                with pytest.raises(RuntimeError, match="changed during iteration"):
                    next(w)
            else:
                list(w)  # goes on
            seen.add(c in b.changed)
        assert list(finished) == []
    assert seen == {True, False}  # both cases happened
    book = s.book("W")
    assert book is not None and len(list(book.orders())) == len(book)


def test_keyframe_document_round_trip() -> None:
    kf = Keyframe.from_document(DOC, ["xyz:PLATINUM"])
    again = Keyframe.from_document(kf.document())
    assert again == kf and [n for n, _ in again.markets] == ["xyz:PLATINUM"]
    assert Keyframe.from_document(KF.document()).decoder().books().keys() == KF.decoder().books().keys()


def test_without_events() -> None:
    """events=False: the same blocks and books, no book diffs or order statuses."""
    full, bare = L4StreamState(), L4StreamState(events=False)
    got = []
    for s in (full, bare):
        out = joined(s)[1:] + [b for f in FRAMES[3:] if isinstance(b := s.feed(f, 0.0), L4Block)]
        got.append([(b.block, b.changed, b.trades, len(b.diffs) + len(b.statuses)) for b in out])
    assert [g[:3] for g in got[1]] == [g[:3] for g in got[0]] and any(g[3] for g in got[0]) and not any(g[3] for g in got[1])
    assert {c: b.checksum for c, b in bare.books.items()} == {c: b.checksum for c, b in full.books.items()}


def test_coins_of_a_recording() -> None:
    """A source that doesn't filter (a recording of every market): the others are left out."""
    s = L4StreamState(coins=["W"])
    out = joined(s, 1)
    got = out[1:] + [b for f in FRAMES[1:] if isinstance(b := s.feed(f, 0.0), L4Block)]
    assert set(s.books) == {"W"} and s.book("xyz:PLATINUM") is None and s.mismatches == s.errors == 0
    assert all(d["coin"] == "W" for b in got for d in b.diffs) and all(e["order"]["coin"] == "W" for b in got for e in b.statuses)
    assert all(set(b.trades) <= {"W"} for b in got) and any(b.diffs for b in got)


def test_level_sizes_add_up_exactly() -> None:
    from datahose.hyperliquid.core.l4book import _sum

    assert _sum([(10, 2), (2, 0)]) == "3.0" and _sum([(1, 0), (2, 0)]) == "3" and _sum([(15, 3), (5, 2)]) == "0.65"


def test_l4_book_view_survives_keyframe_replacement() -> None:
    state = L4StreamState()
    joined(state)
    book = state.book("W")
    assert book is not None
    for frame in FRAMES[3:]:
        state.feed(frame, 0.0)
    previous = book.checksum
    joined(state)
    current = state.book("W")
    assert current is not None and current.checksum != previous
    assert book.checksum == current.checksum
    assert current is book and state.books["W"] is book
    state.coins = frozenset({"W"})
    assert state.books == {"W": book}
    level = book.best(SIDE_BID)
    assert level is not None
    whole, _, fraction = level[0].partition(".")
    assert book.level(SIDE_BID, f"0{whole}.{fraction}{'0' * 20}") == level
    assert book.level(SIDE_BID, f"{'0' * 5000}{whole}.{fraction}{'0' * 5000}") == level
    assert book.level(SIDE_BID, "1" * 5000) is None


@pytest.mark.parametrize("parts", ["a market twice", "a part under another market's name"])
def test_a_keyframe_object_whose_parts_disagree_with_their_names_is_a_failed_fetch(parts: str) -> None:
    """Parts handed over directly (no document index read): each market once, each part its own."""
    (name, part), *rest = KF.markets
    markets = (*KF.markets, (name, part)) if parts == "a market twice" else ((name + "X", part), *rest)
    s = L4StreamState()
    s.connected()
    s.feed(FRAMES[0], 0.0)
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    assert s.keyframe(ref, replace(KF, markets=markets), 0.0) == [] and not s.synced and s.failed_snapshots == 1


def test_a_keyframe_object_of_a_version_it_doesnt_read_stops_one_not_an_integer_fails() -> None:
    s = L4StreamState()
    s.connected()
    s.feed(FRAMES[0], 0.0)
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    assert s.keyframe(ref, replace(KF, v=float(KF.v)), 0.0) == [] and s.failed_snapshots == 1  # type: ignore[arg-type]
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    with pytest.raises(UnknownVersion):
        s.keyframe(ref, replace(KF, v=KF.v + 1), 0.0)


@pytest.mark.parametrize("v", [KF.v + 1, 2**63])
def test_an_unknown_keyframe_version_stops_whatever_else_is_wrong(v: int) -> None:
    """The version first, as for a document: of another block too, or past 64 bits, it stops."""
    s = L4StreamState()
    s.connected()
    s.feed(FRAMES[0], 0.0)
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    with pytest.raises(UnknownVersion):
        s.keyframe(ref, replace(KF, v=v, block=KF.block - 1), 0.0)


def test_a_failed_fetch_logs_no_signature(caplog: pytest.LogCaptureFixture) -> None:
    """A reference may be signed in its query: the log shows the address without it."""
    caplog.set_level("INFO")
    s = L4StreamState()
    s.connected()
    s.feed(FRAMES[0], 0.0)
    ref = s.feed(ref_text(url="https://snapshots.example/kf.bin?sig=secret"))
    assert isinstance(ref, SnapshotRef)
    assert s.keyframe(ref, None) == []
    assert "https://snapshots.example/kf.bin" in caplog.text and "secret" not in caplog.text
