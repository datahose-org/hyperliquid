"""PositionMap wire format, stream rules and views, on spec/vectors/posmap/."""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from typing import Any

import pytest
from helpers import PM_DOC, PM_FRAMES, PM_STREAM, VECTORS, Snapshots, pm_streamer
from websockets.asyncio.server import ServerConnection, serve

from datahose.hyperliquid import live
from datahose.hyperliquid.core.follow import SnapshotRef
from datahose.hyperliquid.core.posbook import Position
from datahose.hyperliquid.core.posmap import Keyframe, Positions, Section, cut_frame, decode_frame, frame_header, item, read_sections
from datahose.hyperliquid.core.posstate import PMBlock, PMStreamState
from datahose.hyperliquid.core.wire import DecodeError, UnknownVersion, h16, h32
from datahose.hyperliquid.live import PMStream

KF = Keyframe.from_document(PM_DOC)
CHECKSUMS = json.loads((VECTORS / "posmap" / "checksum.json").read_text())


def ref_text(block: int = KF.block, stream: str = "posmap") -> str:
    return json.dumps(
        {"type": "snapshot_ref", "stream": stream, "block": block, "time": KF.time, "sent": 1000, "url": "https://snapshots.example/kf.bin"}
    )


def joined(s: PMStreamState, buffered: int = 1) -> list[PMBlock]:
    """Buffer the first frames, take the reference, load the keyframe."""
    s.connected()
    for f in PM_FRAMES[:buffered]:
        assert s.feed(f, 0.0) is None
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    return s.keyframe(ref, KF, 0.0)


def held(s: PMStreamState, market: str) -> list[list[Any]]:
    mp = s.market(market)
    return [] if mp is None else [[p.account, p.s8, p.e] for p in mp]


@pytest.mark.parametrize("case", CHECKSUMS["items"], ids=range(len(CHECKSUMS["items"])))
def test_checksum_items(case: dict[str, Any]) -> None:
    b = item(bytes.fromhex(case["address"][2:]), case["s8"], case["e"])
    assert b.hex() == case["bytes"] and h32(b) == case["h32"] and h16(b) == case["h32"] & 0xFFFF


def test_market_checksum() -> None:
    items = [CHECKSUMS["items"][i] for i in CHECKSUMS["market"]["items"]]
    entries = [(bytes.fromhex(c["address"][2:]), c["s8"], c["e"]) for c in items]
    p = Positions()
    p.apply(Section("BTC", entries, CHECKSUMS["market"]["checksum"]))
    p.apply(Section("BTC", [(a, 0, 0) for a, _, _ in entries], 0))  # all closed: checksum 0
    assert "BTC" not in p.markets and p.sums["BTC"] == 0


def test_stream() -> None:
    """Every block of stream.json: the positions of the markets it carried, every checksum."""
    s = PMStreamState()
    out = joined(s)
    assert out[0].snapshot and out[0].changed == {m for m, _ in KF.markets} and not out[0].changes
    got = out[1:]
    for i, want in enumerate(PM_STREAM["blocks"]):
        if i:
            b = s.feed(PM_FRAMES[i], 0.0)
            assert isinstance(b, PMBlock)
            got.append(b)
        b = got[i]
        assert b.block == want["block"] and b.time == want["time"]
        assert b.changed == want["positions"].keys() == b.changes.keys()
        assert {m: mp.checksum for m, mp in s.books.items()} == {m: c for m, c in want["checksums"].items() if c}
        for m, positions in want["positions"].items():
            assert held(s, m) == positions, (b.block, m)
    assert (s.gaps, s.errors, s.mismatches, s.snapshots) == (0, 0, 0, 1)
    closes = [p for b in got for ps in b.changes.values() for p in ps if p.closed]
    assert closes and all(p.size == 0 and p.entry_px is None for p in closes)


def test_on_an_l2_connection_only_the_posmap_messages_count() -> None:
    """Following PositionMap on an l2,posmap connection (spec/posmap.md section 1): its reference
    and status name the stream; L2's and L2 messages are ignored."""
    s = PMStreamState()
    s.connected()
    assert s.feed(PM_FRAMES[0], 0.0) is None
    l2_msg = json.dumps({"type": "l2", "block": KF.block, "time": KF.time, "sent": 1000, "coins": {}})
    l2_status = json.dumps({"type": "stream_status", "stream": "l2", "state": "delayed", "delayedS": 5, "sent": 1})
    for text in (l2_msg, ref_text(stream="l2"), l2_status):
        assert s.feed(text, 0.0) is None
    assert s.status is None and s.buffered == [frame_header(PM_FRAMES[0])[0].block] and s.errors == 0
    ref = s.feed(ref_text(), 0.0)
    assert isinstance(ref, SnapshotRef) and s.keyframe(ref, KF, 0.0)[0].snapshot
    s.feed(json.dumps({**json.loads(l2_status), "stream": "posmap"}), 0.0)
    assert s.status is not None and s.status.state == "delayed"


def test_damaged_frame_resyncs() -> None:
    first = next(f for f in PM_FRAMES if f.split(b"\n", 1)[1])
    s = PMStreamState()
    joined(s, PM_FRAMES.index(first))
    bad = bytearray(first)
    bad[-1] ^= 1
    assert s.feed(bytes(bad), 0.0) is None and s.mismatches == 1 and not s.synced and s.buffered == []
    joined(s, PM_FRAMES.index(first))
    assert s.feed(first[:-2], 0.0) is None and s.errors == 1 and not s.synced


def test_unknown_version_stops() -> None:
    head, body = PM_FRAMES[0].split(b"\n", 1)
    with pytest.raises(UnknownVersion):
        PMStreamState().feed(head.replace(b'"v":2', b'"v":3') + b"\n" + body)
    with pytest.raises(DecodeError, match="not a posmap frame"):
        frame_header(head.replace(b'"posmap"', b'"l4"') + b"\n")


def test_coins() -> None:
    """A source that doesn't filter (a recording of every market): others are skipped."""
    s = PMStreamState(coins=["io:SOXL", "BTC"])
    out = joined(s)
    got = out[1:] + [b for f in PM_FRAMES[1:] if isinstance(b := s.feed(f, 0.0), PMBlock)]
    assert set(s.books) == {"io:SOXL"} and s.mismatches == s.errors == 0
    assert all(b.changed <= {"io:SOXL"} for b in got) and any(b.changes for b in got)


def test_keyframe_document_round_trip() -> None:
    kf = Keyframe.from_document(PM_DOC, ["para:SMCI"])
    assert Keyframe.from_document(kf.document()) == kf and [n for n, _ in kf.markets] == ["para:SMCI"]
    assert Keyframe.from_document(KF.document()).positions().sums == KF.positions().sums


def test_views() -> None:
    s = PMStreamState()
    joined(s)
    mp = s.market("xyz:GIGADEV")
    assert mp is not None and len(mp) == len(list(mp)) and s.market("BTC") is None
    top = mp.largest(3)
    assert top == mp.largest()[:3] and abs(top[0].s8) >= abs(top[1].s8) >= abs(top[2].s8)
    p = top[0]
    assert mp.get(p.account.upper().replace("0X", "0x")) == p and mp.get("0xnot") is None
    assert s.account(p.account) == {"xyz:GIGADEV": p}
    assert mp.get(p.account[2:]) == p and s.account(p.account[2:]) == {"xyz:GIGADEV": p}  # without 0x too
    longs, shorts = mp.open_interest()
    assert longs == sum(x.s8 for x in mp if x.s8 > 0) and shorts == -sum(x.s8 for x in mp if x.s8 < 0)


def test_views_stay_current() -> None:
    """A view handed out earlier follows frames and keyframes."""
    s = PMStreamState()
    joined(s)
    i = next(i for i, f in enumerate(PM_FRAMES) if f.split(b"\n", 1)[1])
    market = next(iter(PM_STREAM["blocks"][i]["positions"]))
    view, books = s.market(market), s.books
    assert view is not None and s.books == books
    for f in PM_FRAMES[1 : i + 1]:
        s.feed(f, 0.0)
    assert view.checksum == PM_STREAM["blocks"][i]["checksums"][market]
    assert [[p.account, p.s8, p.e] for p in view] == PM_STREAM["blocks"][i]["positions"][market]
    s.connected()  # a new connection: join again from the keyframe
    joined(s)
    assert view.checksum == KF.positions().sums[market]
    assert s.account("0x1234") == {} and s.account("not an address") == {}


def test_position_values() -> None:
    """The worked example of spec/posmap.md section 7.4, and an unknown cost basis."""
    p = Position("BTC", "0x00000000000dfd47d200dc26e4e5c79b7e6de984", 10_000_000, 6_650_000_000)
    assert (p.size, p.cost, p.entry_px) == (Decimal("0.1"), Decimal("6650"), Decimal(66500))
    short = Position("BTC", "0x", -51_306_000, 12_089_779_040)
    assert short.size == Decimal("-0.51306") and short.entry_px is not None and abs(short.entry_px - Decimal("23564.1")) < 1
    unknown = Position("BTC", "0x", 1, 0)
    assert unknown.cost is None and unknown.entry_px is None


def test_cut_frame() -> None:
    """Only the asked markets' sections, byte for byte; a frame without them is its header line."""
    frame = max(PM_FRAMES, key=lambda f: len(decode_frame(f)[1]))
    head, sections = decode_frame(frame)
    assert len(sections) >= 2
    keep = sections[1].market
    cut = cut_frame(frame, frozenset({keep}))
    assert cut.split(b"\n", 1)[0] == frame.split(b"\n", 1)[0] and decode_frame(cut) == (head, [sections[1]])
    assert cut_frame(frame, frozenset({s.market for s in sections})) is frame
    assert cut_frame(frame, frozenset({"BTC"})) == frame.split(b"\n", 1)[0] + b"\n"
    with pytest.raises(DecodeError):
        cut_frame(frame[:-2], frozenset({"BTC"}))


def test_sections_are_read_whole() -> None:
    body = PM_FRAMES[0].split(b"\n", 1)[1] + bytes([1, ord("X"), 1])  # a section cut short
    with pytest.raises(DecodeError):
        read_sections(body)


def _uv(n: int) -> bytes:
    out = bytearray()
    while True:
        out.append(n & 0x7F | (0x80 if n > 0x7F else 0))
        n >>= 7
        if not out[-1] & 0x80:
            return bytes(out)


def _section(market: str, entries: list[tuple[bytes, int, int]]) -> bytes:
    body = _uv(len(market)) + market.encode() + _uv(len(entries))
    for addr, s8, e in entries:
        body += addr + _uv(s8 << 1 if s8 >= 0 else (-s8 << 1) - 1) + _uv(e)
    return body + bytes(4)


@pytest.mark.parametrize(
    ("body", "why"),
    [
        (_section("BTC", [(b"\2" * 20, 1, 1), (b"\1" * 20, 1, 1)]), "addresses out of order"),
        (_section("BTC", [(b"\1" * 20, 1, 1), (b"\1" * 20, 2, 1)]), "addresses out of order"),
        (_section("BTC", [(b"\1" * 20, 0, 5)]), "closed position has a cost basis"),
        (_section("ETH", []) + _section("BTC", []), "markets out of order"),
    ],
)
def test_sections_the_format_rules_out(body: bytes, why: str) -> None:
    # spec/posmap.md section 7.2; the Rust decoder refuses the same
    with pytest.raises(DecodeError, match=why):
        read_sections(body)
    assert read_sections(_section("BTC", [(b"\1" * 20, 1, 1), (b"\2" * 20, -1, 0)]) + _section("ETH", []))


@pytest.mark.parametrize("ranges", [True, False])
def test_fetch_keyframe(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch, ranges: bool) -> None:
    monkeypatch.setattr(live, "HEAD_BYTES", 64)  # shorter than the header line: fetched again whole
    snapshots.serve_ranges = ranges
    url = snapshots.add_raw("/kf.bin", PM_DOC)
    assert live.fetch_pm_keyframe(url) == KF and snapshots.ranges == [None]
    snapshots.ranges.clear()
    monkeypatch.setattr(live, "HEAD_BYTES", 1 << 16)
    assert live.fetch_pm_keyframe(url, ["para:SMCI"]) == Keyframe.from_document(PM_DOC, ["para:SMCI"])
    assert snapshots.ranges[0] == "bytes=0-65535"


async def test_pm_stream(snapshots: Snapshots) -> None:
    async with serve(pm_streamer(snapshots), "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        s = PMStream(url=f"ws://localhost:{port}", route_search=False)
        assert "streams=posmap" in s.url
        blocks = s.blocks()
        got = [await asyncio.wait_for(anext(blocks), 10) for _ in range(41)]
        await blocks.aclose()
    assert got[0].snapshot and [b.block for b in got[1:]] == [b["block"] for b in PM_STREAM["blocks"][:40]]
    assert set(s.books) == {m for m, _ in KF.markets} and s.market("io:SOXL") is not None and s.state.mismatches == 0


async def test_pm_stream_unknown_version() -> None:
    head, body = PM_FRAMES[0].split(b"\n", 1)

    async def handler(ws: ServerConnection) -> None:
        await ws.send(head.replace(b'"v":2', b'"v":3') + b"\n" + body)
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(UnknownVersion):
            await asyncio.wait_for(anext(PMStream(url=f"ws://localhost:{port}", route_search=False).blocks()), 10)


def test_a_keyframe_object_with_a_market_twice_is_a_failed_fetch() -> None:
    """Parts handed over directly (no document index read): a market twice is unusable."""
    from dataclasses import replace

    s = PMStreamState()
    s.connected()
    s.feed(PM_FRAMES[0], 0.0)
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    assert s.keyframe(ref, replace(KF, markets=(*KF.markets, KF.markets[0])), 0.0) == [] and not s.synced and s.failed_snapshots == 1


@pytest.mark.parametrize(
    "case", ["twice, outside the markets followed", "no name", "a version it doesn't read", "a version not an integer"]
)
def test_keyframe_parts_are_checked_however_they_came(case: str) -> None:
    """Parts handed over directly are held to the document's rules, all of them before any are
    left out as unwanted; an unknown version stops the client."""
    from dataclasses import replace

    (first, part), *rest = KF.markets
    s = PMStreamState([first])
    s.connected()
    s.feed(PM_FRAMES[0], 0.0)
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    if case == "a version it doesn't read":
        with pytest.raises(UnknownVersion):
            s.keyframe(ref, replace(KF, v=KF.v + 1), 0.0)
        return
    if case == "a version not an integer":  # unreadable, as in a document: a failed fetch, not a stop
        assert s.keyframe(ref, replace(KF, v=float(KF.v)), 0.0) == [] and s.failed_snapshots == 1  # type: ignore[arg-type]
        return
    assert rest, "the vector has a second market"
    markets = (*KF.markets, rest[0]) if case.startswith("twice") else ((first, part), ("", rest[0][1]))
    assert s.keyframe(ref, replace(KF, markets=markets), 0.0) == [] and s.failed_snapshots == 1


@pytest.mark.parametrize("v", [KF.v + 1, 2**63])
def test_an_unknown_keyframe_version_stops_whatever_else_is_wrong(v: int) -> None:
    """The version first, as for a document: of another block too, or past 64 bits, it stops."""
    from dataclasses import replace

    s = PMStreamState()
    s.connected()
    s.feed(PM_FRAMES[0], 0.0)
    ref = s.feed(ref_text())
    assert isinstance(ref, SnapshotRef)
    with pytest.raises(UnknownVersion):
        s.keyframe(ref, replace(KF, v=v, block=KF.block - 1), 0.0)


def test_sizes_and_costs_are_exact_whatever_the_decimal_context() -> None:
    """A program's own decimal precision doesn't round them (Rust's are exact too)."""
    import decimal

    from datahose.hyperliquid.core.posbook import Position

    p = Position("BTC", "0x1", 123456789, 1234567890123)
    with decimal.localcontext() as c:
        c.prec = 6
        assert p.size == Decimal("1.23456789") and p.cost == Decimal("1234567.890123")
