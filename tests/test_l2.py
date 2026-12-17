from __future__ import annotations

import base64
import gzip
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from helpers import VECTORS, frag, msg, ref_msg, snapshot_doc

from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l2 import (
    SIDE_ASK,
    SIDE_BID,
    TYPE_L2,
    TYPE_SNAPSHOT_REF,
    CoinChange,
    Message,
    Notice,
    ProtocolError,
    Snapshot,
    UnknownVersion,
    ack,
    book_checksum,
    cut_frame,
    level_hash,
    parse_frame,
    parse_message,
    printable,
)
from datahose.hyperliquid.core.state import SnapshotRef, StreamState


def test_parse_frame() -> None:
    trade = {"side": "B", "px": "21.5", "sz": "1", "tid": 7, "users": ["0x1", "0x2"]}
    m = _frame(
        msg(TYPE_L2, 9, {"BTC": frag([("100.5", "1.25", 3)], [("101", "0", 0)], checksum=40177), "xyz:XYZ100": frag([], [], [trade]),
                         "#123": {"b": [["0.55", "100", 2]], "c": 7}})
    )  # fmt: skip
    assert isinstance(m, Message) and m.block == 9 and m.type == TYPE_L2 and m.time == "1970-01-01T00:00:01.5" and m.sent == 1000
    assert m.coins["BTC"].bids == [("100.5", "1.25", 3)]
    assert m.coins["BTC"].asks == [("101", "0", 0)]
    assert m.coins["xyz:XYZ100"].trades[0]["tid"] == 7
    assert m.coins["#123"].trades == [] and m.coins["#123"].asks == []  # missing "a" = empty
    assert m.coins["BTC"].checksum == 40177 and m.coins["#123"].checksum == 7 and m.coins["xyz:XYZ100"].checksum is None


def test_parse_snapshot_ref() -> None:
    m = parse_message(ref_msg(5, "https://x/l2/v2/5.bin"))
    assert isinstance(m, Message) and m.type == TYPE_SNAPSHOT_REF and m.block == 5 and m.url == "https://x/l2/v2/5.bin" and m.coins == {}


def test_unknown_type_and_fields_are_ignored() -> None:
    assert parse_message('{"type":"news","block":1,"time":"","sent":1,"coins":{}}') is None
    assert parse_message('{"type":"news"}') is None  # unknown type: nothing else is checked
    m = _frame(msg(TYPE_L2, 1, {"BTC": {"b": [], "x": 1}}).replace(b'"v":2,', b'"v":2,"extra":true,', 1))
    assert m.coins["BTC"].bids == []


def test_parse_notice() -> None:
    n = '{"type":"notice","id":"v6","level":"error","text":"Update by Friday.","sent":5,"extra":1}'
    assert parse_message(n) == Notice("v6", "error", "Update by Friday.", 5)
    assert parse_message(n.replace('"error"', '"urgent"')) == Notice("v6", "warning", "Update by Friday.", 5)  # unknown level
    for old, new in [('"id":"v6"', '"x":0'), ('"id":"v6"', '"id":""'), ('"text":"Update by Friday."', '"x":0'), ('"sent":5', '"sent":"5"')]:
        assert parse_message(n.replace(old, new)) is None  # a field missing, empty or of the wrong type: dropped


def test_printable() -> None:
    assert printable("a\x1b[31mb\nc") == "a [31mb c"
    assert printable("x" * 5, limit=4) == "x..." and printable("xxxx", limit=4) == "xxxx"
    assert len(printable("x" * 2000)) == 1000


@pytest.mark.parametrize(
    "text",
    ["", "garbage", "{}", "[1]", '{"type":1}',
     '{"type":"snapshot_ref","stream":"l2","block":1,"time":"","sent":1}',
     '{"type":"snapshot_ref","stream":"l2","block":1,"time":"","sent":1,"url":5}',
     '{"type":"snapshot_ref","block":1,"time":"","sent":1,"url":"u"}',  # no stream
     '{"type":"snapshot_ref","stream":2,"block":1,"time":"","sent":1,"url":"u"}'],
)  # fmt: skip
def test_parse_message_rejects(text: str) -> None:
    with pytest.raises(ProtocolError):
        parse_message(text)


@pytest.mark.parametrize(
    "head",
    ['{"type":"l2","v":2,"block":"1","time":"","sent":1}',
     '{"type":"l2","v":2,"block":1.0,"time":"","sent":1}',
     '{"type":"l2","v":2,"block":true,"time":"","sent":1}',
     '{"type":"l2","v":2,"block":1,"time":5,"sent":1}',
     '{"type":"l2","v":2,"block":1,"time":""}'],
)  # fmt: skip
def test_frame_header_rejects(head: str) -> None:
    frame = msg(TYPE_L2, 1, {"BTC": frag([("1", "2", 1)], [], checksum=1)})
    with pytest.raises(ProtocolError):
        _frame(head.encode() + frame[frame.index(b"\n") :])


@pytest.mark.parametrize(
    "entry",
    [[], {"b": [["1", "2"]], "c": 1}, {"b": [["1", 2, 1]], "c": 1}, {"b": [["1", "2", "1"]], "c": 1}, {"t": {}}, {"t": [1]},
     {"c": 65536}, {"c": -1}, {"c": "1"}, {"c": 1.5},
     {"b": [["1", "2", 1]]}],  # levels without c
)  # fmt: skip
def test_frame_entry_rejects(entry: Any) -> None:
    with pytest.raises(ProtocolError):
        _frame(msg(TYPE_L2, 1, {"BTC": entry}))


def test_a_snapshot_market_without_c_is_unreadable() -> None:
    Snapshot.from_document(snapshot_doc(1, {"BTC": {"b": [], "a": [], "c": 0}})).entries()
    with pytest.raises(ProtocolError):
        Snapshot.from_document(snapshot_doc(1, {"BTC": {"b": [], "a": []}})).entries()


def test_checksum_definition() -> None:
    # pinned: every client (Python, Rust, ...) must compute exactly these values
    assert level_hash(SIDE_BID, "100.5", "1.25", 3) == int.from_bytes(hashlib.blake2b(b"b 100.5 1.25 3", digest_size=2).digest(), "big")
    assert level_hash(SIDE_BID, "1.0", "2.0", 1) != level_hash(SIDE_ASK, "1.0", "2.0", 1)  # side is part of the level
    assert book_checksum([], []) == 0
    bids, asks = [("100.0", "1.0", 1), ("99.0", "2.5", 3)], [("101.0", "0.5", 1)]
    hashes = [level_hash(SIDE_BID, *bids[0]), level_hash(SIDE_BID, *bids[1]), level_hash(SIDE_ASK, *asks[0])]
    assert book_checksum(bids, asks) == sum(hashes) % 65536
    assert book_checksum(bids[::-1], asks) == book_checksum(bids, asks)  # order does not matter
    swapped = [("100.0", "2.5", 3), ("99.0", "1.0", 1)]
    assert book_checksum(swapped, asks) != book_checksum(bids, asks)


def test_checksum_vectors() -> None:
    v = json.loads((VECTORS / "l2" / "checksum.json").read_text())
    for tag, px, sz, n, h in v["levels"]:
        assert level_hash("ba".index(tag), px, sz, n) == h, (tag, px, sz, n)
    for book in v["books"]:
        assert book_checksum(book["b"], book["a"]) == book["c"], book["name"]


def test_ack() -> None:
    assert ack(1225113411) == "ack 1225113411"


# ---- version 2: frames and snapshot documents (spec/vectors/l2/frames.json, snapshot.json)

FRAMES = json.loads((VECTORS / "l2" / "frames.json").read_text())
SNAPSHOTS = json.loads((VECTORS / "l2" / "snapshot.json").read_text())


def _entry(c: CoinChange) -> dict[str, Any]:
    """A market entry as its JSON: what the vectors give."""
    e: dict[str, Any] = {"b": [list(lv) for lv in c.bids], "a": [list(lv) for lv in c.asks]}
    if c.checksum is not None:
        e["c"] = c.checksum
    if c.trades:
        e["t"] = c.trades
    return e


def _frame(raw: bytes) -> Message:
    env = envelope(raw)
    if env.head is None:
        raise ProtocolError(env.error)
    return parse_frame(env.head, raw, env.body)


@pytest.mark.parametrize("case", FRAMES["frames"], ids=[c["note"] for c in FRAMES["frames"]])
def test_frames_vector(case: dict[str, Any]) -> None:
    want = json.loads(case["message"])
    m = _frame(base64.b64decode(case["binary"]))
    assert (m.type, m.v, m.block, m.time, m.sent) == (want["type"], want["v"], want["block"], want["time"], want["sent"])
    assert list(m.coins) == list(want["coins"])  # in part order
    assert {name: _entry(c) for name, c in m.coins.items()} == want["coins"]


@pytest.mark.parametrize("case", FRAMES["bad"], ids=[c["why"] for c in FRAMES["bad"]])
def test_frames_vector_bad(case: dict[str, Any]) -> None:
    with pytest.raises(UnknownVersion if case["stop"] else ProtocolError):
        _frame(base64.b64decode(case["binary"]))


@pytest.mark.parametrize("case", SNAPSHOTS["documents"], ids=[c["note"] for c in SNAPSHOTS["documents"]])
def test_snapshot_vector(case: dict[str, Any]) -> None:
    snap = Snapshot.from_document(base64.b64decode(case["binary"]))
    assert snap.block == case["block"] and snap.v == 2
    entries = snap.entries()
    assert list(entries) == list(case["books"]) and {n: _entry(c) for n, c in entries.items()} == case["books"]
    assert Snapshot.from_document(snap.document()) == snap  # what an archive keeps reads the same


def test_snapshot_vector_subset() -> None:
    doc = base64.b64decode(SNAPSHOTS["documents"][0]["binary"])
    sub = SNAPSHOTS["subset"]
    head, body = Snapshot.header(doc)
    ranges = Snapshot.ranges(head, sub["coins"])
    assert [list(r) for r in ranges] == sub["ranges"]
    snap = Snapshot.from_parts(head, [(name, doc[body + a : body + b]) for name, a, b in ranges])
    assert {n: _entry(c) for n, c in snap.entries().items()} == sub["books"]
    assert snap == Snapshot.from_document(doc, sub["coins"])


@pytest.mark.parametrize("case", SNAPSHOTS["bad"], ids=[c["why"] for c in SNAPSHOTS["bad"]])
def test_snapshot_vector_bad(case: dict[str, Any]) -> None:
    with pytest.raises(UnknownVersion if case["stop"] else ProtocolError):
        Snapshot.from_document(base64.b64decode(case["binary"])).entries()


def test_dictionary_is_the_specs() -> None:
    pkg = Path(parse_frame.__code__.co_filename).parent / "l2dict" / "l2.zdict"
    assert pkg.read_bytes() == (VECTORS.parent / "l2dict" / "l2.zdict").read_bytes()


def test_cut_frame_keeps_the_header_and_parts_as_they_came() -> None:
    m = msg(TYPE_L2, 5, {"BTC": frag(checksum=1), "ETH": frag(checksum=2)})
    head, _, _ = m.partition(b"\n")
    cut = cut_frame(m, frozenset({"ETH"}))
    assert cut.startswith(head + b"\n") and cut in m.replace(m[len(head) + 1 : m.index(b"\x03ETH")], b"")
    assert list(_frame(cut).coins) == ["ETH"] and cut_frame(m, frozenset({"BTC", "ETH"})) is m


def test_version_1_is_not_read() -> None:
    """A JSON text L2 message is a text message of a type version 2 doesn't know: ignored, not
    unreadable (spec/l2.md section 5, rule 7). A gzip JSON snapshot is no snapshot document: a
    failed fetch, the client stays waiting."""
    v1 = {"block": 10, "time": "1970-01-01T00:00:01.5", "sent": 1000, "coins": {"BTC": frag([("100", "1", 1)], [], checksum=0)}}
    assert parse_message(json.dumps({"type": "l2", **v1})) is None
    s = StreamState()
    s.connected()
    assert s.feed(json.dumps({"type": "l2", **v1, "block": 11})) is None
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    snapshot = json.dumps({"type": "snapshot", **v1}).encode()
    for body in (snapshot, gzip.compress(snapshot)):
        assert s.snapshot(ref, body) == [] and not s.books
        ref = s.feed(ref_msg(10))
        assert isinstance(ref, SnapshotRef)
