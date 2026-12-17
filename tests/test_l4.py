"""L4 decoding (spec/l4.md section 7) against spec/vectors/l4/."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any

import pytest
from helpers import VECTORS

from datahose.hyperliquid import core
from datahose.hyperliquid.core import l4, wire
from datahose.hyperliquid.core.l4 import book, keyframe, text, values

STREAM = json.loads((VECTORS / "l4" / "stream.json").read_text())
CHECKSUM = json.loads((VECTORS / "l4" / "checksum.json").read_text())
FRAMES = json.loads((VECTORS / "l4" / "frames.json").read_text())
U = bytes.fromhex("11" * 20)


def frames() -> list[bytes]:
    return [base64.b64decode(f) for f in STREAM["frames"]]


def joined() -> l4.Decoder:
    g, parts = l4.keyframe_parts(base64.b64decode(STREAM["keyframe"]))
    return keyframe.load(g, parts)


def test_stream_vector() -> None:
    d = joined()
    assert sorted(d.books()) == ["W", "xyz:PLATINUM"]
    for msg, want in zip(frames(), STREAM["blocks"], strict=True):
        got = d.decode_message(msg)
        assert {"block": got.block, "time": got.time, "diffs": got.diffs, "statuses": got.statuses, "trades": got.trades} == want


def test_exact_vector() -> None:
    """Sizes far past every numeric limit, held as exact text: decoded exactly, the books
    summed by decimal addition (spec/vectors/l4/exact.json, written by the producer)."""
    exact = json.loads((VECTORS / "l4" / "exact.json").read_text())
    g, parts = l4.keyframe_parts(base64.b64decode(exact["keyframe"]))
    d = keyframe.load(g, parts)
    texts = 0
    for f, want in zip(exact["frames"], exact["blocks"], strict=True):
        got = d.decode_message(base64.b64decode(f))
        assert {"block": got.block, "time": got.time, "diffs": got.diffs, "statuses": got.statuses, "trades": got.trades} == want
        texts += sum(1 for e in got.diffs or () if "new" in e["raw_book_diff"] and len(e["raw_book_diff"]["new"]["sz"]) > 21)
    assert texts > 50  # it covers what it is for


@pytest.mark.parametrize("case", FRAMES["cases"], ids=lambda c: c["name"])
def test_frames_at_the_edges(case: dict[str, Any]) -> None:
    d = joined()
    msg = base64.b64decode(case["frame"])
    if case["decoded"] is None:
        with pytest.raises(l4.DecodeError):
            d.decode_message(msg)
        return
    got = d.decode_message(msg)
    assert {"block": got.block, "time": got.time, "diffs": got.diffs, "statuses": got.statuses, "trades": got.trades} == case["decoded"]


@pytest.mark.parametrize("case", FRAMES["keyframes"], ids=lambda c: c["name"])
def test_keyframes_at_the_edges(case: dict[str, Any]) -> None:
    with pytest.raises(l4.DecodeError):
        l4.Keyframe.from_document(base64.b64decode(case["document"])).decoder()


def test_version_5_is_not_read() -> None:
    """Version 5 (before 2026-12-05) differs from 6 only in the book checksum item; this client
    reads 6 only, so a frame or keyframe of 5 is an unknown version."""
    msg = frames()[0]
    head, body = msg.split(b"\n", 1)
    with pytest.raises(l4.UnknownVersion):
        l4.frame_header(head.replace(b'"v":6', b'"v":5') + b"\n" + body)
    doc = base64.b64decode(STREAM["keyframe"])
    head, body = doc.split(b"\n", 1)
    with pytest.raises(l4.UnknownVersion):
        l4.Keyframe.from_document(head.replace(b'"v":6', b'"v":5') + b"\n" + body)


def test_a_keyframe_whose_global_part_is_of_another_block_is_unreadable() -> None:
    doc = base64.b64decode(STREAM["keyframe"])
    head, body = doc.split(b"\n", 1)
    kf = l4.Keyframe.from_document(head.replace(b'"block":1220034960', b'"block":1220034961') + b"\n" + body)
    with pytest.raises(l4.DecodeError, match="global part"):
        kf.decoder()


def test_frames_must_follow_on() -> None:
    d = joined()
    fs = frames()
    d.decode_message(fs[0])
    with pytest.raises(l4.DecodeError, match="gap"):
        d.decode_message(fs[2])


def test_corrupt_frame() -> None:
    d = joined()
    msg = bytearray(frames()[0])
    msg[-1] ^= 0xFF
    with pytest.raises(l4.DecodeError):
        d.decode_message(bytes(msg))


def test_unknown_version() -> None:
    msg = frames()[0]
    head, body = msg.split(b"\n", 1)
    with pytest.raises(l4.UnknownVersion):
        joined().decode_message(head.replace(b'"v":6', b'"v":7') + b"\n" + body)
    doc = base64.b64decode(STREAM["keyframe"]).replace(b'"v":6', b'"v":7', 1)
    with pytest.raises(l4.UnknownVersion):
        l4.keyframe_parts(doc)


@pytest.mark.parametrize("case", CHECKSUM["decimals"], ids=lambda c: c["text"])
def test_decimals(case: dict[str, Any]) -> None:
    d = l4.dec_parse_sz(case["text"])
    assert d is not None and d[1] == case["format"] and (d[0] if d[1] != l4.FMT_EXACT else None) == case["value"]
    assert values.dec_bytes(d).hex() == case["bytes"]
    assert l4.dec_str(d) == case["text"]


@pytest.mark.parametrize("text", ["", ".5", "5.", "01", "00.1", "-1", "1e5", "1.2.3", "1.0000000000000000001", "9" * 81, "١"])
def test_not_decimals(text: str) -> None:
    assert l4.dec_parse_sz(text) is None


def test_h16() -> None:
    for c in CHECKSUM["h16"]:
        assert wire.h16(bytes.fromhex(c["bytes"])) == c["h16"]


def test_book_checksum_covers_queue_order() -> None:
    """The same orders in another queue order: another checksum; taking an order out and putting
    it back where it was: the same one."""
    user = bytes(20)
    px = l4.dec_parse("100")
    assert px is not None

    def book(oids: list[int]) -> l4.CoinState:
        cs = l4.CoinState()
        uid = cs.dict.add(user)
        for oid in oids:
            cs.apply_new(oid, [uid, l4.SIDE_B, px, px], None, 1)
        return cs

    a, b = book([1, 2, 3]), book([2, 1, 3])
    assert a.sum != b.sum and a.orders.keys() == b.orders.keys()
    uid = a.dict.ids[user]
    a.apply_remove(2, 2)
    a.apply_new(2, [uid, l4.SIDE_B, px, px], 3, 2)  # back in front of 3
    assert a.sum == book([1, 2, 3]).sum
    a.apply_update(2, l4.dec_parse("50") or px)
    a.apply_update(2, px)
    assert a.sum == book([1, 2, 3]).sum


def test_checksum_items() -> None:
    for o in CHECKSUM["orders"]:
        side = l4.SIDE_A if o["side"] == "A" else l4.SIDE_B
        assert l4.order_hash(o["oid"], o["ahead"], bytes.fromhex(o["user"][2:]), side, dec(o["px"]), dec(o["sz"])) == o["h16"]
    for f in CHECKSUM["order_fields"]:
        assert book._attrs_hash(f["oid"], attrs(f)) == f["h16"]
    for t in CHECKSUM["trigger_orders"]:
        side = l4.SIDE_A if t["side"] == "A" else l4.SIDE_B
        trig = l4.Trigger(bytes.fromhex(t["user"][2:]), side, dec(t["limitPx"]), dec(t["sz"]), attrs(t))
        assert book._trigger_hash(t["oid"], trig) == t["h16"]


def dec(text: str) -> l4.Dec:
    d = l4.dec_parse_sz(text)
    assert d is not None
    return d


def attrs(f: dict[str, Any]) -> l4.Attrs:
    cloid = None if f["cloid"] is None else int(f["cloid"], 16)
    j = json.dumps
    return l4.Attrs(
        f["timestamp"],
        dec(f["origSz"]),
        j(f["triggerCondition"]),
        f["isTrigger"],
        dec(f["triggerPx"]),
        f["isPositionTpsl"],
        f["reduceOnly"],
        j(f["orderType"]),
        j(f["tif"]),
        cloid,
    )


RAW = (
    '{"time":"2026-11-13T00:00:00.1","user":"0x1111111111111111111111111111111111111111","hash":null,"builder":null,"status":"open",'
    '"order":{"coin":"BTC","side":"B","limitPx":"100.0","sz":"1.5","oid":42,"timestamp":1700000000000,"triggerCondition":"N/A",'
    '"isTrigger":false,"triggerPx":"0.0","children":[{"x":1}],"isPositionTpsl":false,"reduceOnly":false,"orderType":"Limit",'
    '"origSz":"1.5","tif":"Gtc","cloid":null}}'
)


def test_raw_status_fields() -> None:
    f = l4.raw_status_fields(RAW)
    assert f is not None
    oid, user, status, side, px, sz, a = f
    assert (oid, user, status, side, px, sz) == (42, U, '"open"', l4.SIDE_B, (1000, 2), (15, 2))
    assert (a.tif, a.order_type, a.trig_cond, a.cloid) == ('"Gtc"', '"Limit"', '"N/A"', None)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('"oid":42', '"oid":"42"'),  # wrong type
        ('"oid":42', '"oid":42.0'),
        (',"tif":"Gtc"', ""),  # missing field
        ('"limitPx":"100.0"', '"limitPx":"1e2"'),  # not a plain decimal
        ('"side":"B"', '"side":"\\u0042"'),  # an escape sequence in a string the state takes as it stands
        ('"cloid":null', '"cloid":"0xABC"'),
        ('"status":"open"', '"status":"open","status":"open"'),  # duplicate key
    ],
)
def test_raw_status_fields_rejected(old: str, new: str) -> None:
    assert old in RAW
    assert l4.raw_status_fields(RAW.replace(old, new, 1)) is None


def test_reduced_status() -> None:
    ev = text.reduced_status(RAW)
    assert "hash" not in ev and "builder" not in ev and "children" not in ev["order"]


def test_dictionaries_match_spec() -> None:
    pkg = Path(core.__file__).parent / "l4dict"
    for name in ("diffs.zdict", "statuses.zdict"):
        assert (pkg / name).read_bytes() == (VECTORS.parent / "l4dict" / name).read_bytes()


@pytest.mark.parametrize("name", ["l4", "posmap"])
def test_a_keyframe_naming_a_market_twice_is_unreadable(name: str) -> None:
    """Every document index (as L2 snapshots in their vectors): a market named twice makes the
    document unusable."""
    from datahose.hyperliquid.core import posmap

    doc = base64.b64decode(json.loads((VECTORS / name / "stream.json").read_text())["keyframe"])
    line, body = doc.split(b"\n", 1)
    head = json.loads(line)
    head["idx"].append(head["idx"][0])
    keyframe = l4.Keyframe if name == "l4" else posmap.Keyframe
    keyframe.from_document(doc)
    with pytest.raises(l4.DecodeError, match="two parts"):
        keyframe.from_document(json.dumps(head).encode() + b"\n" + body)


@pytest.mark.parametrize("name", ["l4", "posmap"])
def test_a_keyframe_with_an_unnamed_part_is_unreadable_for_any_markets(name: str) -> None:
    """One index rule for every document type, checked before markets are selected."""
    from datahose.hyperliquid.core import posmap

    doc = base64.b64decode(json.loads((VECTORS / name / "stream.json").read_text())["keyframe"])
    line, body = doc.split(b"\n", 1)
    head = json.loads(line)
    first = head["idx"][0][0]
    head["idx"].append(["", *head["idx"][0][1:]])
    keyframe = l4.Keyframe if name == "l4" else posmap.Keyframe
    with pytest.raises(l4.DecodeError, match="bad document index entry"):
        keyframe.from_document(json.dumps(head).encode() + b"\n" + body, [first])
