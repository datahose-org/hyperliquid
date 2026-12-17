"""Envelopes: a message's JSON read once, what routing needs taken from it."""

from __future__ import annotations

import json

from helpers import L4_FRAMES, L4_STREAM, msg, ref_msg

from datahose.hyperliquid.core import SnapshotRef
from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l2 import TYPE_L2


def test_blocks_and_references() -> None:
    pos = b'{"type":"posmap","v":2,"block":7,"time":"1970-01-01T00:00:01","sent":1}\n'
    assert envelope(pos).block == 7 and envelope(pos).body == len(pos)
    assert envelope(L4_FRAMES[0]).block == L4_STREAM["blocks"][0]["block"]
    assert envelope(msg(TYPE_L2, 11, {})).block == 11 and envelope(msg(TYPE_L2, 11, {})).ref is None
    ref = envelope(ref_msg(10, "https://x/10"))
    assert ref.block is None and ref.ref == SnapshotRef(10, "1970-01-01T00:00:01.5", 1000, "https://x/10")
    assert envelope(json.dumps({"type": "snapshot_ref", "block": 10})).ref is None  # without the fields a fetch needs


def test_unreadable() -> None:
    for raw in (b"not a frame", b"\xff\n", "not json", "[1]"):
        e = envelope(raw)
        assert e.head is None and e.error and e.block is None and e.ref is None and e.type is None
    assert envelope(b'{"block":true}\n').block is None  # not a number
