"""Builds the cases of spec/vectors/proxy/messages.json: shared by the test and the script that
writes the file (tests and spec must agree on what each case's input means)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from helpers import L4_DOC, L4_FRAMES, L4_STREAM

from datahose.hyperliquid.core import Book, L4Block
from datahose.hyperliquid.core.follow import SnapshotRef
from datahose.hyperliquid.core.l4 import Keyframe
from datahose.hyperliquid.core.l4state import L4StreamState
from datahose.hyperliquid.proxy import render

BOOK = {
    "coin": "BTC",
    "time": "2026-11-13T18:00:28.107726469",
    "bids": [["95123.0", "1.0", 2], ["95120.5", "0.5", 1], ["95099.0", "2.0", 3], ["94999.0", "0.25", 1], ["9999.5", "4.0", 2]],
    "asks": [["95124.0", "0.3", 1], ["95127.5", "1.2", 2], ["95200.0", "0.7", 1], ["96001.0", "1.0", 1]],
}
SMALL = {
    "coin": "@107",
    "time": "2026-11-13T18:00:28.1",
    "bids": [["0.012345", "100.0", 1], ["0.01229", "50.5", 2], ["0.0099", "7", 1]],
    "asks": [["0.012351", "10", 1], ["0.0124", "2.25", 3]],
}
SIZES = {  # level texts a few ulps off their orders' sum, as Hyperliquid prints them
    "coin": "ARB",
    "time": "2026-12-23T07:40:10.5",
    "bids": [["0.1041", "1963074.5999999999", 2], ["0.104", "350000.1900000001", 2]],
    "asks": [["0.1043", "2319098650.100000003", 5], ["0.105", "1.5", 1]],
}
ONE_SIDED = {  # no asks: a grouped l2Book has no spread
    "coin": "@257",
    "time": "2026-12-23T20:24:31.5",
    "bids": [["0.052", "1000.0", 1], ["0.0517", "20.0", 2], ["0.049", "5.5", 1]],
    "asks": [],
}
DEEP = {  # more levels than an HTTP l2Book shows
    "coin": "ETH",
    "time": "2026-11-13T18:00:28.107726469",
    "bids": [[f"{3000 - i * 0.5:.1f}", f"{1 + i / 10:.1f}", 1 + i % 3] for i in range(25)],
    "asks": [[f"{3001 + i * 0.5:.1f}", f"{2 + i / 10:.1f}", 1 + i % 2] for i in range(25)],
}
INFO: list[dict[str, Any]] = [
    {"type": "l2Book", "coin": "ETH"},
    {"type": "l2Book", "coin": "ETH", "nLevels": 22},
    {"type": "l2Book", "coin": "ETH", "nSigFigs": 3, "mantissa": None},
]
INFO_DEEPER: list[tuple[dict[str, Any], int]] = [  # with the proxy's depth for HTTP (--http-levels)
    ({"type": "l2Book", "coin": "ETH"}, 24),
    ({"type": "l2Book", "coin": "ETH", "nLevels": 3}, 24),  # the request's own number wins
]
L2_SUBS: list[dict[str, Any]] = [
    {"type": "l2Book", "coin": "BTC"},
    {"type": "l2Book", "coin": "BTC", "nLevels": 2},
    {"type": "l2Book", "coin": "BTC", "nLevels": 1e99},
    {"type": "l2Book", "coin": "BTC", "nSigFigs": 2},
    {"type": "l2Book", "coin": "BTC", "nSigFigs": 3, "nLevels": 2},
    {"type": "l2Book", "coin": "BTC", "nSigFigs": 5, "mantissa": 2},
    {"type": "l2Book", "coin": "BTC", "nSigFigs": 5, "mantissa": 5},
    {"type": "bbo", "coin": "BTC"},
]
# Real books with Hyperliquid's own grouped answer (2026-12-23), each cut to the levels its groups
# need: a group's levels between its first and last merged into one, sizes summed exactly ("kept":
# "levels": Hyperliquid's answer kept without its spread), or, the last, cut after the last group.
GROUPED: list[dict[str, Any]] = json.loads((Path(__file__).parent / "hyperliquid_grouped.json").read_text())
# Real outcome markets (2026-12-23): a side's book and its other side's ("other"), with Hyperliquid's own answer
OUTCOME: list[dict[str, Any]] = json.loads((Path(__file__).parent / "hyperliquid_outcome.json").read_text())
TRADES = [
    {
        "side": "B",
        "px": "100010.0",
        "sz": "0.75",
        "time": 1794592807070,
        "hash": "0x" + "ab" * 32,
        "tid": 900001,
        "users": ["0x" + "11" * 20, "0x" + "22" * 20],
    }
]


def _book(case: dict[str, Any]) -> Book:
    return Book([tuple(lv) for lv in case["bids"]], [tuple(lv) for lv in case["asks"]])


def _l2_levels(case: dict[str, Any], other: dict[str, Any] | None) -> render.Levels:
    """What ``l2Book`` shows of ``case``'s book: with ``other`` (an outcome market's other side) both, merged."""
    return _book(case) if other is None else render.Merged(_book(case), _book(other))


def book_message(case: dict[str, Any], sub: dict[str, Any], other: dict[str, Any] | None = None) -> render.Message:
    s = render.parse_subscription(sub, l4=False)
    assert isinstance(s, render.Subscription)
    t = render.block_ms(case["time"])
    return render.bbo(s.coin, _book(case), t) if s.type == "bbo" else render.l2_book(s, _l2_levels(case, other), t)


def info_answer(
    case: dict[str, Any], request: dict[str, Any], levels: int = render.INFO_LEVELS, other: dict[str, Any] | None = None
) -> Any:
    """The proxy's own answer to an HTTP ``POST /info`` ``request``, ``levels`` its depth without ``nLevels``;
    ``other``: an outcome market's other side."""
    s = render.info_subscription(request, levels)
    assert isinstance(s, render.Subscription)
    return render.l2_book(s, _l2_levels(case, other), render.block_ms(case["time"]))["data"]


def l4_state(after: int | None) -> tuple[L4StreamState, L4Block]:
    """The L4 client after the keyframe of vectors/l4/stream.json (None) or after its frame ``after``."""
    s = L4StreamState()
    s.connected()
    s.feed(L4_FRAMES[0], 0.0)
    kf = Keyframe.from_document(L4_DOC)
    ref = s.feed(json.dumps({"type": "snapshot_ref", "stream": "l4", "block": kf.block, "time": kf.time, "sent": 1, "url": "x"}))
    assert isinstance(ref, SnapshotRef)
    blocks = s.keyframe(ref, kf, 0.0)
    last = blocks[0]
    if after is not None:
        last = blocks[1]
        for f in L4_FRAMES[1 : after + 1]:
            b = s.feed(f, 0.0)
            assert isinstance(b, L4Block)
            last = b
    return s, last


def l4_message(after: int | None, sub: dict[str, Any]) -> render.Message:
    s, b = l4_state(after)
    coin, t = sub["coin"], render.block_ms(b.time)
    if sub["type"] == "untriggeredOrders":
        return render.untriggered(coin, s.book(coin), t, b.block)
    if after is None:
        return render.l4_snapshot(coin, s.book(coin), t, b.block)
    statuses = [e for e in b.statuses if e.get("order", {}).get("coin") == coin]
    return render.l4_updates(statuses, [d for d in b.diffs if d.get("coin") == coin], t, b.block)


def first_frame_with(coin: str) -> int:
    return next(i for i, blk in enumerate(L4_STREAM["blocks"]) if any(d["coin"] == coin for d in blk["diffs"] or []))


def cases() -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for sub in L2_SUBS:
        out.append({"book": BOOK, "subscription": sub, "message": book_message(BOOK, sub)})
    small = {"type": "l2Book", "coin": "@107", "nSigFigs": 3}
    out.append({"book": SMALL, "subscription": small, "message": book_message(SMALL, small)})
    for n_sig in (2, 4):  # 4: each level its own group
        sizes = {"type": "l2Book", "coin": "ARB", "nSigFigs": n_sig}
        out.append({"book": SIZES, "subscription": sizes, "message": book_message(SIZES, sizes)})
    one_sided = {"type": "l2Book", "coin": "@257", "nSigFigs": 3}
    out.append({"book": ONE_SIDED, "subscription": one_sided, "message": book_message(ONE_SIDED, one_sided)})
    out.append({"trades": TRADES, "subscription": {"type": "trades", "coin": "BTC"}, "message": render.trades("BTC", TRADES)})
    frame = first_frame_with("xyz:PLATINUM")
    for after, sub in [
        (None, {"type": "l4Book", "coin": "xyz:PLATINUM"}),
        (None, {"type": "untriggeredOrders", "coin": "W"}),
        (frame, {"type": "l4Book", "coin": "xyz:PLATINUM"}),
    ]:
        out.append({"l4": {"after": after}, "subscription": sub, "message": l4_message(after, sub)})
    for request in INFO:
        out.append({"book": DEEP, "info": request, "answer": info_answer(DEEP, request)})
    for request, levels in INFO_DEEPER:
        out.append({"book": DEEP, "info": request, "levels": levels, "answer": info_answer(DEEP, request, levels)})
    for case in GROUPED:
        book = case["book"]
        if "info" in case:
            out.append({"book": book, "info": case["info"], "answer": info_answer(book, case["info"]), "source": "hyperliquid"})
        else:
            sub = case["subscription"]
            out.append({"book": book, "subscription": sub, "message": book_message(book, sub), "source": "hyperliquid"})
    for case in OUTCOME:
        book, other = case["book"], case["other"]
        if "info" in case:
            answer = info_answer(book, case["info"], other=other)
            out.append({"book": book, "other": other, "info": case["info"], "answer": answer, "source": "hyperliquid"})
        else:
            sub = case["subscription"]
            message = book_message(book, sub, other)
            out.append({"book": book, "other": other, "subscription": sub, "message": message, "source": "hyperliquid"})
    return out
