"""Proxy messages (spec/proxy.md) against spec/vectors/proxy/messages.json."""

from __future__ import annotations

import json
from typing import Any

import pytest
from helpers import VECTORS
from proxy_cases import TRADES, book_message, info_answer, l4_message

from datahose.hyperliquid.proxy import render

CASES = json.loads((VECTORS / "proxy" / "messages.json").read_text())["cases"]


@pytest.mark.parametrize("case", CASES, ids=[json.dumps(c.get("subscription") or c["info"]) for c in CASES])
def test_vector(case: dict[str, Any]) -> None:
    if "info" in case:
        assert json.loads(json.dumps(info_answer(case["book"], case["info"]))) == case["answer"]
        return
    sub = case["subscription"]
    if "book" in case:
        got = book_message(case["book"], sub)
    elif "trades" in case:
        assert case["trades"] == TRADES
        got = render.trades(sub["coin"], case["trades"])
    else:
        got = l4_message(case["l4"]["after"], sub)
    assert json.loads(json.dumps(got)) == case["message"]


def test_block_ms() -> None:
    assert render.block_ms("2026-11-13T18:00:28.107726469") == 1794592828107
    assert render.block_ms("1970-01-01T00:00:01.5") == 1500 and render.block_ms("1970-01-01T00:00:01") == 1000


def test_grouped_sizes_keep_every_digit() -> None:
    # L4 exact-text sizes can have more digits than decimal's default 28
    big = "123456789012345678901234567890.123456789"
    levels = [("100.5", big, 1), ("100.1", "1", 2)]
    assert render.grouped(levels, 0, 3, None) == [("100.0", "123456789012345678901234567891.123456789", 3)]


def test_subscriptions() -> None:
    s = render.parse_subscription({"type": "l2Book", "coin": "BTC"}, l4=False)
    assert s is not None and (s.n_levels, s.n_sig) == (100, None)
    assert render.parse_subscription({"type": "allMids"}, l4=False) is None  # passed on to Hyperliquid
    same = render.parse_subscription({"coin": "BTC", "type": "l2Book"}, l4=False)
    assert same is not None and same.key == s.key  # the same object, whatever the order of fields


def test_info_requests() -> None:
    s = render.info_subscription({"type": "l2Book", "coin": "BTC"})
    assert s is not None and (s.n_levels, s.n_sig) == (20, None)  # Hyperliquid's own depth
    for request in (
        {"type": "meta"},
        {"type": "l2Book", "coin": "BTC", "nSigFigs": 7},
        {"type": "l2Book", "coin": "BTC", "nSigFigs": 5.0},
        {"type": "l2Book"},
        ["l2Book"],
    ):
        assert render.info_subscription(request) is None  # Hyperliquid answers it


@pytest.mark.parametrize(
    ("sub", "says"),
    [
        ({"type": "l4Book", "coin": "BTC"}, "needs the proxy started on the l4 stream"),
        ({"type": "l2Book"}, "no coin"),
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 6}, "nSigFigs must be"),
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 4, "mantissa": 2}, "mantissa must be"),
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 5.0}, "nSigFigs must be"),  # Rust: not an integer either
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 5, "mantissa": True}, "mantissa must be"),
        ({"type": "l2Book", "coin": "BTC", "nLevels": 0}, "nLevels must be"),
        ({"type": "l2Book", "coin": "BTC", "nLevels": True}, "nLevels must be"),
        ({"type": "l2Book", "coin": "BTC", "nLevels": 1.5}, "nLevels must be a whole number"),
        ("l2Book", "Invalid subscription"),
    ],
)
def test_subscription_errors(sub: Any, says: str) -> None:
    with pytest.raises(render.SubscriptionError, match=says):
        render.parse_subscription(sub, l4=False)


def test_a_book_of_triggers_only_shows_them() -> None:
    """A market with waiting triggers and no resting orders: its book is empty (falsy), its
    triggers are there all the same (as Rust's)."""

    class TriggersOnly:
        def __bool__(self) -> bool:
            return False

        def trigger_snapshot(self) -> list[tuple[str, dict[str, Any]]]:
            return [("0x1", {"oid": 7})]

    m = render.untriggered("W", TriggersOnly(), 1, 2)  # type: ignore[arg-type]
    assert m["data"]["orders"] == [["0x1", {"oid": 7}]]
