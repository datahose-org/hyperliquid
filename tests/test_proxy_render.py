"""Proxy messages (spec/proxy.md) against spec/vectors/proxy/messages.json."""

from __future__ import annotations

import json
import subprocess
import sys
from decimal import Context, Decimal, Inexact, Rounded, localcontext
from typing import Any

import pytest
from helpers import VECTORS
from proxy_cases import GROUPED, OUTCOME, TRADES, book_message, info_answer, l4_message

from datahose.hyperliquid.proxy import render
from datahose.hyperliquid.proxy.history import RECENT_TRADES, TradeHistory

CASES = json.loads((VECTORS / "proxy" / "messages.json").read_text())["cases"]


@pytest.mark.parametrize("case", CASES, ids=[json.dumps(c.get("subscription") or c["info"]) for c in CASES])
def test_vector(case: dict[str, Any]) -> None:
    if "info" in case:
        got = info_answer(case["book"], case["info"], case.get("levels", render.INFO_LEVELS), case.get("other"))
        assert json.loads(json.dumps(got)) == case["answer"]
        return
    sub = case["subscription"]
    if "book" in case:
        got = book_message(case["book"], sub, case.get("other"))
    elif "trades" in case:
        assert case["trades"] == TRADES
        got = render.trades(sub["coin"], case["trades"])
    else:
        got = l4_message(case["l4"]["after"], sub)
    assert json.loads(json.dumps(got)) == case["message"]


@pytest.mark.parametrize("case", GROUPED, ids=lambda c: json.dumps(c.get("subscription") or c["info"]))
def test_grouped_as_hyperliquid(case: dict[str, Any]) -> None:
    # the vector's real books: the proxy answers as Hyperliquid did
    book = case["book"]
    got = info_answer(book, case["info"]) if "info" in case else book_message(book, case["subscription"])["data"]
    if case.get("kept") == "levels":  # recorded without Hyperliquid's spread
        got.pop("spread", None)
    assert json.loads(json.dumps(got)) == case["hyperliquid"]


@pytest.mark.parametrize("case", OUTCOME, ids=lambda c: json.dumps(c.get("subscription") or c["info"]))
def test_outcome_as_hyperliquid(case: dict[str, Any]) -> None:
    # the vector's real books of both sides: the proxy answers as Hyperliquid did
    book, other = case["book"], case["other"]
    got = info_answer(book, case["info"], other=other) if "info" in case else book_message(book, case["subscription"], other)["data"]
    assert json.loads(json.dumps(got)) == case["hyperliquid"]


def test_outcome_sides() -> None:
    assert [render.other_side(c) for c in ("#14920", "#14921", "#7")] == ["#14921", "#14920", "#6"]
    assert [render.other_side(c) for c in ("BTC", "#", "#x1", "#1a", "@107", "xyz:XYZ100", "#١")] == [None] * 7
    assert render.with_other_sides(["BTC", "#14921", "#14920", "#7"]) == ["BTC", "#14921", "#14920", "#7", "#6"]


def test_grouped_in_any_decimal_context() -> None:
    # an application's decimal traps don't reach grouping, which rounds on purpose
    render.level_size.cache_clear()
    with localcontext(Context(traps=[Inexact, Rounded])):
        assert render.grouped([("0.1041", "1963074.5999999999", 2)], 0, 2, None, "0.1041") == [("0.1", "1963074.6000000001", 2)]
        assert render.level_size("50.4900000001", 1) == Decimal("50.4900000001")


def test_grouped_with_any_default_context() -> None:
    # an application that sets decimal's defaults before it imports the proxy
    code = """if True:
        import decimal
        decimal.DefaultContext.traps[decimal.Inexact] = decimal.DefaultContext.traps[decimal.Rounded] = True
        decimal.DefaultContext.prec = 5
        from datahose.hyperliquid.proxy import render
        print(render.grouped([("0.1041", "50.49", 3), ("0.104", "1963074.5999999999", 2)], 0, 2, None, "0.1041"))
    """
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
    assert out.strip() == str([("0.1", "1963125.0900000001", 5)])


def test_block_ms() -> None:
    assert render.block_ms("2026-11-13T18:00:28.107726469") == 1794592828107
    assert render.block_ms("1970-01-01T00:00:01.5") == 1500 and render.block_ms("1970-01-01T00:00:01") == 1000


def test_grouped_sizes() -> None:
    # L4 exact-text sizes can have more digits than decimal's default 28: summed exactly, written as Hyperliquid
    # writes a size (the nearest binary64, 10 decimals)
    big = "123456789012345678901234567890.123456789"
    levels = [("100.5", big, 1), ("100.1", "1", 2)]
    assert render.grouped(levels, 0, 3, None, "100.5") == [("100.0", "123456789012345677877719597056.0", 3)]
    # a level's text a few ulps off its orders' sum (Hyperliquid's binary64 sum) counts as that sum
    assert render.level_size("1963074.5999999999", 2) == Decimal("1963074.6")
    assert render.level_size("2319098650.100000003", 5) == Decimal("2319098650.1")
    assert render.level_size("0.0000001", 1) == Decimal("0.0000001")
    assert render.grouped([("0.1041", "1963074.5999999999", 2), ("0.104", "3341571.7", 9)], 0, 2, None, "0.1041") == [
        ("0.1", "5304646.2999999998", 11)
    ]


def test_subscriptions() -> None:
    s = render.parse_subscription({"type": "l2Book", "coin": "BTC"}, l4=False)
    assert isinstance(s, render.Subscription) and (s.n_levels, s.n_sig) == (100, None)
    assert render.parse_subscription({"type": "allMids"}, l4=False) is None  # passed on to Hyperliquid
    same = render.parse_subscription({"coin": "BTC", "type": "l2Book"}, l4=False)
    assert isinstance(same, render.Subscription) and same.key == s.key  # the same object, whatever the order of fields


def test_info_requests() -> None:
    s = render.info_subscription({"type": "l2Book", "coin": "BTC"})
    assert isinstance(s, render.Subscription) and (s.n_levels, s.n_sig) == (20, None)  # Hyperliquid's own depth
    deeper = render.info_subscription({"type": "l2Book", "coin": "BTC"}, 100)
    assert isinstance(deeper, render.Subscription) and deeper.n_levels == 100
    assert render.info_subscription({"type": "meta"}) is None and render.info_subscription(["l2Book"]) is None


RECOGNIZED = json.loads((VECTORS / "proxy" / "recognized.json").read_text())["cases"]


@pytest.mark.parametrize("case", RECOGNIZED, ids=lambda c: json.dumps(c.get("subscription", c.get("info"))))
def test_the_recognized_vector(case: dict[str, Any]) -> None:
    if "info" in case:
        got: Any = render.info_subscription(case["info"])
        result = "served" if isinstance(got, render.Subscription) else "passed on"
    else:
        try:
            got = render.parse_subscription(case["subscription"], case["l4"])
            result = "served" if isinstance(got, render.Subscription) else "passed on"
        except render.SubscriptionError:
            result = "error"
    assert result == case["result"]


@pytest.mark.parametrize(
    ("sub", "says"),
    [
        ({"type": "l2Book"}, "no coin"),
        ({"type": "l2Book", "coin": "BTC", "nlevels": 5, "aggregation": 1}, 'unknown field "aggregation"'),
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 6}, "nSigFigs must be"),
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 4, "mantissa": 2}, "mantissa must be"),
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 5.0}, "nSigFigs must be"),  # Rust: not an integer either
        ({"type": "l2Book", "coin": "BTC", "nSigFigs": 5, "mantissa": True}, "mantissa must be"),
        ({"type": "l2Book", "coin": "BTC", "nLevels": 0}, "nLevels must be"),
        ({"type": "l2Book", "coin": "BTC", "nLevels": True}, "nLevels must be"),
        ({"type": "l2Book", "coin": "BTC", "nLevels": 1.5}, "nLevels must be a whole number"),
    ],
)
def test_why_a_subscription_is_passed_on(sub: Any, says: str) -> None:
    got = render.parse_subscription(sub, l4=False)
    assert isinstance(got, render.PassOn) and says in got.why


@pytest.mark.parametrize(
    ("sub", "says"),
    [
        ({"type": "l4Book", "coin": "BTC"}, "needs the proxy started on the l4 stream"),
        ("l2Book", "Invalid subscription"),
    ],
)
def test_subscription_errors(sub: Any, says: str) -> None:
    with pytest.raises(render.SubscriptionError, match=says):
        render.parse_subscription(sub, l4=False)


REPEAT = json.loads((VECTORS / "proxy" / "repeat.json").read_text())["cases"]


@pytest.mark.parametrize("case", REPEAT, ids=lambda c: c["name"])
def test_the_repeat_vector(case: dict[str, Any]) -> None:
    assert render.repeat_due(case["last_ms"], case["time_ms"], case["repeat_s"], case["stalled"]) is case["due"]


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


STALLED = json.loads((VECTORS / "proxy" / "stalled.json").read_text())


@pytest.mark.parametrize("case", STALLED["cases"], ids=lambda c: c["name"])
def test_the_stalled_vector(case: dict[str, Any]) -> None:
    assert STALLED["stall_s"] == render.STALL_S
    stall = render.Stall()
    for time, received in case["blocks"]:
        stall.block(render.block_ms(time), received)
    assert stall.at(case["clock"]) is case["stalled"]


HISTORY = json.loads((VECTORS / "proxy" / "history.json").read_text())


@pytest.mark.parametrize("case", HISTORY["cases"], ids=lambda c: c["name"])
def test_the_history_vector(case: dict[str, Any]) -> None:
    assert HISTORY["recent_trades"] == RECENT_TRADES
    history = TradeHistory(case["cap"])
    if "markets" in case:
        history.serve(case["markets"])
    for step in case["steps"]:
        if "block" in step:
            history.block(step["block"]["trades"], step["block"]["snapshot"])
        else:
            answer = history.answer(step["ask"])
            assert (None if answer is None else json.loads(answer)) == step["answer"]


def test_info_requests_for_trades() -> None:
    s = render.info_subscription({"type": "recentTrades", "coin": "BTC"})
    assert isinstance(s, render.Subscription) and (s.type, s.coin) == ("recentTrades", "BTC")
    for request, says in [
        ({"type": "recentTrades", "coin": "BTC", "limit": 5}, 'unknown field "limit"'),
        ({"type": "recentTrades"}, "no coin"),
    ]:
        got = render.info_subscription(request)
        assert isinstance(got, render.PassOn) and got.why == says
