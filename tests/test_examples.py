"""The examples run against a local fake server, so they can't silently break."""

from __future__ import annotations

import asyncio
import contextlib
import csv
import importlib.util
import json
import re
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from helpers import (
    ASKS,
    BIDS,
    L4_STREAM,
    TYPE_L2,
    TYPE_SNAPSHOT,
    Snapshots,
    frag,
    l2_frame,
    l4_streamer,
    msg,
    ref_msg,
    snapshot_doc,
    streamer,
    whole,
)
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from datahose.hyperliquid import live
from datahose.hyperliquid.core.l2 import book_checksum

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


def load(path: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(Path(path).stem, EXAMPLES / path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_freqtrade_settings_are_the_ones_its_readme_explains() -> None:
    """examples/freqtrade/datahose.json: valid JSON, every key in the README's table and back."""
    import json

    settings = json.loads((EXAMPLES / "freqtrade" / "datahose.json").read_text())

    def keys(d: dict[str, Any], prefix: str = "") -> set[str]:
        out = set()
        for k, v in d.items():
            name = f"{prefix}{k}"
            out |= keys(v, name + ".") if isinstance(v, dict) and k in ("ccxt_config", "urls", "api", "ws", "_ft_has_params") else {name}
        return out

    explained = set(re.findall(r"^\| `([^`]+)` \|", (EXAMPLES / "freqtrade" / "README.md").read_text(), re.M))
    assert keys(settings["exchange"]) == explained
    params = settings["exchange"]["_ft_has_params"]
    assert params["ws_enabled"]["orderbook"] is True  # the point of it
    assert params["ws_orderbook_depth"] == max(params["l2_limit_range"])


def test_the_freqtrade_example_weighs_only_a_band_it_has(monkeypatch: pytest.MonkeyPatch) -> None:
    """A book that ends inside the band (Hyperliquid's 20 levels while the stream has stalled)
    is cut short, however few levels it has."""
    import sys
    import types

    strategy = types.ModuleType("freqtrade.strategy")
    strategy.IStrategy = object  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "freqtrade", types.ModuleType("freqtrade"))
    monkeypatch.setitem(sys.modules, "freqtrade.strategy", strategy)
    monkeypatch.setitem(sys.modules, "pandas", types.SimpleNamespace(DataFrame=object))
    weigh = load("freqtrade/BookDepthExample.py").weigh
    short = ([[100.0 - i * 0.01, 1.0] for i in range(20)], [[100.01 + i * 0.01, 1.0] for i in range(20)])
    assert weigh(*short)[0] is False  # 20 levels within 0.2 of 100: inside the 0.5% band
    deep = ([[100.0 - i * 0.01, 1.0] for i in range(100)], [[100.01 + i * 0.01, 1.0] for i in range(100)])
    whole, bids, asks = weigh(*deep)
    assert whole and bids == asks == 50.0  # 100 - 0.5 ... 100: 50 levels on each side


def load_ccxt(path: str, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """A CCXT example without CCXT installed: its own functions only."""
    import sys
    import types

    ccxt, pro = types.ModuleType("ccxt"), types.ModuleType("ccxt.pro")
    ccxt.ExchangeError = ccxt.BaseError = Exception  # type: ignore[attr-defined]
    ccxt.pro = pro  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "ccxt", ccxt)
    monkeypatch.setitem(sys.modules, "ccxt.pro", pro)
    return load(path)


def test_the_ccxt_book_example(monkeypatch: pytest.MonkeyPatch) -> None:
    m = load_ccxt("ccxt/order_book.py", monkeypatch)
    assert m.wire_coin({"swap": True, "baseName": "xyz:XYZ100", "id": "110000"}) == "xyz:XYZ100"
    assert m.wire_coin({"swap": False, "spot": True, "baseName": "PURR", "id": "@1"}) == "@1"
    bids, asks = [[100.0, 1.0], [99.5, 2.0], [98.0, 4.0]], [[100.5, 1.0], [101.0, 3.0], [102.0, 5.0]]
    assert m.size_near_mid(bids, asks, levels=5) == (0.01, 3.0, 4.0)  # within 1% of 100.25: 99.2475 to 101.2525
    # all 3 levels asked: the bids end 0.25 below the mid, so both sides only that far
    reach, bid_size, ask_size = m.size_near_mid([[100.0, 1.0], [100.0, 1.0]], [[100.5, 1.0], [101.0, 3.0]], levels=2)
    assert round(reach, 6) == round(0.25 / 100.25, 6) and (bid_size, ask_size) == (2.0, 1.0)
    # the last ask sets the reach and is in it (see the scanner's case)
    bids = [[90012.0 - i, 1.0] for i in range(100)]
    asks = [[90013.0 + i, 1.0] for i in range(100)]
    asks[-1][1] = bids[-1][1] = 1000.0
    assert m.size_near_mid(bids, asks, levels=100)[1:] == (1099.0, 1099.0)
    urls = m.addresses(9000)["urls"]["api"]
    assert urls["ws"]["public"] == "ws://127.0.0.1:9000/ws" and urls["private"] == "https://api.hyperliquid.xyz"


async def test_the_ccxt_trades_example(monkeypatch: pytest.MonkeyPatch) -> None:
    m = load_ccxt("ccxt/trades.py", monkeypatch)

    class Exchange:
        def __init__(self) -> None:
            self.asked: list[Any] = []

        def market(self, symbol: str) -> dict[str, Any]:
            return {"symbol": symbol, "swap": True, "baseName": "BTC", "id": "0"}

        async def publicPostInfo(self, request: dict[str, Any]) -> list[dict[str, Any]]:  # CCXT's name
            self.asked.append(request)
            return [{"tid": 2, "time": 2000}, {"tid": 1, "time": 1000}]  # newest first, as Hyperliquid's

        def parse_trades(self, raw: list[dict[str, Any]], market: Any, since: int | None, limit: int | None) -> list[dict[str, Any]]:
            trades = sorted(({"id": str(t["tid"]), "timestamp": t["time"]} for t in raw), key=lambda t: t["timestamp"])
            return [t for t in trades if since is None or t["timestamp"] >= since][-(limit or len(trades)) :]

    exchange = Exchange()
    got = await m.recent_trades(exchange, "BTC/USDC:USDC", since=1500)
    assert exchange.asked == [{"type": "recentTrades", "coin": "BTC"}] and [t["id"] for t in got] == ["2"]
    trades = [{"timestamp": 0, "side": "buy", "amount": 1.5}, {"timestamp": 61_000, "side": "sell", "amount": 0.5}]
    assert m.summary(trades) == "2 trades from 00:00:00 to 00:01:01 UTC, bought 1.5, sold 0.5"
    assert m.summary([]) == "no trades"
    history = [{"id": "1", "timestamp": 1000}, {"id": "3", "timestamp": 2000}, {"id": "2", "timestamp": 2000}]
    coming = [
        {"id": "2", "timestamp": 2000},
        {"id": "4", "timestamp": 2000},
        {"id": "0", "timestamp": 3000},
        {"id": "0", "timestamp": 3000},
    ]
    # 2: in the history; 4: same time, not in it; the later 0s: newer than the history, kept even with one id
    assert [t["id"] for t in m.new_trades(coming, history)] == ["4", "0", "0"]
    assert m.new_trades(coming, []) == coming


def test_the_ccxt_scanner(monkeypatch: pytest.MonkeyPatch) -> None:
    m = load_ccxt("ccxt/scanner.py", monkeypatch)
    spread, reach, bids, asks = m.lean([[100.0, 1.0], [98.0, 10.0]], [[100.2, 2.0], [103.0, 10.0]], levels=100)
    assert round(spread, 2) == 19.98 and reach == 0.01 and bids == 100.0 and asks == 200.4  # within 1% of 100.1 only
    # 2 levels asked, both there: the asks reach 0.4 above the mid 100.1, the bids would reach 1%; both 0.4
    deep_bids, cut_asks = [[100.0, 1.0], [99.2, 50.0]], [[100.2, 2.0], [100.5, 1.0]]
    spread, reach, bids, asks = m.lean(deep_bids, cut_asks, levels=2)
    assert round(reach * 100.1, 6) == 0.4 and bids == 100.0 and asks == 200.4 + 100.5  # not 99.2 x 50
    # 100 levels a side, one apart, equal sizes, a large last ask: the last ask sets the reach and
    # is in it (a price bound mid * (1 + reach) rounds to 90111.99999999999, below it)
    bids = [[90012.0 - i, 1.0] for i in range(100)]
    asks = [[90013.0 + i, 1.0] for i in range(100)]
    asks[-1][1] = bids[-1][1] = 1000.0
    _, reach, bid_value, ask_value = m.lean(bids, asks, levels=100)
    assert round(reach * 90012.5, 6) == 99.5 and abs(bid_value - ask_value) / (bid_value + ask_value) < 0.01
    assert m.unserved("AR", "AR isn't served by this proxy; it serves BTC")
    assert m.unserved("xyz:XYZ100", '{"channel":"error","data":"xyz:XYZ100 isn\'t served by this proxy"}')
    assert not m.unserved("AR", "NEAR isn't served by this proxy; it serves AR, BTC")
    assert not m.unserved("XYZ100", "xyz:XYZ100 isn't served by this proxy")
    rows = m.ranked(
        {"A": (1.0, 0.01, 10.0, 10.0), "B": (2.0, 0.01, 1.0, 9.0), "C": (3.0, 0.01, 6.0, 4.0), "D": (1.0, 0.01, 0.0, 0.0)}, top=2
    )
    assert [(r[0], r[1]) for r in rows] == [("B", -0.8), ("C", 0.2)]  # D has nothing in the band


def test_the_ccxt_scanner_skips_an_unserved_market_and_keeps_watching(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    m = load_ccxt("ccxt/scanner.py", monkeypatch)
    calls: dict[str, int] = {}

    class Exchange:
        def __init__(self, config: dict[str, Any]) -> None:
            self.markets: dict[str, dict[str, Any]] = {}

        async def load_markets(self) -> None:
            self.markets = {c: {"symbol": f"{c}/USDC:USDC", "baseName": c, "swap": True, "active": True} for c in ("BTC", "AR")}

        async def watch_order_book(self, symbol: str, params: dict[str, Any]) -> dict[str, Any]:
            coin = params["subscription"]["coin"]
            calls[coin] = calls.get(coin, 0) + 1
            await asyncio.sleep(0.01)
            if coin == "AR":  # the proxy restarted with fewer markets: first the lost connection, then the refusal
                raise m.ccxt.BaseError("connection closed" if calls[coin] == 1 else "AR isn't served by this proxy; it serves BTC")
            if calls[coin] == 2:  # the proxy restarted: CCXT connects again at the next watch
                raise m.ccxt.BaseError("connection closed")
            return {"bids": [[100.0, 1.0]], "asks": [[100.2, 1.0]]}

        async def close(self) -> None:
            pass

    monkeypatch.setattr(m.ccxt.pro, "hyperliquid", Exchange, raising=False)
    monkeypatch.setattr(m.asyncio, "sleep", _fast_sleep(asyncio.sleep))
    asyncio.run(m.scan(None, levels=1, every=0.2, top=5, rounds=2))
    out = capsys.readouterr().out
    assert "not served: AR" in out and "BTC/USDC:USDC" in out
    assert "failing" not in out.split("not served: AR")[-1]  # once skipped, not failing too
    assert calls["AR"] == 2 and calls["BTC"] > 2  # AR skipped; BTC watched on after an error


def _fast_sleep(sleep: Any) -> Any:
    """asyncio.sleep with the scanner's 1-second retry pause cut short."""

    async def fast(seconds: float) -> None:
        await sleep(min(seconds, 0.2))

    return fast


def test_the_ccxt_trade_check(monkeypatch: pytest.MonkeyPatch) -> None:
    m = load_ccxt("ccxt/check_trades.py", monkeypatch)
    markets = [
        {"symbol": "XYZ-XYZ100/USDC:USDC", "baseName": "xyz:XYZ100", "swap": True},
        {"symbol": "KPEPE/USDC:USDC", "baseName": "kPEPE", "swap": True},
        {"symbol": "PURR/USDC", "baseName": "PURR", "swap": False},
    ]
    assert m.perpetuals(markets, ["xyz:XYZ100", "kPEPE"]) == {"xyz:XYZ100": "XYZ-XYZ100/USDC:USDC", "kPEPE": "KPEPE/USDC:USDC"}
    with pytest.raises(SystemExit, match="PURR"):
        m.perpetuals(markets, ["PURR"])
    direct = {"2": 2000, "4": 4000, "5": 5000, "9": 9000}  # watched from 2 s on; 9: after the proxy's newest
    proxied = [{"tid": t, "time": t * 1000} for t in (8, 6, 5, 3, 2, 1)]  # newest first; lacks 4, has 6
    hyperliquid = [{"tid": t, "time": t * 1000} for t in (9, 6, 5)]
    got = m.compare(direct, proxied, hyperliquid)
    assert got["both_cover_s"] == 6.0 and got["direct_trades_then"] == 2  # between 2 and 8 s: 4, 5
    assert (got["missing_from_proxy"], got["only_in_proxy"], got["newest_first"]) == (1, 2, True)  # 4; 3 and 6
    assert (got["hyperliquid_recent_up_to_then"], got["of_those_in_proxy"]) == (2, 2)


async def test_watch_market(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    watch = load("python/l2/watch_market.py").watch
    async with serve(streamer(snapshots), "localhost", 0) as server:
        await watch("BTC", url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", count=3)
    out, err = capsys.readouterr()
    lines = out.splitlines()
    assert err.startswith("Waiting for the next full copy of the BTC book")
    assert lines[0].split() == ["block", "time", "bid", "ask", "levels", "trades", "delay"]
    assert [ln.split()[:5] for ln in lines[1:]] == [[str(b), "00:00:01.5", "100", "101", "1/1"] for b in (10, 11, 12)]
    assert lines[1].split()[-2:] == ["-", "*"]  # the snapshot: no delay
    assert err.splitlines()[1] == "Book loaded at block 10; following the stream."


async def test_watch_unknown_market(snapshots: Snapshots) -> None:
    watch = load("python/l2/watch_market.py").watch
    async with serve(streamer(snapshots), "localhost", 0) as server:
        with pytest.raises(SystemExit, match="no market named 'btc'"):
            await watch("btc", url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")


BUYER, SELLER = "0x" + "11" * 20, "0x" + "22" * 20


def trade(tid: int, liq: dict[str, Any] | None = None) -> dict[str, Any]:
    t: dict[str, Any] = {
        "side": "A",
        "px": "100.5",
        "sz": "0.75",
        "time": 1794592807070,
        "hash": None,
        "tid": tid,
        "users": [BUYER, SELLER],
    }
    if liq is not None:
        t["liq"] = liq
    return t


def liq_streamer(snapshots: Snapshots) -> Any:
    """Fake server: a BTC snapshot at block 10; block 11 has a plain trade and a long's
    liquidation (``user``), block 12 a short's (``liquidatedUser``, Hyperliquid's node name, read too)."""
    url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag(BIDS, ASKS)}))
    long_liq = {"user": SELLER, "markPx": "100.0", "method": "market"}
    short_liq = {"liquidatedUser": BUYER, "markPx": "101.0", "method": "backstop"}

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {"BTC": frag(trades=[trade(1), trade(2, long_liq)])}))
        await ws.send(ref_msg(10, url))
        await ws.send(msg(TYPE_L2, 12, {"ETH": frag(trades=[trade(3, short_liq)])}))
        block = 13
        with contextlib.suppress(ConnectionClosed):  # the client leaves when done
            while True:
                await ws.send(msg(TYPE_L2, block, {}))
                block += 1
                await asyncio.sleep(0.02)

    return handler


async def test_watch_liquidations(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    watch = load("python/l2/watch_liquidations.py").watch
    async with serve(liq_streamer(snapshots), "localhost", 0) as server:
        await asyncio.wait_for(watch(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", count=2), 20)
    out, err = capsys.readouterr()
    assert err.startswith("Following liquidations in every market")
    assert [json.loads(ln) for ln in out.splitlines()] == [
        {"time": "2026-11-13T18:00:07.070+00:00", "block": 11, "market": "BTC", "side": "long", "px": "100.5", "sz": "0.75",
         "user": SELLER, "markPx": "100.0", "method": "market"},
        {"time": "2026-11-13T18:00:07.070+00:00", "block": 12, "market": "ETH", "side": "short", "px": "100.5", "sz": "0.75",
         "user": BUYER, "markPx": "101.0", "method": "backstop"},
    ]  # fmt: skip


def test_liquidation_side_unknown() -> None:
    line = load("python/l2/watch_liquidations.py").liquidation("BTC", 5, trade(1, {"user": "0x" + "33" * 20}))
    assert line is not None and line["side"] is None
    assert load("python/l2/watch_liquidations.py").liquidation("BTC", 5, trade(1)) is None


def summary_streamer(snapshots: Snapshots) -> Any:
    """Fake server: books at block 10 (BTC, and ETH without asks); a minute starts at block 13,
    the next at block 15 after the mid price has fallen below the one that picked the band width,
    and block 16 comes four minutes later, as after a gap."""
    bids = [("100", "1", 1), ("99.6", "2", 1), ("99.4", "0.5", 2), ("80", "3", 1)]
    asks = [("101", "2", 1), ("101.3", "1", 1), ("130", "4", 2)]
    url = snapshots.add(10, snapshot_doc(10, {"BTC": whole(bids, asks), "ETH": whole([("50", "1", 1)])}, time="2026-11-13T18:00:59.5"))
    added = [*bids, ("99.9", "0.25", 1)]
    later_bids, later_asks = bids[1:], [("100.2", "1", 1), asks[0], asks[2]]
    later = frag(
        [("100", "0", 0), ("99.9", "0", 0)], [("100.2", "1", 1), ("101.3", "0", 0)], checksum=book_checksum(later_bids, later_asks)
    )
    blocks = [
        (12, "2026-11-13T18:00:59.8", {"BTC": frag(bids=[("99.9", "0.25", 1)], checksum=book_checksum(added, asks))}),
        (13, "2026-11-13T18:01:00.1", {}),
        (14, "2026-11-13T18:01:30.0", {"BTC": later}),
        (15, "2026-11-13T18:02:00.2", {}),
        (16, "2026-11-13T18:06:00.5", {}),
    ]

    async def handler(ws: ServerConnection) -> None:
        await ws.send(l2_frame(11, {}, time="2026-11-13T18:00:59.6"))
        await ws.send(ref_msg(10, url))
        for block, time, coins in blocks:
            await ws.send(l2_frame(block, coins, time=time))
        with contextlib.suppress(ConnectionClosed):  # the client leaves when done
            for block in range(16, 1000):
                await ws.send(l2_frame(block, {}, time="2026-11-13T18:06:00.6"))
                await asyncio.sleep(0.02)

    return handler


async def test_book_summary(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    watch = load("python/l2/book_summary.py").watch
    async with serve(summary_streamer(snapshots), "localhost", 0) as server:
        await asyncio.wait_for(watch(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", count=2), 20)
    out, err = capsys.readouterr()
    assert err.startswith("Summing up the books of every market every 1 min")
    line = {"market": "BTC", "step": "0.5", "bidsBeyond": ["3", 1], "asksBeyond": ["4", 2]}
    assert [json.loads(ln) for ln in out.splitlines()] == [  # ETH has no asks: left out
        {"time": "2026-11-13T18:01:00+00:00", "block": 13, **line, "mid": "100.5",
         "bids": [["100", "1", 1], ["99.5", "2.25", 2], ["99", "0.5", 2]], "asks": [["101", "3", 2]]},
        {"time": "2026-11-13T18:02:00+00:00", "block": 15, **line, "mid": "99.9",  # 0.5 % of it: 0.2, but the step stays
         "bids": [["99.5", "2", 1], ["99", "0.5", 2]], "asks": [["100", "1", 1], ["101", "2", 1]]},
    ]  # fmt: skip


async def test_book_summary_every(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    """--every 2: lines at even minutes only; after a gap, the latest time it passed."""
    watch = load("python/l2/book_summary.py").watch
    async with serve(summary_streamer(snapshots), "localhost", 0) as server:
        await asyncio.wait_for(watch(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", count=2, every=2), 20)
    lines = [json.loads(ln) for ln in capsys.readouterr().out.splitlines()]
    assert [(ln["time"], ln["block"]) for ln in lines] == [("2026-11-13T18:02:00+00:00", 15), ("2026-11-13T18:06:00+00:00", 16)]


def test_book_summary_steps_and_text() -> None:
    from decimal import Decimal

    m = load("python/l2/book_summary.py")
    pick = {mid: m.text(m.pick_step(Decimal(mid), Decimal("0.5"))) for mid in ("87000", "40000", "100", "0.000123", "9.99")}
    assert pick == {"87000": "200", "40000": "200", "100": "0.5", "0.000123": "0.0000005", "9.99": "0.02"}
    assert m.text(Decimal("1E+2")) == "100" and m.text(Decimal("0.00")) == "0"


A, B, C, D, E = ("0x" + c * 40 for c in "abcde")


def oc_trades(block: int, *trades: tuple[str, str, str, str | None, str | None]) -> Any:
    """An L2 block of trades (market, px, sz, buyer, seller), as opens_and_closes reads it."""
    by_market: dict[str, list[dict[str, Any]]] = {}
    for market, px, sz, buyer, seller in trades:
        by_market.setdefault(market, []).append({"px": px, "sz": sz, "users": [buyer, seller]})
    return SimpleNamespace(block=block, trades=by_market)


def test_opens_and_closes_counts_a_period() -> None:
    """Partial close, a long turned short, a new position, closes without a fill or cost basis;
    the L2 block after the PositionMap block, a period ending, then one with a gap at its start."""
    from datahose.hyperliquid.core import Position

    m = load("python/posmap/opens_and_closes.py")

    def btc(account: str, s8: int, e: int) -> Position:
        return Position("BTC", account, s8, e)

    def eth(account: str, s8: int, e: int) -> Position:
        return Position("ETH", account, s8, e)

    flows = m.Flows(1)
    books = {
        "BTC": [btc(A, 10**8, 100_000 * 10**6), btc(D, 10**8, 99_000 * 10**6), btc(E, 10**8, 0)],
        "ETH": [eth(B, -2 * 10**8, 6_000 * 10**6)],
    }
    assert list(flows.load(books, 10, "2026-11-13T18:00:00.0")) == []
    changes = {
        "BTC": [btc(A, 4 * 10**7, 40_000 * 10**6), btc(C, -5 * 10**7, 50_500 * 10**6), btc(D, 0, 0), btc(E, 0, 0)],
        "ETH": [eth(B, 10**8, 3_100 * 10**6)],
    }
    flows.changes[11], flows.pm_at = ("2026-11-13T18:00:10.0", changes), 11
    assert list(flows.advance()) == []  # L2 isn't at block 11 yet
    flows.fills[11] = m.fills(oc_trades(11, ("BTC", "101000", "0.6", C, A), ("ETH", "3100", "3", B, None)))
    flows.l2_at = 11
    assert list(flows.advance()) == []
    flows.changes[12], flows.pm_at, flows.l2_at = ("2026-11-13T18:01:00.5", {"BTC": [btc(C, -(10**8), 101_000 * 10**6)]}), 12, 12
    head = {"time": "2026-11-13T18:00:00+00:00", "first": 11, "last": 11, "complete": False}
    none = {"long": [0, "0"], "short": [0, "0"]}
    assert list(flows.advance()) == [
        {**head, "market": "BTC", "opened": {"long": [0, "0"], "short": [1, "0.5"]}, "closed": {"long": [3, "2.6"], "short": [0, "0"]},
         "pnl": "600", "pnlUnknown": [2, "2"]},  # A: 0.6 × (101000 - 100000); D without a fill, E without a cost basis
        {**head, "market": "ETH", "opened": {"long": [1, "1"], "short": [0, "0"]}, "closed": {"long": [0, "0"], "short": [1, "2"]},
         "pnl": "-200", "pnlUnknown": [0, "0"]},  # B: 2 × (3000 - 3100): the average of all 3 bought, the opening one too
    ]  # fmt: skip
    # a gap in PositionMap up to block 30, early in the minute of block 31: that minute isn't complete
    assert list(flows.load({"BTC": [btc(C, -(10**8), 101_000 * 10**6)]}, 30, "2026-11-13T18:03:00.0")) == []
    flows.changes[31], flows.pm_at, flows.l2_at = ("2026-11-13T18:03:00.1", {"BTC": [btc(C, -2 * 10**8, 202_000 * 10**6)]}), 31, 31
    later = list(flows.advance())
    assert [(ln["time"], ln["first"], ln["last"], ln["complete"]) for ln in later] == [("2026-11-13T18:01:00+00:00", 12, 12, False)]
    assert later[0]["opened"] == {"long": [0, "0"], "short": [1, "0.5"]} and later[0]["closed"] == none
    flows.changes[32], flows.pm_at, flows.l2_at = ("2026-11-13T18:04:00.1", {}), 32, 32
    assert [(ln["time"], ln["complete"]) for ln in flows.advance()] == [("2026-11-13T18:03:00+00:00", False)]


def test_opens_and_closes_gap_at_the_end_of_a_minute() -> None:
    """A gap whose keyframe is the last block of a minute leaves the next minute complete."""
    from datahose.hyperliquid.core import Position

    m = load("python/posmap/opens_and_closes.py")
    flows = m.Flows(1)
    assert list(flows.load({"BTC": [Position("BTC", A, 10**8, 10**11)]}, 10, "2026-11-13T18:00:00.0")) == []
    step = [(11, "2026-11-13T18:00:10.0"), (21, "2026-11-13T18:01:00.1"), (22, "2026-11-13T18:02:00.1")]
    flows.changes[11], flows.pm_at, flows.l2_at = (step[0][1], {"BTC": [Position("BTC", A, 2 * 10**8, 2 * 10**11)]}), 11, 11
    assert list(flows.advance()) == []
    assert list(flows.load({"BTC": [Position("BTC", A, 3 * 10**8, 3 * 10**11)]}, 20, "2026-11-13T18:00:59.9")) == []
    for n, time in step[1:]:
        flows.changes[n], flows.pm_at, flows.l2_at = (time, {"BTC": [Position("BTC", A, n * 10**8, n * 10**11)]}), n, n
    assert [(ln["time"], ln["complete"]) for ln in flows.advance()] == [
        ("2026-11-13T18:00:00+00:00", False),
        ("2026-11-13T18:01:00+00:00", True),
    ]


class OcSource:
    """A replay of both streams, as opens_and_closes reads it: a PositionMap keyframe of BTC at
    ``keyframe``, then ``order``: PositionMap blocks ("pm", block, time, changes) and L2 blocks
    ("l2", block, trades) as they arrive."""

    def __init__(self, order: list[tuple[Any, ...]], keyframe: tuple[int, str] = (10, "2026-11-13T18:00:00.0")) -> None:
        from datahose.hyperliquid.core import Position

        self.pm = SimpleNamespace(books={"BTC": [Position("BTC", A, 10**8, 100_000 * 10**6)]})
        self.order: list[Any] = [SimpleNamespace(block=keyframe[0], time=keyframe[1], snapshot=True, changes={}, pm=True)]
        for kind, n, *rest in order:
            if kind == "pm":
                self.order.append(SimpleNamespace(block=n, time=rest[0], snapshot=False, changes=rest[1], pm=True))
            else:
                self.order.append(oc_trades(n, *rest[0]))

    def stream_of(self, block: Any) -> Any:
        return self.pm if getattr(block, "pm", False) else None

    async def blocks(self) -> Any:
        for block in self.order:
            yield block


async def run_oc(
    m: ModuleType, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], source: OcSource, count: int | None
) -> Any:
    """opens_and_closes on ``source``, every minute: (minute, complete, pnl, pnlUnknown) per line, and stderr."""
    monkeypatch.setattr(m, "open_source", lambda *args, **kwargs: source)
    await m.watch(count=count, every=1)
    out, err = capsys.readouterr()
    lines = [json.loads(ln) for ln in out.splitlines()]
    return [(ln["time"][11:16], ln["complete"], ln["pnl"], ln["pnlUnknown"]) for ln in lines], err


def oc_blocks() -> list[tuple[Any, ...]]:
    """A closes half at 100100 (18:00), grows (18:01), nothing (18:02), closes the rest (18:03)."""
    from datahose.hyperliquid.core import Position

    return [
        ("pm", 11, "2026-11-13T18:00:10.0", {"BTC": [Position("BTC", A, 5 * 10**7, 50_000 * 10**6)]}),
        ("pm", 12, "2026-11-13T18:01:00.5", {"BTC": [Position("BTC", A, 6 * 10**7, 60_000 * 10**6)]}),
        ("pm", 13, "2026-11-13T18:02:00.5", {}),
        ("pm", 14, "2026-11-13T18:03:00.5", {"BTC": [Position("BTC", A, 0, 0)]}),
    ]


@pytest.mark.parametrize("count", [None, 1, 2, 3])
async def test_opens_and_closes_count_and_the_end_of_a_replay(
    count: int | None, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """--count counts periods, the empty ones too, also when L2 comes late and one block ends
    several of them; a replay that ends counts the PositionMap blocks L2 didn't reach (block 14)
    and prints the period so far."""
    m = load("python/posmap/opens_and_closes.py")
    # L2 after all of them, and without block 12 (as after a gap): block 13 ends two periods
    order = [*oc_blocks(), ("l2", 11, [("BTC", "100100", "0.5", B, A)]), ("l2", 13, [])]
    got, _ = await run_oc(m, monkeypatch, capsys, OcSource(order), count)
    whole = [("18:00", False, "50", [0, "0"]), ("18:01", True, "0", [0, "0"]), ("18:03", False, "0", [1, "0.6"])]
    assert got == whole[: {None: 3, 1: 1, 2: 2, 3: 2}[count]]


async def test_opens_and_closes_first_minute_after_the_keyframe(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Positions loaded at the last block of 17:59: 18:00 is complete."""
    m = load("python/posmap/opens_and_closes.py")
    order = [x for b in oc_blocks()[:2] for x in (b, ("l2", b[1], []))]
    got, _ = await run_oc(m, monkeypatch, capsys, OcSource(order, (10, "2026-11-13T17:59:59.9")), 1)
    assert got == [("18:00", True, "0", [1, "0.5"])]


@pytest.mark.parametrize("lag", [3000, 3001])
async def test_opens_and_closes_lag(lag: int, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """PositionMap ``lag`` blocks ahead of L2 (at block 10): up to LAG the close of block 11
    waits for its fill, beyond it counts without (and says so)."""
    from datahose.hyperliquid.core import Position

    m = load("python/posmap/opens_and_closes.py")
    assert m.LAG == 3000
    order = [
        ("l2", 10, []),
        ("pm", 11, "2026-11-13T18:00:10.0", {"BTC": [Position("BTC", A, 5 * 10**7, 50_000 * 10**6)]}),
        ("pm", 10 + lag, "2026-11-13T18:01:00.5", {}),
        ("l2", 11, [("BTC", "100100", "0.5", B, A)]),
        *[("l2", n, []) for n in range(12, 12 + lag)],
    ]
    got, err = await run_oc(m, monkeypatch, capsys, OcSource(order), 1)
    assert got == ([("18:00", False, "50", [0, "0"])] if lag == m.LAG else [("18:00", False, "0", [1, "0.5"])])
    assert ("more than 3000 blocks behind" in err) == (lag > m.LAG)


async def test_opens_and_closes_positions_before_l2(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """The keyframe comes before any L2 block, at a real block number: no lag to report."""
    from datahose.hyperliquid.core import Position

    m = load("python/posmap/opens_and_closes.py")
    k = 1_244_386_440
    order = [
        ("pm", k + 1, "2026-11-13T18:00:10.0", {"BTC": [Position("BTC", A, 5 * 10**7, 50_000 * 10**6)]}),
        ("l2", k + 1, [("BTC", "100100", "0.5", B, A)]),
        ("pm", k + 2, "2026-11-13T18:01:00.5", {}),
        ("l2", k + 2, []),
    ]
    got, err = await run_oc(m, monkeypatch, capsys, OcSource(order, (k, "2026-11-13T18:00:00.0")), 1)
    assert got == [("18:00", False, "50", [0, "0"])] and "behind" not in err


def test_opens_and_closes_realized() -> None:
    from decimal import Decimal

    m = load("python/posmap/opens_and_closes.py")
    sold = [Decimal(0), Decimal(0), Decimal("3"), Decimal("1000.5")]  # 3 sold for 1000.5 in all
    assert m.realized(3 * 10**8, 999 * 10**6, 10**8, sold) == Decimal("0.5")  # 1 × (333.5 - 333)
    assert m.realized(3 * 10**8, 1000 * 10**6, 10**8, sold) == Decimal("0.166667")  # 333.5 - 333.333…, rounded
    assert m.realized(-3 * 10**8, 999 * 10**6, 10**8, sold) is None  # a short closes by buying
    assert m.realized(3 * 10**8, 0, 10**8, sold) is None  # cost basis unknown
    # exactly 0.0021125, a tie: rounded once, to even
    sold = [Decimal("0.0005"), Decimal("50"), Decimal("0.0015"), Decimal("150.0016")]
    assert m.realized(240_000, 239_997_490, 100_000, sold) == Decimal("0.002112")


OWNER = "0x80196a7475464e06de641df6c66e6e278cd364d5"


@pytest.fixture
def all_markets(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake server's frames carry every market of the vector (the real server sends only
    those asked for), so the client must load them all from the keyframe."""
    whole = live.fetch_keyframe
    monkeypatch.setattr(
        live,
        "fetch_keyframe",
        lambda url, coins=None, timeout=live.FETCH_TIMEOUT_S, plain=False, raw=False: whole(url, None, timeout, plain, raw=raw),
    )


async def test_watch_orders(snapshots: Snapshots, all_markets: None, capsys: pytest.CaptureFixture[str]) -> None:
    watch = load("python/l4/watch_orders.py").watch
    async with serve(l4_streamer(snapshots), "localhost", 0) as server:
        await asyncio.wait_for(watch("W", url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", count=3), 20)
    out, err = capsys.readouterr()
    lines = out.splitlines()
    assert err.startswith("Waiting for the next full copy of the W orders") and lines[0].split()[:4] == ["block", "time", "bid", "ask"]
    first = L4_STREAM["blocks"][0]
    assert [ln.split()[0] for ln in lines[1:]] == [str(first["block"] - 1), str(first["block"]), str(first["block"] + 1)]
    news = sum(1 for d in first["diffs"] if d["coin"] == "W" and isinstance(d["raw_book_diff"], dict) and "new" in d["raw_book_diff"])
    assert lines[1].split()[-2:] == ["-", "*"]  # the keyframe: no delay
    assert lines[2].split()[7] == str(news) and lines[2].endswith("*")


async def run_owner(snapshots: Snapshots, capsys: pytest.CaptureFixture[str], *args: Any, **kw: Any) -> list[str]:
    watch = load("python/l4/watch_owner.py").watch
    async with serve(l4_streamer(snapshots), "localhost", 0) as server:
        await asyncio.wait_for(watch("W", *args, url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", **kw), 20)
    out: str = capsys.readouterr().out
    return out.splitlines()


async def test_watch_owner_list(snapshots: Snapshots, all_markets: None, capsys: pytest.CaptureFixture[str]) -> None:
    lines = await run_owner(snapshots, capsys, top=3)
    # the frames that came before the keyframe was in: at least the fake server's first 3
    m = re.fullmatch(r"Most active owners in W over the last (\d+) blocks:", lines[0])
    assert m and int(m[1]) >= 3 and len(lines) == 5
    counts = [(int(ln.split()[1]), int(ln.split()[3])) for ln in lines[1:4]]
    assert counts == sorted(counts, reverse=True) and counts[0][0] > 0
    assert lines[4].startswith("Follow one: python watch_owner.py W <address>")


async def test_watch_owner_top(snapshots: Snapshots, all_markets: None, capsys: pytest.CaptureFixture[str]) -> None:
    lines = await run_owner(snapshots, capsys, "top", count=20)
    m = re.match(r"Following the most active owner of the last \d+ blocks: (0x[0-9a-f]{40}) \((\d+) events\)$", lines[0])
    assert m and int(m[2]) > 0 and lines[1].startswith(f"{m[1]} in W at block ")


async def test_watch_owner(snapshots: Snapshots, all_markets: None, capsys: pytest.CaptureFixture[str]) -> None:
    lines = await run_owner(snapshots, capsys, OWNER.upper().replace("0X", "0x"), count=20)  # any case
    assert lines[0].startswith(f"{OWNER} in W at block ") and "resting orders" in lines[0]
    events = [ln for ln in lines if ln.split()[2:3] in (["book"], ["status"], ["trade"])]
    assert events and all("oid" in ln or "tid" in ln for ln in events)
    assert {ln.split()[2] for ln in events} >= {"book", "status"}


def test_watch_owner_trigger_only_book() -> None:
    # a market with waiting triggers and no resting order: the book is falsy but holds triggers
    m = load("python/l4/watch_owner.py")
    trigger = type("O", (), {"user": OWNER, "side": "B", "px": "1", "sz": "2", "oid": 7})()

    class Triggers:
        def __bool__(self) -> bool:
            return False

        def orders(self, users: Any = None) -> list[Any]:
            return []

        def triggers(self, users: Any = None) -> list[Any]:
            return [trigger]

    assert m.ranked(Triggers(), m.Counter(), 1) == []
    assert m.holdings(Triggers(), "W", OWNER, 5)[0].endswith("0 resting orders, 1 trigger orders")


async def test_watch_owner_quiet(snapshots: Snapshots, all_markets: None, capsys: pytest.CaptureFixture[str]) -> None:
    nobody = "0x" + "00" * 20
    lines = await run_owner(snapshots, capsys, nobody, count=5, quiet_s=0)
    assert lines[:2] == [
        f"{nobody} in W at block 1220034960: 0 resting orders, 0 trigger orders",
        "  (nothing right now; their orders show up here as they come)",
    ]
    assert lines[2] == f"  (no activity of {nobody} in W in the last 0 s)"


@pytest.mark.parametrize(("path", "args"), [("python/l4/watch_orders.py", ()), ("python/l4/watch_owner.py", (OWNER,))])
async def test_l4_unknown_market(snapshots: Snapshots, all_markets: None, path: str, args: tuple[str, ...]) -> None:
    watch = load(path).watch
    async with serve(l4_streamer(snapshots), "localhost", 0) as server:
        with pytest.raises(SystemExit, match="no market named 'BTC'"):
            await watch("BTC", *args, url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")


ARCHIVE = Path(__file__).resolve().parent.parent / "spec" / "vectors" / "archive" / "l4.dharc.zst"


async def test_examples_replay(capsys: pytest.CaptureFixture[str]) -> None:
    """Every example reads a replay as it reads the live stream, and says when it ends."""
    await load("python/l4/watch_orders.py").watch("W", source=f"replay:{ARCHIVE}", speed=0)
    out, err = capsys.readouterr()
    assert len(out.splitlines()) == 1 + 41 and err.endswith("End of the recording.\n")
    await load("python/l4/watch_owner.py").watch("W", source=f"replay:{ARCHIVE}", speed=0, top=2)
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "Most active owners in W over the last 26 blocks:" and len(lines) == 4  # those that came before the keyframe


async def test_proxy_examples(capsys: pytest.CaptureFixture[str]) -> None:
    """The proxy examples, against the proxy playing the L4 archive vector."""
    from datahose.hyperliquid.proxy.server import Proxy
    from datahose.hyperliquid.replay import open_replay

    proxy = Proxy(open_replay([ARCHIVE], speed=0))
    await proxy.start(5)
    async with proxy.serve(port=0) as port:
        url = f"ws://127.0.0.1:{port}/ws"
        await asyncio.wait_for(load("proxy/watch_l2book.py").watch("W", url, levels=3, count=1), 10)
        lines = capsys.readouterr().out.splitlines()
        assert lines[0].split()[:3] == ["time", "bid", "ask"] and lines[1].split()[3] == "3/3"
        await asyncio.wait_for(load("proxy/watch_l4book.py").watch("W", url, count=1), 10)
        assert capsys.readouterr().out.startswith("snapshot at block 1220034960: ")


async def test_compare_api_goes_on_after_a_failed_request(
    snapshots: Snapshots, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Hyperliquid answering 503 is a row with the error, and the comparison goes on."""
    mod = load("python/l2/compare_api.py")
    monkeypatch.setattr(mod, "WAIT_S", 0.0)
    answer = {"coin": "BTC", "time": 1500, "levels": [[{"px": "100", "sz": "1", "n": 1}], [{"px": "101", "sz": "2", "n": 1}]]}
    calls = iter(range(1000))

    def l2book(self: Any, coin: str) -> tuple[float, float, dict[str, Any]]:
        if next(calls) == 0:
            raise OSError("Hyperliquid answered 503: b'busy'")
        return 1.0, 1.15, answer

    monkeypatch.setattr(mod.Api, "l2book", l2book)
    async with serve(streamer(snapshots), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        await mod.compare("BTC", 0.02, every=0.2, url=url, csv_path=str(tmp_path / "c.csv"))
    assert "failed 1 " in capsys.readouterr().out.splitlines()[-1]
    rows = list(csv.DictReader((tmp_path / "c.csv").open()))
    assert rows[0]["error"].startswith("Hyperliquid answered 503") and not rows[0]["block"], rows[0]
    assert len(rows) >= 2 and rows[1]["block"] and not rows[1]["error"], rows


def test_compare_stats(tmp_path: Path) -> None:
    """A matched and an unmatched row: book age from the matched one only, the API's newer book counted."""
    f = tmp_path / "x.csv"
    head = "sent,answered,round_trip_ms,block,matches,first,last,newest,age_blocks,age_ms,stream_delay_ms,error\n"
    f.write_text(
        head
        + "2026-12-21T00:00:00.000,2026-12-21T00:00:00.150,150.0,10,2,9,10,9,-1,-70,250\n"
        + "2026-12-21T00:00:01.000,2026-12-21T00:00:01.170,170.0,,,,,12,,,260\n"
        + "2026-12-21T00:00:02.000,2026-12-21T00:00:02.300,,,,,,,,,,Hyperliquid answered 503\n"
    )
    r = load("python/l2/compare_stats.py").stats(f)
    assert (
        r["requests"] == "3" and r["failed"] == "1" and r["matched"] == "50.00%" and r["ambiguous"] == "100%" and r["api_newer"] == "1"
    ), r
    assert r["age_blocks"] == "-1 / -1 / -1 / -1" and r["from"] == "2026-12-21T00:00Z", r
    # a failed request's row comes before the answered ones sent earlier: the range is by sent time
    failed = "2026-12-21T00:01:02.000,2026-12-21T00:01:02.300,,,,,,,,,,503\n"
    f.write_text(head + failed + "2026-12-21T00:00:59.000,2026-12-21T00:00:59.150,150.0,,,,,12,,,260\n")
    r = load("python/l2/compare_stats.py").stats(f)
    assert (r["from"], r["to"]) == ("2026-12-21T00:00Z", "2026-12-21T00:01Z"), r


async def test_compare_api_ends_when_the_stream_refuses_before_the_first_book(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stream that stops (a refused key) before the first book: its error, not a wait for ever."""
    mod = load("python/l2/compare_api.py")

    class Refusing:
        def __init__(self) -> None:
            self.books: dict[str, Any] = {}

        async def blocks(self) -> Any:
            raise mod.Stopped("refused: the key was revoked")
            yield  # an async generator

    monkeypatch.setattr(mod, "open_source", lambda *a, **k: Refusing())
    with pytest.raises(mod.Stopped, match="revoked"):
        await asyncio.wait_for(mod.compare("BTC", None), 5)


async def test_compare_api_a_200_without_a_book_is_a_failed_request(
    snapshots: Snapshots, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Hyperliquid answering 200 with null or an error object: a failed request, then the comparison goes on."""
    mod = load("python/l2/compare_api.py")
    monkeypatch.setattr(mod, "WAIT_S", 0.0)
    book = json.dumps({"levels": [[{"px": "100", "sz": "1", "n": 1}], [{"px": "101", "sz": "2", "n": 1}]]}).encode()
    bodies = iter([b"null", b'{"error":"busy"}', b'{"levels":[[{"px":"123","sz":"0.1"}],[]]}', b'{"levels":[{},{}]}'] + [book] * 1000)

    class Response:
        status = 200

        def read(self) -> bytes:
            return next(bodies)

    class Conn:
        def __init__(self, *a: Any, **k: Any) -> None:
            pass

        def request(self, *a: Any, **k: Any) -> None:
            pass

        def getresponse(self) -> Response:
            return Response()

        def close(self) -> None:
            pass

    monkeypatch.setattr(mod.Api, "__init__", lambda self: setattr(self, "conn", Conn()))
    async with serve(streamer(snapshots), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        await mod.compare("BTC", 0.02, every=0.2, url=url, csv_path=str(tmp_path / "c.csv"))
    assert "failed 4 " in capsys.readouterr().out.splitlines()[-1]
    rows = list(csv.DictReader((tmp_path / "c.csv").open()))
    assert [r["error"][:27] for r in rows[:4]] == ["Hyperliquid answered no boo"] * 4 and rows[4]["block"], rows


async def test_compare_api_keeps_the_waiting_rows_when_it_ends_early(
    snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Ended while answers wait for later blocks (Ctrl-C, the stream stopping): a row for every answer."""
    mod = load("python/l2/compare_api.py")
    monkeypatch.setattr(mod, "WAIT_S", 0.5)
    answer = {"coin": "BTC", "time": 1500, "levels": [[{"px": "100", "sz": "1", "n": 1}], [{"px": "101", "sz": "2", "n": 1}]]}
    asked: list[int] = []

    def l2book(self: Any, coin: str) -> tuple[float, float, dict[str, Any]]:
        asked.append(1)
        return 1.0, 1.15, answer

    monkeypatch.setattr(mod.Api, "l2book", l2book)
    async with serve(streamer(snapshots), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        task = asyncio.create_task(mod.compare("BTC", None, every=0.2, url=url, csv_path=str(tmp_path / "c.csv")))
        while len(asked) < 4:
            await asyncio.sleep(0.05)
        task.cancel()  # as Ctrl-C does, with the last answers still waiting
        with contextlib.suppress(asyncio.CancelledError):
            await task
    rows = list(csv.DictReader((tmp_path / "c.csv").open()))
    assert len(rows) == len(asked) and all(r["block"] for r in rows), rows


async def test_compare_api_a_market_the_stream_lacks_is_an_error(snapshots: Snapshots) -> None:
    """A market not in the stream (misspelled, or gone from a snapshot): a ValueError main shows as one line."""
    mod = load("python/l2/compare_api.py")
    async with serve(streamer(snapshots), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        with pytest.raises(ValueError, match="no market named 'NOPE'"):
            await asyncio.wait_for(mod.compare("NOPE", 0.5, url=url), 20)


def test_compare_api_refuses_an_outcome_market() -> None:
    """Hyperliquid's l2Book of one side also shows the other side's orders: no comparison."""
    import subprocess
    import sys

    out = subprocess.run([sys.executable, str(EXAMPLES / "python/l2/compare_api.py"), "#14920"], capture_output=True, text=True, timeout=60)
    assert out.returncode == 2 and "outcome markets can't be compared" in out.stderr, out.stderr


def test_compare_api_newest_at() -> None:
    """The newest block that had come by the answer's time, not by when the comparison looks."""
    newest_at = load("python/l2/compare_api.py").newest_at
    kept = [(5, 0.5, 10.0, None), (6, 0.6, 10.1, None), (7, 0.7, 10.2, None)]
    assert newest_at(kept, 10.15) == (6, 0.6, 10.1)
    assert newest_at(kept, 10.2) == (7, 0.7, 10.2)
    assert newest_at(kept, 9.0) == (5, 0.5, 10.0)
    set_back = [(5, 0.5, 10.0, None), (6, 0.6, 20.0, None), (7, 0.7, 10.1, None)]  # the clock set back after block 6
    assert newest_at(set_back, 10.2) == (7, 0.7, 10.1)


def test_compare_api_choose() -> None:
    """An unchanged book counts as current, not newer; a later block only if no earlier one had it."""
    choose = load("python/l2/compare_api.py").choose
    assert choose([(5, 0.5), (6, 0.6), (7, 0.7), (8, 0.8)], 7) == (7, 0.7)
    assert choose([(5, 0.5), (8, 0.8)], 6) == (5, 0.5)
    assert choose([(8, 0.8), (9, 0.9)], 7) == (8, 0.8)


async def test_compare_api(
    snapshots: Snapshots, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Hyperliquid's answer (prices written differently) matched to the stream's block."""
    mod = load("python/l2/compare_api.py")
    monkeypatch.setattr(mod, "WAIT_S", 0.0)
    answer = {"coin": "BTC", "time": 1500, "levels": [[{"px": "100.0", "sz": "1", "n": 1}], [{"px": "101", "sz": "2.0", "n": 1}]]}
    monkeypatch.setattr(mod.Api, "l2book", lambda self, coin: (1.0, 1.15, answer))
    async with serve(streamer(snapshots), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        await mod.compare("BTC", 0.02, every=0.2, url=url, csv_path=str(tmp_path / "c.csv"))
    out = capsys.readouterr().out.splitlines()[-1]
    asked = int(re.search(r"asked (\d+)", out)[1])  # type: ignore[index]
    assert asked >= 1 and f"matched {asked} " in out and "round trip 150 / 150 / 150 ms" in out, out
    rows = list(csv.DictReader((tmp_path / "c.csv").open()))
    assert len(rows) == asked
    assert rows[0]["sent"] == "1970-01-01T00:00:01.000" and rows[0]["round_trip_ms"] == "150.0", rows[0]
    assert rows[0]["block"] and int(rows[0]["age_blocks"]) == int(rows[0]["newest"]) - int(rows[0]["block"]), rows[0]
