"""The proxy server (spec/proxy.md) fed by replays, with a program connected."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from helpers import VECTORS, frag, l2_frame, msg, ref_msg, snapshot_doc, whole
from proxy_cases import DEEP
from websockets.asyncio.client import ClientConnection, connect

from datahose.hyperliquid.core import SIDE_BID, L4Block, L4Book
from datahose.hyperliquid.core.archive import ArchiveWriter
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_SNAPSHOT, book_checksum
from datahose.hyperliquid.core.l4 import CoinState, dec_key, dec_parse
from datahose.hyperliquid.live import L2Stream, L4Stream, PMStream
from datahose.hyperliquid.proxy.levels import LevelBooks
from datahose.hyperliquid.proxy.render import Subscription, parse_subscription
from datahose.hyperliquid.proxy.server import Client, Proxy, ProxyError, datahose_stream
from datahose.hyperliquid.replay import L2Replay, open_replay
from datahose.hyperliquid.stream import Combined

L4_ARCHIVE = VECTORS / "archive" / "l4.dharc.zst"


def l2_archive(path: Path) -> Path:
    """BTC and ETH: a snapshot at block 10, then blocks 11-14 (12 changes BTC's best bid, 13 trades, 14 changes nothing shown)."""
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.connected(1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    snap = {"BTC": frag([("100", "1", 1)], [("101", "2", 1)]), "ETH": frag([("10", "1", 1)], [])}
    w.document(10, msg(TYPE_SNAPSHOT, 10, snap), 1.3)
    trade = {"side": "B", "px": "101", "sz": "0.5", "time": 1, "hash": None, "tid": 7, "users": ["0x" + "11" * 20, "0x" + "22" * 20]}
    w.message(
        msg(
            TYPE_L2,
            12,
            {"BTC": frag([("100.5", "3", 2)], [], checksum=book_checksum([("100.5", "3", 2), ("100", "1", 1)], [("101", "2", 1)]))},
        ),
        1.4,
    )
    w.message(msg(TYPE_L2, 13, {"BTC": frag(trades=[trade])}), 1.5)
    w.message(msg(TYPE_L2, 14, {"ETH": frag([("9", "1", 1)], [], checksum=book_checksum([("10", "1", 1), ("9", "1", 1)], []))}), 1.6)
    w.close()
    return path


@asynccontextmanager
async def proxied(stream: Any, **options: Any) -> AsyncIterator[tuple[Proxy, ClientConnection]]:
    proxy = Proxy(stream, **options)
    await proxy.start(5)
    async with proxy.serve(port=0) as port, connect(f"ws://127.0.0.1:{port}/ws") as ws:
        yield proxy, ws


async def ask(ws: ClientConnection, m: dict[str, Any]) -> Any:
    await ws.send(json.dumps(m))
    return json.loads(await asyncio.wait_for(ws.recv(), 5))


async def recv(ws: ClientConnection) -> Any:
    return json.loads(await asyncio.wait_for(ws.recv(), 5))


async def test_l2_subscriptions(tmp_path: Path) -> None:
    async with proxied(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0)) as (proxy, ws):
        assert await ask(ws, {"method": "ping"}) == {"channel": "pong"}
        sub = {"type": "l2Book", "coin": "BTC"}
        assert await ask(ws, {"method": "subscribe", "subscription": sub}) == {
            "channel": "subscriptionResponse",
            "data": {"method": "subscribe", "subscription": sub},
        }
        first = await recv(ws)  # the books right after loading: block 10 and 11 came together
        assert first["channel"] == "l2Book" and first["data"]["levels"] == [
            [{"px": "100", "sz": "1", "n": 1}],
            [{"px": "101", "sz": "2", "n": 1}],
        ]
        await ask(ws, {"method": "subscribe", "subscription": {"type": "bbo", "coin": "BTC"}})
        await recv(ws)  # bbo now
        await ask(ws, {"method": "subscribe", "subscription": {"type": "trades", "coin": "BTC"}})  # nothing until a trade
        await proxy.run()
        got = [await recv(ws) for _ in range(3)]
        assert [m["channel"] for m in got] == ["l2Book", "bbo", "trades"]  # block 12 changes the book and its best bid, 13 trades
        assert got[0]["data"]["levels"][0][0] == {"px": "100.5", "sz": "3", "n": 2} and got[2]["data"][0]["coin"] == "BTC"
        with pytest.raises(TimeoutError):  # block 14 changes ETH only
            await asyncio.wait_for(ws.recv(), 0.2)


async def test_errors(tmp_path: Path) -> None:
    async with proxied(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0)) as (_, ws):
        cases: list[tuple[dict[str, Any], str]] = [
            (
                {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "SOL"}},
                "SOL isn't served by this proxy; it serves BTC, ETH",
            ),
            ({"method": "subscribe", "subscription": {"type": "l4Book", "coin": "BTC"}}, "needs the proxy started on the l4 stream"),
            ({"method": "dance"}, "Invalid message"),
        ]
        for m, says in cases:
            reply = await ask(ws, m)
            assert reply["channel"] == "error" and says in reply["data"]
        await ws.send("not json")
        assert (await recv(ws))["channel"] == "error"


async def test_l4_subscriptions() -> None:
    async with proxied(open_replay([L4_ARCHIVE], speed=0)) as (proxy, ws):
        await ask(ws, {"method": "subscribe", "subscription": {"type": "l4Book", "coin": "W"}})
        snap = (await recv(ws))["data"]["Snapshot"]
        assert snap["coin"] == "W" and snap["levels"][0][0]["user"].startswith("0x") and "orderType" in snap["levels"][0][0]
        await ask(ws, {"method": "subscribe", "subscription": {"type": "untriggeredOrders", "coin": "W"}})
        assert (await recv(ws))["channel"] == "untriggeredOrders"
        await proxy.run()
        updates = []
        while True:
            try:
                m = json.loads(await asyncio.wait_for(ws.recv(), 0.3))
            except TimeoutError:
                break
            if "Updates" in m["data"]:
                updates.append(m["data"]["Updates"])
        assert updates and all(d["coin"] == "W" for u in updates for d in u["book_diffs"])
        assert [u["height"] for u in updates] == sorted(u["height"] for u in updates)


@pytest.mark.parametrize(
    ("options", "says"),
    [
        ({"http_levels": 0}, "http_levels must be"),
        ({"http_levels": 2.5}, "http_levels must be"),
        ({"http_levels": True}, "http_levels must be"),
        ({"repeat_s": 0}, "repeat_s must be"),
        ({"repeat_s": float("inf")}, "repeat_s must be"),
        ({"repeat_s": float("nan")}, "repeat_s must be"),
        ({"repeat_s": "1"}, "repeat_s must be"),
        ({"trade_history": 9}, "trade_history must be"),
        ({"trade_history": -1}, "trade_history must be"),
        ({"trade_history": True}, "trade_history must be"),
        ({"trade_history": 10.0}, "trade_history must be"),
    ],
)
def test_options_out_of_range(options: dict[str, Any], says: str) -> None:
    with pytest.raises(ProxyError, match=says):
        Proxy(L4Stream(coins=["BTC"]), **options)


def test_only_book_streams() -> None:
    for stream in (PMStream(coins=["BTC"]), Combined(L4Stream(coins=["BTC"]), PMStream(coins=["BTC"]))):
        with pytest.raises(ProxyError, match=f"not the {stream.STREAM} stream"):
            Proxy(stream)
    with pytest.raises(ProxyError, match="no user or password"):
        Proxy(L4Stream(coins=["BTC"]), hyperliquid_ws="wss://user:secret@api.example/ws")
    with pytest.raises(ProxyError, match="no user or password"):
        Proxy(L4Stream(coins=["BTC"]), hyperliquid_ws="wss://secret%40api.example/ws")


async def test_start_fails_for_a_missing_market(tmp_path: Path) -> None:
    proxy = Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], coins=["BTC", "XYZ"], speed=0))
    with pytest.raises(ProxyError, match="not in the stream: XYZ"):
        await proxy.start(5)


def outcome_archive(path: Path, both: bool = True, coins: list[str] | None = None, btc: bool = False) -> Path:
    """Both sides of an outcome market, #14920 and #14921: a snapshot at block 10, then block 12
    changes #14921 only (a bid at 0.42, an ask at 0.58 on #14920). ``both`` False: #14920 has no
    orders, so the snapshot has #14921 only. ``coins``: the markets the recording asked for (None:
    every market); ``btc``: a BTC book in the snapshot too."""
    w = ArchiveWriter(path.open("wb"), "l2", coins, 1.0)
    w.connected(1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    yes, no = ([("0.4", "10.0", 1)], [("0.6", "5.0", 1)]), ([("0.45", "3.0", 2)], [("0.6", "2.0", 1)])
    books = {"#14920": frag(*yes), "#14921": frag(*no)} if both else {"#14921": frag(*no)}
    w.document(10, msg(TYPE_SNAPSHOT, 10, books | ({"BTC": frag(*yes)} if btc else {})), 1.3)
    after = book_checksum([("0.45", "3.0", 2), ("0.42", "1.0", 1)], no[1])
    w.message(msg(TYPE_L2, 12, {"#14921": frag([("0.42", "1.0", 1)], [], checksum=after)}), 1.4)
    w.close()
    return path


async def test_an_outcome_markets_l2book_shows_both_sides(tmp_path: Path) -> None:
    async with proxied(L2Replay([outcome_archive(tmp_path / "l2.dharc.zst")], speed=0), outcome_markets=True) as (proxy, ws):
        await ask(ws, {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "#14920"}})
        first = await recv(ws)
        assert first["data"]["levels"] == [  # #14921's ask at 0.6 is a bid at 0.4, its bid at 0.45 an ask at 0.55
            [{"px": "0.4", "sz": "12.0", "n": 2}],
            [{"px": "0.55", "sz": "3.0", "n": 2}, {"px": "0.6", "sz": "5.0", "n": 1}],
        ]
        await ask(ws, {"method": "subscribe", "subscription": {"type": "bbo", "coin": "#14920"}})
        assert (await recv(ws))["data"]["bbo"] == [{"px": "0.4", "sz": "10.0", "n": 1}, {"px": "0.6", "sz": "5.0", "n": 1}]
        await proxy.run()
        got = await recv(ws)  # block 12 changes #14921: #14920's l2Book, not its bbo
        assert got["channel"] == "l2Book" and got["data"]["levels"][1][:2] == [
            {"px": "0.55", "sz": "3.0", "n": 2},
            {"px": "0.58", "sz": "1.0", "n": 1},
        ]
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(ws.recv(), 0.2)


async def test_an_outcome_market_is_there_when_either_side_is(tmp_path: Path) -> None:
    archive = outcome_archive(tmp_path / "l2.dharc.zst", both=False)  # #14921 only
    proxy = Proxy(L2Replay([archive], coins=["#14920", "#14921"], speed=0), outcome_markets=True)
    await proxy.start(5)
    assert proxy.markets() == ["#14920", "#14921"]
    proxy = Proxy(L2Replay([archive], coins=["#14920", "#14921", "#14930", "#14931"], speed=0), outcome_markets=True)
    with pytest.raises(ProxyError, match=r"not in the stream: #14930, #14931 \("):
        await proxy.start(5)


async def test_every_market_serves_an_outcome_side_without_orders(tmp_path: Path) -> None:
    """A source of every market whose first snapshot has #14921 only: #14920's l2Book is #14921's, mirrored."""
    async with proxied(L2Replay([outcome_archive(tmp_path / "l2.dharc.zst", both=False)], speed=0), outcome_markets=True) as (proxy, ws):
        assert proxy.markets() == ["#14920", "#14921"]
        await ask(ws, {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "#14920"}})
        assert (await recv(ws))["data"]["levels"] == [[{"px": "0.4", "sz": "2.0", "n": 1}], [{"px": "0.55", "sz": "3.0", "n": 2}]]


def test_named_markets_need_both_sides_of_an_outcome_market(tmp_path: Path) -> None:
    """Live, or a replay's filter: a recording without a filter shows the markets it holds."""
    archive = outcome_archive(tmp_path / "l2.dharc.zst")
    for stream in (L2Stream(coins=["BTC", "#14920", "#6"]), L2Replay([archive], coins=["BTC", "#14920", "#6"])):
        with pytest.raises(ProxyError, match="add #14921, #7 to the stream's coins"):
            Proxy(stream, outcome_markets=True)
    Proxy(L2Stream(coins=["BTC", "#14921", "#14920"]))
    Proxy(L2Replay([archive], coins=["#14921", "#14920"]), outcome_markets=True)
    Proxy(L2Replay([archive]))


def test_outcome_markets_from_datahose_live_only() -> None:
    """A cache process, another address or a recording doesn't say it holds both sides of an
    outcome market: named, the proxy doesn't start, and says so before asking for the other side."""
    assert [datahose_stream(a) for a in (None, "wss://l2.datahose.org", "wss://l4.datahose.org:443/x")] == [True] * 3
    others = ("ws://127.0.0.1:8766", "wss://cache.example", "ws://l2.datahose.org", "wss://l2.datahose.org.example")
    assert [datahose_stream(a) for a in others] == [False] * 4
    assert Proxy(L2Stream(coins=["#14920", "#14921"])).outcome_markets
    refusal = (
        r"^#14920: an outcome market's l2Book shows both its sides, so the proxy serves outcome markets from Datahose's live stream only"
    )
    with pytest.raises(ProxyError, match=refusal):
        Proxy(L2Stream(coins=["BTC", "#14920"], url="ws://127.0.0.1:8766"))
    with pytest.raises(ProxyError, match=refusal):
        Proxy(open_replay([L4_ARCHIVE], coins=["#14920"]))

    class Wrapped(L2Stream):  # a program's own stream that doesn't show its address
        def __getattribute__(self, name: str) -> Any:
            if name == "base":
                raise AttributeError(name)
            return super().__getattribute__(name)

    assert not Proxy(Wrapped(coins=["BTC"])).outcome_markets

    class Holding(L2Stream):  # one whose base is the stream it wraps
        def __getattribute__(self, name: str) -> Any:
            return L2Stream(coins=["BTC"]) if name == "base" else super().__getattribute__(name)

    assert not Proxy(Holding(coins=["BTC"])).outcome_markets


async def test_a_recording_serves_no_outcome_market(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """Without a filter, a recording's outcome markets are left out, with a warning; one with no
    orders (in its header, not in the snapshot) doesn't stop the rest; nothing else: no start."""
    proxy = Proxy(L2Replay([outcome_archive(tmp_path / "all.dharc.zst", btc=True)], speed=0))
    with caplog.at_level(logging.WARNING, logger="datahose.hyperliquid.proxy"):
        await proxy.start(5)
    assert proxy.markets() == ["BTC"]
    assert "left out: #14920, #14921: an outcome market's l2Book shows both its sides" in caplog.text
    some = outcome_archive(tmp_path / "some.dharc.zst", coins=["BTC", "#14921", "#14930"], btc=True)
    proxy = Proxy(L2Replay([some], speed=0))
    await proxy.start(5)
    assert proxy.markets() == ["BTC"]
    proxy = Proxy(L2Replay([outcome_archive(tmp_path / "only.dharc.zst")], speed=0))
    with pytest.raises(ProxyError, match=r"^#14920, #14921: an outcome market's l2Book shows both its sides"):
        await proxy.start(5)


async def test_start_passes_a_failure_inside(tmp_path: Path) -> None:
    """A TimeoutError from inside the source (a file's read, say) isn't reported as --wait running out."""
    proxy = Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0))

    async def failing() -> AsyncGenerator[Any]:
        raise TimeoutError("the file's read timed out")
        yield

    proxy._blocks = failing()
    with pytest.raises(TimeoutError, match="read timed out"):
        await proxy.start(5)


async def test_wrong_path(tmp_path: Path) -> None:
    proxy = Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0))
    await proxy.start(5)
    async with proxy.serve(port=0) as port:
        with pytest.raises(Exception, match="404"):
            async with connect(f"ws://127.0.0.1:{port}/other"):
                pass


async def test_level_books_follow_the_l4_books() -> None:
    """l2Book and bbo on the l4 stream come from L2 books kept from the L4 ones: they must
    always equal summing the L4 books again."""
    proxy = Proxy(open_replay([L4_ARCHIVE], speed=0))
    await proxy.start(5)
    async for b in proxy._blocks:
        proxy._block(b)
        for coin, l4 in proxy.stream.books.items():
            for side in (0, 1):
                assert proxy.levels.books[coin].top(side) == l4.top(side), (b.block, coin, side)


async def test_snapshot_shows_the_books_of_its_block(tmp_path: Path) -> None:
    """Blocks buffered before the snapshot aren't in the view the proxy shows for its block:
    they come after it, each with its own view."""
    path = tmp_path / "l2.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {"BTC": whole([("100", "2", 1)])}), 1.1)
    w.message(msg(TYPE_L2, 12, {"BTC": whole([("100", "3", 1)])}), 1.2)
    w.message(ref_msg(10), 1.3)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}), 1.4)
    w.close()
    proxy = Proxy(L2Replay([path], speed=0))
    sub = parse_subscription({"type": "l2Book", "coin": "BTC"}, False)
    assert isinstance(sub, Subscription)
    await proxy.start(5)
    seen = [(proxy.now.height, _bids(proxy._current(sub)))]
    async for b in proxy._blocks:
        proxy._block(b)
        seen.append((proxy.now.height, _bids(proxy._current(sub))))
    assert seen == [(10, [("100", "1")]), (11, [("100", "2")]), (12, [("100", "3")])]


async def test_a_resync_sends_every_first_message_again(tmp_path: Path) -> None:
    """Also when the books are the same after the resync: a block without changes sends nothing."""
    path = tmp_path / "l2.dharc.zst"
    snap = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])})
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, snap, 1.3)
    w.message(msg(TYPE_L2, 13, {}), 1.4)  # a gap: resync
    w.message(ref_msg(12), 1.5)
    w.document(12, snap.replace(b'"block":10', b'"block":12'), 1.6)
    w.message(msg(TYPE_L2, 14, {}), 1.7)
    w.close()
    proxy = Proxy(L2Replay([path], speed=0))
    await proxy.start(5)
    c = Client(None)  # type: ignore[arg-type]
    for sub in ({"type": "l2Book", "coin": "BTC"}, {"type": "bbo", "coin": "BTC"}):
        s = parse_subscription(sub, False)
        assert isinstance(s, Subscription)
        c.subs[s.key] = s
        proxy._offer(c, s, proxy._current(s))  # the first message, at subscribing
    late = {"type": "l2Book", "coin": "BTC", "nLevels": 1}  # subscribed during the resync: answered at its snapshot
    s = parse_subscription(late, False)
    assert isinstance(s, Subscription)
    c.waiting[s.key] = (s, {"method": "subscribe", "subscription": late})
    proxy.clients[c.ws] = c
    sent = [c.queue.get_nowait() for _ in range(c.queue.qsize())]
    async for b in proxy._blocks:
        proxy._block(b)
    again = [json.loads(c.queue.get_nowait()) for _ in range(c.queue.qsize())]
    assert len(sent) == 2  # at block 12, the late one first; 11 and 14 change nothing
    assert [m["channel"] for m in again] == ["subscriptionResponse", "l2Book", "l2Book", "bbo"]
    assert proxy.report() == (  # the late one counts
        "HTTP l2Book here 0, passed on 0; HTTP recentTrades here 0, passed on 0; subscriptions here 1, passed on 0"
    )


def _bids(m: Any) -> list[tuple[str, str]]:
    return [(lv["px"], lv["sz"]) for lv in m["data"]["levels"][0]]


async def test_a_looping_replay_of_no_blocks_ends(tmp_path: Path) -> None:
    # it would play again and again at once, and --wait would never fire
    path = tmp_path / "l2.dharc.zst"
    ArchiveWriter(path.open("wb"), "l2", None, 1.0).close()  # a header alone
    with pytest.raises(ProxyError, match="ended before its books were loaded"):
        await asyncio.wait_for(Proxy(L2Replay([path], speed=0), loop=True).start(5), 3)


async def test_a_failed_start_gives_the_source_back() -> None:
    stream = open_replay([L4_ARCHIVE], coins=["W", "NOPE"], speed=0)
    with pytest.raises(ProxyError, match="not in the stream: NOPE"):
        await Proxy(stream).start(5)
    blocks = stream.blocks()  # not still claimed by the proxy's reader
    first: Any = await anext(blocks)
    assert first.snapshot
    await blocks.aclose()


def test_an_l4_source_without_events_is_refused() -> None:
    # its L2 books follow the book diffs, which such a source leaves out
    with pytest.raises(ProxyError, match="needs the L4 stream's events"):
        Proxy(open_replay([L4_ARCHIVE], speed=0, events=False))
    Proxy(open_replay([L4_ARCHIVE], speed=0))


def test_level_books_follow_an_order_replaced_elsewhere() -> None:
    """A new order with the oid of a resting one at another price: the old level loses it with
    no book diff there (spec/l4.md section 7.10); the block's ``moved`` says where."""
    import base64

    from datahose.hyperliquid.core import L4StreamState
    from datahose.hyperliquid.core.envelope import SnapshotRef
    from datahose.hyperliquid.core.l4 import Keyframe

    v = json.loads((VECTORS / "l4" / "moved.json").read_text())
    frames = [base64.b64decode(f) for f in v["frames"]]
    kf = Keyframe.from_document(base64.b64decode(v["keyframe"]))
    s = L4StreamState()
    s.connected()
    s.feed(frames[0], 0.0)
    ref = s.feed(json.dumps({"type": "snapshot_ref", "stream": "l4", "block": kf.block, "time": kf.time, "sent": 1, "url": "x"}))
    assert isinstance(ref, SnapshotRef)
    s.keyframe(ref, kf, 0.0)
    levels = LevelBooks()
    levels.load(s.books)
    b = s.feed(frames[1], 0.0)
    assert isinstance(b, L4Block) and [list(m) for m in b.moved] == v["moved"]
    levels.update(b, s.books)
    for coin, l4 in s.books.items():
        for side in (0, 1):
            assert levels.books[coin].top(side) == l4.top(side), (coin, side)


def test_level_books_one_level_per_price_whatever_its_text() -> None:
    """Equal prices written differently are one L4 queue, so one level: shown with the text of
    its first order, also when that order goes and the next one is written otherwise."""
    cs = CoinState()
    books = {"BTC": L4Book(cs, "BTC")}
    levels = LevelBooks()

    def order(oid: int, px: str, sz: str, add: bool = True) -> None:
        d = dec_parse(px)
        assert d is not None
        k = (SIDE_BID, dec_key(d))
        if add:
            cs.orders[oid] = [0, SIDE_BID, d, dec_parse(sz)]
            cs.levels.setdefault(k, []).append(oid)
        else:
            del cs.orders[oid]
            cs.levels[k].remove(oid)
            if not cs.levels[k]:
                del cs.levels[k]

    def block(*pxs: str) -> L4Block:
        return L4Block(1, "", 0, 0.0, frozenset({"BTC"}), [{"coin": "BTC", "side": "B", "px": px} for px in pxs])

    order(1, "0.27", "1")
    order(2, "0.270", "2")
    levels.load(books)
    assert levels.books["BTC"].top(SIDE_BID) == [("0.27", "3", 2)]
    order(1, "0.27", "1", add=False)
    levels.update(block("0.27"), books)
    assert levels.books["BTC"].top(SIDE_BID) == [("0.270", "2", 1)] == books["BTC"].top(SIDE_BID)
    order(3, "0.2700", "4")
    levels.update(block("0.2700"), books)
    assert levels.books["BTC"].top(SIDE_BID) == [("0.270", "6", 2)]
    order(2, "0.270", "2", add=False)
    levels.update(block("0.270"), books)
    assert levels.books["BTC"].top(SIDE_BID) == [("0.2700", "4", 1)]
    order(3, "0.2700", "4", add=False)
    levels.update(block("0.27"), books)
    assert levels.books["BTC"].top(SIDE_BID) == [] and levels.books["BTC"].depth() == (0, 0)


def deep_archive(path: Path) -> Path:
    """ETH with the 25 levels per side of spec/vectors/proxy/messages.json's deep book (DEEP)."""
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.connected(1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"ETH": frag(DEEP["bids"], DEEP["asks"])}), 1.3)
    w.close()
    return path


@pytest.mark.parametrize(
    ("http_levels", "request_", "levels"),
    [(None, {}, 20), (24, {}, 24), (24, {"nLevels": 3}, 3), (None, {"nLevels": 22}, 22)],
)
async def test_http_levels(tmp_path: Path, http_levels: int | None, request_: dict[str, Any], levels: int) -> None:
    proxy = Proxy(L2Replay([deep_archive(tmp_path / "deep.dharc.zst")], speed=0), http_levels=http_levels)
    await proxy.start(5)
    answer = proxy._info(json.dumps({"type": "l2Book", "coin": "ETH", **request_}).encode())
    assert answer is not None
    assert [len(side) for side in json.loads(answer)["levels"]] == [levels, levels]  # the request's own number wins


def trades_archive(path: Path) -> Path:
    """BTC and ETH: a snapshot at block 10; BTC trades 4 times in block 12 and 7 times in 13; a gap
    (no 14), so a snapshot at 14; 3 more BTC trades in 16."""
    snap = {"BTC": frag([("100", "1", 1)], [("101", "2", 1)]), "ETH": frag([("10", "1", 1)], [])}
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.connected(1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, snap), 1.3)
    w.message(msg(TYPE_L2, 12, {"BTC": frag(trades=[trade(i) for i in range(4)])}), 1.4)
    w.message(msg(TYPE_L2, 13, {"BTC": frag(trades=[trade(i) for i in range(4, 11)])}), 1.5)
    w.message(msg(TYPE_L2, 15, {}), 1.6)  # a gap: resync
    w.message(ref_msg(14), 1.7)
    w.document(14, msg(TYPE_SNAPSHOT, 14, snap), 1.8)
    w.message(msg(TYPE_L2, 16, {"BTC": frag(trades=[trade(i) for i in range(11, 14)])}), 1.9)
    w.close()
    return path


def trade(i: int) -> dict[str, Any]:
    return {
        "side": "AB"[i % 2],
        "px": "101",
        "sz": "0.5",
        "time": 1000 + i,
        "hash": None,
        "tid": 900 + i,
        "users": ["0x" + "11" * 20, "0x" + "22" * 20],
    }


async def test_recent_trades(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """Every trade since the last snapshot, newest first, once there are 10; a resync starts again."""
    proxy = Proxy(L2Replay([trades_archive(tmp_path / "t.dharc.zst")], speed=0))
    await proxy.start(5)
    asked = b'{"type":"recentTrades","coin":"BTC"}'

    answers: dict[int, Any] = {}

    def look() -> None:
        answer = proxy._info(asked)
        answers[proxy.now.height] = None if answer is None else json.loads(answer)

    look()
    async for b in proxy._blocks:
        proxy._block(b)
        look()
    tids = {height: None if a is None else [t["tid"] for t in a] for height, a in answers.items()}
    assert tids == {10: None, 11: None, 12: None, 13: list(range(910, 899, -1)), 14: None, 15: None, 16: None}
    assert answers[13][0] == {"coin": "BTC", **trade(10)}  # as in a trades message
    for body in (b'{"type":"recentTrades","coin":"BTC","limit":50}', b'{"type":"recentTrades","coin":"SOL"}'):
        assert proxy._info(body) is None
    said = [(r.levelname, r.getMessage()) for r in caplog.records if r.name == "datahose.hyperliquid.proxy"]
    assert said == [
        ("ERROR", 'HTTP recentTrades passed on to Hyperliquid: unknown field "limit"'),
        ("WARNING", "HTTP recentTrades passed on to Hyperliquid: SOL isn't served by this proxy"),
    ]
    assert proxy.report() == (
        "HTTP l2Book here 0, passed on 0; HTTP recentTrades here 1, passed on 8 (fewer than 10 trades yet 6, "
        'SOL isn\'t served by this proxy 1, unknown field "limit" 1); subscriptions here 0, passed on 0'
    )


@pytest.mark.parametrize("history", [0, 10])
async def test_recent_trades_off_or_stalled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, history: int) -> None:
    asked = b'{"type":"recentTrades","coin":"BTC"}'
    proxy = Proxy(L2Replay([trades_archive(tmp_path / "t.dharc.zst")], speed=0), trade_history=history)
    await proxy.start(5)
    for _ in range(3):  # blocks 11 to 13: 11 trades
        proxy._block(await anext(proxy._blocks))
    assert proxy.history.held("BTC") == min(history, 11)
    if history:
        clock = proxy.stream.clock()
        monkeypatch.setattr(proxy.stream, "clock", lambda: clock + 10)  # the stream stalled
        assert proxy._info(asked) is None
        monkeypatch.setattr(proxy.stream, "clock", lambda: clock)
        assert [t["tid"] for t in json.loads(proxy._info(asked) or b"")] == list(range(910, 900, -1))  # the last 10
        assert "(stalled 1)" in proxy.report()
    else:
        assert proxy._info(asked) is None
        assert "(trade history off 1)" in proxy.report()
    await proxy._blocks.aclose()


def quiet_archive(path: Path, late: int = 0) -> Path:
    """BTC, a snapshot at block 10 (time 1 s), then blocks 11-16 a second apart, none changing BTC;
    block ``late`` received 5 s after its time (the stream has stalled then)."""
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.connected(1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, snapshot_doc(10, {"BTC": whole([("100", "1", 1)], [("101", "2", 1)])}, time="1970-01-01T00:00:01"), 1.3)
    for block in range(12, 17):
        w.message(l2_frame(block, {}, time=f"1970-01-01T00:00:{block - 10:02d}"), block - 10 + (5 if block == late else 0.1))
    w.close()
    return path


@pytest.mark.parametrize(
    ("repeat_s", "late", "times"),
    [(None, 0, []), (2.0, 0, [3000, 5000]), (1.0, 0, [2000, 3000, 4000, 5000, 6000]), (1.0, 14, [2000, 3000, 5000, 6000])],
)
async def test_an_unchanged_book_repeated(tmp_path: Path, repeat_s: float | None, late: int, times: list[int]) -> None:
    """Not at a block that came late (block 14, time 4 s): the stream has stalled then."""
    proxy = Proxy(L2Replay([quiet_archive(tmp_path / "q.dharc.zst", late)], speed=0), repeat_s=repeat_s)
    await proxy.start(5)
    async with proxy.serve(port=0) as port, connect(f"ws://127.0.0.1:{port}/ws") as ws:
        await ask(ws, {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "BTC"}})
        first = await recv(ws)
        assert first["data"]["time"] == 1000  # the snapshot's block
        await proxy.run()
        got = []
        with contextlib.suppress(TimeoutError):
            while True:
                got.append(json.loads(await asyncio.wait_for(ws.recv(), 0.3)))
        assert [m["data"]["time"] for m in got] == times
        assert all(m["data"]["levels"] == first["data"]["levels"] for m in got)


class FakeHyperliquid:
    """Hyperliquid's WebSocket and info API, as far as the proxy passes things on."""

    def __init__(self) -> None:
        self.ws_seen: list[Any] = []
        self.info_seen: list[bytes] = []

    async def ws(self, conn: Any) -> None:
        async for raw in conn:
            m = json.loads(raw)
            self.ws_seen.append(m)
            if m.get("method") == "subscribe":
                await conn.send(json.dumps({"channel": "subscriptionResponse", "data": m}))
                await conn.send(json.dumps({"channel": "allMids", "data": {"mids": {"BTC": "100.5"}}}))
            elif m.get("method") == "post":
                await conn.send(json.dumps({"channel": "post", "data": {"id": m["id"], "response": {"type": "info", "payload": {"x": 1}}}}))

    def info_server(self) -> Any:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                fake.info_seen.append(self.rfile.read(int(self.headers["Content-Length"])))
                body = b'{"universe":[]}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: Any) -> None:
                pass

        return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


async def test_passed_on_to_hyperliquid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    import threading
    import urllib.error
    import urllib.request

    from websockets.asyncio.server import serve as ws_serve

    fake = FakeHyperliquid()
    info = fake.info_server()
    threading.Thread(target=info.serve_forever, daemon=True).start()
    async with ws_serve(fake.ws, "127.0.0.1", 0) as hl:
        proxy = Proxy(
            L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0),
            hyperliquid_ws=f"ws://127.0.0.1:{hl.sockets[0].getsockname()[1]}",
            hyperliquid_info=f"http://127.0.0.1:{info.server_address[1]}/info",
        )
        await proxy.start(5)
        async with proxy.serve(port=0) as port:
            async with connect(f"ws://127.0.0.1:{port}/ws") as ws:
                sub = {"method": "subscribe", "subscription": {"type": "allMids"}}
                assert (await ask(ws, sub))["data"] == sub  # Hyperliquid's answer, unchanged
                assert await recv(ws) == {"channel": "allMids", "data": {"mids": {"BTC": "100.5"}}}
                post = {"method": "post", "id": 7, "request": {"type": "info", "payload": {"type": "meta"}}}
                assert (await ask(ws, post))["data"]["id"] == 7
                refused = await ask(ws, {"method": "post", "id": 8, "request": {"type": "action", "payload": {}}})
                assert refused["channel"] == "error" and "trading" in refused["data"]
                assert [m["method"] for m in fake.ws_seen] == ["subscribe", "post"]  # the action never left
                for strange in ({"type": "l2Book", "coin": "BTC", "nSigFigs": 9}, {"type": "l2Book", "coin": "BTC", "nlevels": 5}):
                    asked = {"method": "subscribe", "subscription": strange}  # a book it serves, but not as asked: Hyperliquid's
                    assert (await ask(ws, asked))["data"] == asked
                    await recv(ws)
                    assert fake.ws_seen[-1] == asked
                gone = {"method": "unsubscribe", "subscription": {"type": "l2Book", "coin": "BTC", "nlevels": 5}}
                await ws.send(json.dumps(gone))  # said too, not counted
                for _ in range(100):
                    if fake.ws_seen[-1] == gone:
                        break
                    await asyncio.sleep(0.05)
                assert fake.ws_seen[-1] == gone
            base = f"http://127.0.0.1:{port}"

            def http(path: str, data: bytes | None) -> tuple[int, bytes]:
                try:
                    with urllib.request.urlopen(urllib.request.Request(base + path, data=data), timeout=5) as r:
                        return r.status, r.read()
                except urllib.error.HTTPError as e:
                    return e.code, e.read()

            assert await asyncio.to_thread(http, "/info", b'{"type":"meta"}') == (200, b'{"universe":[]}')
            assert fake.info_seen == [b'{"type":"meta"}']
            status, own = await asyncio.to_thread(http, "/info", b'{"type":"l2Book","coin":"BTC"}')  # a book it serves: its own answer
            assert status == 200 and json.loads(own)["levels"] == [[{"px": "100", "sz": "1", "n": 1}], [{"px": "101", "sz": "2", "n": 1}]]
            passed = [  # not served; out of range; a field it doesn't know
                b'{"type":"l2Book","coin":"SOL"}',
                b'{"type":"l2Book","coin":"BTC","nSigFigs":7}',
                b'{"type":"l2Book","coin":"BTC","nlevels":7}',
            ]
            for body in passed:
                assert await asyncio.to_thread(http, "/info", body) == (200, b'{"universe":[]}')
            assert fake.info_seen == [b'{"type":"meta"}', *passed]
            clock = proxy.stream.clock()
            monkeypatch.setattr(proxy.stream, "clock", lambda: clock + 10)  # the stream stalled
            stalled = b'{"type":"l2Book","coin":"BTC"}'
            assert await asyncio.to_thread(http, "/info", stalled) == (200, b'{"universe":[]}')
            assert fake.info_seen == [b'{"type":"meta"}', *passed, stalled]
            monkeypatch.setattr(proxy.stream, "clock", lambda: clock)
            said = [(r.levelname, r.getMessage()) for r in caplog.records if r.levelname in ("WARNING", "ERROR")]
            assert said == [  # why, once each, an error when outside the spec; a stall is no news
                ("ERROR", "l2Book subscription passed on to Hyperliquid: nSigFigs must be null or 2 to 5, not 9"),
                ("ERROR", 'l2Book subscription passed on to Hyperliquid: unknown field "nlevels"'),
                ("ERROR", 'l2Book unsubscribe passed on to Hyperliquid: unknown field "nlevels"'),
                (
                    "WARNING",
                    "programs read order books over HTTP with 20 levels per side, as from Hyperliquid; "
                    "start the proxy with --http-levels 100 to give them more",
                ),
                ("WARNING", "HTTP l2Book passed on to Hyperliquid: SOL isn't served by this proxy"),
                ("ERROR", "HTTP l2Book passed on to Hyperliquid: nSigFigs must be null or 2 to 5, not 7"),
                ("ERROR", 'HTTP l2Book passed on to Hyperliquid: unknown field "nlevels"'),
            ]
            assert proxy.report() == (
                "HTTP l2Book here 1, passed on 4 (SOL isn't served by this proxy 1, nSigFigs must be null or 2 to 5, not 7 1, "
                'stalled 1, unknown field "nlevels" 1); HTTP recentTrades here 0, passed on 0; '
                'subscriptions here 0, passed on 2 (l2Book: nSigFigs must be null or 2 to 5, not 9 1, l2Book: unknown field "nlevels" 1)'
            )
            assert proxy.report() == ""  # counted again from now
            assert (await asyncio.to_thread(http, "/exchange", b"{}"))[0] == 403
            assert (await asyncio.to_thread(http, "/", None))[0] == 200

            async def raw(request: bytes) -> bytes:
                r, w = await asyncio.open_connection("127.0.0.1", port)
                w.write(request)
                try:
                    return await asyncio.wait_for(r.read(), 5)
                finally:
                    w.close()

            info_post = b"POST /info HTTP/1.1\r\nHost: x\r\n"
            for length in ("abc", "-5", "\u0661", ""):  # answered, not a dropped connection (\u0661: an Arabic-Indic one)
                assert (await raw(info_post + b"Content-Length: " + length.encode() + b"\r\n\r\n")).startswith(b"HTTP/1.1 400 ")
            assert (await raw(info_post + b"Content-Length: " + b"9" * 400 + b"\r\n\r\n")).startswith(b"HTTP/1.1 413 ")
            chunked = info_post + b'Transfer-Encoding: chunked\r\n\r\n9\r\n{"type":"\r\n6\r\nmeta"}\r\n0\r\n\r\n'
            assert (await raw(chunked)).endswith(b'{"universe":[]}') and fake.info_seen[-1] == b'{"type":"meta"}'
            framing = [  # RFC 9112 section 6.3: refused, never read as an empty body
                b"Transfer-Encoding: chunked, gzip\r\n",
                b"Transfer-Encoding: gzip\r\n",
                b"Transfer-Encoding: chunked\r\nContent-Length: 2\r\n",
                b"Content-Length: 2\r\nContent-Length: 3\r\n",
            ]
            for fields in framing:
                assert (await raw(info_post + fields + b"\r\n{}")).startswith(b"HTTP/1.1 400 "), fields
            padded = info_post + b"Content-Length: " + b"0" * 5000 + b"15\r\n\r\n" + b'{"type":"meta"}'
            assert (await raw(padded)).endswith(b'{"universe":[]}')  # 15, written with many zeros in front
            assert (await raw(info_post + b"Transfer-Encoding: \r\nContent-Length: 2\r\n\r\n{}")).startswith(b"HTTP/1.1 400 ")
            absolute = f"POST http://127.0.0.1:{port}/info HTTP/1.1\r\nHost: x\r\nContent-Length: 15\r\n\r\n".encode()
            assert (await raw(absolute + b'{"type":"meta"}')).endswith(b'{"universe":[]}')  # absolute form: the same route
            r, w = await asyncio.open_connection("127.0.0.1", port)  # a client that waits for 100 Continue
            w.write(info_post + b"Content-Length: 15\r\nExpect: 100-continue\r\n\r\n")
            assert await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 5) == b"HTTP/1.1 100 Continue\r\n\r\n"
            w.write(b'{"type":"meta"}')
            assert (await asyncio.wait_for(r.read(), 5)).endswith(b'{"universe":[]}')
            w.close()
    info.shutdown()


@pytest.mark.parametrize(
    "answer",
    [
        b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\n\r\n{"a":1',
        b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n{"a":1',
        b"HTTP/1.1 429 Too Many Requests\r\nContent-Type: text/plain\r\nContent-Length: 50\r\n\r\nslow down",
    ],
)
def test_an_info_answer_cut_short_is_no_answer(answer: bytes) -> None:
    """Hyperliquid's /info answer that ends before its length (any status, any framing) is a 502."""
    import socket
    import threading

    from datahose.hyperliquid.proxy.front import _forward

    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)

    def serve_once() -> None:
        conn, _ = server.accept()
        conn.recv(65536)
        conn.sendall(answer)
        conn.close()

    threading.Thread(target=serve_once, daemon=True).start()
    status, _, body = _forward(f"http://127.0.0.1:{server.getsockname()[1]}/info", b"{}")
    server.close()
    assert status == 502, (status, body)


def test_an_error_answer_is_read_only_up_to_the_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    import io
    import urllib.error

    from datahose.hyperliquid.proxy import front

    asked: list[int] = []

    class Endless(io.RawIOBase):
        def read(self, n: int = -1) -> bytes:
            asked.append(n)
            return b"x" * (front.MAX_ANSWER + 10 if n < 0 else n)

    def refuse(request: Any, timeout: float, deadline: float | None = None) -> Any:
        raise urllib.error.HTTPError("https://x/info", 503, "busy", {}, Endless())  # type: ignore[arg-type]

    monkeypatch.setattr(front, "open_url", refuse)
    assert front._forward("https://x/info", b"{}")[0] == 502
    assert asked and all(0 < n <= front.MAX_ANSWER + 1 for n in asked)


def test_hyperliquid_addresses_follow_the_plain_text_rule(tmp_path: Path) -> None:
    from datahose.hyperliquid.proxy import front

    with pytest.raises(ProxyError, match="not encrypted"):
        Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0), hyperliquid_ws="ws://api.example/ws")
    status, _, body = front._forward("http://api.example/info", b"{}")  # refused, answered as an upstream failure
    assert status == 502 and b"not an HTTPS URL" in body


async def test_a_request_target_that_isnt_an_address_is_answered(tmp_path: Path) -> None:
    proxy = Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0))
    await proxy.start(5)
    async with proxy.serve(port=0) as port:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(b"GET http://[::1/info HTTP/1.1\r\nHost: x\r\n\r\n")  # a bad IPv6 host
        assert (await asyncio.wait_for(r.read(), 5)).startswith(b"HTTP/1.1 404 ")
        w.close()


def test_a_malformed_info_address_is_an_upstream_failure() -> None:
    from datahose.hyperliquid.proxy import front

    status, _, body = front._forward("api.example/info?key=secret", b"{}")  # no scheme: answered, not dropped
    assert status == 502 and b"secret" not in body


async def test_a_websocket_request_in_absolute_form(tmp_path: Path) -> None:
    proxy = Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0))
    await proxy.start(5)
    async with proxy.serve(port=0) as port:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(
            f"GET http://127.0.0.1:{port}/ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\n"
            "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n".encode()
        )
        assert (await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 5)).startswith(b"HTTP/1.1 101 ")
        w.close()


@pytest.fixture
def upstream_http() -> Iterator[tuple[str, dict[str, Any]]]:
    """A local HTTP server for /info: POST /moved answers 307 to /info, POST /info echoes the body,
    POST /huge answers 302 with a body announced but never sent, POST /drip sends a byte now and then."""
    import threading
    import time as clock
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    seen: dict[str, Any] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            if self.path == "/moved":
                self.send_response(307)
                self.send_header("Location", "/info")
                self.send_header("Content-Length", "0")
                self.end_headers()
            elif self.path == "/huge":
                self.send_response(302)
                self.send_header("Location", "/info")
                self.send_header("Content-Length", str(10**9))
                self.end_headers()
            elif self.path == "/drip":
                self.send_response(200)
                self.send_header("Content-Length", "100")
                self.end_headers()
                for _ in range(100):
                    self.wfile.write(b"x")
                    self.wfile.flush()
                    clock.sleep(0.2)
            else:
                seen["info"] = body
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        def do_GET(self) -> None:  # where a 302 sends a POST: urllib asks again with GET
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}", seen
    server.shutdown()


def test_info_redirects_and_slow_answers(upstream_http: tuple[str, dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> None:
    import time as clock

    from datahose.hyperliquid.proxy import front

    base, seen = upstream_http
    assert front._forward(base + "/moved", b'{"type":"meta"}') == (200, "application/json", b'{"type":"meta"}')  # 307: POSTed again
    assert seen["info"] == b'{"type":"meta"}'
    started = clock.monotonic()
    assert front._forward(base + "/huge", b"{}")[0] == 200 and clock.monotonic() - started < 5  # its body isn't read
    monkeypatch.setattr(front, "TIMEOUT_S", 1.0)
    started = clock.monotonic()
    status, _, body = front._forward(base + "/drip", b"{}")
    assert status == 502 and b"longer than" in body and clock.monotonic() - started < 5


def test_a_broken_https_proxy_setting_leaves_loopback_alone(
    upstream_http: tuple[str, dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from datahose.hyperliquid.proxy import front

    monkeypatch.setenv("HTTPS_PROXY", "http:/user:secret@proxy.example:3128")  # only an HTTPS request would use it
    base, _ = upstream_http
    assert front._forward(base + "/info", b"{}")[0] == 200


async def test_info_requests_beyond_the_threads_are_turned_away(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    from datahose.hyperliquid.proxy import front

    release = threading.Event()

    def slow(url: str, body: bytes) -> tuple[int, str, bytes]:
        release.wait(5)
        return 200, "application/json", b"{}"

    monkeypatch.setattr(front, "_forward", slow)
    waiting = [asyncio.ensure_future(front._forward_aside("https://x/info", b"{}")) for _ in range(front.FORWARDING_AT_ONCE)]
    await asyncio.sleep(0.05)
    assert (await front._forward_aside("https://x/info", b"{}"))[0] == 503  # at once, nothing queued
    release.set()
    assert [a[0] for a in await asyncio.gather(*waiting)] == [200] * front.FORWARDING_AT_ONCE
    assert (await front._forward_aside("https://x/info", b"{}"))[0] == 200  # the threads are free again


def test_info_threads_give_their_place_back_when_the_loop_has_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    from datahose.hyperliquid.proxy import front

    release = threading.Event()
    ended = threading.Semaphore(0)

    def slow(url: str, body: bytes) -> tuple[int, str, bytes]:
        release.wait(5)
        ended.release()
        return 200, "application/json", b"{}"

    monkeypatch.setattr(front, "_forward", slow)

    async def fill() -> None:
        waiting = [asyncio.ensure_future(front._forward_aside("https://x/info", b"{}")) for _ in range(front.FORWARDING_AT_ONCE)]
        await asyncio.sleep(0.05)
        for w in waiting:
            w.cancel()

    asyncio.run(fill())  # that loop closes with all threads still busy
    release.set()
    for _ in range(front.FORWARDING_AT_ONCE):
        assert ended.acquire(timeout=5)
    time.sleep(0.05)
    assert asyncio.run(front._forward_aside("https://x/info", b"{}"))[0] == 200  # a fresh loop: places free


def test_an_info_address_http_client_refuses_isnt_repeated() -> None:
    from datahose.hyperliquid.proxy import front

    status, _, body = front._forward("http://127.0.0.1:1/in fo?key=secret", b"{}")  # a space: http.client refuses it
    assert status == 502 and b"secret" not in body


async def test_a_malformed_hyperliquid_websocket_address_isnt_repeated(tmp_path: Path) -> None:
    with pytest.raises(ProxyError, match="not a WebSocket address") as e:  # a query: refused when made
        Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0), hyperliquid_ws="wss://api.example/ws?key=secret#x")
    assert "secret" not in str(e.value)
