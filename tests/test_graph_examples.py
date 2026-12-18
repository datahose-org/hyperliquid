"""The graph examples (examples/python/graphs/): their numbers, and their pages served."""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import json
import socket
import sys
import urllib.error
import urllib.request
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from datahose.hyperliquid.core import Book, L4Book
from datahose.hyperliquid.live import AccessRefused, RequestRefused
from datahose.hyperliquid.replay import open_replay

GRAPHS = Path(__file__).resolve().parent.parent / "examples" / "python" / "graphs"
sys.path.insert(0, str(GRAPHS))  # the examples import their shared parts as plain modules

import _page  # noqa: E402
import active_traders  # noqa: E402
import depth  # noqa: E402
import entry_prices  # noqa: E402
import index  # noqa: E402
import positions_and_orders  # noqa: E402
from _page import Traders  # noqa: E402
from _positions import Holding, winners_and_losers  # noqa: E402

ARCHIVE = Path(__file__).resolve().parent.parent / "spec" / "vectors" / "archive" / "l4.dharc.zst"


def test_nice_step() -> None:
    assert [_page.nice_step(x) for x in (0.7, 1, 1.2, 2.2, 3, 7, 420)] == [1, 1, 2, 2.5, 5, 10, 500]


def test_depth_frame() -> None:
    book = Book([("99.99", "1", 1), ("99.85", "2", 3), ("90", "100", 1)], [("100.01", "4", 2)])
    f = depth.depth_frame(book)
    assert f is not None and f["mid"] == 100.0 and f["levels"] == (3, 1)
    assert f["bids"][0] == 1 and f["bids"][int(15 / depth.STEP_BPS)] == 2  # 1 bp out, and 15 bps
    assert sum(f["bids"]) == 3  # 90 is too far out
    assert f["asks"][0] == 4 and f["within"]["10"] == [1, 4] and f["within"]["25"] == [3, 4]
    assert f["balance"] == -0.6
    assert depth.depth_frame(Book([("99", "1", 1)], [])) is None


def test_positions_frame() -> None:
    held = [Holding("0x" + "a" * 40, 2.0, 90.0), Holding("0x" + "b" * 40, -1.0, 95.0), Holding("0x" + "c" * 40, 1.0, 110.0)]
    losers, winners = winners_and_losers(held, 100.0)
    assert [h.size for h in winners] == [2.0] and [h.size for h in losers] == [1.0, -1.0]  # −10, then −5
    row = {"who": "Trader1", "side": "long", "size": 1.0, "entry": 110.0, "pnl": -10, "move": -9.09}
    traders = Traders()
    assert losers[0].row(100.0, traders) == row and winners[0].row(100.0, traders)["who"] == "Trader2"
    axis = entry_prices.Axis()
    axis.fit(held, 100.0, now=0.0)
    f = entry_prices.positions_frame(held, 100.0, axis, (3.0, 1.0))
    assert axis.base <= 90 and axis.base + axis.n * axis.step > 110
    assert sum(f["longs"]) == 3 and sum(f["shorts"]) == 1 and f["positions"] == 3
    assert f["longs"][axis.bucket(90.0)] == 2 and f["shorts"][axis.bucket(95.0)] == 1
    assert f["at_a_loss"] == {"long": 33.3, "short": 100.0}
    even = entry_prices.positions_frame([Holding("0x" + "d" * 40, 1.0, 100.0)], 100.0, axis, (1.0, 0.0))
    assert even["longs"][even["mid_bucket"]] == 1  # entered at the mid price: in the step drawn as neither


def test_positions_frame_outside() -> None:
    """Entries outside the axis are counted apart, not added to its edge buckets."""
    held = [Holding("0x" + "a" * 40, 100.0, 100.0), Holding("0x" + "b" * 40, 1.0, 200.0), Holding("0x" + "c" * 40, -100.0, 100.0)]
    axis = entry_prices.Axis()
    axis.fit(held, 100.0, now=0.0)
    f = entry_prices.positions_frame(held, 100.0, axis, (101.0, 100.0))
    assert axis.bucket(200.0) is None and f["outside"] == {"long": 1.0, "short": 0.0}
    assert sum(f["longs"]) == 100
    assert f["at_a_loss"]["long"] == round(1 / 101 * 100, 1)  # the one outside counts here


def test_idle_owner_gives_up_column() -> None:
    a = active_traders.Activity()
    a.score = {"0x1": 10.0, "0x2": 5.0}
    a.last_seen = {"0x1": 0.0, "0x2": 0.0}
    a.rank(now=1.0)
    assert a.columns[:2] == ["0x1", "0x2"]
    a.last_seen["0x2"] = 100.0
    a.rank(now=100.0)  # 0x1 idle for longer than IDLE_S: out, and doesn't come back
    assert a.columns[:2] == [None, "0x2"]
    assert a.swaps == ["00:01:40 Trader1 left"]
    a.last_seen["0x1"] = 101.0
    a.rank(now=101.0)  # busy again: takes the empty column, and that is said too
    assert a.columns[:2] == ["0x1", "0x2"] and a.swaps[0] == "00:01:41 Trader1 joined"
    a.last_seen["0x1"] = 200.0
    a.score["0x3"], a.last_seen["0x3"] = 1.0, 200.0
    a.rank(now=200.0)  # 0x2 idle: 0x3 takes the column
    assert a.columns[:3] == ["0x1", "0x3", None] and a.swaps[0] == "00:03:20 Trader2 left, Trader3 joined"


def test_block_ms() -> None:
    """Every way the stream writes a block time, to the millisecond."""
    for time in ("2026-11-13T18:00:51.", "2026-11-13T18:00:51", "2026-11-13T18:00:51.0004", "2026-11-13T18:00:51.000999999"):
        assert positions_and_orders.block_ms(time) == 1_794_592_851_000
    assert positions_and_orders.block_ms("2026-11-13T18:00:51.475405351") == 1_794_592_851_475


async def test_window_frame() -> None:
    replay = open_replay([ARCHIVE], speed=0)
    shown = positions_and_orders.block_ms([block.time async for block in replay.blocks()][-1])
    book = replay.books["W"]
    m = _page.mid(book)
    assert m is not None and isinstance(book, L4Book)
    axis = positions_and_orders.Axis()
    axis.fit(m)
    held = [Holding("0x" + "a" * 40, 5.0, m * 1.005), Holding("0x" + "b" * 40, -3.0, m * 0.995), Holding("0x" + "c" * 40, 1.0, m * 2)]
    within = [o for o in book.orders() if axis.bucket(float(o.px)) is not None]
    newest = max(o.timestamp for o in within)
    f = positions_and_orders.window_frame(held, book, axis, m, now_ms=newest + 3_600_000)  # an hour later: every order rested
    assert sum(f["longs"]) == 5 and sum(f["shorts"]) == 3  # the third is outside the window
    assert f["longs_at_a_loss"] == 5 and f["shorts_at_a_loss"] == 3
    oldest = sum(f["bids"][-1]) + sum(f["asks"][-1])  # an hour: the band of 30 minutes and more
    assert oldest == pytest.approx(sum(float(o.sz) for o in within), abs=1e-3)
    assert f["ages"] == ["under 1", "1–3", "3–10", "10–30", "30+"]
    assert f["bids_lasting"] + f["asks_lasting"] == pytest.approx(oldest, abs=0.02)
    f = positions_and_orders.window_frame(held, book, axis, m, now_ms=shown)  # at its block: each order in the band of its age
    ages = {o.oid: bisect.bisect_right(positions_and_orders.AGES_MIN, (shown - o.timestamp) / 60_000) for o in within}
    for band in range(len(f["ages"])):
        resting = sum(float(o.sz) for o in within if ages[o.oid] == band)
        assert sum(f["bids"][band]) + sum(f["asks"][band]) == pytest.approx(resting, abs=1e-3)


def test_origin() -> None:
    """Every page says where its data comes from."""
    assert _page.origin("live", ["l2", "posmap"], 1, "BTC") == (
        "Live from the Datahose stream (wss://l2.datahose.org). Market <code>BTC</code>, streams <code>l2,posmap</code>."
    )
    assert "(wss://l4.datahose.org)." in _page.origin("live", ["l4", "posmap"], 1, "BTC")
    assert "(wss://l4.datahose.org)." in _page.origin("live", ["posmap"], 1, "BTC")
    assert "(wss://l2.datahose.org, wss://l4.datahose.org)." in _page.origin("live", ["l2", "l4", "posmap"], 1, "BTC")
    assert "through a cache process (cache:127.0.0.1:nope)." in _page.origin("cache:127.0.0.1:nope", ["l4"], 1, "BTC")
    assert _page.origin("cache", ["l4"], 1, "BTC").startswith(
        "Live from the Datahose stream, through the cache process at ws://127.0.0.1:8766."
    )
    replay = _page.origin(f"replay:{ARCHIVE}", ["l4"], 10, "W")
    assert replay.startswith("Recorded: played back from archive files (l4.dharc.zst), recorded from 20")
    assert replay.endswith("UTC, at 10 times the recorded pace. Market <code>W</code>, streams <code>l4</code>.")
    assert "as fast as possible" in _page.origin(f"replay:{ARCHIVE}", ["l4"], 0, "W")
    assert f"archive files (replay:{ARCHIVE})" in _page.origin(f"replay:{ARCHIVE}", ["l2"], 1, "W")  # an L4 file isn't L2's
    assert _page.origin("replay:/nowhere", ["l4"], 1, "W").startswith("Recorded: played back from archive files (replay:/nowhere)")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


def get(url: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, ""


async def messages(url: str) -> list[dict[str, Any]]:
    async with connect(url, max_size=None) as ws:
        return [json.loads(m) async for m in ws]


def test_a_taken_port_names_no_page(capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    """The page to open is named only once the server listens: a taken port ends the program first."""
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        monkeypatch.setattr(sys, "argv", ["depth.py", "W", "--source", f"replay:{ARCHIVE}", "--port", str(port)])
        with pytest.raises(SystemExit, match=f"Can't serve on port {port}"):
            _page.main([depth], "depth")
    assert "Open http" not in capsys.readouterr().err


async def test_pages() -> None:
    """The list page, each graph's page, and the frames of a replay up to its end."""
    port, ready = free_port(), asyncio.Event()
    server = asyncio.create_task(_page.run(index.GRAPHS, "W", f"replay:{ARCHIVE}", 0, port, ready))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        base = f"http://127.0.0.1:{port}"
        status, text = await asyncio.to_thread(get, base + "/")
        assert status == 200 and all(
            f'href="/{n}"' in text for n in ("depth", "entry_prices", "profit_and_loss", "active_traders", "positions_and_orders")
        )
        status, text = await asyncio.to_thread(get, base + "/active_traders")
        assert status == 200 and "function draw(f)" in text and "← all graphs" in text
        assert "<b>Data:</b> Recorded: played back from archive files (l4.dharc.zst)" in text
        assert "<b>Data:</b> Recorded:" in (await asyncio.to_thread(get, base + "/"))[1]  # the list page too
        assert (await asyncio.to_thread(get, base + "/nothing"))[0] == 404
        got = await asyncio.wait_for(messages(f"ws://127.0.0.1:{port}/active_traders/frames"), 20)
        assert got[0]["message"].startswith("Waiting for the first full copy")
        assert got[-1]["message"].startswith("End of the recording")
        frames = [m for m in got if "frame" in m]
        assert frames and len(frames[0]["frame"]["bids"]) == 30 and frames[0]["time"].startswith("20")
        got = await asyncio.wait_for(messages(f"ws://127.0.0.1:{port}/depth/frames"), 20)  # an L4 file, no L2 in it
        assert len(got) == 1 and "holds the l4 stream, not l2" in got[0]["message"]
    finally:
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server


async def test_one_graph_alone() -> None:
    """A graph on its own: its page is the start page, and connects to its frames."""
    port, ready = free_port(), asyncio.Event()
    server = asyncio.create_task(_page.run([active_traders], "W", f"replay:{ARCHIVE}", 0, port, ready))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        status, text = await asyncio.to_thread(get, f"http://127.0.0.1:{port}/")
        assert status == 200 and "← all graphs" not in text
        path = text.split("${location.host}", 1)[1].split("`", 1)[0]  # what the page connects to
        assert path == "/active_traders/frames"
        got = await asyncio.wait_for(messages(f"ws://127.0.0.1:{port}{path}"), 20)
        assert any("frame" in m for m in got)
    finally:
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server


async def test_closing_the_page_closes_the_source(tmp_path: Path) -> None:
    """A page closed before its first frame: its frames stop at once, not at the next one."""
    stopped = asyncio.Event()

    async def frames(source: Any, coin: str) -> Any:
        try:
            await asyncio.Future()  # no data, ever
            yield
        finally:
            stopped.set()

    graph = ModuleType("waiting")
    graph.__file__ = str(tmp_path / "waiting.py")
    vars(graph).update(TITLE="Waiting", ABOUT="", STREAMS="l4", NOTE="", HEIGHT=100, DRAW="", frames=frames)
    port, ready = free_port(), asyncio.Event()
    server = asyncio.create_task(_page.run([graph], "W", f"replay:{ARCHIVE}", 0, port, ready))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        async with connect(f"ws://127.0.0.1:{port}/waiting/frames") as ws:
            assert json.loads(await ws.recv())["message"].startswith("Waiting for the first full copy")
        await asyncio.wait_for(stopped.wait(), 5)
    finally:
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server


def test_fetch_sample(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each stream the graphs read is downloaded once, before the server starts."""
    got: list[str] = []
    monkeypatch.setattr(_page, "sample_file", got.append)
    _page.fetch_sample(index.GRAPHS)
    assert got == ["l2", "l4", "posmap"]


async def test_loop() -> None:
    """With loop, a recording starts again at its end, and the page says which pass it is on."""
    assert "<span id=loop>(in a loop)</span>" in _page.origin(f"replay:{ARCHIVE}", ["l4"], 1, "W", loop=True)
    port, ready = free_port(), asyncio.Event()
    server = asyncio.create_task(_page.run([active_traders], "W", f"replay:{ARCHIVE}", 0, port, ready, loop=True))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        status, text = await asyncio.to_thread(get, f"http://127.0.0.1:{port}/")
        assert status == 200 and "Recorded: played back <span id=loop>(in a loop)</span> from archive files" in text
        async with connect(f"ws://127.0.0.1:{port}/active_traders/frames") as ws:
            first = json.loads(await ws.recv())
            assert first["loop"] == 1 and first["message"].startswith("Waiting for the first full copy")
            while "loop" not in (m := json.loads(await asyncio.wait_for(ws.recv(), 20))):
                pass  # the frames of the first pass
            assert m["loop"] == 2 and m["message"].startswith("End of the recording; starting again.")
    finally:
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server


async def test_loop_with_nothing_to_draw() -> None:
    """A recording without the market doesn't start again and again: it ends."""
    port, ready = free_port(), asyncio.Event()
    server = asyncio.create_task(_page.run([active_traders], "NOPE", f"replay:{ARCHIVE}", 0, port, ready, loop=True))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        got = await asyncio.wait_for(messages(f"ws://127.0.0.1:{port}/active_traders/frames"), 20)
        assert [m.get("loop") for m in got] == [1, None] and got[-1]["message"].startswith("End of the recording.")
    finally:
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server


def test_book_stream() -> None:
    """The graphs on L2 run on L4 too; the others keep their streams."""
    assert [_page.streams_of(g, "l4") for g in index.GRAPHS] == ["l4", "l4,posmap", "l4,posmap", "l4", "l4,posmap"]
    assert [_page.streams_of(g, "l2") for g in index.GRAPHS] == ["l2", "l2,posmap", "l2,posmap", "l4", "l4,posmap"]


async def test_depth_on_l4() -> None:
    """--book l4: the depth graph draws from an L4 book."""
    port, ready = free_port(), asyncio.Event()
    server = asyncio.create_task(_page.run([depth], "W", f"replay:{ARCHIVE}", 0, port, ready, book="l4"))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        status, text = await asyncio.to_thread(get, f"http://127.0.0.1:{port}/")
        assert status == 200 and "streams <code>l4</code>" in text
        got = await asyncio.wait_for(messages(f"ws://127.0.0.1:{port}/depth/frames"), 20)
        frames = [m["frame"] for m in got if "frame" in m]
        assert frames and len(frames[0]["bids"]) == depth.STEPS and frames[0]["levels"][0] > 0
    finally:
        server.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server


def test_not_covered() -> None:
    """A stream the API key doesn't cover, or the cache process doesn't serve, is said as such."""
    key = AccessRefused("the server refused the API key (stream_not_entitled): …", "stream_not_entitled")
    assert _page.not_covered(key, "l4,posmap") == "Your Datahose subscription doesn't include them."
    assert _page.not_covered(key, "l4") == "Your Datahose subscription doesn't include it."
    l2_key = AccessRefused("the server refused the API key (wrong_endpoint): …", "wrong_endpoint")
    assert _page.not_covered(l2_key, "l4,posmap") == "Your Datahose subscription doesn't include them."
    cache = RequestRefused("the server refused the request (HTTP 400): this cache process doesn't serve l4: it serves l2, posmap\n")
    assert _page.not_covered(cache, "l4") == "The cache process this page reads from doesn't serve it (it serves l2, posmap)."
    assert _page.not_covered(AccessRefused("revoked", "revoked"), "l4") is None
    assert _page.not_covered(RequestRefused("the server refused the request (HTTP 400): bad from"), "l4") is None


async def test_not_included_picture() -> None:
    """A cache process without L4: the L4 page says it isn't included, instead of an error. It
    asks for the l4 stream without naming markets, as a cache process wants it."""
    paths = []

    def refuse(ws: Any, request: Any) -> Any:
        paths.append(request.path)
        return ws.respond(400, "this cache process doesn't serve l4: it serves l2, posmap\n")

    async with serve(lambda ws: asyncio.sleep(0), "127.0.0.1", 0, process_request=refuse) as cache:
        cache_port = cache.sockets[0].getsockname()[1]
        port, ready = free_port(), asyncio.Event()
        server = asyncio.create_task(_page.run([active_traders], "BTC", f"cache:127.0.0.1:{cache_port}", 1, port, ready))
        try:
            await asyncio.wait_for(ready.wait(), 5)
            got = await asyncio.wait_for(messages(f"ws://127.0.0.1:{port}/active_traders/frames"), 20)
            assert got[-1]["not_included"] == {
                "streams": "l4",
                "coin": "BTC",
                "why": "The cache process this page reads from doesn't serve it (it serves l2, posmap).",
                "cache": True,
            }
            assert paths and all("coins" not in p for p in paths)
            assert got[-1]["message"].startswith("Not included:")
        finally:
            server.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await server
