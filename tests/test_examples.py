"""The examples run against a local fake server, so they can't silently break."""

from __future__ import annotations

import asyncio
import importlib.util
import re
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from helpers import L4_STREAM, Snapshots, l4_streamer, streamer
from websockets.asyncio.server import serve

from datahose.hyperliquid import live

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


def load(path: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(Path(path).stem, EXAMPLES / path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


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
