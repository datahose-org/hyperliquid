from __future__ import annotations

import asyncio
import contextlib
import http.client
import itertools
import json
import logging
import random
import socket
import time
import urllib.error
import urllib.request
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pytest
from helpers import L4_DOC, L4_FRAMES, L4_STREAM, PM_DOC, VECTORS, Snapshots, frag, l2_frame, l4_streamer, msg, ref_msg, snapshot_doc, whole
from websockets.asyncio.client import ClientConnection
from websockets.asyncio.server import ServerConnection, serve
from websockets.http11 import Request, Response

from datahose.hyperliquid import __version__, _wslog, live
from datahose.hyperliquid.core.envelope import SnapshotRef
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_SNAPSHOT, Snapshot
from datahose.hyperliquid.core.l4 import Keyframe, UnknownVersion
from datahose.hyperliquid.core.posmap import Keyframe as PMKeyframe
from datahose.hyperliquid.live import L2Stream, L4Stream, PMStream, fetch_snapshot, subscribe_url
from datahose.hyperliquid.stream import Stream

SNAP = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [("101", "2", 1)])})


def test_subscribe_url() -> None:
    assert subscribe_url("wss://x", ["l2"], None) == "wss://x/subscribe?streams=l2"
    assert subscribe_url("wss://x", ["l2"], []) == "wss://x/subscribe?streams=l2"
    assert (
        subscribe_url("wss://x/", ["l2"], None)
        == subscribe_url("wss://x/feed/", ["l2"], None).replace("/feed", "")
        == "wss://x/subscribe?streams=l2"
    )
    assert (
        subscribe_url("wss://x", ["l2"], ["ETH", "#123", "xyz:A", "BTC", "ETH"])
        == "wss://x/subscribe?streams=l2&coins=%23123,BTC,ETH,xyz%3AA"
    )


def test_fetch_snapshot_only_https(snapshots: Snapshots) -> None:
    url = snapshots.add(10, SNAP)
    got = fetch_snapshot(url)
    assert isinstance(got, Snapshot) and got.document() == SNAP
    assert snapshots.requests == [("/10.bin", "identity", f"datahose-hyperliquid/{__version__}")]
    with pytest.raises(ValueError):
        fetch_snapshot("file:///etc/passwd")
    with pytest.raises(ValueError, match="not an HTTPS URL"):
        fetch_snapshot("http://snapshots.example/10.bin")


class _Response:
    """What urllib's opener gives: ``reads`` handed out one per ``read1``, then the end."""

    def __init__(self, reads: Iterable[bytes], length: int | None = None) -> None:
        self.status = 200
        self.headers = {} if length is None else {"Content-Length": str(length)}
        self.reads = iter(reads)

    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def read1(self, _: int) -> bytes:
        return next(self.reads, b"")


def _serve(monkeypatch: pytest.MonkeyPatch, response: _Response) -> None:
    opener = type("Opener", (), {"open": lambda self, request, timeout: response})()
    monkeypatch.setattr(live, "build_opener", lambda *_: opener)


def test_a_download_sent_slowly_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, _Response(itertools.repeat(b"x")))  # a byte now and then, each within the socket timeout
    clock = itertools.count(0.0, 1.0)  # each read takes a second
    monkeypatch.setattr(time, "monotonic", lambda: next(clock))
    with pytest.raises(TimeoutError, match="longer than 30 s"):
        fetch_snapshot("https://snapshots.example/10.bin")


def test_a_broken_chunked_download_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    def reads() -> Iterable[bytes]:
        yield b"x"
        raise http.client.IncompleteRead(b"x")  # the connection closed inside a chunk

    _serve(monkeypatch, _Response(reads()))
    with pytest.raises(OSError, match="broken response"):
        fetch_snapshot("https://snapshots.example/10.bin")

    def cut(*_: object, **__: object) -> None:
        raise http.client.IncompleteRead(b"")  # inside a redirect's body, while urllib opens the URL

    monkeypatch.setattr(live, "build_opener", lambda *_: type("Opener", (), {"open": cut})())
    with pytest.raises(OSError, match="broken response"):
        fetch_snapshot("https://snapshots.example/10.bin")


def test_a_download_cut_short_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    body = SNAP
    _serve(monkeypatch, _Response([body[:100]], len(body)))
    with pytest.raises(OSError, match=f"got 100 of {len(body)} bytes"):
        fetch_snapshot("https://snapshots.example/10.bin")


@pytest.mark.parametrize("coins", [None, ["BTC"]])
async def test_a_snapshot_cut_inside_its_header_is_a_failed_fetch(snapshots: Snapshots, coins: list[str] | None) -> None:
    """A failed fetch, never passed on (to a cache, say)."""
    url = snapshots.add_raw("/cut.bin", SNAP[: SNAP.index(b"\n")])
    assert await live._fetching("snapshot", url, fetch_snapshot, coins) is None


async def test_fetch_refused(snapshots: Snapshots, caplog: pytest.LogCaptureFixture) -> None:
    snapshots.refused.add("/10.bin")
    with caplog.at_level(logging.WARNING, "datahose.hyperliquid.live"):
        assert await live._fetching("snapshot", snapshots.add(10, SNAP), fetch_snapshot) is None
    assert [(r.levelno, "refused (403)" in r.getMessage()) for r in caplog.records] == [(logging.ERROR, True)]


async def run_against(handler: Any, n: int, **kw: Any) -> tuple[L2Stream, list[int]]:
    """Read n blocks from a local fake server."""
    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        s = L2Stream(url=f"ws://localhost:{port}", **kw)
        blocks = s.blocks()
        got = [(await asyncio.wait_for(anext(blocks), 10)).block for _ in range(n)]
        await asyncio.sleep(0.05)
        await blocks.aclose()
    return s, got


async def test_snapshot_blocks_and_acks(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    monkeypatch.setattr(live, "ACK_EVERY_S", 0.0)  # ack after every message
    received: list[str] = []
    paths: list[str] = []
    url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], []), "ETH": frag([("1", "1", 1)], [])}))

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        paths.append(ws.request.path)
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, url))
        await ws.send(msg(TYPE_L2, 12, {}))  # buffered while the snapshot downloads
        async for m in ws:
            assert isinstance(m, str)
            received.append(m)

    s, got = await run_against(handler, 3, coins=["BTC", "#1"])
    assert got == [10, 11, 12]
    assert paths == ["/subscribe?streams=l2&coins=%231,BTC"]
    assert received[-1] == "ack 12" and all(m.startswith("ack ") for m in received)
    assert s.books["BTC"].best(0) == ("100", "1", 1) and set(s.books) == {"BTC"}


async def test_books_are_those_of_each_block(snapshots: Snapshots) -> None:
    """Blocks buffered during the download are applied one at a time, as they are taken."""
    url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}))

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {"BTC": whole([("100", "2", 1)])}))
        await ws.send(msg(TYPE_L2, 12, {"BTC": whole([("100", "3", 1)])}))
        await ws.send(ref_msg(10, url))
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")
        blocks = s.blocks()
        seen = []
        for _ in range(3):
            b = await asyncio.wait_for(anext(blocks), 10)
            seen.append((b.block, s.state.block, s.books["BTC"].best(0)))
        await blocks.aclose()
    assert seen == [(10, 10, ("100", "1", 1)), (11, 11, ("100", "2", 1)), (12, 12, ("100", "3", 1))]


async def test_failed_fetch_and_gap(snapshots: Snapshots) -> None:
    url12 = snapshots.add(12, msg(TYPE_SNAPSHOT, 12, {}))

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, f"{snapshots.base}/expired"))  # 404: wait for the next reference
        await asyncio.sleep(0.2)
        await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        await asyncio.sleep(0.2)
        await ws.send(msg(TYPE_L2, 13, {}))  # 12 missing: kept for the next snapshot
        await ws.send(ref_msg(12, url12))
        await ws.wait_closed()

    s, got = await run_against(handler, 4)
    assert got == [10, 11, 12, 13] and s.state.gaps == 1 and s.state.failed_snapshots == 1


async def test_reconnects_after_close(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    monkeypatch.setattr(random, "random", lambda: 0.0)  # shortest backoff (0.5 s)
    conns = 0

    async def handler(ws: ServerConnection) -> None:
        nonlocal conns
        conns += 1
        block = 10 * conns
        await ws.send(msg(TYPE_L2, block + 1, {}))
        await ws.send(ref_msg(block, snapshots.add(block, msg(TYPE_SNAPSHOT, block, {}))))
        if conns == 1:
            await asyncio.sleep(0.3)
            await ws.close(4008, "acks more than 300 blocks behind")
        await ws.wait_closed()

    s, got = await run_against(handler, 4)
    assert got == [10, 11, 20, 21] and conns == 2 and s.reconnects == 1
    assert s.state.missed == 9 and s.state.last_missed == (12, 20)  # asked to resume, got a gap


async def test_resumes_after_reconnect(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    monkeypatch.setattr(random, "random", lambda: 0.0)
    paths: list[str] = []

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        paths.append(ws.request.path)
        if len(paths) == 1:
            await ws.send(msg(TYPE_L2, 11, {}))
            await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
            await asyncio.sleep(0.3)
            await ws.close(1011, "server restart")
        else:  # the blocks after the one asked for
            await ws.send(msg(TYPE_L2, 11, {}))  # a repeat is fine
            await ws.send(msg(TYPE_L2, 12, {}))
            await ws.send(msg(TYPE_L2, 13, {}))
        await ws.wait_closed()

    s, got = await run_against(handler, 4)
    assert got == [10, 11, 12, 13] and paths == ["/subscribe?streams=l2", "/subscribe?streams=l2&from=11"]
    assert s.state.snapshots == 1 and s.state.gaps == 0 and s.state.missed == 0 and s.books["BTC"].best(0) == ("100", "1", 1)


async def test_a_block_whose_ack_fails_still_reaches_the_program(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    """The server closes while a block is still queued: the client takes the block (its B moves on),
    its ack can't go out any more, and the block reaches the program anyway before the reconnect,
    which resumes after it."""
    monkeypatch.setattr(live, "ACK_EVERY_S", 0.0)  # an ack is due with every message
    monkeypatch.setattr(random, "random", lambda: 0.0)
    paths: list[str] = []
    busy, closed = asyncio.Event(), asyncio.Event()

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        paths.append(ws.request.path)
        if len(paths) == 1:
            await ws.send(msg(TYPE_L2, 11, {}))
            await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
            await asyncio.wait_for(busy.wait(), 10)  # the program is busy with block 11
            await ws.send(msg(TYPE_L2, 12, {}))
            await ws.close(4008, "acks more than 300 blocks behind")
            closed.set()
        else:
            await ws.send(msg(TYPE_L2, 13, {}))
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")
        blocks = s.blocks()
        got = []
        for _ in range(4):
            b = await asyncio.wait_for(anext(blocks), 10)
            got.append(b.block)
            if b.block == 11:  # a slow program: block 12 and the close arrive meanwhile
                busy.set()
                await asyncio.wait_for(closed.wait(), 10)
        await blocks.aclose()
    assert got == [10, 11, 12, 13] and paths == ["/subscribe?streams=l2", "/subscribe?streams=l2&from=12"]
    assert s.state.missed == 0 and s.reconnects == 1


async def test_an_ack_that_hangs_doesnt_hold_the_block_back(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    """A send waits while a closing connection lingers (up to its close timeout): the block it acks
    reaches the program meanwhile, so a program's own read timeout can't drop it."""
    monkeypatch.setattr(live, "ACK_EVERY_S", 0.0)
    plain_send = ClientConnection.send

    async def send(self: Any, message: Any, *args: Any, **kwargs: Any) -> None:
        if message == "ack 12":
            await asyncio.Event().wait()  # never sent
        await plain_send(self, message, *args, **kwargs)

    monkeypatch.setattr(ClientConnection, "send", send)
    joined = asyncio.Event()

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        await asyncio.wait_for(joined.wait(), 10)  # in sync: block 12 is taken as it comes, not buffered
        await ws.send(msg(TYPE_L2, 12, {}))
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")
        blocks = s.blocks()
        got = []
        for _ in range(3):
            got.append((await asyncio.wait_for(anext(blocks), 2)).block)
            joined.set()
        await blocks.aclose()
    assert got == [10, 11, 12]


@pytest.mark.parametrize(("ip", "via"), [("127.0.0.1", "127.0.0.1"), ("127.0.0.2", "DNS")])
async def test_connect_ip_first_then_dns(snapshots: Snapshots, ip: str, via: str) -> None:
    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        await ws.wait_closed()

    # bound to 127.0.0.1 only: 127.0.0.2 is refused, like an address that stopped serving the stream
    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        s = L2Stream(url=f"ws://127.0.0.1:{port}", connect_ip=ip)
        blocks = s.blocks()
        assert (await asyncio.wait_for(anext(blocks), 10)).block == 10
        await blocks.aclose()
    assert s.route is not None and s.route.ip == via


def _ipv6_loopback() -> bool:
    try:
        with socket.socket(socket.AF_INET6) as s:
            s.bind(("::1", 0))
    except OSError:
        return False
    return True


needs_ipv6 = pytest.mark.skipif(not _ipv6_loopback(), reason="no IPv6 loopback (::1) on this machine")


@needs_ipv6
async def test_a_way_in_that_refuses_is_passed_over(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    # ::1 plays a Cloudflare address that answers the host with its own 403 (seen 2026-12-21): the
    # client goes on to DNS with the same ticket, and after connecting there drops the address for
    # the reconnects, which get a ticket each
    n = [0]

    def fake(*a: Any, **k: Any) -> dict[str, Any]:
        n[0] += 1
        return ticket(n[0])[1]

    monkeypatch.setattr(live, "connect_ticket", fake)
    served: list[str | None] = []

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        served.append(ws.request.headers.get("Authorization"))
        if len(served) == 1:
            await ws.send(msg(TYPE_L2, 11, {}))
            await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
            await asyncio.sleep(0.3)
            await ws.close(1011, "server restart")
        else:
            await ws.send(msg(TYPE_L2, 12, {}))
        await ws.wait_closed()

    refused: list[str | None] = []

    def refuse(ws: ServerConnection, request: Request) -> Response:
        refused.append(request.headers.get("Authorization"))
        return ws.respond(403, "<html>403 Forbidden cloudflare</html>\n")

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with serve(handler, "::1", port, process_request=refuse):
            s = L2Stream(url=f"ws://127.0.0.1:{port}", connect_ip="::1", token="dh_k")
            blocks = s.blocks()
            got = [(await asyncio.wait_for(anext(blocks), 10)).block for _ in range(3)]
            await blocks.aclose()
    assert got == [10, 11, 12] and n[0] == 2
    assert refused == ["Bearer dht1.t1"] and served == ["Bearer dht1.t1", "Bearer dht1.t2"]
    assert s.route is not None and s.route.ip == "DNS"


@needs_ipv6
async def test_when_every_way_refuses_dnss_answer_counts() -> None:
    def dns_says(ws: ServerConnection, request: Request) -> Response:
        return ws.respond(400, "unknown streams\n")

    refusals = 0

    def address_says(ws: ServerConnection, request: Request) -> Response:
        nonlocal refusals
        refusals += 1
        return ws.respond(403, "<html>403 Forbidden cloudflare</html>\n")

    async def handler(ws: ServerConnection) -> None:
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0, process_request=dns_says) as server:
        port = server.sockets[0].getsockname()[1]
        async with serve(handler, "::1", port, process_request=address_says):
            s = L2Stream(url=f"ws://127.0.0.1:{port}", connect_ip="::1")
            with pytest.raises(live.RequestRefused, match="unknown streams"):
                await asyncio.wait_for(anext(s.blocks()), 10)
    assert refusals == 1 and [r.ip for r in s._routes] == ["::1", "DNS"]  # the server refused: the address stays


@pytest.mark.parametrize(
    ("arg", "env", "sent"), [(None, None, None), ("t1", None, "Bearer t1"), (None, "t2", "Bearer t2"), ("t1", "t2", "Bearer t1")]
)
async def test_token_header(
    monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots, arg: str | None, env: str | None, sent: str | None
) -> None:
    monkeypatch.delenv(live.TOKEN_ENV, raising=False)
    if env:
        monkeypatch.setenv(live.TOKEN_ENV, env)
    seen: list[tuple[str, str | None]] = []

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        seen.append((ws.request.path, ws.request.headers.get("Authorization")))
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        await ws.wait_closed()

    await run_against(handler, 1, token=arg)
    assert seen == [("/subscribe?streams=l2", sent)]  # never in the URL


async def test_user_agent_and_notices(snapshots: Snapshots) -> None:
    agents: list[str | None] = []

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        agents.append(ws.request.headers.get("User-Agent"))
        await ws.send('{"type":"notice","id":"v6","level":"warning","text":"Format 6 starts soon.","sent":1}')
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        await ws.wait_closed()

    s, _ = await run_against(handler, 1)
    assert agents == [f"datahose-hyperliquid/{__version__}"]
    assert [(n.id, n.text) for n in s.notices.values()] == [("v6", "Format 6 starts soon.")]


async def test_too_old_stops(caplog: pytest.LogCaptureFixture) -> None:
    async def handler(ws: ServerConnection) -> None:
        await ws.close(4010, "update to 0.4 or newer")

    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        s = L2Stream(url=f"ws://localhost:{port}")
        with caplog.at_level(logging.WARNING, "datahose.hyperliquid.live"), pytest.raises(live.ClientTooOld, match=r"update to 0\.4"):
            await asyncio.wait_for(anext(s.blocks()), 10)
    assert s.reconnects == 0
    assert [(r.levelno, "can no longer read the stream" in r.getMessage()) for r in caplog.records] == [(logging.ERROR, True)]


@pytest.mark.parametrize(("token", "says"), [(None, "needs a token"), ("wrong", "refused the token")])
async def test_token_refused(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, token: str | None, says: str) -> None:
    monkeypatch.delenv(live.TOKEN_ENV, raising=False)

    def refuse(ws: ServerConnection, request: Request) -> Response:
        return ws.respond(401, "token missing or invalid\n")

    async def handler(ws: ServerConnection) -> None:
        raise AssertionError("not reached")

    async with serve(handler, "127.0.0.1", 0, process_request=refuse) as server:
        port = server.sockets[0].getsockname()[1]
        s = L2Stream(url=f"ws://127.0.0.1:{port}", connect_ip="127.0.0.1", token=token)
        with caplog.at_level(logging.WARNING, "datahose.hyperliquid.live"):
            task = asyncio.create_task(anext(s.blocks()))
            for _ in range(100):
                if s.refused:
                    break
                await asyncio.sleep(0.02)
            task.cancel()
    assert s.refused and s.reconnects == 1
    assert [(r.levelno, says in r.getMessage()) for r in caplog.records] == [(logging.ERROR, True)]
    assert s.route is None and [r.ip for r in s._routes] == ["127.0.0.1", "DNS"]  # the way in still counts as working


async def test_bad_request_stops(caplog: pytest.LogCaptureFixture) -> None:
    """HTTP 400: retrying won't help, so the stream ends, saying why."""

    def refuse(ws: ServerConnection, request: Request) -> Response:
        return ws.respond(400, "at most 1000 markets per subscription (coins); leave out coins to get all markets")

    async def handler(ws: ServerConnection) -> None:
        raise AssertionError("not reached")

    async with serve(handler, "127.0.0.1", 0, process_request=refuse) as server:
        port = server.sockets[0].getsockname()[1]
        s = L2Stream(url=f"ws://127.0.0.1:{port}")
        with caplog.at_level(logging.WARNING, "datahose.hyperliquid.live"), pytest.raises(live.RequestRefused, match="at most 1000"):
            await asyncio.wait_for(anext(s.blocks()), 10)
    assert s.reconnects == 0
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (
            logging.ERROR,
            "the server refused the request (HTTP 400): at most 1000 markets per subscription (coins); leave out coins to get all markets",
        )
    ]


def test_too_many_coins_refused_before_connecting() -> None:
    L2Stream([f"C{i}" for i in range(1000)])
    with pytest.raises(ValueError, match="at most 1000 markets"):
        L2Stream([f"C{i}" for i in range(1001)])


async def test_silence_counts_as_dead(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    """A connection that answers pings but sends nothing (e.g. closed by the server, the close still
    on its way) is given up after silence_timeout; the client reconnects and resumes."""
    monkeypatch.setattr(random, "random", lambda: 0.0)
    paths: list[str] = []

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        paths.append(ws.request.path)
        if len(paths) == 1:
            await ws.send(msg(TYPE_L2, 11, {}))
            await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        else:
            await ws.send(msg(TYPE_L2, 12, {}))
        await ws.wait_closed()  # then silence, pongs still answered

    s, got = await run_against(handler, 3, silence_timeout=0.5)
    assert got == [10, 11, 12] and paths == ["/subscribe?streams=l2", "/subscribe?streams=l2&from=11"] and s.reconnects == 1


async def test_slow_program_is_not_silence(snapshots: Snapshots) -> None:
    """Time the program spends with a block doesn't count as silence: the next message may come
    a little after it asks for one."""

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        await ws.send(msg(TYPE_L2, 12, {}))
        await asyncio.sleep(0.8)
        await ws.send(msg(TYPE_L2, 13, {}))
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        s = L2Stream(url=f"ws://localhost:{port}", silence_timeout=0.5)
        blocks = s.blocks()
        got = []
        for _ in range(4):
            got.append((await asyncio.wait_for(anext(blocks), 10)).block)
            if got[-1] == 12:
                await asyncio.sleep(0.6)  # busy, longer than silence_timeout; block 13 comes 0.2 s later
        await blocks.aclose()
    assert got == [10, 11, 12, 13] and s.reconnects == 0


@pytest.mark.parametrize(
    ("url", "proxy", "possible"),
    [
        ("wss://stream.example", None, True),
        ("ws://stream.example", None, False),  # local tests and plain WebSocket servers
        ("wss://192.0.2.1", None, False),
        ("wss://[2001:db8::1]", None, False),
        ("wss://stream.example", "http://proxy.example:3128", False),  # the proxy picks the way in
    ],
)
def test_route_search_only_where_it_can_work(monkeypatch: pytest.MonkeyPatch, url: str, proxy: str | None, possible: bool) -> None:
    for k in ("https_proxy", "HTTPS_PROXY", "wss_proxy", "all_proxy", "ALL_PROXY", "no_proxy", "NO_PROXY"):
        monkeypatch.delenv(k, raising=False)
    if proxy:
        monkeypatch.setenv("https_proxy", proxy)
    assert live._route_search_possible(url) is possible
    plain = url.startswith("ws://")  # a plain address needs the flag
    assert L2Stream(url=url, insecure_plain=plain).route_search is possible
    assert L2Stream(url=url, route_search=False, insecure_plain=plain).route_search is False


def test_streams_on_one_connection() -> None:
    assert subscribe_url("wss://x", ["l2", "posmap"], ["BTC"]) == "wss://x/subscribe?streams=l2,posmap&coins=BTC"


def test_each_stream_has_its_own_default_address() -> None:
    assert L2Stream(["BTC"]).url == "wss://l2.datahose.org/subscribe?streams=l2&coins=BTC"
    assert L4Stream(["BTC"]).url == "wss://l4.datahose.org/subscribe?streams=l4&coins=BTC"
    assert L4Stream(["BTC"], url="ws://localhost:1").url == "ws://localhost:1/subscribe?streams=l4&coins=BTC"


# ---- L4


def test_spans_of() -> None:
    assert live.spans_of([(50, 60), (0, 10), (12, 20), (100, 101)], 5) == [(0, 20), (50, 60), (100, 101)]
    assert live.spans_of([(0, 10), (5, 8)], 1) == [(0, 10)]


@pytest.mark.parametrize("ranges", [True, False])
def test_fetch_keyframe(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch, ranges: bool) -> None:
    monkeypatch.setattr(live, "HEAD_BYTES", 64)  # shorter than the header line: fetched again whole
    snapshots.serve_ranges = ranges
    url = snapshots.add_raw("/kf.bin", L4_DOC)
    whole = Keyframe.from_document(L4_DOC)
    assert live.fetch_keyframe(url) == whole and snapshots.ranges == [None]
    snapshots.ranges.clear()
    monkeypatch.setattr(live, "HEAD_BYTES", 1 << 16)
    assert live.fetch_keyframe(url, ["xyz:PLATINUM"]) == Keyframe.from_document(L4_DOC, ["xyz:PLATINUM"])
    assert snapshots.ranges[0] == "bytes=0-65535" and (len(snapshots.ranges) > 1) is (ranges and len(L4_DOC) > 1 << 16)


@pytest.mark.parametrize(("stream", "market", "document"), [("l4", "W", L4_DOC), ("posmap", "para:SMCI", PM_DOC)])
@pytest.mark.parametrize("ranges", [True, False])
async def test_native_keyframe_download_paths(
    snapshots: Snapshots, stream: str, market: str, document: bytes, ranges: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    live_type = L4Stream if stream == "l4" else PMStream
    whole: Stream[Any, Any] = live_type()
    if not whole.state._rust_backend:
        pytest.skip("native keyframe transfer")
    keyframe_type = Keyframe if stream == "l4" else PMKeyframe
    header = json.loads(document.split(b"\n", 1)[0])
    block, time_, version = header["block"], header["time"], header["v"]
    url = snapshots.add_raw("/native-keyframe", document)
    reference = SnapshotRef(block, time_, 1, url)
    content = await whole.fetch(reference)
    assert content is not None
    assert whole.document(content) == document
    assert snapshots.ranges == [None]

    snapshots.ranges.clear()
    snapshots.serve_ranges = ranges
    monkeypatch.setattr(live, "HEAD_BYTES", 1024)
    selected: Stream[Any, Any] = live_type([market])
    content = await selected.fetch(reference)
    assert isinstance(content, (Keyframe, PMKeyframe))
    assert content == keyframe_type.from_document(document, [market])
    assert snapshots.ranges[0] == "bytes=0-1023"
    assert (len(snapshots.ranges) > 1) == ranges
    assert keyframe_type.from_document(selected.document(content)) == content

    # Buffer the frame at the snapshot's block. Joining discards that repeat and uses the fetched parts.
    selected.state.feed(json.dumps({"type": stream, "v": version, "block": block, "time": time_, "sent": 1}).encode() + b"\n")
    assert (
        selected.state.feed(json.dumps({"type": "snapshot_ref", "stream": stream, "block": block, "time": time_, "sent": 1, "url": url}))
        == reference
    )
    blocks = list(selected._load(reference, content, 1.0))
    assert len(blocks) == 1 and blocks[0].snapshot and set(selected.books) == {market}


async def test_l4_stream(snapshots: Snapshots) -> None:
    async with serve(l4_streamer(snapshots), "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        s = L4Stream(url=f"ws://localhost:{port}")
        blocks = s.blocks()
        got = [await asyncio.wait_for(anext(blocks), 10) for _ in range(len(L4_FRAMES) + 1)]
        await blocks.aclose()
    assert got[0].snapshot and [b.block for b in got[1:]] == [b["block"] for b in L4_STREAM["blocks"]]
    assert set(s.books) == {"W", "xyz:PLATINUM"} and s.book("W") is not None and s.state.mismatches == 0


async def test_l4_unknown_version_stops() -> None:
    head, body = L4_FRAMES[0].split(b"\n", 1)

    async def handler(ws: ServerConnection) -> None:
        await ws.send(head.replace(b'"v":6', b'"v":7') + b"\n" + body)
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(live.Stopped, match=r"can't read the stream \(encoding version 7\); please update it") as e:
            await asyncio.wait_for(anext(L4Stream(url=f"ws://localhost:{port}").blocks()), 10)
    assert isinstance(e.value, UnknownVersion)  # one Stopped for every reason reconnecting won't help


async def test_l4_a_fetch_a_gap_made_useless_is_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A gap in the buffer while the keyframe is fetched: the fetch is cancelled, so what it would
    have brought (here: a version this client can't read) doesn't stop the stream."""
    head = json.loads(L4_DOC.split(b"\n", 1)[0])
    fetches: list[int] = []

    async def fetch(self: L4Stream, ref: Any) -> Keyframe | None:
        fetches.append(ref.block)
        await asyncio.sleep(0.1)
        raise UnknownVersion("encoding version 7")

    monkeypatch.setattr(L4Stream, "fetch", fetch)

    async def handler(ws: ServerConnection) -> None:
        await ws.send(L4_FRAMES[0])
        await ws.send(
            json.dumps(
                {"type": "snapshot_ref", "stream": "l4", "block": head["block"], "time": head["time"], "sent": 1, "url": "http://x/kf"}
            )
        )
        for f in L4_FRAMES[5:20]:  # a gap after the first
            await ws.send(f)
            await asyncio.sleep(0.02)
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        s = L4Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")
        task = asyncio.create_task(anext(s.blocks()))
        await asyncio.sleep(0.4)
        assert not task.done() and fetches == [head["block"]] and s.state.fetching is None
        task.cancel()


async def test_l2_unknown_version_stops() -> None:
    async def handler(ws: ServerConnection) -> None:
        await ws.send(l2_frame(11, {}, v=3))
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(live.UnknownVersion, match=r" version 3\)"):
            await asyncio.wait_for(anext(L2Stream(url=f"ws://localhost:{port}", route_search=False).blocks()), 10)


async def test_a_reference_during_a_failed_fetch_is_fetched_after_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """A usable reference that arrives while a fetch runs is kept: the fetch fails, and the stream
    fetches the one kept at once, instead of waiting for the next reference (l2.md rules 2-3)."""
    fetches: list[int] = []

    async def fetch(self: L2Stream, ref: Any) -> bytes | None:
        fetches.append(ref.block)
        await asyncio.sleep(0.1)
        return None if ref.block == 10 else msg(TYPE_SNAPSHOT, ref.block, {"BTC": frag([("100", "1", 1)], [])})

    monkeypatch.setattr(L2Stream, "fetch", fetch)

    async def handler(ws: ServerConnection) -> None:
        for m in (msg(TYPE_L2, 11, {}), ref_msg(10), msg(TYPE_L2, 12, {}), ref_msg(11)):
            await ws.send(m)
        await asyncio.sleep(0.3)
        await ws.send(msg(TYPE_L2, 13, {}))
        await ws.wait_closed()

    s, got = await run_against(handler, 3)
    assert got == [11, 12, 13] and fetches == [10, 11] and s.state.failed_snapshots == 1


async def test_a_gap_during_a_fetch_fetches_the_reference_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    """A gap in the buffer makes the running fetch useless while the reference kept still reaches
    back to the buffer: the first download is cancelled and the kept one fetched."""
    fetches: list[int] = []
    cancelled: list[int] = []

    async def fetch(self: L2Stream, ref: Any) -> bytes | None:
        fetches.append(ref.block)
        try:
            await asyncio.sleep(5 if ref.block == 1600 else 0.05)
        except asyncio.CancelledError:
            cancelled.append(ref.block)
            raise
        doc: bytes = msg(TYPE_SNAPSHOT, ref.block, {})
        return doc

    monkeypatch.setattr(L2Stream, "fetch", fetch)

    async def handler(ws: ServerConnection) -> None:
        for m in (msg(TYPE_L2, 1601, {}), ref_msg(1600), ref_msg(1605), msg(TYPE_L2, 1606, {})):
            await ws.send(m)
        await asyncio.sleep(0.2)
        await ws.send(msg(TYPE_L2, 1607, {}))
        await ws.wait_closed()

    _, got = await run_against(handler, 3)
    assert got == [1605, 1606, 1607] and fetches == [1600, 1605] and cancelled == [1600]


async def test_l4_a_reference_during_a_failed_fetch_is_fetched_after_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """The keyframe reference sent again while its fetch runs: the fetch fails, the one kept is
    fetched and joins."""
    head = json.loads(L4_DOC.split(b"\n", 1)[0])
    fetches: list[int] = []

    async def fetch(self: L4Stream, ref: Any) -> Keyframe | None:
        fetches.append(ref.block)
        await asyncio.sleep(0.1)
        return None if len(fetches) == 1 else Keyframe.from_document(L4_DOC)

    monkeypatch.setattr(L4Stream, "fetch", fetch)
    reference = json.dumps(
        {"type": "snapshot_ref", "stream": "l4", "block": head["block"], "time": head["time"], "sent": 1, "url": "http://x/kf"}
    )

    async def handler(ws: ServerConnection) -> None:
        await ws.send(L4_FRAMES[0])
        await ws.send(reference)
        await ws.send(L4_FRAMES[1])
        await ws.send(reference)
        for f in L4_FRAMES[2:6]:
            await asyncio.sleep(0.1)
            await ws.send(f)
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        s = L4Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")
        blocks = s.blocks()
        got = [(await asyncio.wait_for(anext(blocks), 10)).block for _ in range(4)]
        await blocks.aclose()
    assert got == [head["block"] + i for i in range(4)] and fetches == [head["block"]] * 2 and s.state.failed_snapshots == 1


def test_a_reference_says_which_stream_it_is_of() -> None:
    """The parser keeps ``stream``; the stream judges whether the reference is its own
    (vectors: l2/startup.json, "another stream on the connection"). Without it, or not a
    string, the reference is unreadable."""
    from datahose.hyperliquid.core.l2 import Message, ProtocolError, parse_message

    ref = '{"type":"snapshot_ref","block":1,"time":"t","sent":1,"url":"u"%s}'
    tagged = parse_message(ref % ',"stream":"posmap"')
    assert isinstance(tagged, Message) and tagged.stream == "posmap"
    for bad in ("", ',"stream":7'):
        with pytest.raises(ProtocolError):
            parse_message(ref % bad)


# -- API keys (spec/l2.md section 1): a ticket from /connect before every connection


class ConnectServer:
    """Local /connect: answers each POST with the next (status, body) of ``answers`` (the last
    one repeats) and keeps the requests (headers, JSON body)."""

    def __init__(self, answers: list[tuple[int, Any]]) -> None:
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        self.answers = answers
        self.requests: list[tuple[dict[str, str], Any]] = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                server.requests.append((dict(self.headers), body))
                status, answer = server.answers[min(len(server.requests), len(server.answers)) - 1]
                data = answer if isinstance(answer, bytes) else json.dumps(answer).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: Any) -> None:
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base = f"ws://127.0.0.1:{self.http.server_address[1]}"
        threading.Thread(target=self.http.serve_forever, daemon=True).start()


def ticket(n: int) -> tuple[int, dict[str, Any]]:
    return 200, {
        "url": "wss://x/subscribe?streams=l2",
        "ticket": f"dht1.t{n}",
        "expires_at": "",
        "lease_id": f"lease_{n}",
        "streams": ["l2"],
        "coins": None,
    }


def test_connect_ticket() -> None:
    refusal = (403, {"error": "too_many_coins", "message": "this key is for 3 markets: name at most 3 in coins"})
    c = ConnectServer([ticket(1), refusal, (200, b"<html>")])
    try:
        assert live.connect_url("wss://l2.datahose.org") == "https://l2.datahose.org/connect"
        assert live.connect_ticket(c.base, "dh_k", ["l2"], ["ETH", "BTC"], "bot-1")["ticket"] == "dht1.t1"
        headers, body = c.requests[0]
        assert headers["Authorization"] == "Bearer dh_k" and headers["Content-Type"] == "application/json"
        assert body == {"streams": ["l2"], "coins": ["BTC", "ETH"], "conn_id": "bot-1", "client": f"datahose-hyperliquid/{__version__}"}
        with pytest.raises(live._ConnectRefused) as refused:
            live.connect_ticket(c.base, "dh_k", ["l2"], None, "bot-1")
        assert (refused.value.status, refused.value.error, refused.value.message) == (
            403,
            "too_many_coins",
            "this key is for 3 markets: name at most 3 in coins",
        )
        assert "coins" not in c.requests[1][1]  # every market: a key for a number of them refuses it
        with pytest.raises(OSError, match="isn't JSON"):
            live.connect_ticket(c.base, "dh_k", ["l2"], None, "bot-1")
    finally:
        c.http.shutdown()


async def test_api_key_ticket_per_connection(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    """Every connection gets its own ticket; the key never reaches /subscribe; one conn_id."""
    monkeypatch.setattr(random, "random", lambda: 0.0)
    calls: list[tuple[str, list[str], str]] = []
    auth: list[str | None] = []

    def fake(base: str, key: str, streams: Any, coins: Any, conn_id: str, plain: bool = False) -> dict[str, Any]:
        calls.append((key, list(streams), conn_id))
        return ticket(len(calls))[1]

    monkeypatch.setattr(live, "connect_ticket", fake)

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        auth.append(ws.request.headers.get("Authorization"))
        if len(auth) == 1:
            await ws.send(msg(TYPE_L2, 11, {}))
            await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
            await asyncio.sleep(0.3)  # the snapshot loaded: in sync
            await ws.close(4015, "lease lost")  # a new ticket, and on
        else:
            await ws.send(msg(TYPE_L2, 12, {}))
            await ws.wait_closed()

    s, got = await run_against(handler, 3, token="dh_secret")
    assert got == [10, 11, 12] and s.reconnects == 1
    assert auth == ["Bearer dht1.t1", "Bearer dht1.t2"]
    assert calls == [("dh_secret", ["l2"], s.slot)] * 2 and s.slot.startswith("py-")


async def test_a_key_for_some_markets_must_name_them(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[object] = []

    def refuse(_base: str, _key: str, _streams: list[str], coins: object, *_a: object, **_k: object) -> dict[str, object]:
        asked.append(coins)
        raise live._ConnectRefused(403, "too_many_coins", "this key is for 3 markets: name at most 3 in coins")

    monkeypatch.setattr(live, "connect_ticket", refuse)
    s = L2Stream(url="ws://localhost:1", token="dh_k", slot="desk")
    with pytest.raises(live.AccessRefused) as refused:
        await asyncio.wait_for(anext(s.blocks()), 10)
    assert refused.value.error == "too_many_coins" and s.reconnects == 0 and asked == [None]
    assert str(refused.value).endswith(
        "name at most 3 in coins. What to do: the key is for a number of markets: name at most that many in coins (--coins)"
    )


@pytest.mark.parametrize(("code", "error"), [(4011, "superseded"), (4012, "revoked"), (4013, "subscription_expired")])
async def test_api_key_closed_for_good(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, code: int, error: str) -> None:
    monkeypatch.setattr(live, "connect_ticket", lambda *a, **k: ticket(1)[1])

    async def handler(ws: ServerConnection) -> None:
        await ws.close(code, "this API key connected elsewhere")

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", token="dh_k", slot="desk")
        with caplog.at_level(logging.WARNING, "datahose.hyperliquid.live"), pytest.raises(live.AccessRefused) as refused:
            await asyncio.wait_for(anext(s.blocks()), 10)
    assert refused.value.error == error and isinstance(refused.value, live.Stopped) and s.reconnects == 0
    assert f"What to do: {live.ACCESS_ADVICE[error]}" in str(refused.value)
    assert [(r.levelno, error in r.getMessage()) for r in caplog.records] == [(logging.ERROR, True)]


async def test_api_key_refused_at_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    """401/403 from /connect end the stream; 409, 429 and 503 are retried."""
    monkeypatch.setattr(random, "random", lambda: 0.0)
    monkeypatch.setattr(live, "BACKOFF_MAX_S", 0.01)
    c = ConnectServer(
        [
            (409, {"error": "connection_limit", "message": "all 2 connections of this key are live"}),
            (401, {"error": "revoked", "message": "API key revoked"}),
        ]
    )
    try:
        s = L2Stream(url=c.base, token="dh_k", route_search=False)
        with pytest.raises(live.AccessRefused, match=r"refused the API key \(revoked\): API key revoked") as refused:
            await asyncio.wait_for(anext(s.blocks()), 10)
        assert refused.value.error == "revoked" and s.reconnects == 1 and len(c.requests) == 2
        assert str(refused.value).endswith("API key revoked. What to do: this key no longer works: ask Datahose for a new one")
    finally:
        c.http.shutdown()


async def test_a_key_pasted_twice_is_named() -> None:
    """A key in DATAHOSE_TOKEN twice (pasted again at a hidden prompt): the server only knows it's unknown."""
    c = ConnectServer([(401, {"error": "invalid_key", "message": "API key unknown"})])
    try:
        s = L2Stream(url=c.base, token="dh_k" * 2, route_search=False)
        with pytest.raises(live.AccessRefused) as refused:
            await asyncio.wait_for(anext(s.blocks()), 10)
        advice = "What to do: the key holds dh_ 2 times, it was probably pasted more than once: keep one copy"
        assert str(refused.value).endswith(f"API key unknown. {advice}")
    finally:
        c.http.shutdown()
    assert live._advice("invalid_key", "dh_k").endswith(live.ACCESS_ADVICE["invalid_key"])  # one copy: the usual advice


def test_slot_checked() -> None:
    assert L2Stream(token="dh_k", slot="desk").slot == "desk"
    with pytest.raises(ValueError, match="slot"):
        L2Stream(token="dh_k", slot="x" * 65)
    with pytest.raises(ValueError, match="slot"):
        L2Stream(token="dh_k", slot="")


def test_connect_ticket_follows_no_redirect() -> None:
    """A redirect from /connect isn't followed: urllib would repeat a 302 as a GET, the key in its header."""
    import http.server
    import threading

    got: list[str | None] = []

    class Elsewhere(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            got.append(self.headers.get("Authorization"))
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        do_POST = do_GET

        def log_message(self, *args: Any) -> None:
            pass

    elsewhere = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Elsewhere)

    class Moved(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{elsewhere.server_address[1]}/connect")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args: Any) -> None:
            pass

    moved = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Moved)
    for server in (elsewhere, moved):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.raises(live._ConnectRefused) as refused:
            live.connect_ticket(f"ws://127.0.0.1:{moved.server_address[1]}", "dh_k", ["l2"], None, "bot-1")
        assert refused.value.status == 302 and got == []
    finally:
        moved.shutdown()
        elsewhere.shutdown()


def test_connect_ticket_cut_short() -> None:
    """A body cut short: a failed connection (retried), and a refusal's status still counts."""
    import http.server
    import threading

    status = [200]

    class Short(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(status[0])
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.write(b'{"tic')

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Short)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"ws://127.0.0.1:{server.server_address[1]}"
    try:
        with pytest.raises(OSError, match="unreadable"):
            live.connect_ticket(base, "dh_k", ["l2"], None, "bot-1")
        status[0] = 401
        with pytest.raises(live._ConnectRefused) as refused:
            live.connect_ticket(base, "dh_k", ["l2"], None, "bot-1")
        assert refused.value.status == 401
    finally:
        server.shutdown()


async def test_refused_ticket_gets_a_new_one(monkeypatch: pytest.MonkeyPatch, snapshots: Snapshots) -> None:
    """HTTP 401 on a ticket: a new ticket at the usual pace, not the token's slow retry (a cache process would stop)."""
    monkeypatch.setattr(random, "random", lambda: 0.0)
    n = [0]

    def fake(*a: Any, **k: Any) -> dict[str, Any]:
        n[0] += 1
        return ticket(n[0])[1]

    monkeypatch.setattr(live, "connect_ticket", fake)

    def refuse(ws: ServerConnection, request: Request) -> Response | None:
        return ws.respond(401, "ticket invalid or expired\n") if request.headers.get("Authorization") == "Bearer dht1.t1" else None

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, snapshots.add(10, SNAP)))
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0, process_request=refuse) as server:
        s = L2Stream(url=f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}", token="dh_k", route_search=False)
        blocks = s.blocks()
        assert (await asyncio.wait_for(anext(blocks), 10)).block == 10
        await blocks.aclose()
    assert n[0] == 2 and s.reconnects == 1 and not s.refused


def test_stream_address_is_connect_url_backwards() -> None:
    for base in ("wss://eu.example", "ws://localhost:8080/l2"):
        assert live._stream_address(live.connect_url(base)) == base


async def test_wrong_endpoint_names_the_keys_address() -> None:
    c = ConnectServer(
        [(403, {"error": "wrong_endpoint", "message": "this key belongs elsewhere", "endpoint": "https://eu.example/connect"})]
    )
    try:
        s = L2Stream(url=c.base, token="dh_k", route_search=False)
        with pytest.raises(live.AccessRefused) as refused:
            await asyncio.wait_for(anext(s.blocks()), 10)
        assert refused.value.error == "wrong_endpoint"
        assert "this key belongs elsewhere (the key's address: wss://eu.example). What to do: " in str(refused.value)
    finally:
        c.http.shutdown()


async def test_access_close_codes_stop_any_token() -> None:
    """4011–4013 end the stream for a token that isn't a key too (a ticket passed as the token)."""

    async def handler(ws: ServerConnection) -> None:
        await ws.close(4012, "API key revoked")

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", token="dht1.x")
        with pytest.raises(live.AccessRefused) as refused:
            await asyncio.wait_for(anext(s.blocks()), 10)
    assert refused.value.error == "revoked" and s.reconnects == 0


def test_connect_ticket_refusal_with_a_stalled_body() -> None:
    """A refusal whose body never comes still counts as that refusal (its status), not as a failed connection."""
    import http.server
    import threading
    import time as time_

    class Stalled(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(401)
            self.send_header("Content-Length", "100")
            self.end_headers()
            self.wfile.flush()
            time_.sleep(2)

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Stalled)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.raises(live._ConnectRefused) as refused:
            live.connect_ticket(f"ws://127.0.0.1:{server.server_address[1]}", "dh_k", ["l2"], None, "bot-1", timeout=0.5)
        assert refused.value.status == 401
    finally:
        server.shutdown()


async def test_leaving_a_dead_connection_is_quick(monkeypatch: pytest.MonkeyPatch) -> None:
    """A server that stops reading never answers the close: the client reconnects after CLOSE_TIMEOUT_S, not 10 s."""
    monkeypatch.setattr(random, "random", lambda: 0.0)
    opened: list[float] = []

    async def handler(ws: ServerConnection) -> None:
        opened.append(time.monotonic())
        await ws.send(msg(TYPE_L2, 11, {}))
        ws.transport.pause_reading()  # no acks, no close handshake read: a dead peer
        await asyncio.sleep(30)

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", silence_timeout=0.5)
        task = asyncio.create_task(anext(s.blocks()))
        for _ in range(200):
            if len(opened) == 2:
                break
            await asyncio.sleep(0.05)
        task.cancel()
    assert len(opened) == 2 and opened[1] - opened[0] < 0.5 + live.SILENCE_GRACE_S + live.CLOSE_TIMEOUT_S + 1.0


class Freeze:
    """A tap that blocks the event loop on the first message: the process as if suspended."""

    def __init__(self, seconds: float) -> None:
        self.seconds, self.done = seconds, False

    def connected(self, at: float) -> None: ...

    def fetched(self, ref: Any, content: Any, at: float, stream: Any) -> None: ...

    def message(self, env: Any, received: float) -> None:
        if not self.done:
            self.done = True
            time.sleep(self.seconds)


async def test_a_suspended_process_reads_before_judging_silence(monkeypatch: pytest.MonkeyPatch) -> None:
    """Suspended past its silence timeout while a close arrived: the close counts (here 4012, the stream stops), not
    the overdue silence timer."""
    monkeypatch.setattr(live, "connect_ticket", lambda *a, **k: ticket(1)[1])

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await asyncio.sleep(0.2)
        await ws.close(4012, "API key revoked")

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", token="dh_k", silence_timeout=0.5)
        s.taps.append(Freeze(2.0))  # the silence timer then fires 1.5 s late: a suspend
        with pytest.raises(live.AccessRefused) as refused:
            await asyncio.wait_for(anext(s.blocks()), 10)
    assert refused.value.error == "revoked" and s.reconnects == 0


async def test_silence_on_schedule_gets_no_grace(monkeypatch: pytest.MonkeyPatch) -> None:
    """The grace is for a suspended process only: a timer that fires on time ends a quiet connection at
    silence_timeout, even if a message would come during a grace."""
    monkeypatch.setattr(random, "random", lambda: 0.0)
    opened: list[float] = []

    async def handler(ws: ServerConnection) -> None:
        opened.append(time.monotonic())
        await ws.send(msg(TYPE_L2, 11, {}))
        for _ in range(20):  # every 0.8 s: within a grace, after the 0.5 s silence
            await asyncio.sleep(0.8)
            await ws.send(msg(TYPE_L2, 11, {}))

    async with serve(handler, "localhost", 0) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", silence_timeout=0.5)
        task = asyncio.create_task(anext(s.blocks()))
        for _ in range(100):
            if len(opened) == 2:
                break
            await asyncio.sleep(0.05)
        task.cancel()
    assert len(opened) == 2


async def test_a_received_close_counts_while_the_connection_lingers(monkeypatch: pytest.MonkeyPatch) -> None:
    """A close (4012) received while the TCP connection stays open (no teardown yet): the close counts, not silence."""
    monkeypatch.setattr(live, "connect_ticket", lambda *a, **k: ticket(1)[1])

    async def lingering(ws: ServerConnection) -> None:
        transport = ws.transport
        close, abort, eof = transport.close, transport.abort, transport.write_eof
        transport.close = lambda: None  # type: ignore[method-assign]  # the server doesn't hang up for 3 s
        transport.abort = lambda: None  # type: ignore[method-assign]
        transport.write_eof = lambda: None  # type: ignore[method-assign]
        try:
            await ws.send(msg(TYPE_L2, 11, {}))
            with contextlib.suppress(Exception):
                await asyncio.wait_for(ws.close(4012, "API key revoked"), 3)
        finally:
            transport.close, transport.abort, transport.write_eof = close, abort, eof  # type: ignore[method-assign]
            transport.close()

    async with serve(lingering, "localhost", 0, close_timeout=0.1) as server:
        s = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", token="dh_k", silence_timeout=0.5)
        with pytest.raises(live.AccessRefused) as refused:
            await asyncio.wait_for(anext(s.blocks()), 2.5)  # before the server hangs up
    assert refused.value.error == "revoked" and s.reconnects == 0


@pytest.mark.parametrize("coins", [None, ["BTC"]])
async def test_l2_snapshot_fetch_and_join(snapshots: Snapshots, coins: list[str] | None) -> None:
    """What a live fetch gives (whole, or the parts of some markets) joins through the public
    state method, with either backend."""
    url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], []), "ETH": frag([("1", "1", 1)], [])}))
    stream = L2Stream(coins=coins)
    ref = SnapshotRef(10, "1970-01-01T00:00:01.5", 1000, url)
    content = await stream.fetch(ref)
    assert content is not None
    stream.state.connected()
    stream.state.feed(msg(TYPE_L2, 11, {}))
    assert stream.state.feed(ref_msg(10, url)) is not None
    assert [b.block for b in stream.state.snapshot(ref, content)] == [10, 11]
    assert set(stream.books) == ({"BTC", "ETH"} if coins is None else {"BTC"})


@pytest.mark.parametrize("coins", [None, ["BTC"]])
async def test_an_l2_snapshot_of_a_version_not_read_stops_the_fetch(snapshots: Snapshots, coins: list[str] | None) -> None:
    url = snapshots.add(10, snapshot_doc(10, {"BTC": frag([("100", "1", 1)], [], checksum=49022)}, v=3))
    with pytest.raises(live.UnknownVersion):
        await L2Stream(coins=coins).fetch(SnapshotRef(10, "1970-01-01T00:00:01.5", 1000, url))


async def test_debug_log_hides_the_token(caplog: pytest.LogCaptureFixture) -> None:
    # websockets logs the handshake headers at debug level, sent and received: in any
    # application's handlers, not only the datahose command's, the token doesn't show
    seen: list[str] = []

    async def handler(ws: ServerConnection) -> None:
        seen.append(ws.request.headers["Authorization"] if ws.request else "")
        await ws.close()

    caplog.set_level(logging.DEBUG)
    async with serve(handler, "localhost", 0, logger=_wslog.LOG) as server:
        stream = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", token="secret123", route_search=False)
        blocks = stream.blocks()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(anext(blocks), 1)
        await blocks.aclose()
    assert seen and seen[0] == "Bearer secret123"  # it was sent
    assert "Authorization: [hidden]" in caplog.text and "secret123" not in caplog.text


async def test_a_redirect_is_not_followed() -> None:
    # it could take the token to another server, or off this machine unencrypted
    reached: list[str] = []

    async def elsewhere(ws: ServerConnection) -> None:
        reached.append(ws.request.headers.get("Authorization", "") if ws.request else "")
        await ws.close()

    async with serve(elsewhere, "localhost", 0) as target:
        to = f"ws://localhost:{target.sockets[0].getsockname()[1]}/subscribe"

        def redirect(ws: ServerConnection, request: Request) -> Response:
            r = ws.respond(302, "moved")
            r.headers["Location"] = to
            return r

        async with serve(elsewhere, "localhost", 0, process_request=redirect) as server:
            stream = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", token="secret123", route_search=False)
            blocks = stream.blocks()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(anext(blocks), 1.5)
            await blocks.aclose()
    assert reached == []


async def test_plain_connections_never_go_through_a_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    # an environment proxy would see the token (and an API key at /connect) unencrypted
    proxied: list[bytes] = []

    async def proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        proxied.append(await reader.read(1000))
        writer.close()

    seen: list[str] = []

    async def handler(ws: ServerConnection) -> None:
        seen.append(ws.request.headers["Authorization"] if ws.request else "")
        await ws.close()

    fake = await asyncio.start_server(proxy, "127.0.0.1", 0)
    address = f"http://127.0.0.1:{fake.sockets[0].getsockname()[1]}"
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.setenv(name, address)
    for name in ("NO_PROXY", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
    async with fake, serve(handler, "127.0.0.1", 0) as server:
        stream = L2Stream(url=f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}", token="secret123", route_search=False)
        blocks = stream.blocks()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(anext(blocks), 1)
        await blocks.aclose()
    assert seen and set(seen) == {"Bearer secret123"} and proxied == []

    # /connect and documents, also after a redirect: the proxy for HTTPS only
    handlers: list[Any] = live._opener().handlers  # type: ignore[attr-defined]  # not in the stubs
    assert [vars(h)["proxies"] for h in handlers if isinstance(h, urllib.request.ProxyHandler)] == [{"https": address}]


async def test_connect_ip_with_an_https_proxy_set(monkeypatch: pytest.MonkeyPatch) -> None:
    # an address of our own goes straight there: no proxy and a host override at once
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    stream = L2Stream(url="wss://localhost:1", connect_ip="127.0.0.1", route_search=False)
    blocks = stream.blocks()
    with pytest.raises(TimeoutError):  # it keeps trying, it doesn't fail
        await asyncio.wait_for(anext(blocks), 1)
    await blocks.aclose()


def test_a_redirect_drops_the_proxys_credentials() -> None:
    # a document fetched through an authenticated proxy and moved to a server of its own
    req = urllib.request.Request("https://l2.example/x", headers={"User-Agent": "t"})
    req.add_header("Proxy-authorization", "Basic c2VjcmV0")
    new = live._Redirects(False).redirect_request(req, None, 302, "Found", {}, "http://127.0.0.1:1/x")
    assert new is not None and "Proxy-authorization" not in new.headers and new.headers["User-agent"] == "t"


def test_open_url_follows_the_packages_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    # the sample, Hyperliquid's info API and Cloudflare's ranges: redirects as for documents
    handlers: list[Any] = []

    class Opener:
        def open(self, request: Any, timeout: float) -> None:
            return None

    def opener(*given: Any, deadline: float | None = None) -> Opener:
        handlers.extend(given)
        return Opener()

    monkeypatch.setattr(live, "_opener", opener)
    live.open_url(urllib.request.Request("https://example.org"), 1)
    assert any(isinstance(h, live._Redirects) for h in handlers)


def test_open_url_refuses_plain_http_off_this_machine() -> None:
    with pytest.raises(ValueError, match="not an HTTPS URL"):
        live.open_url(urllib.request.Request("http://api.example/info"), 1)


def test_addresses_outside_a_stream_carry_no_user() -> None:
    """urllib would put them in a proxy's CONNECT line, unencrypted."""
    for url in ("https://user:secret@api.example/info", "https://user@api.example/info"):
        with pytest.raises(ValueError, match="without user or password") as e:
            live.open_url(urllib.request.Request(url), 1)
        assert "secret" not in str(e.value)
    assert not live._allowed("https://u:secret@api.example/next", False)  # a redirect's target too
    assert not live._allowed("https://secret%40api.example/info", False)  # urllib unescapes it into one
    assert "secret" not in live._shown("https://secret%40api.example/info")
    with pytest.raises(ValueError, match="no user or password"):  # the stream's address, its own rule
        L2Stream(url="wss://secret%40stream.example")


def test_content_length() -> None:
    import email.message

    def message(*values: str) -> email.message.Message:
        m = email.message.Message()
        for v in values:
            m["Content-Length"] = v
        return m

    assert [live.content_length(message(t)) for t in ("15", "0" * 5000 + "15", " 7 ", "0", "3, 3")] == [15, 15, 7, 0, 3]
    assert live.content_length(message()) is None and live.content_length(message("9" * 5000)) == 10**30
    assert live.content_length(message("2", "02")) == 2  # the same value
    for bad in (("",), ("-1",), ("1.5",), ("\u0661",), ("2", "3"), ("2, 3",)):
        with pytest.raises(OSError, match="bad Content-Length"):
            live.content_length(message(*bad))


async def test_a_proxy_setting_websockets_cant_use_isnt_repeated(monkeypatch: pytest.MonkeyPatch) -> None:
    # websockets' own error names the whole address, password included
    monkeypatch.setenv("HTTPS_PROXY", "htps://user:secret@proxy.example:3128")
    with pytest.raises(live.Stopped, match="can't be used") as e:  # a setting reconnecting won't change
        await live.connect_ws("wss://stream.example/subscribe", proxy=True)
    assert "secret" not in str(e.value)


def test_a_broken_proxy_setting_isnt_repeated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http:/user:secret@proxy.example:3128")  # a slash missing
    with pytest.raises(live.Stopped, match="can't be used") as e:
        live.open_url(urllib.request.Request("https://example.org"), 1)
    assert "secret" not in str(e.value)


def test_a_307_post_elsewhere_gets_its_own_host() -> None:
    req = urllib.request.Request("https://a.example/info", data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
    req.add_unredirected_header("Host", "a.example")
    new = live._Redirects(False).redirect_request(req, None, 307, "Moved", {}, "https://b.example/info")
    assert new is not None and new.data == b"{}" and new.get_method() == "POST"
    assert "Host" not in dict(new.header_items()) and new.headers["Content-type"] == "application/json"


def test_a_refusal_whose_body_drips_still_counts() -> None:
    import http.server
    import threading

    class Drip(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(401)
            self.send_header("Content-Length", "1000")
            self.end_headers()
            for _ in range(1000):
                self.wfile.write(b" ")
                self.wfile.flush()
                time.sleep(0.05)

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Drip)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    started = time.monotonic()
    try:
        with pytest.raises(live._ConnectRefused) as refused:
            live.connect_ticket(f"ws://127.0.0.1:{server.server_address[1]}", "dh_k", ["l2"], None, "bot-1", timeout=1)
    finally:
        server.shutdown()
    assert refused.value.status == 401 and time.monotonic() - started < 5


def test_a_refused_redirect_is_reported_without_its_query() -> None:
    req = urllib.request.Request("https://a.example/doc")
    with pytest.raises(urllib.error.URLError) as e:
        live._Redirects(False).redirect_request(req, None, 302, "Found", {}, "http://user:pw@evil.example/x?sig=secret")
    assert "evil.example/x" in str(e.value) and "secret" not in str(e.value) and "pw" not in str(e.value)


def test_connect_answers_larger_than_allowed() -> None:
    import http.server
    import threading

    status = [200]

    class Large(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers["Content-Length"]))
            body = b'{"ticket":"t"}' + b" " * live.CONNECT_ANSWER_MAX + b"x"  # valid at first, not as a whole
            self.send_response(status[0])
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Large)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"ws://127.0.0.1:{server.server_address[1]}"
    try:
        with pytest.raises(OSError, match="more than"):
            live.connect_ticket(base, "dh_k", ["l2"], None, "bot-1")
        status[0] = 403
        with pytest.raises(live._ConnectRefused) as refused:
            live.connect_ticket(base, "dh_k", ["l2"], None, "bot-1")
        assert refused.value.status == 403
    finally:
        server.shutdown()


def test_a_bypassed_host_never_parses_the_proxy_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NO_PROXY", "bypassed.example")
    handler = live._HttpsProxy({"https": "http:/user:secret@proxy.example:3128"})
    assert handler.proxy_open(urllib.request.Request("https://bypassed.example/x"), "http:/user:secret@proxy.example:3128", "https") is None


def test_a_refused_address_is_shown_without_its_secrets() -> None:
    with pytest.raises(ValueError, match="not an HTTPS URL") as e:
        live.open_url(urllib.request.Request("http://user:pw@gw.example/info?key=secret"), 1)
    assert "gw.example/info" in str(e.value) and "secret" not in str(e.value) and "pw" not in str(e.value)


def test_headers_that_drip_end_at_the_deadline() -> None:
    import socketserver
    import threading

    class Drip(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            self.request.recv(65536)
            self.request.sendall(b"HTTP/1.1 401 Unauthorized\r\n")
            for _ in range(200):  # a header byte now and then, never the end of the headers
                try:
                    self.request.sendall(b"X")
                except OSError:
                    return
                time.sleep(0.05)

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Drip)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    started = time.monotonic()
    try:
        with pytest.raises((OSError, live._ConnectRefused)):  # ended either way: the status line came, the rest didn't
            live.connect_ticket(f"ws://127.0.0.1:{server.server_address[1]}", "dh_k", ["l2"], None, "bot-1", timeout=1)
    finally:
        server.shutdown()
    assert time.monotonic() - started < 4


def test_a_deadline_leaves_no_thread_and_makes_no_late_connection() -> None:
    import http.client
    import threading

    before = sum(isinstance(t, threading.Timer) for t in threading.enumerate())
    for _ in range(10):
        with live.Deadline(30):
            pass
    assert sum(isinstance(t, threading.Timer) for t in threading.enumerate()) == before  # cancelled at the end
    d = live.Deadline(0.01)
    time.sleep(0.05)
    with pytest.raises(TimeoutError):
        d.track(http.client.HTTPConnection)("127.0.0.1", 9).connect()  # too late: not even tried


def test_a_chunked_refusal_that_drips_ends_at_the_deadline() -> None:
    import socketserver
    import threading

    class Drip(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            self.request.recv(65536)
            self.request.sendall(b"HTTP/1.1 401 Unauthorized\r\nTransfer-Encoding: chunked\r\n\r\n")
            for _ in range(200):  # chunk framing that never ends
                try:
                    self.request.sendall(b"0")
                except OSError:
                    return
                time.sleep(0.05)

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Drip)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    started = time.monotonic()
    try:
        with pytest.raises(live._ConnectRefused) as refused:  # the status came: it counts
            live.connect_ticket(f"ws://127.0.0.1:{server.server_address[1]}", "dh_k", ["l2"], None, "bot-1", timeout=1)
    finally:
        server.shutdown()
    assert refused.value.status == 401 and time.monotonic() - started < 4


def _dripping_server(first: bytes, drip: bytes = b"x") -> Any:
    """A TCP server that answers ``first`` and then ``drip`` every 50 ms, never ending."""
    import socketserver
    import threading

    class Drip(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            self.request.recv(65536)
            try:
                self.request.sendall(first)
                for _ in range(200):
                    self.request.sendall(drip)
                    time.sleep(0.05)
            except OSError:
                return

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Drip)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def test_a_body_the_deadline_cut_isnt_a_document() -> None:
    # no Content-Length: the body ends with the connection, and the deadline ends the connection
    server = _dripping_server(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
    started = time.monotonic()
    try:
        with pytest.raises(TimeoutError, match="longer than 1 s"):
            live._get(f"http://127.0.0.1:{server.server_address[1]}/doc", timeout=1)
    finally:
        server.shutdown()
    assert time.monotonic() - started < 4


def test_a_proxy_that_drips_its_connect_answer_ends_at_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    server = _dripping_server(b"HTTP/1.1 200 Connection established\r\n", b"X-Slow: 1\r\n")
    monkeypatch.setenv("HTTPS_PROXY", f"http://127.0.0.1:{server.server_address[1]}")
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    started = time.monotonic()
    try:
        with pytest.raises(OSError):
            live.connect_ticket("wss://stream.example", "dh_k", ["l2"], None, "bot-1", timeout=1)
    finally:
        server.shutdown()
    assert time.monotonic() - started < 4


def test_route_ranges_that_drip_end_at_the_deadline() -> None:
    from datahose.hyperliquid import routes

    server = _dripping_server(b"HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\n")
    started = time.monotonic()
    try:
        with pytest.raises(OSError):
            routes._fetch_text(f"http://127.0.0.1:{server.server_address[1]}/ips-v4", 1)
    finally:
        server.shutdown()
    assert time.monotonic() - started < 4


def test_a_redirect_leaves_its_connection_closed() -> None:
    # a server that serves one request at a time, stuck writing the redirect's large body until
    # its connection closes: the redirected request only gets through once it has
    import http.server
    import threading

    class One(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/a":
                self.send_response(302)
                self.send_header("Location", "/b")
                self.send_header("Content-Length", str(64 << 20))
                self.end_headers()
                with contextlib.suppress(OSError):
                    self.wfile.write(b"x" * (64 << 20))
                return
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), One)  # not threading: one request at a time
    threading.Thread(target=server.serve_forever, daemon=True).start()
    started = time.monotonic()
    try:
        assert live._get(f"http://127.0.0.1:{server.server_address[1]}/a", timeout=10) == (200, b"ok")
    finally:
        server.shutdown()
    assert time.monotonic() - started < 5


async def test_requests_on_threads_of_their_own_are_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    monkeypatch.setattr(live, "_OWN_THREADS", threading.BoundedSemaphore(1))
    release = threading.Event()
    first = asyncio.ensure_future(live.in_own_thread(release.wait, 5))
    await asyncio.sleep(0.05)
    with pytest.raises(OSError, match="still waiting"):
        await live.in_own_thread(time.sleep, 0)
    release.set()
    assert await first is True
    await asyncio.sleep(0.05)
    assert await live.in_own_thread(lambda: 7) == 7  # its place is free again


async def test_a_malformed_stream_address_isnt_repeated() -> None:
    with pytest.raises(OSError, match="can't be used") as e:
        await live.connect_ws("wss://user:pw@stream.example:notaport/subscribe?key=secret")
    assert "secret" not in str(e.value) and "pw" not in str(e.value)


async def test_a_failed_fetch_is_logged_without_the_references_query(caplog: pytest.LogCaptureFixture) -> None:
    def refused(url: str) -> bytes:
        raise urllib.error.HTTPError(url, 403, "Forbidden", {}, None)  # type: ignore[arg-type]

    assert await live._fetching("keyframe", "https://cdn.example/kf?sig=secret", refused) is None
    assert "cdn.example/kf" in caplog.text and "secret" not in caplog.text


def test_a_document_address_http_client_refuses_isnt_repeated() -> None:
    with pytest.raises(OSError, match="can't be used") as e:
        live._get("http://127.0.0.1:1/key frame?sig=secret", timeout=1)  # a space in the path
    assert "secret" not in str(e.value)


def test_several_unreachable_addresses_share_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket

    blackhole = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 9))] * 3  # TEST-NET-1: nothing answers
    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: blackhole)
    started = time.monotonic()
    with live.Deadline(1) as d, pytest.raises(OSError):
        live._connect_within(d, ("stream.example", 9), 30.0, None)
    assert time.monotonic() - started < 2  # not three times the timeout


def test_an_address_urlsplit_refuses_isnt_repeated() -> None:
    with pytest.raises(ValueError) as e:  # a full-width slash in the authority
        live._get("https://user:secret@cdn.example\uff0fkf/x", timeout=1)
    assert "secret" not in str(e.value)


def test_a_redirect_urljoin_refuses_isnt_repeated() -> None:
    req = urllib.request.Request("https://a.example/doc")
    headers = {"Location": "https://user:secret@cdn.example\uff0fkf/x"}
    with pytest.raises(urllib.error.URLError) as e:
        live._Redirects(False).http_error_302(req, None, 302, "Found", headers)
    assert "secret" not in str(e.value)


def test_an_address_family_this_machine_lacks_is_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket

    server = socket.create_server(("127.0.0.1", 0))
    port = server.getsockname()[1]
    no_ipv6 = (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::1", port, 0, 0))
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [no_ipv6, (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))])
    made = socket.socket

    def without_ipv6(family: int = socket.AF_INET, *args: Any, **kwargs: Any) -> socket.socket:
        if family == socket.AF_INET6:
            raise OSError("Address family not supported by protocol")
        return made(family, *args, **kwargs)

    monkeypatch.setattr(socket, "socket", without_ipv6)
    with live.Deadline(5) as d:
        sock = live._connect_within(d, ("stream.example", port), 5.0, None)
    sock.close()
    server.close()


def test_route_search_only_on_port_443(monkeypatch: pytest.MonkeyPatch) -> None:
    # proxy settings as the test says, not the machine's (the environment or the system's own)
    monkeypatch.setattr(urllib.request, "getproxies", dict)
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    assert live._route_search_possible("wss://stream.example/x")
    assert not live._route_search_possible("wss://stream.example:8443/x")
    assert not live._route_search_possible("wss://stream.example:0/x")  # port 0, as in Rust
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"https": "http://proxy.example:3128"})  # through a proxy: never
    assert not live._route_search_possible("wss://stream.example/x")


def test_a_stream_address_with_a_password_isnt_logged(caplog: pytest.LogCaptureFixture) -> None:
    with pytest.raises(ValueError) as e:
        L2Stream(url="ws://user:secret@stream.example:notaport/x")
    assert "secret" not in str(e.value)


def test_an_address_without_its_scheme_isnt_shown() -> None:
    # "user" would be taken for the scheme, the password for the path
    assert live._shown("user:password@stream.example/ws") == "an address that can't be shown"
    assert live._shown("wss://user:pw@stream.example/ws?key=1") == "wss://stream.example/ws"


def test_proxy_settings_both_clients_read_alike() -> None:
    assert live._proxy_setting_usable("http://proxy.example:3128")
    assert live._proxy_setting_usable("http://proxy.example:3128/")
    assert live._proxy_setting_usable("127.0.0.1:3128")
    assert live._proxy_setting_usable("http://user:p%40ss@proxy.example:3128")
    assert live._proxy_setting_usable("http://user:pa%C2%A0ss@proxy.example:3128")  # a no-break space, as Rust takes it
    for bad in (
        "http://proxy.example/path@secondary.example:3128",
        "http:/proxy.example",
        "proxyuser:3128?team@p.example",
        "http://DOMAIN\\user:pw@p.example",
        "p.example/x",
        "https://user:pw@p.example:443",  # urllib would send the password before any TLS
        "ftp://p.example:3128",
        "file://p.example:3128",
        "http://user:pw@",
        "https:proxyuser:password@proxy.example:3128",  # no "//": not a bare address
        "http://proxy.example:notaport",
        "http://user:%FF@proxy.example:3128",  # a password that isn't text
        "http://user:pass@proxy.example%3A0",  # urllib would unescape it into a port
        "http://user%3Aalias:pass@proxy.example:3128",  # Basic authentication can't carry the ':'
        "http://user:@proxy.example:3128",  # urllib would send no password, websockets an empty one
        "http://user@proxy.example:3128",  # a user without a password
        "http://:pass@proxy.example:3128",  # a password without a user
        'http://"proxy.example":3128',  # a quoted host
        "http://user:pa%0Ass@proxy.example:3128",  # a newline in the password
        " https:proxyuser:password@proxy.example:3128",  # nor with a space in front
    ):
        assert not live._proxy_setting_usable(bad), bad


def test_port_0_in_a_stream_address_is_refused() -> None:
    with pytest.raises(ValueError, match="a port from 1 to 65535"):
        L2Stream(url="wss://stream.example:0/x")


def test_port_0_is_refused_wherever_an_address_is_given(tmp_path: Path) -> None:
    from datahose.hyperliquid import sources
    from datahose.hyperliquid.proxy.server import Proxy, ProxyError
    from datahose.hyperliquid.replay import open_replay

    with pytest.raises(ValueError, match="port other than 0"):  # refused as a cache address, before any probe
        sources.cache_url("cache:127.0.0.1:0")
    archive = VECTORS / "archive" / "l4.dharc.zst"
    with pytest.raises(ProxyError, match="a port from 1 to 65535"):
        Proxy(open_replay([archive], speed=0), hyperliquid_ws="wss://example.test:0/ws")


def test_route_search_isnt_done_through_a_socks_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"socks": "socks5://proxy.example:1080"})
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    assert not live._route_search_possible("wss://stream.example/x")


def test_cache_sources_are_checked_before_anything_is_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    from datahose.hyperliquid import sources

    for bad in ("cache:127.0.0.1:0", "cache:user:secret@cache.example:x"):
        with pytest.raises(sources.SourceError, match="isn't a cache address") as e:
            sources.cache_url(bad)
        assert "secret" not in str(e.value)


async def test_a_websocket_proxy_on_port_0_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"https": "http://user:secret@proxy.example:0"})
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    with pytest.raises(live.Stopped, match="can't be used") as e:
        await live.connect_ws("wss://stream.example/x", proxy=True)
    assert "secret" not in str(e.value)


def test_only_the_proxy_websockets_would_pick_is_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    # a broken HTTPS_PROXY behind a working WSS_PROXY, or one NO_PROXY bypasses, stops nothing
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"wss": "http://ok.example:3128", "https": "http://bad.example:0"})
    assert live._ws_proxy_checked("wss://stream.example/x") == "http://ok.example:3128"
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: True)
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"https": "http://bad.example:0"})
    assert live._ws_proxy_checked("wss://cache.example/x") is None
    # a bare address is an http:// proxy, as for /connect: websockets takes only a URL
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"wss": "proxy.example:3128"})
    assert live._ws_proxy_checked("wss://stream.example/x") == "http://proxy.example:3128"
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"wss": "https:user:secret@proxy.example:3128"})
    with pytest.raises(live.Stopped, match="can't be used"):  # no bare address: not sent as plain HTTP
        live._ws_proxy_checked("wss://stream.example/x")


def test_a_socks_proxy_without_python_socks_says_what_to_install(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util

    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"wss": "socks5://proxy.example:1080"})
    monkeypatch.setattr(importlib.util, "find_spec", lambda name: None)
    with pytest.raises(live.Stopped, match="install python-socks"):  # reconnecting won't change it
        live._ws_proxy_checked("wss://stream.example/x")


def test_cache_sources_take_host_and_port_only() -> None:
    from datahose.hyperliquid import sources

    for bad in (
        "cache:127.0.0.1:8766/misspelled",
        "cache:127.0.0.1:8766?token=typo",
        "cache:user@127.0.0.1",
        "cache:127.0.0.1?",
        "cache:127.0.0.1#",
        "cache:@127.0.0.1",
    ):
        with pytest.raises(sources.SourceError, match="isn't a cache address"):
            sources.cache_url(bad)
    assert sources.cache_url("cache:LOCALHOST") == "ws://localhost:8766"


def test_a_connect_address_http_client_refuses_isnt_repeated() -> None:
    with pytest.raises((OSError, ValueError)) as e:  # a space in the host, from a %20 in the password's place
        live.connect_ticket("ws://user:pa ss@127.0.0.1:1/x", "dh_k", ["l2"], None, "bot-1", timeout=1)
    assert "pa ss" not in str(e.value) and "pa%20ss" not in str(e.value)


def test_a_loopback_cache_is_probed_whatever_the_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    from datahose.hyperliquid import sources

    probed: list[str] = []
    monkeypatch.setattr(sources, "_probe", probed.append)
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {"https": "http://proxy.example:3128"})
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    sources.open_source("cache", "l2")  # ws:// on this machine: never through the proxy
    assert probed == ["ws://127.0.0.1:8766"]


def test_a_connect_redirect_is_answered_without_its_target() -> None:
    import http.server
    import threading

    class Moved(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(302)
            self.send_header("Location", "ftp://elsewhere.example/x?sig=secret")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Moved)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.raises(live._ConnectRefused) as refused:
            live.connect_ticket(f"ws://127.0.0.1:{server.server_address[1]}", "dh_k", ["l2"], None, "bot-1")
    finally:
        server.shutdown()
    assert refused.value.status == 302 and "secret" not in str(refused.value)


def test_a_wrong_endpoint_that_cant_be_read_keeps_the_refusal() -> None:
    assert live._stream_address("https://[::1/connect") == "an address that can't be read"


def test_cache_sources_canonical_and_whole() -> None:
    from datahose.hyperliquid import sources

    assert sources.cache_url("cache:127.1:8766") == "ws://127.0.0.1:8766"  # this machine, as in Rust
    for bad in ("cache:localhost:", "cache:localhost:8\n0"):
        with pytest.raises(sources.SourceError):
            sources.cache_url(bad)


async def test_a_broken_proxy_setting_leaves_route_search_to_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    from datahose.hyperliquid import routes

    def broken(url: str, timeout: float) -> str:
        raise live.Stopped("the proxy set in the environment (HTTPS_PROXY, ALL_PROXY) can't be used")

    monkeypatch.setattr(routes, "_fetch_text", broken)
    assert await routes.fetch_ranges(1) == []  # no ranges: the stream connects through DNS


def test_a_cache_host_that_isnt_an_address() -> None:
    from datahose.hyperliquid import sources

    with pytest.raises(sources.SourceError, match="isn't a cache address"):
        sources.cache_url("cache:127.0.0.256:8766")


def test_a_broken_proxy_setting_is_the_samples_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from datahose.hyperliquid import sources

    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))

    def broken(request: Any, timeout: float, deadline: Any = None) -> Any:
        raise live.Stopped("the proxy set in the environment (HTTPS_PROXY, ALL_PROXY) can't be used")

    monkeypatch.setattr(sources, "open_url", broken)
    with pytest.raises(sources.SourceError, match="can't be used"):
        sources.sample_file("l4", "https://example.org/l4.dharc.zst")


def test_an_http_proxy_without_a_port_is_dialled_on_80(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    monkeypatch.setattr(urllib.request.ProxyHandler, "proxy_open", lambda self, req, proxy, type: seen.append(proxy))
    monkeypatch.setattr(live, "proxy_bypass", lambda host: False)
    live._HttpsProxy({"https": "http://proxy.example"}).proxy_open(
        urllib.request.Request("https://x.example/"), "http://proxy.example", "https"
    )
    assert seen == ["http://proxy.example:80"]  # as websockets and Rust (urllib alone would take 443)


def test_websocket_proxy_settings_checked_as_written(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(urllib.request, "proxy_bypass", lambda host: False)
    for bad in ("http://proxy.exa\tmple:3128", "socks5://proxy.example"):  # a tab urlsplit would drop; SOCKS without its port
        monkeypatch.setattr(urllib.request, "getproxies", lambda bad=bad: {"wss": bad})
        with pytest.raises(live.Stopped, match="can't be used"):
            live._ws_proxy_checked("wss://stream.example/x")


def test_no_proxy_ipv6_entries_bypass_the_websocket_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:3128")
    monkeypatch.setenv("NO_PROXY", "[::1]")
    monkeypatch.delenv("no_proxy", raising=False)
    monkeypatch.delenv("https_proxy", raising=False)
    assert live.ws_proxy("wss://[::1]:443/x") is None  # urllib bypasses it, so does the stream
    monkeypatch.setenv("NO_PROXY", "[::1]:443")
    assert live.ws_proxy("wss://[::1]/x") is not None  # no port written: not this entry, as for /connect
    monkeypatch.setenv("NO_PROXY", "stream.example:443")
    assert live.ws_proxy("wss://stream.example/x") is not None  # the same for a name
    assert live.ws_proxy("wss://stream.example:443/x") is None
    monkeypatch.setenv("NO_PROXY", "stream.example:8443")
    assert live.ws_proxy("wss://stream.example:08443/x") is not None  # as written, as for /connect


def test_a_cache_with_its_own_address_isnt_probed(monkeypatch: pytest.MonkeyPatch) -> None:
    from datahose.hyperliquid import sources

    probed: list[str] = []
    monkeypatch.setattr(sources, "_probe", probed.append)
    sources.open_source("cache:cache.example:443", "l2", connect_ip="192.0.2.10")
    assert probed == []  # the stream tries that address first; its DNS answer may not exist


def test_bytes_that_arent_text_are_refused() -> None:
    from datahose.hyperliquid import sources

    assert not live._proxy_setting_usable("http://user:pa\udcffss@proxy.example:3128")  # how Python carries a stray byte
    with pytest.raises(sources.SourceError):
        sources.cache_url("cache:host\udcff.example")


def test_an_access_token_a_header_cant_carry_is_refused_unrepeated() -> None:
    with pytest.raises(ValueError, match="characters an HTTP header can't") as e:
        L2Stream(url="wss://stream.example", token="dh_secret123\n")
    assert "secret123" not in str(e.value)


@pytest.mark.parametrize("case", json.loads((VECTORS / "addresses" / "stream.json").read_text())["cases"], ids=lambda c: c["url"])
def test_stream_address_vectors(case: dict[str, Any]) -> None:
    """Only addresses both clients read and send alike (Rust runs the same vectors)."""
    if case["ok"]:
        live.check_ws_address(case["url"])
        return
    with pytest.raises(ValueError, match="not a WebSocket address both clients take") as e:
        L2Stream(url=case["url"], insecure_plain=True)  # first: before the plain-text rule could show the host
    assert "secret" not in str(e.value)


@pytest.mark.parametrize("case", json.loads((VECTORS / "addresses" / "connect_ip.json").read_text())["cases"], ids=lambda c: c["value"])
def test_connect_ip_vectors(case: dict[str, Any]) -> None:
    """The address dialled, or a refusal that doesn't repeat it (Rust runs the same vectors)."""
    if case["ip"] is not None:
        assert L2Stream(connect_ip=case["value"]).connect_ip == case["ip"]
        return
    with pytest.raises(ValueError, match="connect_ip is an IP address") as e:
        L2Stream(connect_ip=case["value"])
    assert "secret" not in str(e.value)


def test_stream_addresses_tickets_and_subscriptions_checked() -> None:
    with pytest.raises(ValueError, match="no user or password") as e:
        L2Stream(url="wss://user:secret@stream.example")
    assert "secret" not in str(e.value)
    with pytest.raises(ValueError, match="longer than"):
        L2Stream(url="wss://stream.example", coins=[f"{i}{'x' * 2000}" for i in range(10)])
    # measured as sent: a base path beyond ASCII grows when percent-encoded (6,000 bytes as written, 18,000 as sent)
    assert subscribe_url(f"wss://stream.example/{'é' * 2000}", ["l2"], None)
    with pytest.raises(ValueError, match="longer than"):
        subscribe_url(f"wss://stream.example/{'é' * 3000}", ["l2"], None)
    # room for what resuming adds (&from=<block>)
    near = live.MAX_URL - len("/subscribe?streams=l2") - len("&from=18446744073709551615")
    assert subscribe_url(f"wss://stream.example/{'x' * (near - 1)}", ["l2"], None)
    with pytest.raises(ValueError, match="longer than"):
        subscribe_url(f"wss://stream.example/{'x' * near}", ["l2"], None)
    with pytest.raises(ValueError, match="not a WebSocket address"):  # a setting retrying won't change
        L2Stream(url="https://stream.example")
    # a combination that doesn't fit leaves the stream as it was
    alone = L2Stream(url=f"wss://stream.example/{'x' * (near - 1)}")
    before = alone.url, alone._streams
    with pytest.raises(ValueError, match="longer than"):
        alone._combine(PMStream(url="wss://stream.example"))
    assert (alone.url, alone._streams) == before
    assert not live._header_text("ticket\n") and live._header_text("ticket-1")


def test_the_steady_clock_ignores_setting_the_machines_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stream.steady() (the proxy's stall rule, spec/proxy.md section 4): live, the clock set an hour
    ahead while it runs moves clock() but not steady()."""
    s = L2Stream(url="ws://localhost:1")
    before, steady = time.time(), s.steady()
    assert abs(steady - before) < 5
    monkeypatch.setattr(time, "time", lambda: before + 3600)
    assert s.clock() >= before + 3600
    assert steady <= s.steady() < steady + 5
