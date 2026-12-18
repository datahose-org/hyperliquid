"""The cache process (spec/cache.md): its window and documents, then a fake upstream, the cache and
real clients through it."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import ssl
import time
import types
import urllib.error
import urllib.request
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from helpers import (
    L4_DOC,
    L4_FRAMES,
    L4_STREAM,
    PM_DOC,
    PM_FRAMES,
    PM_HEAD,
    PM_STREAM,
    VECTORS,
    Snapshots,
    as_json,
    combined_server,
    frag,
    l4_streamer,
    msg,
    pm_streamer,
    ref_msg,
    streamer,
    whole,
)
from test_cli import run
from test_tls import cert  # noqa: F401  (a fixture)
from websockets.asyncio.client import connect
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed, InvalidStatus

from datahose.hyperliquid import __version__, sources, tls
from datahose.hyperliquid.cache import Cache, Relay
from datahose.hyperliquid.cache import server as cache_server
from datahose.hyperliquid.cache.relay import Session, cut_message, limit_snapshot
from datahose.hyperliquid.cli import cache as cache_cmd
from datahose.hyperliquid.core import Block, SnapshotRef
from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_SNAPSHOT
from datahose.hyperliquid.core.posmap import decode_frame
from datahose.hyperliquid.core.posstate import PMBlock
from datahose.hyperliquid.live import MAX_COINS, MAX_URL, ClientTooOld, L2Stream, L4Stream, PMStream, RequestRefused, subscribe_url
from datahose.hyperliquid.stream import Combined

BTC = whole([("100", "1", 1)], [("101", "2", 1)])


@asynccontextmanager
async def cached(handler: Any, port: int = 0, **kw: Any) -> AsyncIterator[tuple[Cache, str]]:
    """A fake upstream served by ``handler`` and a cache process reading it; gives the cache and its address."""
    async with serve(handler, "localhost", 0) as upstream:
        url = f"ws://localhost:{upstream.sockets[0].getsockname()[1]}"
        cache = Cache([L2Stream(url=url, route_search=False, **kw)])
        run_task = asyncio.create_task(cache.run())
        try:
            async with cache.serve(port=port) as bound:
                yield cache, f"ws://127.0.0.1:{bound}"
        finally:
            run_task.cancel()


async def first_blocks(url: str, n: int, **kw: Any) -> tuple[L2Stream, list[int]]:
    """Read ``n`` blocks from ``url`` with a client."""
    client = L2Stream(url=url, route_search=False, **kw)
    blocks = client.blocks()
    try:
        got = [(await asyncio.wait_for(anext(blocks), 10)).block for _ in range(n)]
    finally:
        await blocks.aclose()
    return client, got


async def until(cond: Callable[[], bool], seconds: float = 5.0) -> None:
    for _ in range(int(seconds / 0.02)):
        if cond():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("gave up waiting")


# -- the window and the documents, without a network


def relay(**kw: Any) -> Relay:
    return Relay(L2Stream(url="ws://127.0.0.1:1", route_search=False), **kw)


def session(
    coins: frozenset[str] | None = None, host: str = "127.0.0.1:8766", secure: bool = False
) -> tuple[Session, list[tuple[int, str]]]:
    closed: list[tuple[int, str]] = []
    return Session(host, secure, coins, lambda code, reason: closed.append((code, reason))), closed


def drain(s: Session) -> list[Any]:
    out = []
    while not s.queue.empty():
        out.append(s.queue.get_nowait())
    return out


def kinds(items: list[Any]) -> list[tuple[str, int]]:
    """(type, block) of each message."""
    return [(m["type"], m["block"]) for m in map(as_json, items)]


def feed(r: Relay, *blocks: int) -> None:
    for b in blocks:
        r.message(envelope(msg(TYPE_L2, b, {"BTC": BTC})), 0.0)


def doc(r: Relay, block: int) -> None:
    r._add(SnapshotRef(block, "1970-01-01T00:00:01.5", 1000, "https://upstream/x"), b"{}")


def test_only_its_own_references_are_fetched(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reference of another stream (or without one) is never served as this relay's."""
    r = relay()
    fetched: list[int] = []
    monkeypatch.setattr(r, "_reference", lambda ref: fetched.append(ref.block))
    r.message(envelope(ref_msg(10, stream="other")), 0.0)
    r.message(envelope(json.dumps({**json.loads(ref_msg(11)), "stream": None})), 0.0)
    r.message(envelope(ref_msg(12)), 0.0)
    assert fetched == [12]


def test_another_streams_message_never_takes_a_block() -> None:
    """A frame of another ``type`` (an empty one, none, or ``posmap``) never takes an L2 relay's
    block, nor an L2 frame a PositionMap relay's."""
    r = relay()
    feed(r, 10)
    for t in (b'"type":"posmap",', b'"type":"",', b""):
        r.message(envelope(b'{%s"block":11}\n' % t), 0.0)
    feed(r, 11)
    assert [(b, as_json(m)["type"]) for b, m in r.messages] == [(10, "l2"), (11, "l2")]
    pm = Relay(PMStream(url="ws://127.0.0.1:1", route_search=False))
    pm.message(envelope(msg(TYPE_L2, 11, {})), 0.0)
    pm.message(envelope(b'{"type":"posmap","v":2,"block":11,"time":"t","sent":1}\n'), 0.0)
    assert [(b, isinstance(m, bytes)) for b, m in pm.messages] == [(11, True)]


def test_an_empty_cache_refuses_a_missing_streams() -> None:
    assert Cache([])._check_streams("") == "this cache process serves no stream"


def test_window_ignores_repeats_and_restarts_after_a_gap() -> None:
    r = relay()
    feed(r, 5, 6, 6, 5, 7)
    assert [b for b, _ in r.messages] == [5, 6, 7]
    feed(r, 10)  # upstream skipped blocks: nothing before it can be joined across
    assert [b for b, _ in r.messages] == [10]


def test_window_is_bounded() -> None:
    r = relay(window=3)
    feed(r, 1, 2, 3, 4, 5)
    assert [b for b, _ in r.messages] == [3, 4, 5]


def test_join_gets_the_window_from_the_document_on_then_a_reference_to_the_cache() -> None:
    r = relay()
    feed(r, 8, 9, 10, 11, 12)
    doc(r, 10)
    s, _ = session(host="cache.example:9000", secure=True)
    r.attach(s, None)
    items = drain(s)
    assert kinds(items) == [("l2", 10), ("l2", 11), ("l2", 12), ("snapshot_ref", 10)]
    ref = as_json(items[-1])
    assert ref == {
        "type": "snapshot_ref",
        "stream": "l2",
        "block": 10,
        "time": "1970-01-01T00:00:01.5",
        "sent": 1000,
        "url": "https://cache.example:9000/documents/l2/10",
    }
    assert s.ready
    feed(r, 13)
    assert kinds(drain(s)) == [("l2", 13)]  # then live


def test_without_a_usable_document_a_program_gets_the_stream_and_the_reference_later() -> None:
    """It is never left silent, which would look like a dead connection (spec/cache.md section 3)."""
    r = relay()
    s, _ = session()
    r.attach(s, None)
    assert drain(s) == []  # no window yet
    feed(r, 20, 21)
    assert kinds(drain(s)) == [("l2", 20), ("l2", 21)]
    doc(r, 5)  # older than the window: a client that buffers from 20 can't use it
    assert drain(s) == []
    doc(r, 20)
    assert kinds(drain(s)) == [("snapshot_ref", 20)]


def test_the_newest_usable_document_is_chosen() -> None:
    r = relay()
    feed(r, 1, 2, 3, 4, 5, 6)
    doc(r, 2)
    doc(r, 4)
    s, _ = session()
    r.attach(s, None)
    assert kinds(drain(s))[-1] == ("snapshot_ref", 4)


def test_a_document_after_the_window_is_not_usable() -> None:
    r = relay()
    feed(r, 1, 2, 3)
    doc(r, 9)  # the block of a reference that arrived before its messages
    s, _ = session()
    r.attach(s, None)
    assert kinds(drain(s)) == [("l2", 1), ("l2", 2), ("l2", 3)]  # the window, no reference


def test_resume_inside_and_outside_the_window() -> None:
    r = relay()
    feed(r, 5, 6, 7, 8)
    doc(r, 6)
    s, _ = session()
    r.attach(s, 6)
    assert kinds(drain(s)) == [("l2", 7), ("l2", 8)] and s.ready  # no document needed
    s2, _ = session()
    r.attach(s2, 8)
    assert drain(s2) == [] and s2.ready  # up to date
    s3, _ = session()
    r.attach(s3, 2)  # older than the window: starts like a new program, the gap tells it to resync
    assert kinds(drain(s3)) == [("l2", 6), ("l2", 7), ("l2", 8), ("snapshot_ref", 6)]
    s4, _ = session()
    r.attach(s4, 40)  # ahead of the window (the program came from another cache process): it waits for block 41
    assert drain(s4) == [] and s4.ready
    feed(r, 9)
    assert kinds(drain(s4)) == [("l2", 9)]  # ignored by the program, as rule 4 says


def test_programs_in_sync_get_a_reference_to_each_new_document() -> None:
    r = relay()
    feed(r, 1, 2, 3)
    doc(r, 2)
    s, _ = session()
    r.attach(s, None)
    drain(s)
    feed(r, 4)
    doc(r, 3)
    assert kinds(drain(s)) == [("l2", 4), ("snapshot_ref", 3)]


def test_documents_stay_five_minutes_and_the_newest_stays() -> None:
    r = relay(keep_docs_s=0.0)
    feed(r, 1, 2, 3, 4)
    doc(r, 1)
    doc(r, 2)
    assert set(r.docs) == {2}  # keep_docs_s over: only the newest is left
    r2 = relay()
    feed(r2, 1, 2, 3)
    doc(r2, 1)
    doc(r2, 2)
    assert set(r2.docs) == {1, 2}


def test_a_known_document_is_not_replaced() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 1)
    first = r.docs[1]
    r._add(SnapshotRef(1, "t", 5, "u"), b"other")
    assert r.docs[1] is first


def test_notices_reach_everybody_once_and_new_programs() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 1)
    s, _ = session()
    r.attach(s, None)
    drain(s)
    note = json.dumps({"type": "notice", "id": "n1", "level": "info", "text": "hello", "sent": 1})
    r.message(envelope(note), 0.0)
    r.message(envelope(note), 0.0)  # resent upstream
    assert drain(s) == [note]
    s2, _ = session()
    r.attach(s2, None)
    assert drain(s2)[0] == note


def test_stream_status_reaches_everybody_and_new_programs_while_delayed() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 1)
    s, _ = session()
    r.attach(s, None)
    drain(s)
    late = json.dumps({"type": "stream_status", "stream": "l2", "state": "delayed", "delayedS": 5, "sent": 1})
    r.message(envelope(late), 0.0)
    assert drain(s) == [late]
    s2, _ = session()
    r.attach(s2, None)
    assert drain(s2)[0] == late  # a program connecting during the delay is told
    back = json.dumps({"type": "stream_status", "stream": "l2", "state": "recovered", "delayedS": 40, "sent": 2})
    r.message(envelope(back), 0.0)
    assert drain(s) == [back]
    s3, _ = session()
    r.attach(s3, None)
    got = drain(s3)
    assert got and back not in got and late not in got
    r.message(envelope(late), 0.0)
    r.connected(0.0)  # a new upstream connection: the delay is announced again there if it is still on
    s4, _ = session()
    r.attach(s4, None)
    got = drain(s4)
    assert got and late not in got


def test_a_program_that_cannot_keep_up_is_closed() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 1)
    s, closed = session()
    r.attach(s, None)
    for b in range(3, 3 + 5_001):
        feed(r, b)
    assert closed and closed[0][0] == 4008


def test_a_stopped_upstream_closes_programs_and_turns_new_ones_away() -> None:
    r = relay()
    s, closed = session()
    r.attach(s, None)
    r.stop("the server refused")
    assert closed == [(1013, "the l2 stream has ended upstream: the server refused")]
    s2, closed2 = session()
    r.attach(s2, None)
    assert closed2[0][0] == 1013


def test_cut_l2_keeps_only_the_programs_markets() -> None:
    m: bytes = msg(TYPE_L2, 5, {"BTC": BTC, "ETH": BTC, "SOL": BTC})
    assert set(as_json(cut_message("l2", m, frozenset({"BTC", "SOL"})))["coins"]) == {"BTC", "SOL"}
    assert cut_message("l2", m, frozenset({"BTC", "ETH", "SOL", "XRP"})) is m  # nothing to cut: as it came
    empty = msg(TYPE_L2, 6, {})
    assert cut_message("l2", empty, frozenset({"BTC"})) is empty
    other = cut_message("l2", m, frozenset({"ETH"}))
    assert isinstance(other, bytes) and other.split(b"\n", 1)[0] == m.split(b"\n", 1)[0]  # the header line as it came
    assert as_json(other) == {**as_json(m), "coins": {"ETH": BTC}}
    text = json.dumps({"type": "l2", "block": 5, "time": "", "sent": 1, "coins": {"BTC": BTC, "ETH": BTC}})
    assert cut_message("l2", text, frozenset({"ETH"})) is text  # no block message: as it came


def test_every_message_of_a_join_is_cut_itself() -> None:
    r = relay()
    for b in (1, 2, 3):
        r.message(envelope(msg(TYPE_L2, b, {"BTC": frag([(str(b), "1", 1)]), "ETH": BTC})), 0.0)
    doc(r, 1)
    s, _ = session(frozenset({"BTC"}))
    r.attach(s, None)
    items = drain(s)
    assert [(m["block"], m["coins"]["BTC"]["b"][0][0]) for m in map(as_json, items[:-1])] == [(1, "1"), (2, "2"), (3, "3")]
    assert all(set(m["coins"]) == {"BTC"} for m in map(as_json, items[:-1]))
    s2, _ = session(frozenset({"BTC"}))
    r.attach(s2, 1)
    assert [m["block"] for m in map(as_json, drain(s2))] == [2, 3]


def test_a_cut_is_made_once_per_set_of_markets() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 1)
    a, _ = session(frozenset({"BTC"}))
    b, _ = session(frozenset({"BTC"}))
    r.attach(a, None)
    r.attach(b, None)
    drain(a), drain(b)
    r.message(envelope(msg(TYPE_L2, 3, {"BTC": BTC, "ETH": BTC})), 0.0)
    got = drain(a), drain(b)
    assert got[0] == got[1] and set(as_json(got[0][0])["coins"]) == {"BTC"}


def test_a_program_without_coins_gets_the_markets_served() -> None:
    """Whatever upstream sends beyond them: the documents hold only those markets."""
    r = Relay(L2Stream(url="ws://127.0.0.1:1", route_search=False, coins=["BTC"]))
    feed(r, 1)
    r._add(SnapshotRef(1, "1970-01-01T00:00:01.5", 1000, "https://upstream/x"), msg(TYPE_SNAPSHOT, 1, {"BTC": BTC, "ETH": BTC}))
    s, _ = session()
    r.attach(s, None)
    drain(s)
    r.message(envelope(msg(TYPE_L2, 2, {"BTC": BTC, "ETH": BTC})), 0.0)
    assert set(as_json(drain(s)[0])["coins"]) == {"BTC"}


# -- a fake upstream, the cache, and clients


async def test_a_client_joins_through_the_cache(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (_, url):
        await asyncio.sleep(0.3)  # the cache has its document
        client, got = await first_blocks(url, 4)
    assert got[0] >= 10 and got == list(range(got[0], got[0] + 4))
    assert client.books["BTC"].best(0) == ("100", "1", 1) and client.state.mismatches == 0


async def test_a_program_that_connects_first_waits_for_the_document(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (_, url):
        _, got = await first_blocks(url, 3)  # no pause: it connects while the cache is still loading
    assert got == list(range(got[0], got[0] + 3))


async def test_two_programs_get_the_same_stream(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (_, url):
        await asyncio.sleep(0.3)
        (a, got_a), (b, got_b) = await asyncio.gather(first_blocks(url, 5), first_blocks(url, 5))
    assert got_a == list(range(got_a[0], got_a[0] + 5)) and got_b == list(range(got_b[0], got_b[0] + 5))
    assert a.books["BTC"].best(0) == b.books["BTC"].best(0)


async def raw_blocks(url: str, n: int) -> list[Any]:
    async with connect(url, close_timeout=0.1) as ws:  # it stops reading: don't wait for the server's close
        out = []
        for _ in range(n):
            out.append(as_json(await asyncio.wait_for(ws.recv(), 5)))
        return out


async def test_resume_with_from_continues_after_that_block(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (_, url):
        await asyncio.sleep(0.5)
        first = await raw_blocks(f"{url}/subscribe?streams=l2", 3)
        b = first[0]["block"] if first[0]["type"] == "l2" else first[1]["block"]
        again = await raw_blocks(f"{url}/subscribe?streams=l2&from={b}", 2)
    assert [m["block"] for m in again] == [b + 1, b + 2]


async def test_a_resume_longer_than_the_queue_is_sent_in_full() -> None:
    # the window is sent at once, before the program can read: its queue holds it, and QUEUE more
    from datahose.hyperliquid.cache.relay import QUEUE

    n = QUEUE + 1000
    cache = Cache([L2Stream(url="ws://127.0.0.1:1", route_search=False)], window=n)
    feed(cache.relays["l2"], *range(1, n + 1))
    async with cache.serve(port=0) as bound, connect(f"ws://127.0.0.1:{bound}/subscribe?streams=l2&from=0", max_size=None) as ws:
        got = [as_json(await asyncio.wait_for(ws.recv(), 5))["block"] for _ in range(n)]
    assert got == list(range(1, n + 1))


async def test_debug_log_hides_a_browsers_token(caplog: pytest.LogCaptureFixture) -> None:
    # a browser sends its token in the address (spec/l2.md section 1); the request line is logged
    caplog.set_level(logging.DEBUG)
    cache = Cache([L2Stream(url="ws://127.0.0.1:1", route_search=False)])
    feed(cache.relays["l2"], 1)
    for name in ("token", "%74oken"):  # the cache reads both as token
        async with cache.serve(port=0) as bound, connect(f"ws://127.0.0.1:{bound}/subscribe?streams=l2&{name}=secret456&from=0") as ws:
            await asyncio.wait_for(ws.recv(), 5)
    async with cache.serve(port=0) as bound:  # the request line in absolute form (RFC 9112 section 3.2)
        r, w = await asyncio.open_connection("127.0.0.1", bound)
        w.write(f"GET http://127.0.0.1:{bound}/subscribe?streams=l2&token=secret456&from=0 HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        await asyncio.wait_for(r.read(100), 5)
        w.close()
    ours = "\n".join(r.getMessage() for r in caplog.records if r.name == "datahose.hyperliquid.websockets")  # not the test's client
    assert ours.count("/subscribe?[query hidden]") == 3 and "secret456" not in ours


async def test_documents_are_served(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (cache, url):
        await asyncio.sleep(0.3)
        http = url.replace("ws://", "http://")

        def get(path: str, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
            try:
                with urllib.request.urlopen(urllib.request.Request(http + path, headers=headers or {}), timeout=5) as r:
                    return r.status, dict(r.headers), r.read()
            except urllib.error.HTTPError as e:
                return e.code, dict(e.headers), e.read()

        status, headers, body = await asyncio.to_thread(get, "/documents/l2/10")
        assert status == 200 and "Content-Encoding" not in headers and body == cache.relays["l2"].docs[10].body
        assert (await asyncio.to_thread(get, "/documents/l2/99"))[0] == 404
        assert (await asyncio.to_thread(get, "/documents/l9/10"))[0] == 404
        assert (await asyncio.to_thread(get, "/nothing"))[0] == 404
        assert (await asyncio.to_thread(get, "/"))[0] == 200


async def test_each_program_gets_only_its_markets(snapshots: Snapshots) -> None:
    two = {"BTC": BTC, "ETH": BTC}  # the same book: the blocks below send its levels again, with its checksum
    snapshots.add(10, msg(TYPE_SNAPSHOT, 10, two))
    seen: list[set[str]] = []

    async def upstream(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, f"{snapshots.base}/10.bin"))
        with contextlib.suppress(ConnectionClosed):
            block = 12
            while True:
                await ws.send(msg(TYPE_L2, block, {"BTC": BTC, "ETH": BTC}))
                block += 1
                await asyncio.sleep(0.02)

    async with cached(upstream) as (_, url):
        await asyncio.sleep(0.3)
        eth_only = L2Stream(url=url, route_search=False, coins=["ETH"])
        blocks = eth_only.blocks()
        for _ in range(3):
            await asyncio.wait_for(anext(blocks), 5)
        await blocks.aclose()
        seen.append(set(eth_only.books))
        async with connect(f"{url}/subscribe?streams=l2&coins=ETH", close_timeout=0.1) as ws:
            for _ in range(8):
                m = as_json(await asyncio.wait_for(ws.recv(), 5))
                if m["type"] == "l2":
                    assert set(m["coins"]) <= {"ETH"}
    assert seen == [{"ETH"}]


async def test_refused_requests(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (_, url):
        for path, says in [
            ("/subscribe?channel=l2", "channel was replaced by streams"),
            ("/subscribe?streams=l2&channel=l2", "channel was replaced by streams"),
            ("/subscribe", "streams is missing"),
            ("/subscribe?streams=l9", "doesn't serve l9"),
            ("/subscribe?streams=l2&from=abc", "from must be a block number"),
            ("/subscribe?streams=l2,posmap", "doesn't serve posmap"),
            ("/subscribe?streams=posmap", "doesn't serve posmap"),
            ("/subscribe?streams=l2,l2", "can be one stream, or l2,posmap or l4,posmap"),
            ("/subscribe?streams=posmap,posmap", "can be one stream"),
            ("/subscribe?streams=l2,l4", "can be one stream"),
            ("/subscribe?streams=l2&coins=" + ",".join(f"C{i}" for i in range(1001)), "at most 1000 markets"),
        ]:
            with pytest.raises(InvalidStatus) as e:
                async with connect(url + path):
                    pass
            assert e.value.response.status_code == 400 and says in (e.value.response.body or b"").decode()
        names_that_dont_exist = await raw_blocks(f"{url}/subscribe?streams=l2&coins=NOPE", 1)  # accepted, as upstream does
        assert names_that_dont_exist
        # a request line beyond websockets' default 8 KiB, within what a client sends (live.MAX_URL)
        many = subscribe_url(url, ["l2"], [f"xyz:NM{i:04}" for i in range(MAX_COINS)])
        assert 8192 < len(many) - len(url) < MAX_URL
        assert await raw_blocks(many, 1)


async def test_only_acks_are_understood(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (_, url), connect(f"{url}/subscribe?streams=l2") as ws:
        await ws.send("hello")
        with pytest.raises(ConnectionClosed) as e:
            for _ in range(200):
                await asyncio.wait_for(ws.recv(), 5)
        assert e.value.rcvd is not None and e.value.rcvd.code == 1008


def test_the_first_ack_deadline_starts_at_the_first_block() -> None:
    """Before a block message a program has nothing to ack: a notice or a delay doesn't start it."""
    s, _ = session()
    s.put(json.dumps({"type": "stream_status", "stream": "l2", "state": "delayed", "delayedS": 6, "sent": 1}))
    assert s.first_block is None
    s.put(msg(TYPE_L2, 1, {}), block=True)
    assert s.first_block is not None


@pytest.mark.parametrize(
    ("main", "pm", "acked", "pm_first", "closed"),
    [
        ([], [100], None, -100.0, "no ack within 60 seconds of the first block"),  # only PositionMap flows
        ([10], [100], 50, None, "acks are too far behind the stream"),  # PositionMap ahead
        ([100], [10], 50, None, "acks are too far behind the stream"),  # the main stream ahead
        ([10], [100], 95, None, None),
        ([], [100], None, -1.0, None),  # still within 60 seconds
    ],
)
async def test_a_connection_with_two_streams_is_watched_on_both(
    main: list[int], pm: list[int], acked: int | None, pm_first: float | None, closed: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Acks are measured against the stream that is ahead, and the first-ack deadline starts at
    the first block of either (spec/posmap.md section 1)."""
    monkeypatch.setattr(cache_server, "MAX_BEHIND", 30)
    monkeypatch.setattr(cache_server, "CHECK_EVERY_S", 0.01)
    s, got = session()
    rider, _ = session()
    s.acked = acked
    rider.first_block = None if pm_first is None else time.monotonic() + pm_first
    relays = [types.SimpleNamespace(messages=[(b, "") for b in blocks]) for blocks in (main, pm)]
    watcher = asyncio.create_task(cache_server._watch([(relays[0], s), (relays[1], rider)], s))  # type: ignore[list-item]
    await asyncio.sleep(0.05)
    watcher.cancel()
    assert [reason for _, reason in got[:1]] == ([] if closed is None else [closed])


async def test_a_program_that_never_acks_is_closed(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cache_server, "FIRST_ACK_S", 0.2)
    monkeypatch.setattr(cache_server, "CHECK_EVERY_S", 0.05)
    async with cached(streamer(snapshots)) as (_, url), connect(f"{url}/subscribe?streams=l2") as ws:
        with pytest.raises(ConnectionClosed) as e:
            for _ in range(500):
                await asyncio.wait_for(ws.recv(), 5)
        assert e.value.rcvd is not None and e.value.rcvd.code == 4008


async def test_a_program_whose_acks_fall_behind_is_closed(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cache_server, "MAX_BEHIND", 5)
    monkeypatch.setattr(cache_server, "CHECK_EVERY_S", 0.05)
    async with cached(streamer(snapshots)) as (_, url), connect(f"{url}/subscribe?streams=l2") as ws:
        await ws.send("ack 1")  # acked once, then never again
        with pytest.raises(ConnectionClosed) as e:
            for _ in range(500):
                await asyncio.wait_for(ws.recv(), 5)
        assert e.value.rcvd is not None and e.value.rcvd.code == 4008


async def test_a_program_too_old_for_the_cache_is_told_to_update(
    snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(cache_server, "MIN_PROGRAM_VERSION", (999, 0, 0))
    async with cached(streamer(snapshots)) as (_, url):
        client = L2Stream(url=url, route_search=False)
        with caplog.at_level(logging.ERROR, "datahose.hyperliquid.live"), pytest.raises(ClientTooOld, match="please update it"):
            await asyncio.wait_for(anext(client.blocks()), 5)
        assert "999.0.0" in caplog.text or "update" in caplog.text
        async with connect(
            f"{url}/subscribe?streams=l2", user_agent_header="my-own-client/1.0", close_timeout=0.1
        ) as ws:  # names no version: let in
            assert await asyncio.wait_for(ws.recv(), 5)


def test_versions_that_fit() -> None:
    assert cache_server._too_old(f"datahose-hyperliquid/{__version__}") is None
    assert cache_server._too_old(None) is None
    assert cache_server._too_old("curl/8") is None
    assert cache_server._too_old("datahose-hyperliquid/1.0.0 (rust)") is None
    why = cache_server._too_old("datahose-hyperliquid/0.9.3 (python)") or ""
    assert why.startswith("update datahose-hyperliquid to 1.0.0 or newer: 0.9.3"), why
    assert tuple(int(p) for p in __version__.split(".")) >= cache_server.MIN_PROGRAM_VERSION  # this version is never turned away


async def test_upstream_ending_for_good_closes_programs(snapshots: Snapshots) -> None:
    async def upstream(ws: ServerConnection) -> None:
        await ws.close(4010, "too old")

    async with cached(upstream) as (cache, url):
        await until(lambda: cache.relays["l2"].stopped is not None)
        assert "no longer read the stream" in (cache.relays["l2"].stopped or "")
        async with connect(f"{url}/subscribe?streams=l2") as ws:
            with pytest.raises(ConnectionClosed) as e:
                await asyncio.wait_for(ws.recv(), 5)
            assert e.value.rcvd is not None and e.value.rcvd.code == 1013


async def test_an_upstream_gap_goes_through_and_the_next_document_heals_it(snapshots: Snapshots) -> None:
    snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": BTC}))
    snapshots.add(21, msg(TYPE_SNAPSHOT, 21, {"BTC": frag([("200", "3", 1)], [("201", "4", 1)])}))

    async def upstream(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, f"{snapshots.base}/10.bin"))
        with contextlib.suppress(ConnectionClosed):
            for b in (12, 13, 14, 15):
                await ws.send(msg(TYPE_L2, b, {}))
                await asyncio.sleep(0.05)
            await asyncio.sleep(1.0)  # a program joins now and sees blocks up to 15
            for b in (20, 21):  # blocks 16-19 are lost upstream
                await ws.send(msg(TYPE_L2, b, {}))
            await ws.send(ref_msg(21, f"{snapshots.base}/21.bin"))
            block = 22
            while True:
                await ws.send(msg(TYPE_L2, block, {}))
                block += 1
                await asyncio.sleep(0.02)

    async with cached(upstream) as (cache, url):
        await asyncio.sleep(0.4)
        client = L2Stream(url=url, route_search=False)
        blocks = client.blocks()
        got = [(await asyncio.wait_for(anext(blocks), 10)).block for _ in range(12)]
        await blocks.aclose()
        assert cache.relays["l2"].messages[0][0] == 20  # the window started again at the gap
    assert got[:3] == [10, 11, 12] and got[-1] > 21
    assert client.state.gaps == 1 and client.state.missed == 6  # blocks 16..21, counted as against upstream
    assert client.books["BTC"].best(0) == ("200", "3", 1)  # it went through the gap and healed


async def test_a_client_survives_the_cache_restarting(snapshots: Snapshots) -> None:
    async with serve(streamer(snapshots), "localhost", 0) as upstream:
        up = f"ws://localhost:{upstream.sockets[0].getsockname()[1]}"
        first = Cache([L2Stream(url=up, route_search=False)])
        task = asyncio.create_task(first.run())
        async with first.serve(port=0) as port:
            await asyncio.sleep(0.3)
            client = L2Stream(url=f"ws://127.0.0.1:{port}", route_search=False)
            blocks = client.blocks()
            before = [(await asyncio.wait_for(anext(blocks), 10)).block for _ in range(3)]
        task.cancel()  # the cache process stops: the client's connection closes
        second = Cache([L2Stream(url=up, route_search=False)])
        task2 = asyncio.create_task(second.run())
        after: list[int] = []
        try:
            async with second.serve(port=port):
                while len(after) < 3:  # blocks that were still on their way don't count: it must have reconnected
                    block = (await asyncio.wait_for(anext(blocks), 15)).block
                    if client.reconnects >= 1:
                        after.append(block)
        finally:
            task2.cancel()
            await blocks.aclose()
    assert after[-1] > before[-1] and client.reconnects >= 1 and client.books["BTC"].best(0) == ("100", "1", 1)


async def test_wss_with_the_users_own_trust(snapshots: Snapshots, cert: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: F811
    async with serve(streamer(snapshots), "localhost", 0) as upstream:
        up = f"ws://localhost:{upstream.sockets[0].getsockname()[1]}"
        cache = Cache([L2Stream(url=up, route_search=False)])
        task = asyncio.create_task(cache.run())
        try:
            async with cache.serve("0.0.0.0", 0, tls.server_context(*cert)) as port:
                await asyncio.sleep(0.3)
                monkeypatch.setenv("SSL_CERT_FILE", str(cert[0]))  # the user's trust: we only use the system's
                client, got = await first_blocks(f"wss://localhost:{port}", 3)
                assert client.books["BTC"].best(0) == ("100", "1", 1) and got == list(range(got[0], got[0] + 3))
                assert ssl.create_default_context().verify_mode == ssl.CERT_REQUIRED
        finally:
            task.cancel()


async def test_the_cache_refuses_to_serve_plain_off_this_machine(snapshots: Snapshots) -> None:
    cache = Cache([L2Stream(url="ws://127.0.0.1:1", route_search=False)])
    with pytest.raises(tls.PlainRefused, match="can't serve unencrypted"):
        async with cache.serve("0.0.0.0", 0):
            pass


def test_a_second_stream_on_the_connection_sends_no_notices() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 1)
    notice = json.dumps({"type": "notice", "id": "n1", "level": "info", "text": "hi", "sent": 1})
    late = json.dumps({"type": "stream_status", "stream": "l2", "state": "delayed", "delayedS": 5, "sent": 1})
    r.message(envelope(notice), 0.0)
    r.message(envelope(late), 0.0)
    r.message(envelope(late.replace('"l2"', '"posmap"')), 0.0)  # upstream carries one stream: another's is dropped
    first, _ = session()
    second, _ = session()
    second.second = True
    r.attach(first, None)
    r.attach(second, None)
    got = [as_json(m) for m in drain(second)]
    assert [m["type"] for m in got] == ["stream_status", "l2", "l2", "snapshot_ref"]
    assert got[0]["stream"] == "l2" and got[-1]["stream"] == "l2"  # every status and reference names its stream
    assert [as_json(m)["type"] for m in drain(first)] == ["notice", "stream_status", "l2", "l2", "snapshot_ref"]
    r.message(envelope(notice.replace("n1", "n2")), 0.0)
    assert drain(second) == [] and len(drain(first)) == 1


def test_one_stream_twice_is_refused() -> None:
    with pytest.raises(ValueError, match="the l2 stream twice"):
        Cache([L2Stream(url="ws://127.0.0.1:1", route_search=False), L2Stream(url="ws://127.0.0.1:2", route_search=False)])
    l2, pm = L2Stream(url="ws://127.0.0.1:1", route_search=False), PMStream(url="ws://127.0.0.1:1", route_search=False)
    alone = PMStream(url="ws://127.0.0.1:2", route_search=False)
    with pytest.raises(ValueError, match="the posmap stream twice"):
        Cache([alone, Combined(l2, pm)])
    assert alone.taps == l2.taps == pm.taps == []  # refused before any relay tapped them


async def test_two_streams_documents_of_one_block_stay_apart() -> None:
    """On one connection both streams may reference the same block: each relay keeps its own document."""
    l2, pm = L2Stream(url="ws://127.0.0.1:1", route_search=False), PMStream(url="ws://127.0.0.1:1", route_search=False)
    cache = Cache([Combined(l2, pm)])
    n = PM_HEAD["block"]
    l2_doc = msg(TYPE_SNAPSHOT, n, {"BTC": frag([], [])})
    ref = SnapshotRef(n, "1970-01-01T00:00:01", 1, "https://x/doc")
    relays = cache.relays.values()

    def settled(name: str) -> Callable[[], bool]:
        return lambda: n in cache.relays[name].docs and not any(r._tasks for r in relays)

    for stream, content in ((pm, PM_DOC), (l2, l2_doc)):  # PositionMap's first: the L2 relay would take it as its own
        for r in relays:  # every relay on the connection is told of every fetch
            r.fetched(ref, content, 0.0, stream)
        await until(settled(stream.STREAM))
        if stream is pm:
            assert n not in cache.relays["l2"].docs
    assert cache.relays["l2"].docs[n].body == l2_doc and cache.relays["posmap"].docs[n].body == PM_DOC


# -- L4


@asynccontextmanager
async def cached_l4(snapshots: Snapshots) -> AsyncIterator[tuple[Cache, str]]:
    async with serve(l4_streamer(snapshots), "localhost", 0) as upstream:
        url = f"ws://localhost:{upstream.sockets[0].getsockname()[1]}"
        cache = Cache([L4Stream(url=url, route_search=False, coins=["W", "xyz:PLATINUM"])])
        task = asyncio.create_task(cache.run())
        try:
            async with cache.serve(port=0) as port:
                await until(lambda: bool(cache.relays["l4"].docs) and len(cache.relays["l4"].messages) == len(L4_FRAMES))
                yield cache, f"ws://127.0.0.1:{port}"
        finally:
            task.cancel()


@pytest.mark.parametrize(("source", "document"), [(L4Stream, L4_DOC), (PMStream, PM_DOC)])
async def test_relay_rejects_a_keyframe_for_the_wrong_block(
    snapshots: Snapshots, source: type[L4Stream] | type[PMStream], document: bytes
) -> None:
    stream = source()
    relay = Relay(stream)
    head = json.loads(document.split(b"\n", 1)[0])
    ref = SnapshotRef(head["block"], head["time"], 1, snapshots.add_raw("/keyframe", document))
    wrong = replace(ref, block=ref.block + 1)

    content = await stream.fetch(wrong)
    assert content is not None
    await relay._ingest(wrong, content, tried=True)
    assert relay.document(wrong.block) is None

    relay._add(wrong, document)  # a custom source can still pass raw bytes
    assert relay.document(wrong.block) is None
    await relay._ingest(ref, content, tried=True)
    assert relay.document(ref.block) is not None


async def test_l4_joins_through_the_cache(snapshots: Snapshots) -> None:
    async with cached_l4(snapshots) as (cache, url):
        assert cache.relays["l4"].stream.state.mismatches == 0  # the cache checked every frame upstream
        client = L4Stream(url=url, route_search=False)
        blocks = client.blocks()
        got = [await asyncio.wait_for(anext(blocks), 10) for _ in range(len(L4_STREAM["blocks"]) + 1)]
        await blocks.aclose()
    assert got[0].snapshot and [b.block for b in got[1:]] == [b["block"] for b in L4_STREAM["blocks"]]
    assert set(client.books) == {"W", "xyz:PLATINUM"} and client.state.mismatches == 0


async def test_l4_keyframes_are_served_in_parts(snapshots: Snapshots) -> None:
    async with cached_l4(snapshots) as (cache, url):
        doc_ = next(iter(cache.relays["l4"].docs.values()))
        http = url.replace("ws://", "http://") + f"/documents/l4/{doc_.block}"

        def get(rng: str | None) -> tuple[int, str | None, bytes]:
            req = urllib.request.Request(http, headers={"Range": rng} if rng else {})
            try:
                with urllib.request.urlopen(req, timeout=5) as r:
                    return r.status, r.headers.get("Content-Range"), r.read()
            except urllib.error.HTTPError as e:
                return e.code, e.headers.get("Content-Range"), b""

        whole = await asyncio.to_thread(get, None)
        assert whole[0] == 200 and whole[2] == doc_.body
        status, content_range, part = await asyncio.to_thread(get, "bytes=3-20")
        assert status == 206 and content_range == f"bytes 3-20/{len(doc_.body)}" and part == doc_.body[3:21]
        past = await asyncio.to_thread(get, f"bytes=0-{len(doc_.body) + 1000}")
        assert past[0] == 206 and past[2] == doc_.body  # a range longer than the document: all of it
        assert (await asyncio.to_thread(get, f"bytes={len(doc_.body)}-"))[0] == 416


async def test_l4_serves_all_its_markets_or_none(snapshots: Snapshots) -> None:
    async with cached_l4(snapshots) as (_, url):
        client = L4Stream(url=url, route_search=False, coins=["W"])
        with pytest.raises(RequestRefused, match="serves W, xyz:PLATINUM of the l4 stream, as a whole"):
            await asyncio.wait_for(anext(client.blocks()), 5)
        both = L4Stream(url=url, route_search=False, coins=["xyz:PLATINUM", "W"])  # exactly the cache's markets: fine
        blocks = both.blocks()
        assert (await asyncio.wait_for(anext(blocks), 10)).snapshot
        await blocks.aclose()


# -- PositionMap


@asynccontextmanager
async def cached_posmap(snapshots: Snapshots, frames: int = 200) -> AsyncIterator[tuple[Cache, str]]:
    """A cache of three markets of the PositionMap vector; positions change from its frame 83 on."""
    async with serve(pm_streamer(snapshots, frames), "localhost", 0) as upstream:
        url = f"ws://localhost:{upstream.sockets[0].getsockname()[1]}"
        cache = Cache([PMStream(url=url, route_search=False, coins=["io:SOXL", "para:SMCI", "xyz:GIGADEV"])])
        task = asyncio.create_task(cache.run())
        try:
            async with cache.serve(port=0) as port:
                await until(lambda: bool(cache.relays["posmap"].docs) and len(cache.relays["posmap"].messages) == frames)
                yield cache, f"ws://127.0.0.1:{port}"
        finally:
            task.cancel()


async def test_posmap_joins_through_the_cache(snapshots: Snapshots) -> None:
    async with cached_posmap(snapshots) as (cache, url):
        assert cache.relays["posmap"].stream.state.mismatches == 0
        doc_ = next(iter(cache.relays["posmap"].docs.values()))
        assert [m for m, _, _ in json.loads(doc_.body.split(b"\n", 1)[0])["idx"]] == ["io:SOXL", "para:SMCI", "xyz:GIGADEV"]
        client = PMStream(url=url, route_search=False)
        blocks = client.blocks()
        got = [await asyncio.wait_for(anext(blocks), 10) for _ in range(201)]
        await blocks.aclose()
    assert got[0].snapshot and [b.block for b in got[1:]] == [b["block"] for b in PM_STREAM["blocks"][:200]]
    assert set(client.books) == {"io:SOXL", "para:SMCI", "xyz:GIGADEV"} and client.state.mismatches == 0


async def test_posmap_programs_get_only_their_markets(snapshots: Snapshots) -> None:
    """Frames are cut to the program's markets, keyframe parts fetched by range: still in sync."""
    async with cached_posmap(snapshots) as (_, url):
        client = PMStream(url=url, route_search=False, coins=["io:SOXL", "BTC"])
        blocks = client.blocks()
        got = [await asyncio.wait_for(anext(blocks), 10) for _ in range(201)]
        await blocks.aclose()
        frames = [m for m in await raw_messages(url + "/subscribe?streams=posmap&coins=io:SOXL", 201) if isinstance(m, bytes)]
    assert set(client.books) == {"io:SOXL"} and client.state.mismatches == 0
    assert all(b.changed <= {"io:SOXL"} for b in got) and any(b.changes for b in got)
    assert len(frames) == 200 and all(s.market == "io:SOXL" for f in frames for s in decode_frame(f)[1])
    assert any(len(f) < len(PM_FRAMES[i]) for i, f in enumerate(frames))


async def test_l2_and_posmap_on_one_upstream_connection(snapshots: Snapshots) -> None:
    """Both streams come on one upstream connection; programs ask for both, or for either."""
    paths: list[str] = []
    async with serve(combined_server(snapshots, paths), "localhost", 0) as upstream:
        url = f"ws://localhost:{upstream.sockets[0].getsockname()[1]}"
        cache = Cache([Combined(L2Stream(url=url, route_search=False), PMStream(url=url, route_search=False))])
        task = asyncio.create_task(cache.run())
        try:
            async with cache.serve(port=0) as port:
                pm = cache.relays["posmap"]
                await until(lambda: bool(cache.relays["l2"].docs) and bool(pm.docs) and len(pm.messages) == 40)
                here = f"ws://127.0.0.1:{port}"
                both = Combined(L2Stream(url=here, route_search=False), PMStream(url=here, route_search=False))
                blocks = both.blocks()
                got = [await asyncio.wait_for(anext(blocks), 10) for _ in range(60)]
                await blocks.aclose()
                alone = PMStream(url=here, route_search=False)
                pm_blocks = alone.blocks()
                first_pm = await asyncio.wait_for(anext(pm_blocks), 10)
                await pm_blocks.aclose()
        finally:
            task.cancel()
    assert paths == ["/subscribe?streams=l2,posmap"]
    assert {type(b) for b in got} == {Block, PMBlock} and both.main.books["BTC"] and both.pm.books
    assert (both.main.state.errors, both.pm.state.errors, both.pm.state.mismatches) == (0, 0, 0)
    assert first_pm.snapshot and set(alone.books) == set(both.pm.books)


async def raw_messages(url: str, n: int) -> list[Any]:
    async with connect(url, close_timeout=0.1) as ws:
        return [await asyncio.wait_for(ws.recv(), 10) for _ in range(n)]


# -- the command line


@pytest.mark.parametrize("case", json.loads((VECTORS / "addresses" / "cache.json").read_text())["cases"], ids=lambda c: c["source"])
def test_the_cache_source_names_an_address(case: dict[str, Any]) -> None:
    """ws:// on this machine, wss:// elsewhere; a refusal doesn't repeat it (Rust runs the same vectors)."""
    if case["url"] is not None:
        assert sources.cache_url(case["source"]) == case["url"]
        return
    with pytest.raises(sources.SourceError, match="isn't a cache address") as e:
        sources.cache_url(case["source"])
    assert "secret" not in str(e.value)


async def test_open_source_cache(snapshots: Snapshots) -> None:
    async with cached(streamer(snapshots)) as (_, url):
        port = url.rsplit(":", 1)[1]
        s = await asyncio.to_thread(sources.open_source, f"cache:127.0.0.1:{port}", "l2", ["BTC"])
        assert isinstance(s, L2Stream) and s.base == url and s.coins == ["BTC"] and not s.route_search
        with pytest.raises(sources.SourceError, match="both say where the stream comes from"):
            sources.open_source(f"cache:127.0.0.1:{port}", url="ws://x")


def test_nothing_at_the_cache_address_is_said_plainly(capsys: pytest.CaptureFixture[str]) -> None:
    assert run(["check", "--source", "cache:127.0.0.1:1"]) == 1
    assert "no cache process at 127.0.0.1:1: start one with 'datahose cache'" in capsys.readouterr().err


def test_unrestricted_l4_cache_warns(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    monkeypatch.setattr(cache_cmd, "open_source", lambda *args, **kw: L4Stream(url="ws://127.0.0.1:1", route_search=False))
    args = argparse.Namespace(url=None, streams="l4", coins=None, route_search=False, connect_ip=None, insecure_plain=False, slot=None)
    with caplog.at_level(logging.WARNING, logger="datahose.hyperliquid.cache"):
        cache_cmd._source(args)
    assert "caching every L4 market is heavy" in caplog.text

    caplog.clear()
    args.coins = ["BTC"]
    with caplog.at_level(logging.WARNING, logger="datahose.hyperliquid.cache"):
        cache_cmd._source(args)
    assert "caching every L4 market is heavy" not in caplog.text


def test_cache_with_posmap_is_one_connection() -> None:
    """L2 or L4 with PositionMap: one upstream connection, as an API key's product gives them, named by --slot."""
    args = argparse.Namespace(
        url=None, streams="l2,posmap", coins=["BTC"], route_search=False, connect_ip=None, insecure_plain=False, slot="desk"
    )
    source = cache_cmd._source(args)
    assert isinstance(source, Combined) and isinstance(source.main, L2Stream)
    assert source.main.slot == "desk" and source.main.url.endswith("streams=l2,posmap&coins=BTC")
    cache = Cache([source])
    assert list(cache.relays) == ["l2", "posmap"] and all(r.carrier is source.main for r in cache.relays.values())


def test_cache_command_refusals(capsys: pytest.CaptureFixture[str]) -> None:
    for streams in ("l2,l4", "l3", "l2,l2", "posmap,l2"):
        assert run(["cache", "--streams", streams]) == 2
        assert "argument --streams: invalid choice" in capsys.readouterr().err
    assert run(["cache", "--listen", "0.0.0.0", "--port", "0", "--url", "ws://127.0.0.1:1"]) == 1
    assert "can't serve unencrypted on 0.0.0.0" in capsys.readouterr().err
    assert run(["cache", "--tls-cert", "c.pem"]) == 1
    assert "--tls-cert and --tls-key go together" in capsys.readouterr().err
    assert run(["cache", "--url", "ws://stream.example"]) == 1
    assert "not encrypted and not on this machine" in capsys.readouterr().err
    assert run(["cache", "--window", "0"]) == 2
    assert "not a number of blocks above 0" in capsys.readouterr().err


def test_a_window_of_no_blocks_is_refused() -> None:
    with pytest.raises(ValueError, match="at least one block"):
        Relay(L2Stream(url="ws://127.0.0.1:1", route_search=False), window=0)


def test_a_close_reason_fits_a_close_frame() -> None:
    long = cache_server.close_reason("é" * 200)
    assert len(long.encode()) <= 123 and long.endswith("...")
    assert cache_server.close_reason("short\nreason") == "short reason"


# -- what a review found


def test_a_snapshot_is_limited_to_the_markets_served() -> None:
    both = msg(TYPE_SNAPSHOT, 10, {"BTC": BTC, "ETH": BTC})
    limited = as_json(limit_snapshot(both, frozenset({"BTC"})))
    assert set(limited["coins"]) == {"BTC"} and limited["block"] == 10 and limited["type"] == "l2_snapshot"
    assert as_json(limit_snapshot(msg(TYPE_SNAPSHOT, 1, {"BTC": BTC}), frozenset({"ETH"})))["coins"] == {}


async def test_a_cache_of_one_market_serves_no_stale_books(snapshots: Snapshots, caplog: pytest.LogCaptureFixture) -> None:
    snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": BTC, "ETH": frag([("10", "1", 1)], [])}))  # upstream's snapshot has every market

    async def upstream(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, f"{snapshots.base}/10.bin"))
        with contextlib.suppress(ConnectionClosed):
            block = 12
            while True:
                await ws.send(msg(TYPE_L2, block, {"BTC": BTC}))  # it only sends the markets the cache subscribed to
                block += 1
                await asyncio.sleep(0.02)

    async with cached(upstream, coins=["BTC"]) as (cache, url):
        await until(lambda: bool(cache.relays["l2"].docs))
        everything, _ = await first_blocks(url, 3)  # a program that asks for all markets gets what the cache has
        assert set(everything.books) == {"BTC"}
        with caplog.at_level(logging.WARNING, logger="datahose.hyperliquid.cache"):
            eth, _ = await first_blocks(url, 3, coins=["ETH"])  # one that asks for a market it doesn't serve gets nothing
        assert set(eth.books) == set()
        assert "markets this cache process doesn't serve: ETH; it serves BTC" in caplog.text  # and the log says so


async def test_the_cache_source_sends_no_token(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATAHOSE_TOKEN", "the-datahose-token")
    seen: list[str | None] = []

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        seen.append(ws.request.headers.get("Authorization"))
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        for source, url in [(f"cache:127.0.0.1:{port}", None), ("live", f"ws://127.0.0.1:{port}")]:
            stream = await asyncio.to_thread(sources.open_source, source, "l2", None, url)
            blocks = stream.blocks()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(anext(blocks), 0.5)
            await blocks.aclose()
    assert seen == [None, "Bearer the-datahose-token"]  # the cache never gets it; live does, as before


def test_a_document_is_announced_when_its_block_reaches_the_window() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 1)
    s, _ = session()
    r.attach(s, None)
    drain(s)
    doc(r, 5)  # fetched before block 5 has come
    assert drain(s) == []
    feed(r, 3, 4)
    assert kinds(drain(s)) == [("l2", 3), ("l2", 4)]
    feed(r, 5)
    assert kinds(drain(s)) == [("l2", 5), ("snapshot_ref", 5)]
    feed(r, 6)
    assert kinds(drain(s)) == [("l2", 6)]  # once


def test_a_program_waiting_for_a_late_document_joins_when_it_is_usable() -> None:
    r = relay()
    feed(r, 1, 2)
    doc(r, 4)
    s, _ = session()
    r.attach(s, None)
    assert kinds(drain(s)) == [("l2", 1), ("l2", 2)]
    feed(r, 3, 4)
    assert kinds(drain(s)) == [("l2", 3), ("l2", 4), ("snapshot_ref", 4)]


async def test_upstream_refusing_the_token_stops_the_stream(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch) -> None:
    for token, says in [("a-token", "refused the token (HTTP 401)"), ("", "needs a token (HTTP 401)")]:
        monkeypatch.setenv("DATAHOSE_TOKEN", token)
        async with serve(streamer(snapshots), "localhost", 0, process_request=lambda ws, req: ws.respond(401, "no\n")) as upstream:
            cache = Cache([L2Stream(url=f"ws://localhost:{upstream.sockets[0].getsockname()[1]}", route_search=False)])
            task = asyncio.create_task(cache.run())
            try:
                async with cache.serve(port=0) as port:
                    async with connect(f"ws://127.0.0.1:{port}/subscribe?streams=l2", close_timeout=0.1) as waiting:
                        relay_ = cache.relays["l2"]

                        def stopped(r: Relay = relay_) -> bool:
                            return r.stopped is not None

                        await until(stopped)  # not after the retry delay
                        assert says in (relay_.stopped or "")
                        with pytest.raises(ConnectionClosed) as e:
                            await asyncio.wait_for(waiting.recv(), 5)
                        assert e.value.rcvd is not None and e.value.rcvd.code == 1013 and says in e.value.rcvd.reason
                    async with connect(f"ws://127.0.0.1:{port}/subscribe?streams=l2", close_timeout=0.1) as late:
                        with pytest.raises(ConnectionClosed) as e2:
                            await asyncio.wait_for(late.recv(), 5)
                        assert e2.value.rcvd is not None and e2.value.rcvd.code == 1013
                await asyncio.wait_for(task, 5)  # run() returns: nothing is left to serve
            finally:
                task.cancel()


async def test_its_own_fetch_is_kept_only_if_a_client_could_use_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """The cache process fetches each document itself, tried once its block is in the window as
    a client would load it: one it would reject (a checksum that disagrees with its levels) is
    dropped, a good one kept."""
    r = relay()
    docs: dict[int, bytes] = {
        10: msg(TYPE_SNAPSHOT, 10, {"BTC": {"b": [["100", "1", 1]], "a": [], "c": 1}}),
        11: msg(TYPE_SNAPSHOT, 11, {"BTC": BTC}),
    }

    async def fetch(ref: SnapshotRef) -> bytes:
        return docs[ref.block]

    monkeypatch.setattr(r.stream, "fetch", fetch)
    for block in (10, 11):
        r._reference(SnapshotRef(block, "1970-01-01T00:00:01.5", 1000, "https://upstream/x"))
    while r._tasks:
        await asyncio.gather(*r._tasks)
    # fetched before their blocks are in the window: pending, not served, until they can be tried
    assert sorted(r.pending) == [10, 11] and not r.docs
    feed(r, 10, 11)
    assert not r.pending and r.document(10) is None and r.document(11) is not None


async def test_a_pending_document_waits_until_it_can_be_tried_and_never_displaces_a_served_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pending document whose block's frame is unreadable waits for a readable block after it;
    while pending (and if it fails) the documents served stay as they are, the newest included."""
    r = relay(keep_docs_s=0.0)
    feed(r, 4, 5)
    doc(r, 5)  # served, and older than keep_docs_s: only being the newest keeps it
    docs: dict[int, bytes] = {
        10: msg(TYPE_SNAPSHOT, 10, {"BTC": BTC}),
        20: msg(TYPE_SNAPSHOT, 20, {"BTC": {"b": [["100", "1", 1]], "a": [], "c": 1}}),
    }

    async def fetch(ref: SnapshotRef) -> bytes:
        return docs[ref.block]

    monkeypatch.setattr(r.stream, "fetch", fetch)
    r.message(envelope(b'{"type":"l2","v":2,"block":10,"time":"t","sent":1}\n\x03BTCgarbage'), 0.0)
    for block in (10, 20):
        r._reference(SnapshotRef(block, "1970-01-01T00:00:01.5", 1000, "https://upstream/x"))
    while r._tasks:
        await asyncio.gather(*r._tasks)
    assert sorted(r.pending) == [10, 20] and sorted(r.docs) == [5]  # 10 can't be tried yet
    feed(r, 11)
    assert sorted(r.pending) == [20] and sorted(r.docs) == [10]  # 10 tried and served, now the newest
    feed(r, *range(12, 21))
    assert not r.pending and sorted(r.docs) == [10]  # 20 failed: 10 stays


async def test_the_clients_own_result_replaces_a_pending_one(monkeypatch: pytest.MonkeyPatch) -> None:
    """The client loaded the snapshot of a block the cache's own fetch still holds pending: the
    client's is served (the pending one goes), and an own fetch that ends later changes nothing."""
    r = relay()
    bad: bytes = msg(TYPE_SNAPSHOT, 10, {"BTC": {"b": [["100", "1", 1]], "a": [], "c": 1}})
    good: bytes = msg(TYPE_SNAPSHOT, 10, {"BTC": BTC})
    ref = SnapshotRef(10, "1970-01-01T00:00:01.5", 1000, "https://upstream/x")

    async def fetch(_: SnapshotRef) -> bytes:
        return bad

    monkeypatch.setattr(r.stream, "fetch", fetch)
    r._reference(ref)
    while r._tasks:
        await asyncio.gather(*r._tasks)
    assert sorted(r.pending) == [10]
    r.fetched(ref, good, 0.0, r.stream)
    while r._tasks:
        await asyncio.gather(*r._tasks)
    assert not r.pending and r.docs[10].body == good
    await r._ingest(ref, bad, tried=False)  # an own fetch ending after it
    feed(r, 10, 11)
    assert not r.pending and r.docs[10].body == good

    # through the synchronous path too, with a candidate that would pass: what is served stays
    r = relay()
    other: bytes = msg(TYPE_SNAPSHOT, 10, {"BTC": BTC, "ETH": whole([("10", "1", 1)], [])})
    await r._ingest(ref, other, tried=False)
    r._add(ref, good)
    feed(r, 10, 11)
    assert not r.pending and r.docs[10].body == good


def test_a_recovered_the_cache_makes() -> None:
    """Its own clock, the last ``delayedS`` plus the time since (as Rust's)."""
    from datahose.hyperliquid.cache.relay import recovered_status

    delayed = json.dumps({"type": "stream_status", "stream": "l2", "state": "delayed", "sent": 10000, "delayedS": 5})
    assert (
        recovered_status("l2", delayed, 10.4, 20.0)
        == '{"type":"stream_status","stream":"l2","state":"recovered","sent":20000,"delayedS":15}'
    )
