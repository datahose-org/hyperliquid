"""Two streams of one source: L2 with PositionMap on one connection, recorded, played back."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from pathlib import Path
from typing import Any

import pytest
from helpers import PM_DOC, PM_FRAMES, PM_HEAD, Snapshots, combined_server, frag, msg, ref_msg
from websockets.asyncio.server import serve

from datahose.hyperliquid import sources
from datahose.hyperliquid.core import Block
from datahose.hyperliquid.core.archive import ArchiveWriter, read_archive
from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_SNAPSHOT
from datahose.hyperliquid.core.posmap import Keyframe
from datahose.hyperliquid.core.posstate import PMBlock
from datahose.hyperliquid.live import L2Stream, L4Stream, PMStream
from datahose.hyperliquid.record import Recorder
from datahose.hyperliquid.replay import L2Replay, PMReplay
from datahose.hyperliquid.stream import Combined

KF = Keyframe.from_document(PM_DOC)


async def first(stream: Combined, n: int) -> list[Any]:
    blocks = stream.blocks()
    got = [await asyncio.wait_for(anext(blocks), 10) for _ in range(n)]
    await blocks.aclose()
    return got


def by_stream(got: list[Any]) -> tuple[list[int], list[int]]:
    return [b.block for b in got if isinstance(b, Block)], [b.block for b in got if isinstance(b, PMBlock)]


def in_order(blocks: list[int], start: int) -> bool:
    return bool(blocks) and blocks == list(range(start, start + len(blocks)))


async def test_one_connection_both_streams(snapshots: Snapshots) -> None:
    """Each stream joins from its own reference and applies its blocks in order; each ignores
    the other's messages."""
    paths: list[str] = []
    async with serve(combined_server(snapshots, paths), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        stream = Combined(L2Stream(url=url, route_search=False), PMStream(url=url, route_search=False))
        got = await first(stream, 60)
    assert paths == ["/subscribe?streams=l2,posmap"]
    l2, pm = by_stream(got)
    assert in_order(l2, 10) and in_order(pm, PM_HEAD["block"])
    assert all(stream.stream_of(b) is (stream.pm if isinstance(b, PMBlock) else stream.main) for b in got)
    assert stream.main.books["BTC"] and set(stream.pm.books) == {m for m, _ in KF.markets}
    main, rider = stream.main.state, stream.pm.state
    assert (main.errors, rider.errors, rider.mismatches) == (0, 0, 0)
    assert rider.notices is main.notices  # the connection's: logged once


async def test_a_message_of_neither_stream_is_the_first_streams(snapshots: Snapshots) -> None:
    """A reference without ``stream`` is unreadable for L2, the connection's first stream, and
    never reaches PositionMap: live as a recording sorts it (spec/posmap.md section 1)."""
    unlabeled = json.dumps({"type": "snapshot_ref", "block": 20, "time": "1970-01-01T00:00:01.5", "sent": 1, "url": "https://x/20"})
    async with serve(combined_server(snapshots, [], unlabeled), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        stream = Combined(L2Stream(url=url, route_search=False), PMStream(url=url, route_search=False))
        await first(stream, 60)
    assert stream.main.state.errors == 1 and not stream.main.state.synced
    assert stream.pm.state.errors == 0 and stream.pm.state.synced


def test_what_cant_be_combined() -> None:
    def live(cls: Any, coins: list[str] | None = None) -> Any:
        return cls(url="wss://x", coins=coins, route_search=False)

    with pytest.raises(ValueError, match="same markets"):
        Combined(live(L2Stream, ["BTC"]), live(PMStream))
    with pytest.raises(ValueError, match="PositionMap comes with l2 or l4"):
        Combined(live(L2Stream), live(L4Stream))
    with pytest.raises(ValueError, match="PositionMap comes with l2 or l4"):
        Combined(live(PMStream), live(L2Stream))
    with pytest.raises(ValueError, match="same source"):
        Combined(live(L2Stream), object.__new__(PMReplay))  # a replay without files: only its kind matters


def test_owner_of_a_message() -> None:
    def owner(m: str | bytes, main: str) -> str | None:
        return envelope(m).owner(main)

    assert owner(PM_FRAMES[0], "l2") == "posmap"
    assert owner(msg(TYPE_L2, 1, {}), "l2") == owner(msg(TYPE_L2, 1, {}), "posmap") == "l2"  # by its type
    assert owner(b'{"type":"","block":1}\n', "l2") == ""  # a frame of no stream
    assert owner(json.dumps({"type": "snapshot_ref", "stream": "posmap"}), "l2") == "posmap"
    assert owner(json.dumps({"type": "stream_status", "stream": "l2", "state": "delayed"}), "l2") == "l2"
    assert owner(json.dumps({"type": "snapshot_ref", "block": 1}), "l2") == "l2"  # unreadable without stream: the first stream's
    assert owner(json.dumps({"type": "notice", "id": "n"}), "l2") is None  # the connection's
    assert owner(b"no header", "l4") == "l4"


async def test_recorded_into_two_series_and_played_back_together(
    snapshots: Snapshots, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A combined connection is recorded into a file per stream; played back together they
    give the blocks the live client had, and each file plays back on its own too."""
    paths: list[str] = []
    async with serve(combined_server(snapshots, paths), "localhost", 0) as server:
        url = f"ws://localhost:{server.sockets[0].getsockname()[1]}"
        stream = Combined(L2Stream(url=url, route_search=False), PMStream(url=url, route_search=False))
        with Recorder(stream, tmp_path) as rec:
            live_l2, live_pm = by_stream(await first(stream, 60))
    l2_files = [f for f in rec.files if f.name.startswith("l2-")]
    pm_files = [f for f in rec.files if f.name.startswith("posmap-")]
    assert len(l2_files) == len(pm_files) == 1
    with pm_files[0].open("rb") as f:
        head, records = read_archive(f)
        assert head.stream == "posmap"
        messages = [r.message() for r in records if r.kind in (1, 2)]
    assert messages and all(envelope(m).owner("l2") in ("posmap", None) for m in messages)  # no L2 messages in it
    with l2_files[0].open("rb") as f:
        head, records = read_archive(f)
        assert head.stream == "l2"
        assert all(envelope(r.message()).owner("l2") in ("l2", None) for r in records if r.kind in (1, 2))  # no PositionMap frames in it

    replay = Combined(L2Replay(l2_files, speed=0), PMReplay(pm_files, speed=0))
    blocks = [b async for b in replay.blocks()]
    l2, pm = by_stream(blocks)
    assert l2[: len(live_l2)] == live_l2 and pm[: len(live_pm)] == live_pm
    alone = [b.block async for b in PMReplay(pm_files, speed=0).blocks()]
    assert alone == pm

    opened = sources.open_source(f"replay:{tmp_path}", "l2,posmap", speed=0)
    assert isinstance(opened, Combined) and by_stream([b async for b in opened.blocks()]) == (l2, pm)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))  # the same files published as the sample
    url = snapshots.add_raw("/sample/l2.dharc.zst", l2_files[0].read_bytes())
    snapshots.add_raw("/sample/posmap.dharc.zst", pm_files[0].read_bytes())
    monkeypatch.setattr(sources, "SAMPLE_URL", url.replace("/l2.dharc.zst", "/{stream}.dharc.zst"))
    sample = sources.open_source("sample", "posmap,l2", speed=0)
    assert isinstance(sample, Combined) and by_stream([b async for b in sample.blocks()]) == (l2, pm)

    again = Combined(L2Replay(l2_files, speed=0), PMReplay(pm_files, speed=0))  # recorded again, from the replay
    with Recorder(again, tmp_path / "again") as rerec:
        rest = [b async for b in again.blocks()]
    assert sorted(f.name for f in rerec.files) == sorted(f.name for f in rec.files)
    for old, new in zip(sorted(rec.files), sorted(rerec.files), strict=True):
        with old.open("rb") as f, new.open("rb") as g:  # the same records (no notice or new connection twice)
            assert [(r.kind, r.data) for r in read_archive(f)[1]] == [(r.kind, r.data) for r in read_archive(g)[1]]
    assert by_stream(rest) == (l2, pm)

    rider = PMReplay(pm_files, speed=0)  # the PositionMap files on their own, recorded again
    with Recorder(rider, tmp_path / "rider") as rerec:
        assert [b.block async for b in rider.blocks()] == pm
    assert [b.block async for b in PMReplay(rerec.files, speed=0).blocks()] == pm


async def test_paced_once_both_streams_are_in_sync(tmp_path: Path) -> None:
    """At speed 1, playback doesn't wait until both streams are in sync (here the PositionMap
    one, 1.5 s after the L2 one); from there, the recorded pace."""
    k = PM_HEAD["block"]
    l2w = ArchiveWriter((tmp_path / "l2.dharc.zst").open("wb"), "l2", None, 10.0)
    pmw = ArchiveWriter((tmp_path / "posmap.dharc.zst").open("wb"), "posmap", None, 10.0)
    l2w.connected(10.0)
    pmw.connected(10.0)
    for i, frame in enumerate(PM_FRAMES[:30]):
        at = 10.0 + i / 10
        l2w.message(msg(TYPE_L2, k + 1 + i, {}), at)
        pmw.message(frame, at + 0.01)
        if i == 2:
            l2w.message(ref_msg(k), at + 0.02)
            pmw.message(ref_msg(k, stream="posmap"), at + 0.02)
        if i == 5:
            l2w.document(k, msg(TYPE_SNAPSHOT, k, {"BTC": frag([("100", "1", 1)], [])}), at + 0.03)
        if i == 20:
            pmw.document(k, PM_DOC, at + 0.03)
    l2w.close()
    pmw.close()
    replay = Combined(L2Replay([tmp_path / "l2.dharc.zst"], speed=1), PMReplay([tmp_path / "posmap.dharc.zst"], speed=1))
    started = time.monotonic()
    got = []
    async for b in replay.blocks():
        got.append((b, time.monotonic() - started))
    l2, pm = by_stream([b for b, _ in got])
    assert in_order(l2, k) and in_order(pm, k) and len(pm) == 31
    synced = next(t for b, t in got if isinstance(b, PMBlock))
    assert synced < 0.5  # not the 2 s until the PositionMap keyframe
    paced = got[-1][1] - synced
    span = 12.91 - 12.03  # from the keyframe's record to the last one
    assert span * 0.9 <= paced < span + 0.5, paced


def _pm_file(path: Path, keyframe_at: int) -> Path:
    """PositionMap frames 0.1 s apart from 10.0, joining at the keyframe after frame ``keyframe_at``."""
    k = PM_HEAD["block"]
    w = ArchiveWriter(path.open("wb"), "posmap", None, 10.0)
    w.connected(10.0)
    for i, frame in enumerate(PM_FRAMES[:15]):
        w.message(frame, 10.0 + i / 10 + 0.01)
        if i == 2:
            w.message(ref_msg(k, stream="posmap"), 10.0 + i / 10 + 0.02)
        if i == keyframe_at:
            w.document(k, PM_DOC, 10.0 + i / 10 + 0.03)
    w.close()
    return path


def _l2_file(path: Path, coins: list[str], first: float, records: list[tuple[float, str | bytes | tuple[int, bytes]]]) -> Path:
    """An L2 file of ``coins``: each record a message, or a reference's block with its snapshot."""
    w = ArchiveWriter(path.open("wb"), "l2", coins, first)
    for at, r in records:
        if isinstance(r, tuple):
            w.document(r[0], r[1], at)
        else:
            w.message(r, at)
    w.close()
    return path


async def _timed(replay: Combined) -> list[tuple[Any, float]]:
    started = time.monotonic()
    return [(b, time.monotonic() - started) async for b in replay.blocks()]


async def test_in_sync_means_both_at_once(tmp_path: Path) -> None:
    """L2 joins, then has a gap; PositionMap joins while L2 waits for its next snapshot: pacing
    starts only when L2 is in sync again."""
    k = PM_HEAD["block"]

    def snap(b: int) -> tuple[int, bytes]:
        return b, msg(TYPE_SNAPSHOT, b, {"BTC": frag([("100", "1", 1)], [])})

    l2 = _l2_file(tmp_path / "l2.dharc.zst", ["BTC"], 10.0, [
        (10.0, msg(TYPE_L2, k + 1, {})), (10.02, ref_msg(k)), (10.05, snap(k)), (10.1, msg(TYPE_L2, k + 2, {})),
        (10.2, msg(TYPE_L2, k + 10, {})), (10.25, ref_msg(k + 10)), (11.0, snap(k + 10)), (11.1, msg(TYPE_L2, k + 11, {})),
    ])  # fmt: skip
    pm = _pm_file(tmp_path / "posmap.dharc.zst", 5)  # joins at 10.53
    got = await _timed(Combined(L2Replay([l2], speed=1), PMReplay([pm], speed=1)))
    again = next(t for b, t in got if isinstance(b, Block) and b.block == k + 10)
    assert again < 0.3  # not the 0.47 s from the PositionMap keyframe
    assert 0.4 * 0.9 <= got[-1][1] - again < 0.4 + 0.5  # the last PositionMap frame, at 11.41


async def test_a_file_that_starts_again_does_so_when_played(tmp_path: Path) -> None:
    """L2's next file, of other markets, starts again only when its first record is played: the
    PositionMap keyframe before it finds both streams in sync, and pacing starts there."""
    k = PM_HEAD["block"]
    a = _l2_file(tmp_path / "l2-a.dharc.zst", ["BTC"], 10.0, [
        (10.0, msg(TYPE_L2, k + 1, {})), (10.02, ref_msg(k)),
        (10.05, (k, msg(TYPE_SNAPSHOT, k, {"BTC": frag([("100", "1", 1)], [])}))), (10.1, msg(TYPE_L2, k + 2, {})),
    ])  # fmt: skip
    b = _l2_file(tmp_path / "l2-b.dharc.zst", ["ETH"], 11.0, [
        (11.0, msg(TYPE_L2, k + 21, {})), (11.01, ref_msg(k + 20)),
        (11.02, (k + 20, msg(TYPE_SNAPSHOT, k + 20, {"ETH": frag([("100", "1", 1)], [])}))),
    ])  # fmt: skip
    pm = _pm_file(tmp_path / "posmap.dharc.zst", 5)  # joins at 10.53
    got = await _timed(Combined(L2Replay([a, b], speed=1), PMReplay([pm], speed=1)))
    assert [x.block for x, _ in got if isinstance(x, Block)] == [k, k + 1, k + 2, k + 20, k + 21]
    synced = next(t for x, t in got if isinstance(x, PMBlock))
    span = 11.41 - 10.53  # from the keyframe's record to the last one
    assert span * 0.9 <= got[-1][1] - synced < span + 0.5


def test_open_source_names_two_streams() -> None:
    s = sources.open_source("live", "l2,posmap", ["BTC"], "wss://x", route_search=False)
    assert isinstance(s, Combined) and s.STREAM == "l2,posmap" and isinstance(s.main, L2Stream)
    assert s.main.url == "wss://x/subscribe?streams=l2,posmap&coins=BTC"
    assert isinstance(sources.open_source("live", "posmap,l4", ["BTC"], "wss://x", route_search=False).main, L4Stream)
    once = sources.open_source("live", "l2,posmap", iter(["BTC"]), "wss://x", route_search=False)  # markets read once, for both
    assert once.main.coins == once.pm.coins == ["BTC"]
    with pytest.raises(sources.SourceError, match="two come together only as l2,posmap or l4,posmap"):
        sources.open_source("live", "l2,l4")


def test_positionmap_follows_the_connections_plain_text_rule() -> None:
    # its keyframes come over the main stream's connection rules, whatever its own say
    on = Combined(L2Stream(url="ws://stream.example", insecure_plain=True), PMStream(url="ws://127.0.0.1:1"))
    off = Combined(L2Stream(url="ws://127.0.0.1:1"), PMStream(url="ws://stream.example", insecure_plain=True))
    assert isinstance(on.pm, PMStream) and on.pm.insecure_plain
    assert isinstance(off.pm, PMStream) and not off.pm.insecure_plain


def test_a_stream_belongs_to_one_combined() -> None:
    # a second one would change the first connection's settings (its plain-text rule, say)
    pm = PMStream(url="ws://127.0.0.1:1")
    Combined(L2Stream(url="ws://127.0.0.1:1"), pm)
    with pytest.raises(ValueError, match="belongs to one Combined"):
        Combined(L2Stream(url="ws://stream.example", insecure_plain=True), pm)
    assert not pm.insecure_plain


async def test_a_stream_being_read_cant_be_combined() -> None:
    pm = PMStream(url="ws://127.0.0.1:1")
    blocks = pm.blocks()
    reading = asyncio.ensure_future(anext(blocks))
    await asyncio.sleep(0.05)  # its reader has started
    with pytest.raises(ValueError, match="being read"):
        Combined(L2Stream(url="ws://stream.example", insecure_plain=True), pm)
    assert not pm.insecure_plain
    reading.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await reading
    await blocks.aclose()


async def test_a_streams_own_reader_made_before_combining_cant_start() -> None:
    pm = PMStream(url="ws://127.0.0.1:1")
    own = pm.blocks()  # not started yet: nothing claimed
    Combined(L2Stream(url="ws://stream.example", insecure_plain=True), pm)
    with pytest.raises(ValueError, match="part of a Combined"):
        await anext(own)


async def test_replayed_notices_are_the_connections(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A notice recorded in both series is logged once; one that only the PositionMap series still
    holds (the L2 files end before it) is among the Combined's notices (as live, and as Rust's)."""
    k = PM_HEAD["block"]
    note = json.dumps({"type": "notice", "id": "n1", "level": "info", "text": "hello", "sent": 1})
    late = json.dumps({"type": "notice", "id": "n2", "level": "info", "text": "later", "sent": 2})
    l2 = _l2_file(tmp_path / "l2.dharc.zst", ["BTC"], 10.0, [(10.0, msg(TYPE_L2, k + 1, {})), (10.01, note)])
    w = ArchiveWriter((tmp_path / "posmap.dharc.zst").open("wb"), "posmap", None, 10.0)
    w.connected(10.0)
    for i, frame in enumerate(PM_FRAMES[:5]):
        w.message(frame, 10.0 + i / 10 + 0.01)
    w.message(note, 10.02)
    w.message(late, 10.6)
    w.close()
    caplog.set_level("INFO", logger="datahose.hyperliquid.notice")
    replay = Combined(L2Replay([l2], speed=0), PMReplay([tmp_path / "posmap.dharc.zst"], speed=0))
    async for _ in replay.blocks():
        pass
    assert list(replay.notices) == ["n1", "n2"]
    assert caplog.text.count("hello") == 1
