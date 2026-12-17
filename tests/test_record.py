"""Archive sink (spec/archive.md section 3): what it records plays back the same."""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import pytest
from helpers import (
    L4_DOC,
    L4_FRAMES,
    L4_STREAM,
    PM_DOC,
    PM_FRAMES,
    PM_STREAM,
    Snapshots,
    frag,
    l4_streamer,
    msg,
    pm_streamer,
    ref_msg,
    whole,
)
from websockets.asyncio.server import ServerConnection, serve

from datahose.hyperliquid.core import SnapshotRef
from datahose.hyperliquid.core.archive import (
    K_BINARY,
    K_CONNECTED,
    K_DOCUMENT,
    K_FAILED,
    K_FILE_DOCUMENT,
    K_TEXT,
    ArchiveWriter,
    file_order,
    read_archive,
)
from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_SNAPSHOT
from datahose.hyperliquid.core.l4 import Keyframe
from datahose.hyperliquid.core.posmap import Keyframe as PMKeyframe
from datahose.hyperliquid.live import L2Stream, L4Stream, PMStream
from datahose.hyperliquid.record import Recorder
from datahose.hyperliquid.replay import L2Replay, PMReplay, open_replay
from datahose.hyperliquid.stream import L2Kind, L4Kind, PMKind


async def blocks_of(stream: Any) -> list[int]:
    return [b.block async for b in stream.blocks()]


async def test_record_then_replay(snapshots: Snapshots, tmp_path: Path) -> None:
    live: list[int] = []
    async with serve(l4_streamer(snapshots), "localhost", 0) as server:
        stream = L4Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")
        with Recorder(stream, tmp_path) as rec:
            source = stream.blocks()
            for _ in range(len(L4_FRAMES) + 1):
                live.append((await asyncio.wait_for(anext(source), 10)).block)
            await source.aclose()
    assert len(rec.files) == 1 and rec.files[0].name.startswith("l4-")
    with rec.files[0].open("rb") as f:
        kinds = [r.kind for r in read_archive(f)[1]]
    assert kinds[0] == K_CONNECTED and kinds.count(K_DOCUMENT) == 1
    replay = open_replay(rec.files, speed=0)
    assert await blocks_of(replay) == live == [L4_STREAM["blocks"][0]["block"] - 1] + [b["block"] for b in L4_STREAM["blocks"]]


async def test_record_then_replay_posmap(snapshots: Snapshots, tmp_path: Path) -> None:
    async with serve(pm_streamer(snapshots, 200), "localhost", 0) as server:  # positions change from frame 83 on
        stream = PMStream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", route_search=False, coins=["io:SOXL", "para:SMCI"])
        with Recorder(stream, tmp_path) as rec:
            source = stream.blocks()
            live = [await asyncio.wait_for(anext(source), 10) for _ in range(201)]
            await source.aclose()
    assert len(rec.files) == 1 and rec.files[0].name.startswith("posmap-")
    replay = open_replay(rec.files, speed=0)
    assert isinstance(replay, PMReplay) and replay.coins == ["io:SOXL", "para:SMCI"]
    played = [b async for b in replay.blocks()]
    assert [(b.block, b.changes) for b in played] == [(b.block, b.changes) for b in live]
    assert [b.block for b in played[1:]] == [b["block"] for b in PM_STREAM["blocks"][:200]] and any(b.changes for b in played)
    assert set(replay.books) == {"io:SOXL", "para:SMCI"} and replay.state.mismatches == 0


async def test_record_then_replay_a_reference_kept_during_a_failed_fetch(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Live, a fetch fails and the reference that came during it is fetched (l2.md rule 3): the
    recording plays back the same blocks and counts."""

    async def fetch(self: L2Stream, ref: Any) -> bytes | None:
        await asyncio.sleep(0.1)
        doc = msg(TYPE_SNAPSHOT, ref.block, {"BTC": frag([("100", "1", 1)], [])})
        return None if ref.block == 10 else doc

    monkeypatch.setattr(L2Stream, "fetch", fetch)

    async def handler(ws: ServerConnection) -> None:
        for m in (msg(TYPE_L2, 11, {}), ref_msg(10), msg(TYPE_L2, 12, {}), ref_msg(11)):
            await ws.send(m)
        await asyncio.sleep(0.3)
        await ws.send(msg(TYPE_L2, 13, {}))
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        stream = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", route_search=False)
        with Recorder(stream, tmp_path) as rec:
            source = stream.blocks()
            live = [(await asyncio.wait_for(anext(source), 10)).block for _ in range(3)]
            await source.aclose()
    with rec.files[0].open("rb") as f:
        assert [(r.kind, r.reference) for r in read_archive(f)[1] if r.kind in (K_DOCUMENT, K_FAILED)] == [(K_FAILED, 10), (K_DOCUMENT, 11)]
    replay = L2Replay(rec.files, speed=0)
    assert await blocks_of(replay) == live == [11, 12, 13] and replay.state.failed_snapshots == stream.state.failed_snapshots == 1


@pytest.mark.parametrize("source", [L4Stream, PMStream])
async def test_record_an_unreadable_keyframe_as_a_failed_fetch(
    snapshots: Snapshots, tmp_path: Path, source: type[L4Stream] | type[PMStream]
) -> None:
    stream = source()
    bad = b"unreadable keyframe header\n"
    ref = SnapshotRef(10, "2026-01-01T00:00:00", 1, snapshots.add_raw("/keyframe", bad))
    with Recorder(stream, tmp_path) as recorder:
        fetched = await stream.fetch(ref)
        recorder.fetched(ref, fetched, 1_800_000_000, stream)
        recorder.fetched(ref, bad, 1_800_000_001, stream)  # raw bytes from a custom source

    assert fetched is None
    with recorder.files[0].open("rb") as file:
        _, records = read_archive(file)
        assert [(record.kind, record.reference) for record in records] == [(K_FAILED, ref.block)] * 2


@pytest.mark.parametrize(("name", "keyframe", "frame"), [("l4", L4_DOC, L4_FRAMES[0]), ("posmap", PM_DOC, PM_FRAMES[0])])
async def test_rerecord_an_unreadable_keyframe_as_a_failed_fetch(tmp_path: Path, name: str, keyframe: bytes, frame: bytes) -> None:
    ref_block = json.loads(keyframe.split(b"\n", 1)[0])["block"]
    path = tmp_path / "old.dharc.zst"
    now = 1_800_000_000
    with path.open("wb") as file:
        writer = ArchiveWriter(file, name, None, now)
        writer.message(frame, now)
        writer.message(ref_msg(ref_block, stream=name), now + 1)
        writer.document(ref_block, b"unreadable keyframe header\n", now + 2)
        writer.close()
    stream = open_replay([path], speed=0)
    with Recorder(stream, tmp_path / "new") as recorder:
        assert await blocks_of(stream) == []
    with recorder.files[0].open("rb") as file:
        _, records = read_archive(file)
        fetches = [(record.kind, record.reference) for record in records if record.kind in (K_FAILED, K_DOCUMENT)]
        assert fetches == [(K_FAILED, ref_block)]


async def test_rerecord_an_l2_snapshot_cut_inside_its_header_as_a_failed_fetch(tmp_path: Path) -> None:
    """A snapshot document cut before its header line ends is unreadable: recording the replay
    writes a failed fetch, as the client takes it."""
    doc: bytes = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])})
    path = tmp_path / "old.dharc.zst"
    now = 1_800_000_000
    with path.open("wb") as file:
        writer = ArchiveWriter(file, "l2", None, now)
        writer.message(msg(TYPE_L2, 11, {}), now)
        writer.message(ref_msg(10), now + 1)
        writer.document(10, doc[: doc.index(b"\n")], now + 2)
        writer.message(msg(TYPE_L2, 12, {}), now + 3)
        writer.message(ref_msg(11), now + 4)
        writer.document(11, msg(TYPE_SNAPSHOT, 11, {"BTC": frag([("100", "1", 1)], [])}), now + 5)
        writer.message(msg(TYPE_L2, 13, {}), now + 6)
        writer.close()
    stream = open_replay([path], speed=0)
    with Recorder(stream, tmp_path / "new") as recorder:
        assert await blocks_of(stream) == [11, 12, 13]
    with recorder.files[0].open("rb") as file:
        fetches = [(r.kind, r.reference) for r in read_archive(file)[1] if r.kind in (K_DOCUMENT, K_FAILED)]
    assert fetches == [(K_FAILED, 10), (K_DOCUMENT, 11)]


async def test_rerecord_a_keyframe_the_client_cant_load_as_a_failed_fetch(tmp_path: Path) -> None:
    """The recorder writes what the client got: a keyframe whose header reads fine but whose part
    is listed under another market can't be loaded, so the recording holds a failed fetch."""
    line, body = L4_DOC.split(b"\n", 1)
    head = json.loads(line)
    head["idx"][0][0] += "X"  # a valid part under another market's name
    mislabeled = json.dumps(head).encode() + b"\n" + body
    path = tmp_path / "old.dharc.zst"
    now = 1_800_000_000
    with path.open("wb") as file:
        writer = ArchiveWriter(file, "l4", None, now)
        writer.message(L4_FRAMES[0], now)
        writer.message(ref_msg(head["block"], stream="l4"), now + 1)
        writer.document(head["block"], mislabeled, now + 2)
        writer.close()
    stream = open_replay([path], speed=0)
    with Recorder(stream, tmp_path / "new") as recorder:
        assert await blocks_of(stream) == []
    with recorder.files[0].open("rb") as file:
        fetches = [(r.kind, r.reference) for r in read_archive(file)[1] if r.kind in (K_DOCUMENT, K_FAILED)]
    assert fetches == [(K_FAILED, head["block"])]


async def test_record_an_unreadable_snapshot_as_a_failed_fetch(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A snapshot cut short doesn't stop the recording: it is a failed fetch, for the recorder as
    for the client, which takes the reference that came during it."""

    async def fetch(self: L2Stream, ref: Any) -> bytes | None:
        await asyncio.sleep(0.1)
        doc: bytes = msg(TYPE_SNAPSHOT, ref.block, {"BTC": frag([("100", "1", 1)], [])})
        return doc[:-8] if ref.block == 10 else doc  # cut off

    monkeypatch.setattr(L2Stream, "fetch", fetch)

    async def handler(ws: ServerConnection) -> None:
        for m in (msg(TYPE_L2, 11, {}), ref_msg(10), msg(TYPE_L2, 12, {}), ref_msg(11)):
            await ws.send(m)
        await asyncio.sleep(0.3)
        await ws.send(msg(TYPE_L2, 13, {}))
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        stream = L2Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}", route_search=False)
        with Recorder(stream, tmp_path) as rec:
            source = stream.blocks()
            live = [(await asyncio.wait_for(anext(source), 10)).block for _ in range(3)]
            await source.aclose()
    with rec.files[0].open("rb") as f:
        assert [(r.kind, r.reference) for r in read_archive(f)[1] if r.kind in (K_DOCUMENT, K_FAILED)] == [(K_FAILED, 10), (K_DOCUMENT, 11)]
    replay = L2Replay(rec.files, speed=0)
    assert await blocks_of(replay) == live == [11, 12, 13] and replay.state.failed_snapshots == stream.state.failed_snapshots == 1


class Fake:
    """What the recorder needs of a source besides its stream: markets, taps, a clock, and
    whose connection it came on (its own)."""

    coins = None
    rides = None

    def __init__(self) -> None:
        self.taps: list[Any] = []

    def clock(self) -> float:
        return time.time()


class FakeL2(Fake, L2Kind):
    """An L2 source whose snapshots come from ``docs``."""

    def __init__(self, docs: dict[int, bytes]) -> None:
        super().__init__()
        self.docs = docs

    async def fetch(self, ref: Any) -> bytes | None:
        return self.docs.get(ref.block)  # None: failed


async def test_new_file_every_hour(tmp_path: Path) -> None:
    hour = 1_800_000_000 // 3600 * 3600.0  # a full hour
    docs = {b: msg(TYPE_SNAPSHOT, b, {"BTC": frag([("100", "1", 1)], [])}) for b in (10, 20)}
    stream = FakeL2(docs)
    with Recorder(stream, tmp_path) as rec:  # type: ignore[arg-type]
        rec.connected(hour - 20)
        for b in range(11, 25):
            rec.message(envelope(msg(TYPE_L2, b, {})), hour - 20 + b)  # blocks 20.. arrive in the next hour
            if b == 11:
                rec.message(envelope(ref_msg(10)), hour - 8.5)
                rec.fetched(stream_ref(10), docs[10], hour - 8.4, stream)  # type: ignore[arg-type]
            if b == 22:
                rec.message(envelope(ref_msg(20)), hour + 2.5)  # the first reference of the new hour
        await asyncio.sleep(0.05)  # the recorder fetches the new file's snapshot itself
    first, second = rec.files
    assert first.name == "l2-2027-01-15T07.dharc.zst" and second.name == "l2-2027-01-15T08.dharc.zst"
    assert await blocks_of(L2Replay([first], speed=0)) == list(range(10, 25))[:13]
    assert await blocks_of(L2Replay([second], speed=0)) == [20, 21, 22, 23, 24]  # plays back on its own
    assert await blocks_of(L2Replay([first, second], speed=0)) == list(range(10, 25))


async def test_new_file_only_at_its_own_streams_reference(tmp_path: Path) -> None:
    """A reference of another stream, or without ``stream``, never starts a file: its document
    isn't this stream's (spec/archive.md section 3)."""
    hour = 1_800_000_000 // 3600 * 3600.0
    stream = FakeL2({20: msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [])})})
    with Recorder(stream, tmp_path) as rec:  # type: ignore[arg-type]
        rec.connected(hour - 5)
        rec.message(envelope(msg(TYPE_L2, 21, {})), hour + 1)
        rec.message(envelope(ref_msg(20, stream="future")), hour + 2)
        rec.message(envelope(json.dumps({**json.loads(ref_msg(20)), "stream": None})), hour + 2)
        assert len(rec.files) == 1
        rec.message(envelope(ref_msg(20)), hour + 3)
        await asyncio.sleep(0.05)
    assert len(rec.files) == 2


async def test_new_file_records_its_own_fetch(tmp_path: Path) -> None:
    """The recorder's fetch for a new file is written as that file's document (when it doesn't
    fail): played on its own, or after a file that never got in sync, the file starts with it."""
    hour = 1_800_000_000 // 3600 * 3600.0
    docs = {20: msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [])})}
    stream = FakeL2(docs)
    with Recorder(stream, tmp_path) as rec:  # type: ignore[arg-type]
        rec.connected(hour - 5)
        rec.message(envelope(msg(TYPE_L2, 19, {})), hour - 1)
        rec.message(envelope(ref_msg(18)), hour - 0.5)  # its fetch fails, without a record: playback stays waiting
        rec.message(envelope(msg(TYPE_L2, 21, {})), hour + 1)
        rec.message(envelope(ref_msg(20)), hour + 2)
        await asyncio.sleep(0.05)
        rec.message(envelope(ref_msg(19)), hour + 3)  # the next file's fetch fails: nothing is written
        stream.docs.clear()
        rec._tracks["l2"]._start(hour + 3600, stream_ref(19))
        await asyncio.sleep(0.05)
    with rec.files[1].open("rb") as f:
        assert [(r.kind, r.reference) for r in read_archive(f)[1] if r.kind not in (K_TEXT, K_BINARY)] == [(K_FILE_DOCUMENT, 20)]
    with rec.files[2].open("rb") as f:
        assert not {r.kind for r in read_archive(f)[1]} & {K_DOCUMENT, K_FILE_DOCUMENT}  # messages and the reference, no document
    assert await blocks_of(L2Replay([rec.files[1]], speed=0)) == [20, 21]
    assert await blocks_of(L2Replay(rec.files[:2], speed=0)) == [20, 21]  # never in sync before it: it starts playback


async def test_new_file_keeps_the_references_own_block(tmp_path: Path) -> None:
    """The reference arrives right after its own block (from a cache process, for example): the
    new file starts with that block, so played on its own the reference is usable."""
    hour = 1_800_000_000 // 3600 * 3600.0
    stream = FakeL2({20: msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [])})})
    with Recorder(stream, tmp_path) as rec:  # type: ignore[arg-type]
        rec.connected(hour - 5)
        rec.message(envelope(msg(TYPE_L2, 20, {})), hour - 1)
        rec.message(envelope(ref_msg(20)), hour + 1)
        await asyncio.sleep(0.05)
        rec.message(envelope(msg(TYPE_L2, 21, {})), hour + 2)
        rec.message(envelope(msg(TYPE_L2, 22, {})), hour + 3)
    assert await blocks_of(L2Replay([rec.files[1]], speed=0)) == [20, 21, 22]
    assert await blocks_of(L2Replay(rec.files, speed=0)) == [20, 21, 22]


async def test_new_file_without_an_unreadable_document(tmp_path: Path) -> None:
    """The recorder's own fetch for a new file brings a snapshot cut short: nothing is written for
    it, and recording goes on."""
    hour = 1_800_000_000 // 3600 * 3600.0
    stream = FakeL2({})
    stream.fetch = lambda ref: _cut_document()  # type: ignore[method-assign]
    with Recorder(stream, tmp_path) as rec:  # type: ignore[arg-type]
        rec.connected(hour - 5)
        rec.message(envelope(msg(TYPE_L2, 20, {})), hour - 1)
        rec.message(envelope(ref_msg(20)), hour + 1)
        await asyncio.sleep(0.05)
        rec.message(envelope(msg(TYPE_L2, 21, {})), hour + 2)
    with rec.files[1].open("rb") as f:
        assert [r.kind for r in read_archive(f)[1]] == [K_BINARY, K_TEXT, K_BINARY]  # block 20, the reference, block 21


async def test_new_file_without_a_document_the_client_cant_use(tmp_path: Path) -> None:
    """The recorder's own fetch for a new file brings a snapshot whose header and parts read fine
    but whose checksum disagrees with its levels: tried as the client would, it isn't written."""
    hour = 1_800_000_000 // 3600 * 3600.0
    bad = msg(TYPE_SNAPSHOT, 20, {"BTC": {"b": [["100", "1", 1]], "a": [], "c": 1}})
    stream = FakeL2({20: bad})
    with Recorder(stream, tmp_path) as rec:  # type: ignore[arg-type]
        rec.connected(hour - 5)
        rec.message(envelope(msg(TYPE_L2, 20, {})), hour - 1)
        rec.message(envelope(ref_msg(20)), hour + 1)
        await asyncio.sleep(0.05)
        rec.message(envelope(msg(TYPE_L2, 21, {})), hour + 2)
    with rec.files[1].open("rb") as f:
        assert [r.kind for r in read_archive(f)[1]] == [K_BINARY, K_TEXT, K_BINARY]  # no document


async def test_rerecord_a_snapshot_the_client_rejects_on_its_checksum_as_a_failed_fetch(tmp_path: Path) -> None:
    """A snapshot whose checksum disagrees with its levels: the client resyncs, the recording
    holds a failed fetch; the next one is recorded as it came."""
    path = tmp_path / "old.dharc.zst"
    now = 1_800_000_000
    with path.open("wb") as file:
        writer = ArchiveWriter(file, "l2", None, now)
        writer.message(msg(TYPE_L2, 11, {}), now)
        writer.message(ref_msg(10), now + 1)
        writer.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": {"b": [["100", "1", 1]], "a": [], "c": 1}}), now + 2)
        writer.message(msg(TYPE_L2, 12, {}), now + 3)
        writer.message(ref_msg(11), now + 4)
        writer.document(11, msg(TYPE_SNAPSHOT, 11, {"BTC": frag([("100", "1", 1)], [])}), now + 5)
        writer.message(msg(TYPE_L2, 13, {}), now + 6)
        writer.close()
    stream = open_replay([path], speed=0)
    with Recorder(stream, tmp_path / "new") as recorder:
        assert await blocks_of(stream) == [11, 12, 13]
    with recorder.files[0].open("rb") as file:
        fetches = [(r.kind, r.reference) for r in read_archive(file)[1] if r.kind in (K_DOCUMENT, K_FAILED)]
    assert fetches == [(K_FAILED, 10), (K_DOCUMENT, 11)]


async def _cut_document() -> bytes:
    doc: bytes = msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [])})
    return doc[:-8]


def test_files_never_overwritten(tmp_path: Path) -> None:
    """Recordings started in the same second (two recorders in one directory, or a restart)
    each get a file of their own, in the order they were started."""
    at = 1_800_000_000 // 3600 * 3600.0 + 10
    recs = [Recorder(FakeL2({}), tmp_path) for _ in range(3)]  # type: ignore[arg-type]
    for i, rec in enumerate(recs):
        rec.message(envelope(msg(TYPE_L2, 11 + i, {})), at + i / 10)
    for rec in recs:
        rec.close()
    names = [rec.files[0].name for rec in recs]
    assert names == ["l2-2027-01-15T08.dharc.zst", f"l2-2027-01-15T08-{int(at)}.dharc.zst", f"l2-2027-01-15T08-{int(at) + 1}.dharc.zst"]
    assert sorted(names, key=file_order) == names
    for i, rec in enumerate(recs):
        with rec.files[0].open("rb") as f:
            assert [r.message() for r in read_archive(f)[1]] == [msg(TYPE_L2, 11 + i, {})]


async def test_record_a_replay(tmp_path: Path) -> None:
    """A replay records like the live stream: cut down to some markets, the recording plays back
    the same blocks, each hour's file on its own too (its document taken from the replay's), and
    without the copies the replayed files start with."""
    hour = 1_800_000_000 // 3600 * 3600.0
    both = {"BTC": frag([("100", "1", 1)], []), "ETH": frag([("1", "1", 1)], [])}
    docs = {b: msg(TYPE_SNAPSHOT, b, both) for b in (10, 20)}
    stream = FakeL2(docs)
    with Recorder(stream, tmp_path / "all") as source:  # type: ignore[arg-type]
        source.connected(hour - 20)
        for b in range(11, 25):
            source.message(envelope(msg(TYPE_L2, b, {"ETH": whole([("1", str(b), 1)])})), hour - 20 + b)
            if b == 11:
                source.message(envelope(ref_msg(10)), hour - 8.5)
                source.fetched(stream_ref(10), docs[10], hour - 8.4, stream)  # type: ignore[arg-type]
            if b == 22:
                source.message(envelope(ref_msg(20)), hour + 2.5)
        await asyncio.sleep(0.05)
    replay = L2Replay(source.files, coins=["BTC"], speed=0)
    with Recorder(replay, tmp_path / "btc") as rec:
        played = await blocks_of(replay)
    assert [f.name for f in rec.files] == [f.name for f in source.files]
    with rec.files[1].open("rb") as f:
        head, records = read_archive(f)
        kinds = [r.kind for r in records]
    assert head.coins == ("BTC",) and kinds.count(K_FILE_DOCUMENT) == 1
    again = L2Replay(rec.files, speed=0)
    assert await blocks_of(again) == played == list(range(10, 25)) and set(again.books) == {"BTC"}
    assert await blocks_of(L2Replay([rec.files[1]], speed=0)) == [20, 21, 22, 23, 24]
    with rec.files[0].open("rb") as f:
        texts = [r.message() for r in read_archive(f)[1] if r.kind == K_TEXT]
    assert len(texts) == len(set(texts))  # nothing twice

    later = L2Replay([source.files[1]], speed=0)  # a later hour on its own: it starts from its document for the file
    with Recorder(later, tmp_path / "later") as rec:
        played = await blocks_of(later)
    assert played == [20, 21, 22, 23, 24] and await blocks_of(L2Replay(rec.files, speed=0)) == played


async def test_record_a_replay_of_other_markets_within_the_hour(tmp_path: Path) -> None:
    """A file of other markets starts a file of its own, also within one hour: under the header
    of the file before, its markets would be filtered out on playback."""
    hour = 1_800_000_000 // 3600 * 3600.0
    files = []
    # the same blocks: a file of other markets may overlap the one before (a new connection)
    for name, coin, t, b in (("a", "BTC", hour + 1, 10), ("b", "ETH", hour + 10, 10)):
        path = tmp_path / f"l2-{name}.dharc.zst"
        w = ArchiveWriter(path.open("wb"), "l2", [coin], t)
        if name == "a":  # the second file starts at its reference, with no new-connection record
            w.connected(t)
        w.message(msg(TYPE_L2, b + 1, {}), t + 1)
        w.message(ref_msg(b), t + 1.5)
        w.document(b, msg(TYPE_SNAPSHOT, b, {coin: frag([("100", "1", 1)], [])}), t + 1.6)
        w.message(msg(TYPE_L2, b + 2, {coin: whole([("100", "2", 1)])}), t + 2)
        w.close()
        files.append(path)
    replay = L2Replay(files, speed=0)
    with Recorder(replay, tmp_path / "out") as rec:
        played = await blocks_of(replay)
    coins = []
    for path in rec.files:
        with path.open("rb") as f:
            coins.append(read_archive(f)[0].coins)
    assert coins == [("BTC",), ("ETH",)]
    again = L2Replay(rec.files, speed=0)
    assert await blocks_of(again) == played == [10, 11, 12, 10, 11, 12] and set(again.books) == {"ETH"}


async def test_record_a_replay_with_another_streams_frame(tmp_path: Path) -> None:
    """Another stream's frame in an L2 file is recorded again, but never taken for its block:
    the real message of that block after it is recorded too."""
    docs = {10: msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])})}
    stream = FakeL2(docs)
    with Recorder(stream, tmp_path / "all") as source:  # type: ignore[arg-type]
        source.connected(1.0)
        source.message(envelope(msg(TYPE_L2, 11, {})), 2.0)
        source.message(envelope(ref_msg(10)), 2.5)
        source.fetched(stream_ref(10), docs[10], 2.6, stream)  # type: ignore[arg-type]
        for b in (12, 13):
            source.message(envelope(b'{"type":"%s","block":%d}\n' % (b"posmap" if b == 12 else b"future", b)), 3.0)
            source.message(envelope(msg(TYPE_L2, b, {})), 3.0)
    assert await blocks_of(L2Replay(source.files, speed=0)) == [10, 11, 12, 13]
    replay = L2Replay(source.files, speed=0)
    with Recorder(replay, tmp_path / "again") as rec:
        await blocks_of(replay)
    assert await blocks_of(L2Replay(rec.files, speed=0)) == [10, 11, 12, 13]


class FakeL4(Fake, L4Kind):
    """An L4 source: the keyframe of the vectors."""

    async def fetch(self, ref: Any) -> Keyframe:
        return Keyframe.from_document(L4_DOC)


class FakePos(Fake, PMKind):
    """A PositionMap source: the keyframe of the vectors."""

    async def fetch(self, ref: Any) -> PMKeyframe:
        return PMKeyframe.from_document(PM_DOC)


@pytest.mark.parametrize("name", ["l4", "posmap"])
async def test_new_file_of_frames_plays_back_on_its_own(name: str, tmp_path: Path) -> None:
    """At the first keyframe reference of the hour the new file starts with the frames after its
    block, the reference and the recorder's keyframe: it plays back on its own, and after a
    file that never got in sync."""
    hour = 1_800_000_000 // 3600 * 3600.0
    stream, doc, frames = (FakeL4(), L4_DOC, L4_FRAMES) if name == "l4" else (FakePos(), PM_DOC, PM_FRAMES)
    head = json.loads(doc.split(b"\n", 1)[0])
    reference = json.dumps(
        {"type": "snapshot_ref", "stream": name, "block": head["block"], "time": head["time"], "sent": 1, "url": "http://x/kf"}
    )
    with Recorder(stream, tmp_path) as rec:  # type: ignore[arg-type]
        rec.connected(hour - 5)
        rec.message(envelope(frames[0]), hour - 2)
        rec.message(envelope(frames[1]), hour - 1)
        rec.message(envelope(reference), hour + 1)
        await asyncio.sleep(0.05)
        rec.message(envelope(frames[2]), hour + 2)
    first, second = rec.files
    with second.open("rb") as f:
        assert [r.kind for r in read_archive(f)[1]] == [K_BINARY, K_BINARY, K_TEXT, K_FILE_DOCUMENT, K_BINARY]
    assert await blocks_of(open_replay([second], speed=0)) == [head["block"] + i for i in range(4)]
    assert await blocks_of(open_replay([first, second], speed=0)) == [head["block"] + i for i in range(4)]  # never in sync before


def stream_ref(block: int) -> SnapshotRef:
    return SnapshotRef(block, "1970-01-01T00:00:01.5", 1000, f"https://snapshots.example/l2/v2/{block}.bin")
