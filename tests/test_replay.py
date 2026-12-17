"""Replay source (spec/archive.md section 4) and the live tap the recorder uses."""

from __future__ import annotations

import asyncio
import io
import json
import time
from dataclasses import dataclass
from http.client import IncompleteRead
from pathlib import Path
from typing import Any, ClassVar

import pytest
from helpers import L4_DOC, L4_FRAMES, PM_DOC, PM_FRAMES, VECTORS, Snapshots, as_version_2, frag, l4_streamer, msg, ref_msg, whole
from websockets.asyncio.server import serve

from datahose.hyperliquid import sources
from datahose.hyperliquid.core.archive import K_DOCUMENT, K_FAILED, K_TEXT, ArchiveError, ArchiveWriter, read_archive
from datahose.hyperliquid.core.envelope import Envelope
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_SNAPSHOT, UnknownVersion
from datahose.hyperliquid.core.l4 import Keyframe
from datahose.hyperliquid.live import L4Stream
from datahose.hyperliquid.replay import L2Replay, L4Replay, open_replay

VECTOR = json.loads((VECTORS / "archive" / "l4.json").read_text())
FILE = VECTORS / "archive" / "l4.dharc.zst"


async def collect(stream: Any, n: int | None = None) -> list[Any]:
    out = []
    async for b in stream.blocks():
        out.append(b)
        if n is not None and len(out) == n:
            break
    return out


async def test_vector() -> None:
    stream = open_replay([FILE], speed=0)
    assert isinstance(stream, L4Replay)
    blocks = await collect(stream)
    assert [b.block for b in blocks] == VECTOR["blocks"] and blocks[0].snapshot
    assert set(stream.books) == {"W", "xyz:PLATINUM"} and stream.state.errors == 0
    assert blocks[1].received == VECTOR["records"][1]["received"] / 1e9  # recorded times, not now


async def test_one_blocks_reader_at_a_time() -> None:
    # a second reader would take the first one's blocks and restart the replay under it (as in Rust)
    stream = open_replay([FILE], speed=0)
    first = stream.blocks()
    await anext(first)
    second = stream.blocks()
    with pytest.raises(ValueError, match="being read already"):
        await anext(second)
    await anext(first)  # the first one reads on
    await first.aclose()
    assert len(await collect(stream)) == len(VECTOR["blocks"])  # once it is done, a new one may read


async def test_the_claim_lasts_until_the_source_has_cleaned_up() -> None:
    from datahose.hyperliquid.stream import _claimed

    stream = open_replay([FILE], speed=0)
    cleaning, done = asyncio.Event(), asyncio.Event()

    async def source() -> Any:
        try:
            yield 1
            yield 2
        finally:
            cleaning.set()
            await done.wait()

    first = _claimed([stream], source(), alone=True)
    await anext(first)
    closing = asyncio.create_task(first.aclose())
    await cleaning.wait()
    with pytest.raises(ValueError, match="being read already"):
        await anext(stream.blocks())
    done.set()
    await closing
    assert stream._reading is False


async def test_without_events() -> None:
    """events=False: the same blocks, books and changed markets, without diffs and statuses."""
    reference = open_replay([FILE], speed=0)
    full = await collect(reference)
    for stream in (open_replay([FILE], speed=0, events=False), sources.open_source(f"replay:{FILE}", events=False)):
        assert isinstance(stream, L4Replay)
        blocks = await collect(stream)
        assert [(b.block, b.changed, b.trades) for b in blocks] == [(b.block, b.changed, b.trades) for b in full]
        assert not any(b.diffs or b.statuses for b in blocks) and any(b.diffs for b in full)
        assert {c: b.checksum for c, b in stream.books.items()} == {c: b.checksum for c, b in reference.books.items()}


async def test_coins_and_speed() -> None:
    stream = open_replay([FILE], coins=["W"], speed=50)
    started = time.monotonic()
    blocks = await collect(stream)
    span = blocks[-1].received - blocks[0].received  # from the snapshot on: the lead-in plays at once
    assert time.monotonic() - started >= span / 50 * 0.9  # paced
    assert set(stream.books) == {"W"} and all(d["coin"] == "W" for b in blocks for d in b.diffs)


async def test_the_lead_in_plays_at_once(tmp_path: Path) -> None:
    """At speed 1, what comes before the first snapshot (here 2 s of it) plays at once; from the
    snapshot on, the recorded pace, measured from it, pause included."""
    path = tmp_path / "l2.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.connected(1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    for i in range(9):
        w.message(msg(TYPE_L2, 12 + i, {}), 1.3 + i / 10)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}), 3.0)
    for n, at in ((21, 3.2), (22, 3.4), (23, 3.8)):  # a pause before the last
        w.message(msg(TYPE_L2, n, {}), at)
    w.close()
    started = time.monotonic()
    got = []
    async for b in L2Replay([path], speed=1).blocks():
        got.append((b.block, time.monotonic() - started))
    assert [n for n, _ in got] == list(range(10, 24))
    assert got[0][1] < 0.5  # not the 2 s the client waited live
    paced = got[-1][1] - got[0][1]
    assert 0.8 * 0.9 <= paced < 0.8 + 0.5, paced  # from the snapshot's record, not the first one
    # a program slow to take the snapshot doesn't push the pace back: block 21 is due 0.2 s after it
    started = time.monotonic()
    async for b in L2Replay([path], speed=1).blocks():
        if b.block == 10:
            await asyncio.sleep(0.3)
        elif b.block == 21:
            assert time.monotonic() - started < 0.3 + 0.15
            break


async def test_files_play_as_one_and_damage(tmp_path: Path) -> None:
    """Two hours one after the other; a file cut off plays back what came before it."""
    first, second = tmp_path / "a.dharc.zst", tmp_path / "b.dharc.zst"
    snap = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])})
    w = ArchiveWriter(first.open("wb"), "l2", None, 1.0)
    w.connected(1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, snap, 1.3)
    w.message(msg(TYPE_L2, 12, {}), 1.4)
    w.close()
    w = ArchiveWriter(second.open("wb"), "l2", None, 2.0)
    w.message(msg(TYPE_L2, 12, {}), 2.0)  # the overlap: a repeat
    w.message(msg(TYPE_L2, 13, {}), 2.1)
    w.flush()
    w.message(msg(TYPE_L2, 14, {}) * 50, 2.2)
    w.close()
    second.write_bytes(second.read_bytes()[:-10])
    stream = L2Replay([first, second], speed=0)
    assert [b.block for b in await collect(stream)] == [10, 11, 12, 13] and stream.books["BTC"].best(0) == ("100", "1", 1)


@pytest.mark.parametrize(("kind", "data"), [(K_TEXT, b"\xff not text"), (K_DOCUMENT, b"short"), (K_FAILED, b"")])
async def test_damaged_records_end_the_file_like_framing_damage(kind: int, data: bytes, tmp_path: Path) -> None:
    """A record whose content can't be what its kind says is damage: playback keeps what came
    before, says which file, and goes on with the next one."""
    first, second = tmp_path / "a.dharc.zst", tmp_path / "b.dharc.zst"
    w = ArchiveWriter(first.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}), 1.3)
    w._write(kind, 1.4, data)
    w.message(msg(TYPE_L2, 12, {}), 1.5)  # after the damage: not played
    w.close()
    w = ArchiveWriter(second.open("wb"), "l2", None, 2.0)
    w.message(msg(TYPE_L2, 13, {}), 2.1)  # a gap: resync, then the next snapshot
    w.message(ref_msg(12), 2.2)
    w.document(12, msg(TYPE_SNAPSHOT, 12, {"BTC": whole([("100", "2", 1)])}), 2.3)
    w.close()
    s = L2Replay([first, second], speed=0)
    assert [b.block for b in await collect(s)] == [10, 11, 12, 13] and s.state.gaps == 1
    assert len(s.damaged) == 1 and s.damaged[0].startswith("a.dharc.zst: damaged file")
    await collect(s)
    assert len(s.damaged) == 1  # played again: counted again, not twice


async def test_a_file_without_a_header_is_skipped(tmp_path: Path) -> None:
    """A recording that stopped right after opening its file leaves it empty (or cut inside the
    header): playback says so and goes on with the next file."""
    every = {"BTC": BTC}
    a = _hour(tmp_path / "a.dharc.zst", None, 10, every, 1.0)
    empty = tmp_path / "b.dharc.zst"
    empty.write_bytes(b"")
    cut = tmp_path / "c.dharc.zst"
    cut.write_bytes(_hour(tmp_path / "x.dharc.zst", None, 0, every, 0.0).read_bytes()[:5])
    d = _hour(tmp_path / "d.dharc.zst", None, 20, every, 3.0)
    s = L2Replay([empty, a, cut, d], speed=0)
    assert [b.block for b in await collect(s)] == [10, 11, 20, 21]
    assert [x.split(":")[0] for x in s.damaged] == ["b.dharc.zst", "c.dharc.zst"]
    assert isinstance(open_replay([empty, a], speed=0), L2Replay)  # the stream: from the first file with a header


def test_merge_times_never_go_back(tmp_path: Path) -> None:
    """The repeats at the start of an hour's file keep their first times: merged with another
    series, a record goes by the latest time of its series so far, in file order."""
    first, second = tmp_path / "a.dharc.zst", tmp_path / "b.dharc.zst"
    w = ArchiveWriter(first.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.0)
    w.message(msg(TYPE_L2, 12, {}), 3.0)
    w.close()
    w = ArchiveWriter(second.open("wb"), "l2", None, 3.5)
    w.message(msg(TYPE_L2, 12, {}), 3.0)  # the repeat, with its first time
    w.message(msg(TYPE_L2, 13, {}), 2.0)  # the clock set back
    w.message(msg(TYPE_L2, 14, {}), 4.0)
    w.close()
    got = [(at, r.received) for at, _, r, _, _ in L2Replay([first, second], speed=0)._records()]
    assert got == [(1.0, 1.0), (3.0, 3.0), (3.0, 3.0), (3.0, 2.0), (4.0, 4.0)]


def test_version_2_records_read_as_version_3(tmp_path: Path) -> None:
    """References and statuses without ``stream`` (or ``null``) are the file's stream's, their
    ``type`` spelled with escapes too; a switch names its stream in ``stream`` (spec/archive.md
    section 2). Version 3 records stay as written."""
    path = tmp_path / "old.dharc.zst"
    ref = {"type": "snapshot_ref", "block": 10, "time": "t", "sent": 1, "url": "u"}
    status = {"type": "stream_status", "state": "delayed", "delayedS": 5, "sent": 1}
    switch = {"type": "notice", "id": "n", "level": "info", "text": "x", "sent": 1, "switch": {"channel": "l2", "v": 2, "at": 1}}
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    for m in (ref, {**ref, "stream": None}, {**ref, "stream": "posmap"}, status, {**status, "stream": None}, switch):
        w.message(json.dumps(m), 1.0)
    w.message('{"type":"snapshot\\u005fref","block":11,"time":"t","sent":1,"url":"u","x":"\\ud800"}', 1.0)  # escapes: still one
    w.close()
    as_version_2(path)
    with path.open("rb") as f:
        head, records = read_archive(f)
        got = [json.loads(r.data) for r in records]
    assert head.stream == "l2"
    assert [m.get("stream") for m in got[:5]] == ["l2", "l2", "posmap", "l2", "l2"]
    assert got[5]["switch"] == {"stream": "l2", "v": 2, "at": 1}
    assert got[6]["stream"] == "l2" and got[6]["x"] == "\ud800"


async def test_wrong_stream() -> None:
    with pytest.raises(ArchiveError, match="holds the l4 stream"):
        await collect(L2Replay([FILE], speed=0))


async def test_tap_sees_what_the_stream_receives(snapshots: Snapshots) -> None:
    seen: list[tuple[str, Any]] = []

    class Tap:
        def connected(self, received: float) -> None:
            seen.append(("connected", None))

        def message(self, env: Envelope, received: float) -> None:
            seen.append(("message", env.raw))

        def fetched(self, ref: Any, content: Any, received: float, stream: Any) -> None:
            seen.append(("fetched", content))

    async with serve(l4_streamer(snapshots), "localhost", 0) as server:
        s = L4Stream(url=f"ws://localhost:{server.sockets[0].getsockname()[1]}")
        s.taps.append(Tap())
        blocks = s.blocks()
        for _ in range(6):
            await asyncio.wait_for(anext(blocks), 10)
        await blocks.aclose()
    assert seen[0] == ("connected", None) and [m for k, m in seen[1:4]] == L4_FRAMES[:3]
    fetched = [c for k, c in seen if k == "fetched"]
    assert len(fetched) == 1 and Keyframe.from_document(s.document(fetched[0])) == Keyframe.from_document(L4_DOC)


async def test_sample(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    url = snapshots.add_raw("/sample/l4.dharc.zst", FILE.read_bytes())
    monkeypatch.setattr(sources, "SAMPLE_URL", url.replace("/l4.dharc.zst", "/{stream}.dharc.zst"))
    stream = sources.open_source("sample", streams="l4", speed=0)
    assert [b.block for b in await collect(stream)] == VECTOR["blocks"]
    assert (tmp_path / "datahose" / "hyperliquid" / "sample" / "l4.dharc.zst").read_bytes() == FILE.read_bytes()
    snapshots.docs.clear()  # kept: no second download
    assert isinstance(sources.open_source("sample", streams="l4"), L4Replay)
    with pytest.raises(sources.SourceError, match="there is no l2 sample"):
        sources.open_source("sample")


def test_sample_cut_off(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A download whose connection ends early leaves nothing behind."""

    class CutOff(io.BytesIO):
        headers: ClassVar = {"Content-Length": "100"}

    class MidChunk(CutOff):
        def read(self, size: int | None = -1) -> bytes:
            raise IncompleteRead(b"12", 3)

    class Complete(CutOff):
        headers: ClassVar = {"Content-Length": "005"}

    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    folder = tmp_path / "datahose" / "hyperliquid" / "sample"
    for response, why in ((CutOff(b"12345"), "got 5 of 100 bytes"), (MidChunk(), "IncompleteRead")):
        monkeypatch.setattr(sources, "open_url", lambda request, timeout, r=response: r)
        with pytest.raises(sources.SourceError, match=why):
            sources.sample_file("l4", "http://127.0.0.1:1/l4.dharc.zst")
        assert list(folder.iterdir()) == []
    monkeypatch.setattr(sources, "open_url", lambda request, timeout: Complete(b"12345"))
    assert sources.sample_file("l4", "http://127.0.0.1:1/l4.dharc.zst").read_bytes() == b"12345"


def test_sample_too_large(snapshots: Snapshots, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A download that turns out too large leaves nothing behind."""
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    url = snapshots.add_raw("/sample/l4.dharc.zst", FILE.read_bytes())
    monkeypatch.setattr(sources, "SAMPLE_MAX_BYTES", 100)
    with pytest.raises(sources.SourceError, match="larger than expected"):
        sources.sample_file("l4", url)
    assert list((tmp_path / "datahose" / "hyperliquid" / "sample").iterdir()) == []


async def test_a_failed_fetch_ends_the_fetch(tmp_path: Path) -> None:
    """After a failed fetch the client takes the next reference: its document is loaded."""
    path = tmp_path / "l2.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.failed(10, 1.3)
    w.message(msg(TYPE_L2, 12, {}), 1.4)
    w.message(ref_msg(11), 1.5)
    w.document(11, msg(TYPE_SNAPSHOT, 11, {"BTC": frag([("100", "1", 1)], [])}), 1.7)
    w.message(msg(TYPE_L2, 13, {}), 1.8)
    w.close()
    s = L2Replay([path], speed=0)
    blocks = await collect(s)
    assert [b.block for b in blocks] == [11, 12, 13] and s.state.errors == 0


async def test_a_file_on_its_own_takes_the_clients_later_fetch(tmp_path: Path) -> None:
    """A new file, played on its own, starts waiting where the client was in sync: its first
    reference's fetch (the recorder's) fails, and the client, after a checksum mismatch, fetched
    a later reference. Playback loads that one, though it came while the first was pending."""
    path = tmp_path / "l2.dharc.zst"
    bad = msg(TYPE_L2, 23, {"BTC": frag([("100", "1", 1)], [], checksum=1)})  # a checksum the client disagreed with
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    for i, m in enumerate([msg(TYPE_L2, 21, {}), ref_msg(20), msg(TYPE_L2, 22, {}), bad, msg(TYPE_L2, 24, {}), ref_msg(23)]):
        w.message(m, 1.1 + i / 10)
    w.document(23, msg(TYPE_SNAPSHOT, 23, {"BTC": frag([("100", "1", 1)], [])}), 2.0)
    w.message(msg(TYPE_L2, 25, {}), 2.1)
    w.close()
    assert [b.block for b in await collect(L2Replay([path], speed=0))] == [23, 24, 25]


async def test_a_gap_while_fetching_takes_the_next_reference(tmp_path: Path) -> None:
    """A file's first fetch (the recorder's) ends late, after a gap and the next reference: the
    gap made it useless, so playback took that reference and loads its document."""
    path = tmp_path / "l2.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 21, {}), 1.1)
    w.message(ref_msg(20), 1.2)
    w.message(msg(TYPE_L2, 31, {}), 1.3)  # a gap
    w.message(ref_msg(30), 1.4)
    w.failed(20, 1.5)
    w.document(30, msg(TYPE_SNAPSHOT, 30, {"BTC": frag([("100", "1", 1)], [])}), 1.6)
    w.message(msg(TYPE_L2, 32, {}), 1.7)
    w.close()
    assert [b.block for b in await collect(L2Replay([path], speed=0))] == [30, 31, 32]


async def test_a_document_of_a_dropped_fetch_is_not_read(tmp_path: Path) -> None:
    """A gap made the pending keyframe useless: its document, here of a version this client can't
    read, is ignored instead of stopping playback."""
    head = json.loads(L4_DOC.split(b"\n", 1)[0])
    path = tmp_path / "l4.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l4", None, 1.0)
    w.message(L4_FRAMES[0], 1.1)
    w.message(
        json.dumps({"type": "snapshot_ref", "stream": "l4", "block": head["block"], "time": head["time"], "sent": 1, "url": "http://x/kf"}),
        1.2,
    )
    w.message(L4_FRAMES[5], 1.3)  # a gap
    w.document(head["block"], L4_DOC.replace(b'"v":6', b'"v":7', 1), 1.4)
    w.close()
    s = L4Replay([path], speed=0)
    assert await collect(s) == [] and s.state.fetching is None


async def test_a_later_file_starts_playback_that_never_got_in_sync(tmp_path: Path) -> None:
    """The first file's own fetch failed (nothing to start from); the next file's document,
    fetched for it, starts playback of both, as it does the second file on its own."""
    first, second = tmp_path / "a.dharc.zst", tmp_path / "b.dharc.zst"
    w = ArchiveWriter(first.open("wb"), "l2", None, 1.0)
    for i, b in enumerate(range(11, 20)):
        w.message(msg(TYPE_L2, b, {}), 1.1 + i / 100)
    w.message(ref_msg(10), 1.2)  # its fetch failed: no record
    w.message(msg(TYPE_L2, 20, {}), 1.3)
    w.close()
    w = ArchiveWriter(second.open("wb"), "l2", None, 2.0)
    w.message(msg(TYPE_L2, 21, {}), 2.1)
    w.message(ref_msg(20), 2.2)
    w.message(msg(TYPE_L2, 22, {}), 2.3)
    w.file_document(20, msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [])}), 2.4)
    w.message(msg(TYPE_L2, 23, {}), 2.5)
    w.close()
    alone = [b.block for b in await collect(L2Replay([second], speed=0))]
    assert alone == [b.block for b in await collect(L2Replay([first, second], speed=0))] == [20, 21, 22, 23]


async def test_a_rejected_snapshot_isnt_in_sync(tmp_path: Path) -> None:
    """The first file's document fails its checksum (a resync): playback never got in sync, so
    the next file's own document starts it, as it does the second file on its own."""
    first, second = tmp_path / "a.dharc.zst", tmp_path / "b.dharc.zst"
    w = ArchiveWriter(first.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [], checksum=1)}), 1.3)
    for i, b in enumerate(range(12, 21)):
        w.message(msg(TYPE_L2, b, {}), 1.4 + i / 100)
    w.close()
    w = ArchiveWriter(second.open("wb"), "l2", None, 2.0)
    w.message(msg(TYPE_L2, 21, {}), 2.1)
    w.message(ref_msg(20), 2.2)
    w.message(msg(TYPE_L2, 22, {}), 2.3)
    w.file_document(20, msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [])}), 2.4)
    w.message(msg(TYPE_L2, 23, {}), 2.5)
    w.close()
    s = L2Replay([first, second], speed=0)
    assert [b.block for b in await collect(s)] == [20, 21, 22, 23] and s.state.mismatches == 1


async def test_a_rejected_document_for_the_file_changes_nothing(tmp_path: Path) -> None:
    """The recorder's document for the file fails its checksum: playback goes on as without it,
    and loads the client's snapshot of a reference that came before it."""
    path = tmp_path / "l2.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    for i, m in enumerate([msg(TYPE_L2, 21, {}), ref_msg(20), msg(TYPE_L2, 22, {}), ref_msg(21)]):
        w.message(m, 1.1 + i / 10)
    w.file_document(20, msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [], checksum=1)}), 1.5)
    w.document(21, msg(TYPE_SNAPSHOT, 21, {"BTC": frag([("100", "1", 1)], [])}), 1.6)
    w.message(msg(TYPE_L2, 23, {}), 1.7)
    w.close()
    s = L2Replay([path], speed=0)
    assert [b.block for b in await collect(s)] == [21, 22, 23] and s.state.snapshots == 1


async def test_a_later_files_document_is_ignored_once_in_sync(tmp_path: Path) -> None:
    """Playback was in sync, then lost it (a gap): the next file's own document isn't used, as the
    client didn't have it live; played on its own, the file starts with it."""
    first, second = tmp_path / "a.dharc.zst", tmp_path / "b.dharc.zst"
    w = ArchiveWriter(first.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {}), 1.3)
    w.message(msg(TYPE_L2, 12, {}), 1.4)
    w.message(msg(TYPE_L2, 15, {}), 1.5)  # a gap
    w.close()
    w = ArchiveWriter(second.open("wb"), "l2", None, 2.0)
    w.message(msg(TYPE_L2, 16, {}), 2.1)
    w.message(ref_msg(15), 2.2)
    w.file_document(15, msg(TYPE_SNAPSHOT, 15, {}), 2.3)
    w.message(msg(TYPE_L2, 17, {}), 2.4)
    w.close()
    assert [b.block for b in await collect(L2Replay([first, second], speed=0))] == [10, 11, 12]
    assert [b.block for b in await collect(L2Replay([second], speed=0))] == [15, 16, 17]


async def test_files_of_other_markets_start_again(tmp_path: Path) -> None:
    """A file recorded for other markets doesn't continue the books of the one before, even
    when its blocks do: ETH would stay at its last state, as nothing about it comes."""
    first, second = tmp_path / "a.dharc.zst", tmp_path / "b.dharc.zst"
    btc, eth = frag([("100", "1", 1)], []), frag([("1", "1", 1)], [])
    w = ArchiveWriter(first.open("wb"), "l2", ["BTC", "ETH"], 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": btc, "ETH": eth}), 1.3)
    w.message(msg(TYPE_L2, 12, {}), 1.4)
    w.close()
    w = ArchiveWriter(second.open("wb"), "l2", ["BTC"], 2.0)
    w.message(msg(TYPE_L2, 13, {}), 2.1)
    w.message(ref_msg(12), 2.2)
    w.document(12, msg(TYPE_SNAPSHOT, 12, {"BTC": btc}), 2.3)
    w.message(msg(TYPE_L2, 14, {}), 2.4)
    w.close()
    s = L2Replay([first, second], speed=0)
    blocks = await collect(s)
    assert [b.block for b in blocks if b.snapshot] == [10, 12] and set(s.books) == {"BTC"}


async def test_markets_of_the_recording(tmp_path: Path) -> None:
    """Snapshots hold every market: a replay keeps those the recording asked for, as live."""
    path = tmp_path / "l2.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", ["BTC"], 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], []), "ETH": frag([("1", "1", 1)], [])}), 1.3)
    w.close()
    s = L2Replay([path], speed=0)
    assert s.coins == ["BTC"]
    await collect(s)
    assert set(s.books) == {"BTC"}
    s = L2Replay([path], coins=["ETH"], speed=0)
    await collect(s)
    assert set(s.books) == {"ETH"}


@pytest.mark.parametrize("for_the_file", [False, True])
async def test_books_are_those_of_each_block(for_the_file: bool, tmp_path: Path) -> None:
    """Blocks buffered before the document are applied one at a time, as they are taken (also
    after a document for the file, which is tried first)."""
    path = tmp_path / "l2.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {"BTC": whole([("100", "2", 1)])}), 1.1)
    w.message(msg(TYPE_L2, 12, {"BTC": whole([("100", "3", 1)])}), 1.2)
    w.message(ref_msg(10), 1.3)
    doc = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])})
    (w.file_document if for_the_file else w.document)(10, doc, 1.4)
    w.close()
    s = L2Replay([path], speed=0)
    seen = [(b.block, s.state.block, s.books["BTC"].best(0)) async for b in s.blocks()]
    assert seen == [(10, 10, ("100", "1", 1)), (11, 11, ("100", "2", 1)), (12, 12, ("100", "3", 1))]


def _hour(path: Path, coins: list[str] | None, block: int, books: dict[str, Any], at: float) -> Path:
    """A file of ``coins``: a snapshot of ``books`` at ``block``, then the next block."""
    w = ArchiveWriter(path.open("wb"), "l2", coins, at)
    w.message(msg(TYPE_L2, block + 1, {}), at + 0.1)
    w.message(ref_msg(block), at + 0.2)
    w.document(block, msg(TYPE_SNAPSHOT, block, books), at + 0.3)
    w.close()
    return path


BTC, ETH, SOL = frag([("100", "1", 1)], []), frag([("1", "1", 1)], []), frag([("5", "1", 1)], [])


@pytest.mark.parametrize(
    ("first", "second", "asked", "books"),
    [
        (["BTC"], ["ETH"], None, {"ETH"}),  # other markets: the second file's
        (["BTC", "ETH"], ["ETH", "SOL"], None, {"ETH", "SOL"}),  # overlapping
        (["BTC"], None, None, {"BTC", "ETH", "SOL"}),  # then every market
        (None, ["ETH"], None, {"ETH"}),  # every market, then one
        (["BTC"], ["ETH", "SOL"], ["SOL"], {"SOL"}),  # asked for: those, whatever the files hold
    ],
)
async def test_each_file_its_own_markets(
    first: list[str] | None, second: list[str] | None, asked: list[str] | None, books: set[str], tmp_path: Path
) -> None:
    """Without markets asked for, each file's books are those of the markets it was recorded
    for, not the first file's (snapshots hold every market)."""
    every = {"BTC": BTC, "ETH": ETH, "SOL": SOL}
    a = _hour(tmp_path / "a.dharc.zst", first, 10, every, 1.0)
    b = _hour(tmp_path / "b.dharc.zst", second, 20, every, 2.0)
    s = L2Replay([a, b], coins=asked, speed=0)
    assert [b.block for b in await collect(s)] == [10, 11, 20, 21] and set(s.books) == books
    again = await collect(s, 1)  # played again: from the first file's markets on
    assert again[0].block == 10 and set(s.books) == (set(first or every) if asked is None else set(asked) & set(every))


@dataclass(frozen=True)
class Kit:
    """A stream's material for archive files: block messages from block ``k`` + 1 on, and
    documents of block ``k`` (the one keyframe the L4 and PositionMap vectors have)."""

    stream: str
    k: int
    frames: list[str] | list[bytes]
    doc: bytes
    newer: bytes  # the same document, of a version this client doesn't read

    def ref(self, block: int) -> str:
        return json.dumps(
            {
                "type": "snapshot_ref",
                "stream": self.stream,
                "block": block,
                "time": "1970-01-01T00:00:01.5",
                "sent": 1,
                "url": f"http://x/{block}",
            }
        )

    def file(self, path: Path, *records: tuple[Any, ...]) -> Path:
        """An archive of these records: ``("frame", i)``, ``("ref", block)``, ``("doc"/"file_doc",
        block, bytes)``, ``("failed", block)``, ``("connected",)``."""
        w = ArchiveWriter(path.open("wb"), self.stream, None, 1.0)
        for i, (kind, *args) in enumerate(records):
            at = 1.0 + i / 100
            if kind == "frame":
                w.message(self.frames[args[0]], at)
            elif kind == "ref":
                w.message(self.ref(args[0]), at)
            elif kind == "doc":
                w.document(args[0], args[1], at)
            elif kind == "file_doc":
                w.file_document(args[0], args[1], at)
            elif kind == "failed":
                w.failed(args[0], at)
            else:
                w.connected(at)
        w.close()
        return path


def _kit(stream: str) -> Kit:
    if stream == "l2":
        doc = msg(TYPE_SNAPSHOT, 20, {"BTC": frag([("100", "1", 1)], [])})
        return Kit("l2", 20, [msg(TYPE_L2, b, {}) for b in range(21, 31)], doc, doc.replace(b'"v":2,', b'"v":3,', 1))
    doc, frames = (L4_DOC, L4_FRAMES) if stream == "l4" else (PM_DOC, PM_FRAMES)
    head = json.loads(doc.split(b"\n", 1)[0])
    v = f'"v":{head["v"]}'.encode()
    return Kit(stream, head["block"], frames[:10], doc, doc.replace(v, f'"v":{head["v"] + 1}'.encode(), 1))


STREAMS = ["l2", "l4", "posmap"]


@pytest.mark.parametrize("stream", STREAMS)
async def test_a_file_on_its_own_takes_the_clients_fetch_of_a_later_reference(stream: str, tmp_path: Path) -> None:
    """A file played on its own starts waiting at its first reference (k + 1), whose fetch, the
    recorder's, failed without a record; the client fetched a reference that came while that
    one was pending (k): playback loads it."""
    kit = _kit(stream)
    path = kit.file(
        tmp_path / "a.dharc.zst", ("frame", 0), ("ref", kit.k + 1), ("frame", 1), ("ref", kit.k), ("doc", kit.k, kit.doc), ("frame", 2)
    )
    assert [b.block for b in await collect(open_replay([path], speed=0))] == [kit.k + i for i in range(4)]


@pytest.mark.parametrize("stream", STREAMS)
async def test_a_resync_forgets_the_references_before_it(stream: str, tmp_path: Path) -> None:
    """A new connection while waiting abandons the file's first reference; the buffer starts again
    at the same block, and a late document for that reference is ignored: as live, the reference
    is forgotten (here the document would load), and one of a version this client can't read
    doesn't stop playback."""
    kit = _kit(stream)
    for name, doc in (("a", kit.doc), ("b", kit.newer)):
        path = kit.file(
            tmp_path / f"{name}.dharc.zst", ("frame", 0), ("ref", kit.k), ("connected",), ("frame", 0), ("file_doc", kit.k, doc)
        )
        s = open_replay([path], speed=0)
        assert await collect(s) == [] and s.state.buffered == [kit.k + 1], name


@pytest.mark.parametrize("stream", STREAMS)
async def test_a_document_for_the_file_of_an_unknown_version_changes_nothing(stream: str, tmp_path: Path) -> None:
    """The recorder's document for the file is of a version this client can't read: playback goes
    on as without it, and loads the client's; a client's document of that version still stops it."""
    kit = _kit(stream)
    good = [("frame", 0), ("ref", kit.k), ("ref", kit.k), ("file_doc", kit.k, kit.newer), ("doc", kit.k, kit.doc), ("frame", 1)]
    assert [b.block for b in await collect(open_replay([kit.file(tmp_path / "a.dharc.zst", *good)], speed=0))] == [
        kit.k,
        kit.k + 1,
        kit.k + 2,
    ]
    bad = kit.file(tmp_path / "b.dharc.zst", ("frame", 0), ("ref", kit.k), ("doc", kit.k, kit.newer))
    with pytest.raises(UnknownVersion):
        await collect(open_replay([bad], speed=0))


@pytest.mark.parametrize("stream", STREAMS)
async def test_a_later_file_starts_playback_of_files_that_never_got_in_sync(stream: str, tmp_path: Path) -> None:
    """The first file's fetch failed without a record; the next file, started at the reference of
    block k, has its document: playing both gives what the second gives on its own."""
    kit = _kit(stream)
    first = kit.file(tmp_path / "a.dharc.zst", ("frame", 0), ("ref", kit.k + 1))
    second = kit.file(tmp_path / "b.dharc.zst", ("frame", 0), ("ref", kit.k), ("frame", 1), ("file_doc", kit.k, kit.doc), ("frame", 2))
    alone = [b.block for b in await collect(open_replay([second], speed=0))]
    assert alone == [b.block for b in await collect(open_replay([first, second], speed=0))] == [kit.k + i for i in range(4)]


@pytest.mark.parametrize("for_file", [False, True])
async def test_a_cut_l2_snapshot_is_a_failed_fetch(tmp_path: Path, for_file: bool) -> None:
    """A version 2 snapshot whose parts end beyond the document: unreadable, as a failed fetch;
    playback goes on and joins at the next reference."""
    path = tmp_path / "a.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    cut = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])})[:-4]
    (w.file_document if for_file else w.document)(10, cut, 1.3)
    w.message(msg(TYPE_L2, 12, {}), 1.4)
    w.message(ref_msg(11), 1.5)
    w.document(11, msg(TYPE_SNAPSHOT, 11, {"BTC": frag([("100", "1", 1)], [])}), 1.6)
    w.message(msg(TYPE_L2, 13, {}), 1.7)
    w.close()
    assert [b.block for b in await collect(L2Replay([path], speed=0))] == [11, 12, 13]


def test_a_sample_address_http_client_refuses_isnt_repeated(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    with pytest.raises(sources.SourceError) as e:
        sources.sample_file("l4", "http://127.0.0.1:1/l4 sample.dharc.zst?sig=secret")  # a space in it
    assert "secret" not in str(e.value)
