from __future__ import annotations

import json
import logging

import pytest
from helpers import frag, msg, ref_msg, snapshot_doc, whole

from datahose.hyperliquid.core.l2 import (
    SIDE_ASK,
    SIDE_BID,
    TYPE_L2,
    TYPE_SNAPSHOT,
    Notice,
    StreamStatus,
    Switch,
    UnknownVersion,
    book_checksum,
)
from datahose.hyperliquid.core.state import Block, SnapshotRef, StreamState

SNAP = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [("101", "2", 1)])})


def synced(s: StreamState, snap: bytes = SNAP, block: int = 10) -> None:
    """Bring a fresh state in sync at ``block``: buffer block + 1, take the reference, fetch."""
    s.connected()
    assert s.feed(msg(TYPE_L2, block + 1, {})) is None
    ref = s.feed(ref_msg(block))
    assert isinstance(ref, SnapshotRef)
    blocks = s.snapshot(ref, snap)
    assert [b.block for b in blocks] == [block, block + 1] and s.synced and s.block == block + 1


def test_reference_snapshot_then_changes() -> None:
    s = StreamState()
    s.connected()
    assert s.feed(ref_msg(9)) is None  # nothing buffered yet
    trade = {"side": "B", "px": "101", "sz": "1", "time": 1, "hash": "0x", "tid": 1, "users": ["a", "b"]}
    assert s.feed(msg(TYPE_L2, 11, {"BTC": frag([("100", "0", 0)], [("101", "1", 1)], [trade], book_checksum([], [("101", "1", 1)])),
                                     "ETH": frag([], [], [trade])}), received=5.0) is None  # fmt: skip
    assert s.buffered == [11] and s.received == 11
    ref = s.feed(ref_msg(10, "https://x/10"))
    assert ref == SnapshotRef(10, "1970-01-01T00:00:01.5", 1000, "https://x/10") and s.fetching == ref
    assert s.feed(ref_msg(10)) is None  # one fetch at a time
    snap, b = s.snapshot(ref, SNAP, received=6.0)
    assert snap.snapshot and snap.block == 10 and snap.changed == {"BTC"} and snap.received == 6.0
    assert b.block == 11 and b.changed == {"BTC"} and set(b.trades) == {"BTC", "ETH"} and b.received == 5.0
    assert s.books["BTC"].top(SIDE_BID) == [] and s.books["BTC"].top(SIDE_ASK) == [("101", "1", 1)]
    assert list(s.books["BTC"].levels(SIDE_ASK)) == [("101", "1", 1)] and s.books["BTC"].level(SIDE_ASK, "101.0") == ("101", "1", 1)
    assert s.books["BTC"].level(SIDE_ASK, "101e0") is None
    assert s.books["BTC"].level(SIDE_ASK, "0" * 5000 + "101") == ("101", "1", 1) and s.books["BTC"].level(SIDE_ASK, "1" * 5000) is None
    assert s.buffered == [] and s.fetching is None
    assert s.feed(msg(TYPE_L2, 11, {})) is None  # repeated block
    assert s.feed(ref_msg(11)) is None  # in sync: references are ignored
    b2 = s.feed(msg(TYPE_L2, 12, {}))
    assert b2 is not None and b2.block == 12 and not b2.snapshot


def test_gap_keeps_the_message_and_resyncs() -> None:
    s = StreamState()
    synced(s)
    assert s.feed(msg(TYPE_L2, 13, {})) is None  # 12 missing
    assert s.gaps == 1 and not s.synced and s.buffered == [13]
    ref = s.feed(ref_msg(12))  # usable thanks to the kept message
    assert isinstance(ref, SnapshotRef)
    blocks = s.snapshot(ref, msg(TYPE_SNAPSHOT, 12, {"ETH": frag([("1", "1", 1)], [])}))
    assert set(s.books) == {"ETH"} and s.snapshots == 2
    assert blocks[0].changed == {"BTC", "ETH"}  # BTC is gone: consumers must clear it
    assert [b.block for b in blocks] == [12, 13]


def test_failed_and_unusable_snapshots_keep_waiting() -> None:
    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    for body in (None, b"<html>", msg(TYPE_SNAPSHOT, 9, {}), msg(TYPE_L2, 10, {})):
        ref = s.feed(ref_msg(10))
        assert isinstance(ref, SnapshotRef)
        assert s.snapshot(ref, body) == [] and not s.synced and s.buffered == [11]
    assert s.failed_snapshots == 4 and s.errors == 0


def test_stale_snapshot_is_ignored() -> None:
    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    s.connected()  # reconnected while fetching
    assert s.snapshot(ref, SNAP) == [] and not s.synced and s.snapshots == 0


def test_snapshot_keeps_only_subscribed_markets() -> None:
    s = StreamState(coins=["BTC", "#1"])
    eth_bad = frag([("1", "1", 1)], [], checksum=1)  # not ours: not even checked
    synced(s, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], []), "ETH": eth_bad}))
    assert set(s.books) == {"BTC"} and s.mismatches == 0


def test_buffer_cap_drops_the_oldest() -> None:
    s = StreamState(max_buffer=3)
    s.connected()
    for b in range(1, 6):
        s.feed(msg(TYPE_L2, b, {}))
    assert s.buffered == [3, 4, 5]
    assert s.feed(ref_msg(1)) is None  # block 2 is gone: needs a later reference
    assert s.feed(ref_msg(2)) is not None


def test_unreadable_message_resyncs() -> None:
    s = StreamState()
    synced(s)
    assert s.feed("garbage") is None
    assert s.errors == 1 and not s.synced and s.buffered == []


def notice(nid: str, level: str = "warning", text: str = "Format 6 starts soon.") -> str:
    return f'{{"type":"notice","id":"{nid}","level":"{level}","text":"{text}","sent":1}}'


def stream_status(state: str, delayed_s: int) -> str:
    return f'{{"type":"stream_status","stream":"l2","state":"{state}","delayedS":{delayed_s},"sent":1}}'


def test_a_snapshot_of_a_version_not_read_stops() -> None:
    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    with pytest.raises(UnknownVersion):
        s.snapshot(ref, snapshot_doc(10, {}, v=3))


def test_an_l2_version_stop_is_l2s_on_every_backend() -> None:
    # not the L4/PositionMap class, which is also a DecodeError: a handler for recoverable decode
    # errors must not catch a stop (spec/api.md); the fast backend raises the same class
    from datahose.hyperliquid.core.wire import DecodeError

    s = StreamState()
    s.connected()
    with pytest.raises(UnknownVersion) as frame:
        s.feed(msg(TYPE_L2, 11, {}).replace(b'"v":2', b'"v":3', 1))
    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    with pytest.raises(UnknownVersion) as snapshot:
        s.snapshot(ref, snapshot_doc(10, {}, v=3))
    for e in (frame.value, snapshot.value):
        assert not isinstance(e, DecodeError) and str(e.args[0]) == "format version 3", repr(e)


def test_stream_status_changes_no_book(caplog: pytest.LogCaptureFixture) -> None:
    s = StreamState()
    s.connected()
    synced(s)
    with caplog.at_level(logging.INFO, "datahose.hyperliquid.status"):
        assert s.feed(stream_status("delayed", 12)) is None and s.status == StreamStatus("delayed", 12, 1, "l2")
        assert s.feed(stream_status("recovered", 251)) is None and s.status == StreamStatus("recovered", 251, 1, "l2")
        assert s.feed('{"type":"stream_status","stream":"l2","state":"paused","delayedS":1,"sent":1}') is None  # unknown state: dropped
        assert s.feed('{"type":"stream_status","state":"delayed","delayedS":1,"sent":1}') is None  # no stream: dropped
        assert s.feed('{"type":"stream_status","state":"delayed"}') is None  # broken: dropped, no resync
        assert s.synced and s.errors == 0 and s.status == StreamStatus("recovered", 251, 1, "l2")
        s.connected(resume=True)  # a status belongs to its connection
        assert s.synced and s.status is None
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (logging.WARNING, "stream delayed for 12 s upstream of Datahose; data will catch up"),
        (logging.INFO, "stream flowing again after 251 s"),
    ]


def test_notices_change_no_book(caplog: pytest.LogCaptureFixture) -> None:
    s = StreamState()
    s.connected()
    with caplog.at_level(logging.INFO, "datahose.hyperliquid.notice"):
        assert s.feed(notice("a", "info", "x\\u001b")) == Notice("a", "info", "x\x1b", 1)  # while waiting, nothing buffered
        assert s.feed(msg(TYPE_L2, 11, {})) is None
        assert s.feed(notice("a")) is None and s.buffered == [11]  # the same id again: not shown again
        synced(s)
        assert s.feed(notice("b", "error")) is not None
        assert s.feed('{"type":"notice","id":"c"}') is None  # broken: dropped, no resync
        assert s.synced and s.errors == 0 and list(s.notices) == ["a", "b"]
    assert [(r.name, r.levelno, r.getMessage()) for r in caplog.records] == [
        ("datahose.hyperliquid.notice", logging.INFO, "notice from Datahose: x "),
        ("datahose.hyperliquid.notice", logging.ERROR, "notice from Datahose: Format 6 starts soon."),
    ]


def test_a_notice_of_a_switch_says_whether_it_concerns_this_version(caplog: pytest.LogCaptureFixture) -> None:
    """A switch to a version this client reads: information. One it doesn't read: a warning with
    the date. A broken ``switch`` leaves a plain notice."""

    def switching(nid: str, switch: object) -> str:
        return json.dumps({"type": "notice", "id": nid, "level": "warning", "text": "L4 format changes.", "sent": 1, "switch": switch})

    s = StreamState()
    s.connected()
    with caplog.at_level(logging.INFO, "datahose.hyperliquid.notice"):
        n = s.feed(switching("a", {"stream": "l4", "v": 6, "at": 1796000000000}))
        assert isinstance(n, Notice) and n.switch == Switch("l4", 6, 1796000000000)
        s.feed(switching("b", {"stream": "l4", "v": 7, "at": 1796000000000}))
        n = s.feed(switching("c", {"stream": "l4", "v": "7"}))
        assert isinstance(n, Notice) and n.switch is None
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (logging.INFO, "notice from Datahose (this version already reads l4 version 6): L4 format changes."),
        (
            logging.WARNING,
            "notice from Datahose (this version can't read l4 version 7, sent from 2026-11-30 00:53 UTC on: update it): L4 format changes.",
        ),
        (logging.WARNING, "notice from Datahose: L4 format changes."),
    ]


def test_unknown_type_and_snapshot_on_the_stream_are_ignored() -> None:
    s = StreamState()
    synced(s)
    assert s.feed('{"type":"news","block":12}') is None
    assert s.feed(msg(TYPE_SNAPSHOT, 12, {})) is None
    assert s.unknown == 2 and s.synced and s.errors == 0
    b = s.feed(msg(TYPE_L2, 12, {}))
    assert isinstance(b, Block) and b.block == 12


def test_checksum_match_and_mismatch_resyncs() -> None:
    s = StreamState()
    bk = ([("100", "1", 1)], [("101", "2", 1)])
    synced(s, msg(TYPE_SNAPSHOT, 10, {"BTC": frag(*bk, checksum=book_checksum(*bk))}))
    assert s.mismatches == 0
    good = book_checksum([("100", "1", 1), ("99", "3", 2)], [("101", "2", 1)])
    assert s.feed(msg(TYPE_L2, 12, {"BTC": frag([("99", "3", 2)], [], checksum=good)})) is not None
    assert s.feed(msg(TYPE_L2, 13, {"BTC": frag([("98", "1", 1)], [], checksum=good)})) is None  # a level we didn't get
    assert s.mismatches == 1 and not s.synced and s.buffered == []


def test_snapshot_checksum_mismatch_resyncs() -> None:
    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    assert s.snapshot(ref, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [], checksum=1)})) == []
    assert s.mismatches == 1 and not s.synced and s.snapshots == 0


def test_a_rejected_snapshot_leaves_the_missed_blocks_to_the_next() -> None:
    """In sync up to 11, then a gap; the next snapshot (13) fails its checksum, the one after (15)
    loads: every block from 12 to 15 was missed, counted once, from the last block applied."""
    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef) and len(s.snapshot(ref, msg(TYPE_SNAPSHOT, 10, {}))) == 2
    s.feed(msg(TYPE_L2, 14, {}))  # a gap
    ref = s.feed(ref_msg(13))
    assert isinstance(ref, SnapshotRef)
    assert s.snapshot(ref, msg(TYPE_SNAPSHOT, 13, {"BTC": frag([("100", "1", 1)], [], checksum=1)})) == []
    assert (s.snapshots, s.missed) == (1, 0)
    s.feed(msg(TYPE_L2, 16, {}))
    ref = s.feed(ref_msg(15))
    assert isinstance(ref, SnapshotRef) and [b.block for b in s.snapshot(ref, msg(TYPE_SNAPSHOT, 15, {}))] == [15, 16]
    assert (s.snapshots, s.missed, s.last_missed) == (2, 4, (12, 15))


def test_unsubscribed_markets_in_l2_are_dropped() -> None:
    # a source that doesn't filter: ETH would start from an empty book and fail its checksum
    s = StreamState(coins=["BTC"])
    synced(s)
    eth = frag([("1", "1", 1)], [], [{"side": "B", "px": "1", "sz": "1"}], checksum=12345)
    btc = frag([("99", "1", 1)], [], checksum=book_checksum([("100", "1", 1), ("99", "1", 1)], [("101", "2", 1)]))
    b = s.feed(msg(TYPE_L2, 12, {"BTC": btc, "ETH": eth}))
    assert isinstance(b, Block) and b.changed == {"BTC"} and set(b.trades) == set()
    assert set(s.books) == {"BTC"} and s.mismatches == 0 and s.synced


def test_resume_keeps_the_books() -> None:
    s = StreamState()
    synced(s)
    s.connected(resume=True)  # the source asked for the blocks after 11
    assert s.synced and s.block == 11
    assert s.feed(msg(TYPE_L2, 11, {})) is None  # repeat
    b = s.feed(msg(TYPE_L2, 12, {}))
    assert isinstance(b, Block) and b.block == 12 and s.missed == 0 and s.books["BTC"].top(SIDE_BID) == [("100", "1", 1)]
    s.connected()  # a plain reconnect resyncs
    assert not s.synced


def test_missed_blocks_are_counted_and_logged(caplog: pytest.LogCaptureFixture) -> None:
    s = StreamState()
    synced(s)
    s.connected(resume=True)
    assert s.feed(msg(TYPE_L2, 15, {})) is None  # the server no longer had 12..14: a gap
    assert s.feed(msg(TYPE_L2, 16, {})) is None
    ref = s.feed(ref_msg(15))
    assert isinstance(ref, SnapshotRef)
    caplog.clear()  # the gap's own line
    with caplog.at_level(logging.WARNING, "datahose.hyperliquid.core"):
        blocks = s.snapshot(ref, msg(TYPE_SNAPSHOT, 15, {}))
    assert [b.block for b in blocks] == [15, 16]
    assert s.missed == 4 and s.last_missed == (12, 15)  # 15's changes are in the snapshot, its trades are not
    assert [r.getMessage() for r in caplog.records] == [
        "missed blocks 12..15 (4): their changes are in the snapshot, their trades are lost"
    ]
    # a second loss counts from the block applied last, not from the first loss
    assert s.feed(msg(TYPE_L2, 18, {})) is None
    ref = s.feed(ref_msg(17))
    assert isinstance(ref, SnapshotRef)
    s.snapshot(ref, msg(TYPE_SNAPSHOT, 17, {}))
    assert s.missed == 5 and s.last_missed == (17, 17)


def test_a_block_that_fails_is_missed() -> None:
    s = StreamState()
    bk = ([("100", "1", 1)], [("101", "2", 1)])
    synced(s, msg(TYPE_SNAPSHOT, 10, {"BTC": frag(*bk, checksum=book_checksum(*bk))}))
    assert s.feed(msg(TYPE_L2, 12, {"BTC": frag([("98", "1", 1)], [], checksum=1)})) is None  # mismatch: 12 never delivered
    assert s.mismatches == 1 and s.block == 11
    assert s.feed(msg(TYPE_L2, 13, {})) is None
    ref = s.feed(ref_msg(12))
    assert isinstance(ref, SnapshotRef)
    s.snapshot(ref, msg(TYPE_SNAPSHOT, 12, {}))
    assert s.missed == 1 and s.last_missed == (12, 12) and s.block == 13


def test_first_sync_misses_nothing() -> None:
    s = StreamState()
    synced(s)
    assert s.missed == 0 and s.last_missed is None


def test_join_applies_each_buffered_block_once_the_one_before_is_taken() -> None:
    """While a consumer holds a block, the books are those after it, not after the last buffered one."""
    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {"BTC": whole([("100", "2", 1)])}))
    s.feed(msg(TYPE_L2, 12, {"BTC": whole([("100", "3", 1)])}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    snap = msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])})
    seen = [(b.block, s.block, s.books["BTC"].best(SIDE_BID)) for b in s.join(ref, snap)]
    assert seen == [(10, 10, ("100", "1", 1)), (11, 11, ("100", "2", 1)), (12, 12, ("100", "3", 1))]


def test_l2_book_view_survives_snapshot_replacement() -> None:
    state = StreamState()
    synced(state)
    book = state.books["BTC"]
    state.connected()
    state.feed(msg(TYPE_L2, 14, {"BTC": whole([("100", "3", 1)])}))
    ref = state.feed(ref_msg(13))
    assert isinstance(ref, SnapshotRef)
    doc = msg(TYPE_SNAPSHOT, 13, {"BTC": whole([("100", "2", 1)])})
    joined = state.join(ref, doc)
    assert next(joined).snapshot and book.best(SIDE_BID) == ("100", "2", 1)
    assert next(joined).block == 14 and book.best(SIDE_BID) == ("100", "3", 1)


def test_live_books_are_read_only_and_can_be_copied() -> None:
    state = StreamState()
    synced(state)
    book = state.books["BTC"]
    with pytest.raises(TypeError, match="read-only"):
        book.apply(SIDE_BID, [("100", "0", 0)])
    copy = book.copy()
    copy.apply(SIDE_BID, [("100", "0", 0)])
    assert copy.best(SIDE_BID) is None
    assert book.best(SIDE_BID) == ("100", "1", 1)


def test_l2_reuses_wrappers_across_market_changes() -> None:
    state = StreamState()
    synced(state)
    book = state.books["BTC"]
    state.feed(msg(TYPE_L2, 12, {"BTC": whole([("100", "2", 1)], [("101", "2", 1)])}))
    assert state.books["BTC"] is book and book.best(SIDE_BID) == ("100", "2", 1)
    state.feed(msg(TYPE_L2, 13, {"ETH": whole([("1", "1", 1)])}))
    assert set(state.books) == {"BTC", "ETH"} and state.books["BTC"] is book

    # A replay tries a starting snapshot on a separate state.
    trial = state._fork_for_replay()
    trial.feed(msg(TYPE_L2, 14, {"BTC": whole([("100", "3", 1)], [("101", "2", 1)])}))
    assert trial.books["BTC"].best(SIDE_BID) == ("100", "3", 1)
    assert book.best(SIDE_BID) == ("100", "2", 1)


def test_a_snapshot_object_with_a_market_twice_is_a_failed_fetch() -> None:
    """Parts handed over directly (no document index read): a market twice is unusable."""
    from datahose.hyperliquid.core.l2 import Snapshot

    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    snap = Snapshot.from_document(msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}))
    twice = Snapshot(snap.block, snap.time, snap.markets * 2, snap.v)
    assert list(s.join(ref, twice)) == [] and not s.synced and s.failed_snapshots == 1


@pytest.mark.parametrize(
    "case", ["twice, outside the markets followed", "no name", "a version it doesn't read", "a version not an integer"]
)
def test_snapshot_parts_are_checked_however_they_came(case: str) -> None:
    """Parts handed over directly are held to the document's rules, all of them before any are
    left out as unwanted; an unknown version stops the client."""
    from datahose.hyperliquid.core.l2 import Snapshot, UnknownVersion

    s = StreamState(["BTC"])
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    snap = Snapshot.from_document(msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], []), "ETH": frag([("10", "1", 1)], [])}))
    btc, eth = snap.markets
    if case == "a version it doesn't read":
        with pytest.raises(UnknownVersion):
            list(s.join(ref, Snapshot(snap.block, snap.time, snap.markets, 3)))
        return
    if case == "a version not an integer":  # unreadable, as in a document: a failed fetch, not a stop
        assert list(s.join(ref, Snapshot(snap.block, snap.time, snap.markets, 2.0))) == [] and s.failed_snapshots == 1  # type: ignore[arg-type]
        return
    markets = (btc, eth, eth) if case.startswith("twice") else (btc, ("", eth[1]))
    assert list(s.join(ref, Snapshot(snap.block, snap.time, markets, snap.v))) == [] and s.failed_snapshots == 1


def test_a_snapshot_version_past_64_bits_stops() -> None:
    from datahose.hyperliquid.core.l2 import Snapshot, UnknownVersion

    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    snap = Snapshot.from_document(msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}))
    with pytest.raises(UnknownVersion):
        list(s.join(ref, Snapshot(snap.block, snap.time, snap.markets, 2**63)))


def test_a_stale_fetch_of_an_unknown_version_is_ignored() -> None:
    """A reconnect drops the fetch: its late result, whatever it holds, changes nothing."""
    from datahose.hyperliquid.core.l2 import Snapshot

    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    s.connected()  # a new connection: the fetch of 10 is dropped
    snap = Snapshot.from_document(msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}))
    assert list(s.join(ref, Snapshot(snap.block, snap.time, snap.markets, 3))) == [] and not s.synced


def test_parts_a_client_cant_use_are_logged_as_an_error(caplog: pytest.LogCaptureFixture) -> None:
    from datahose.hyperliquid.core.l2 import Snapshot

    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    snap = Snapshot.from_document(msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}))
    with caplog.at_level(logging.INFO, "datahose.hyperliquid"):
        assert list(s.join(ref, Snapshot(snap.block, snap.time, snap.markets * 2, snap.v))) == []
    assert any(r.levelno == logging.ERROR for r in caplog.records), caplog.text


@pytest.mark.parametrize("stale", [False, True])
def test_parts_are_judged_in_the_documents_order_whatever_their_values(stale: bool) -> None:
    """Values a backend can't take as given (a negative block, a name that isn't text) don't
    change the order: a stale fetch is ignored, then an unknown version stops the client."""
    from datahose.hyperliquid.core.l2 import Snapshot, UnknownVersion

    s = StreamState()
    s.connected()
    s.feed(msg(TYPE_L2, 11, {}))
    ref = s.feed(ref_msg(10))
    assert isinstance(ref, SnapshotRef)
    snap = Snapshot.from_document(msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}))
    odd = Snapshot(-1, snap.time, (("\ud800", snap.markets[0][1]),), 3)
    if stale:
        s.connected()  # the fetch of 10 is dropped
        assert list(s.join(ref, odd)) == [] and not s.synced
    else:
        with pytest.raises(UnknownVersion):
            list(s.join(ref, odd))
