"""Test helpers: build server messages the way the server writes them."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from datahose.hyperliquid.core.archive import _HEAD
from datahose.hyperliquid.core.follow import ClientState
from datahose.hyperliquid.core.l2 import (
    SIDE_ASK,
    SIDE_BID,
    TYPE_L2,
    TYPE_SNAPSHOT,
    Notice,
    Snapshot,
    UnknownVersion,
    book_checksum,
    frame_parts,
)
from datahose.hyperliquid.core.l4 import Keyframe
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState
from datahose.hyperliquid.core.posmap import Keyframe as PMKeyframe
from datahose.hyperliquid.core.posstate import PMBlock, PMStreamState
from datahose.hyperliquid.core.state import SnapshotRef, StreamState

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

BIDS, ASKS = [("100", "1", 1)], [("101", "2", 1)]
VECTORS = Path(__file__).resolve().parent.parent / "spec" / "vectors"


def frag(bids: Any = (), asks: Any = (), trades: Any = (), checksum: int | None = None) -> dict[str, Any]:
    f: dict[str, Any] = {"b": [list(lv) for lv in bids], "a": [list(lv) for lv in asks]}
    if checksum is not None:
        f["c"] = checksum
    if trades:
        f["t"] = list(trades)
    return f


def whole(bids: Any = (), asks: Any = ()) -> dict[str, Any]:
    """A market's levels that are its whole book after the message, with that book's checksum."""
    return frag(bids, asks, checksum=book_checksum([tuple(lv) for lv in bids], [tuple(lv) for lv in asks]))


_L2_DICT: list[Any] = []
_ZSTD_OPTIONS: dict[int, int] = {zstd.CompressionParameter.checksum_flag: 0, zstd.CompressionParameter.dict_id_flag: 0}


def _dumps(v: Any) -> bytes:
    return json.dumps(v, separators=(",", ":")).encode()


def l2_frame(block: int, coins: dict[str, Any], time: str = "1970-01-01T00:00:01.5", sent: int = 1000, v: int = 2) -> bytes:
    """An L2 frame (spec/l2.md section 2): the header line, then each market's entry compressed
    with the format's dictionary, without the zstd magic."""
    if not _L2_DICT:
        _L2_DICT.append(zstd.ZstdDict((VECTORS.parent / "l2dict" / "l2.zdict").read_bytes()))
    out = _dumps({"type": TYPE_L2, "v": v, "block": block, "time": time, "sent": sent}) + b"\n"
    for name, entry in coins.items():
        z = zstd.compress(_dumps(entry), options=_ZSTD_OPTIONS, zstd_dict=_L2_DICT[0])[4:]
        n, size = name.encode(), bytearray()
        length = len(z)
        while length >= 0x80:
            size.append(length & 0x7F | 0x80)
            length >>= 7
        size.append(length)
        out += bytes([len(n)]) + n + bytes(size) + z
    return out


def snapshot_doc(block: int, coins: dict[str, Any], time: str = "1970-01-01T00:00:01.5", v: int = 2) -> bytes:
    """An L2 snapshot document (spec/l2.md section 2): a zstd frame per market, in name order."""
    parts, idx, at = [], [], 0
    for name in sorted(coins, key=str.encode):
        p = zstd.compress(_dumps(coins[name]))
        idx.append([name, at, at + len(p)])
        at += len(p)
        parts.append(p)
    return _dumps({"type": "l2_snapshot", "block": block, "time": time, "v": v, "enc": "zstd", "idx": idx}) + b"\n" + b"".join(parts)


def msg(kind: str, block: int, coins: dict[str, Any]) -> bytes:
    """An L2 frame (``kind`` l2) or snapshot document (``kind`` snapshot); a snapshot's markets get
    their checksum from their levels (the whole book)."""
    if kind == TYPE_SNAPSHOT:
        coins = {c: f if "c" in f else {**f, "c": book_checksum(f["b"], f["a"])} for c, f in coins.items()}
        return snapshot_doc(block, coins)
    assert kind == TYPE_L2, kind
    return l2_frame(block, coins)


def as_json(m: str | bytes) -> dict[str, Any]:
    """A message as JSON: a text message's object; an L2 frame's header fields and ``coins`` (each
    market's entry as sent); a snapshot document's header fields and ``coins``."""
    if isinstance(m, str):
        return dict(json.loads(m))
    head_line, _, _ = m.partition(b"\n")
    head = dict(json.loads(head_line))
    if head.get("type") == "l2_snapshot":
        snap = Snapshot.from_document(m)
        head["coins"] = {name: json.loads(zstd.decompress(part)) for name, part in snap.markets}
        return head
    if not _L2_DICT:
        _L2_DICT.append(zstd.ZstdDict((VECTORS.parent / "l2dict" / "l2.zdict").read_bytes()))
    head["coins"] = {
        name: json.loads(zstd.decompress(b"\x28\xb5\x2f\xfd" + part, zstd_dict=_L2_DICT[0]))
        for name, part in frame_parts(m, len(head_line) + 1)
    }
    return head


def ref_msg(block: int, url: str = "", stream: str = "l2") -> str:
    m = {
        "type": "snapshot_ref",
        "stream": stream,
        "block": block,
        "time": "1970-01-01T00:00:01.5",
        "sent": 1000,
        "url": url or f"https://snapshots.example/l2/v2/{block}.bin",
    }
    return json.dumps(m, separators=(",", ":"))


def connected(s: ClientState[Any], how: str) -> str:
    """A ``connected`` vector step: ``resume`` (reconnected with ``from``) or ``new``; the action."""
    assert how in ("resume", "new"), how
    s.connected(resume=how == "resume")
    return "keep" if s.synced else "resync"


def vector_step(s: StreamState, step: dict[str, Any], ref: SnapshotRef | None) -> tuple[dict[str, Any], SnapshotRef | None]:
    """Run one step of spec/vectors/l2/stream.json or startup.json: what the client did and its
    state afterwards, in the vector format. ``ref`` is the snapshot being fetched."""
    before, buffered, missed, status, fetching = (s.gaps, s.errors, s.mismatches), s.buffered, s.missed, s.status, s.fetching
    out: dict[str, Any] = {}
    if "connected" in step:
        out["action"] = connected(s, step["connected"])
    elif "message" in step or "binary" in step:
        try:
            got = s.feed(step["message"] if "message" in step else base64.b64decode(step["binary"]), received=0.0)
        except UnknownVersion:
            return {"action": "stop"}, ref
        if isinstance(got, SnapshotRef):
            ref, out["action"] = got, "fetch"
        elif isinstance(got, Notice):
            out["action"] = "notice"
        elif s.status is not status:
            out["action"] = "status"
        elif got is not None:
            out["action"] = "apply"
        elif (s.gaps, s.errors, s.mismatches) != before:
            out["action"] = "resync"
        else:
            out["action"] = "buffer" if s.buffered != buffered else "ignore"
        if s.fetching is not None and s.fetching is not fetching:  # a usable reference, or one kept for a fetch that a gap dropped
            ref, out["action"] = s.fetching, "fetch"
    else:
        assert ref is not None
        body = step["fetched"]
        try:
            blocks = s.snapshot(ref, None if body is None else base64.b64decode(body), received=0.0)
        except UnknownVersion:
            return {"action": "stop"}, ref
        if blocks:
            out["action"], out["applied"] = "snapshot", [b.block for b in blocks[1:]]
            if s.missed != missed:
                out["missed"] = list(s.last_missed or ())
        else:
            out["action"] = "resync" if (s.gaps, s.errors, s.mismatches) != before else "ignore"
            if s.fetching is not None:  # failed: a reference that came during the fetch is fetched now
                ref, out["action"] = s.fetching, "fetch"
    if s.synced:
        out["block"] = s.block
        out["books"] = {coin: {"b": [list(lv) for lv in bk.top(SIDE_BID)], "a": [list(lv) for lv in bk.top(SIDE_ASK)], "c": bk.checksum}
                        for coin, bk in sorted(s.books.items()) if bk}  # fmt: skip
    else:
        out["buffer"] = s.buffered
    if s.status is not None:
        out["status"] = s.status.state
    return out, ref


class Snapshots:
    """Local HTTP server for snapshot documents: path → body; paths in ``refused`` get 403, unknown
    paths 404. Range requests get 206 while ``serve_ranges``."""

    def __init__(self) -> None:
        self.docs: dict[str, bytes] = {}
        self.refused: set[str] = set()
        self.requests: list[tuple[str, str | None, str | None]] = []  # path, Accept-Encoding, User-Agent
        self.ranges: list[str | None] = []  # Range header of each request
        self.serve_ranges = True
        snapshots = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                snapshots.requests.append((self.path, self.headers.get("Accept-Encoding"), self.headers.get("User-Agent")))
                body = snapshots.docs.get(self.path)
                rng = self.headers.get("Range")
                snapshots.ranges.append(rng)
                if body is not None and rng and snapshots.serve_ranges and self.path not in snapshots.refused:
                    first, last = (int(x) for x in rng.removeprefix("bytes=").split("-"))
                    part = body[first : last + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {first}-{first + len(part) - 1}/{len(body)}")
                    self.end_headers()
                    self.wfile.write(part)
                    return
                self.send_response(403 if self.path in snapshots.refused else 200 if body is not None else 404)
                self.end_headers()
                self.wfile.write(body or b"")

            def log_message(self, *args: Any) -> None:
                pass

        # an address, not "localhost": a test WebSocket server on "localhost" may get the same port
        # number on IPv6, where "localhost" can resolve first (then a fetch gets HTTP 426 from it)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def add_raw(self, path: str, body: bytes) -> str:
        self.docs[path] = body
        return f"{self.base}{path}"

    def add(self, block: int, doc: bytes) -> str:
        """A snapshot document at ``/<block>.bin``."""
        self.docs[f"/{block}.bin"] = doc
        return f"{self.base}/{block}.bin"


def streamer(snapshots: Snapshots, checksum: int | None = None) -> Any:
    """Fake server: a snapshot of BTC at block 10, then empty blocks with ``checksum`` on BTC."""
    url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag(BIDS, ASKS, checksum=book_checksum(BIDS, ASKS))}))

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, url))
        block = 12
        with contextlib.suppress(ConnectionClosed):  # the client leaves when done
            while True:
                await ws.send(msg(TYPE_L2, block, {} if checksum is None else {"BTC": frag(checksum=checksum)}))
                block += 1
                await asyncio.sleep(0.02)

    return handler


L4_STREAM: dict[str, Any] = json.loads((VECTORS / "l4" / "stream.json").read_text())
L4_CLIENT: dict[str, Any] = json.loads((VECTORS / "l4" / "client.json").read_text())
L4_DOC = base64.b64decode(L4_STREAM["keyframe"])
L4_FRAMES = [base64.b64decode(f) for f in L4_STREAM["frames"]]


def l4_streamer(snapshots: Snapshots) -> Any:
    """Fake L4 server: the frames of spec/vectors/l4/stream.json, its keyframe referenced after
    the third. Frames go out a few milliseconds apart, so a client that stops early still reads
    the closing handshake. They carry every market of the vector, whatever the client asked for."""
    head = json.loads(L4_DOC.split(b"\n", 1)[0])
    url = snapshots.add_raw("/kf.bin", L4_DOC)

    async def handler(ws: ServerConnection) -> None:
        with contextlib.suppress(ConnectionClosed):  # the client leaves when done
            for i, f in enumerate(L4_FRAMES):
                if i == 3:
                    await ws.send(
                        json.dumps(
                            {"type": "snapshot_ref", "stream": "l4", "block": head["block"], "time": head["time"], "sent": 1, "url": url}
                        )
                    )
                await ws.send(f)
                await asyncio.sleep(0.002)
            await ws.wait_closed()

    return handler


def l4_vector_step(s: L4StreamState, step: dict[str, Any], ref: SnapshotRef | None) -> tuple[dict[str, Any], SnapshotRef | None]:
    """Run one step of spec/vectors/l4/client.json: what the client did and its state afterwards,
    in the vector format. ``ref`` is the keyframe being fetched."""
    before, buffered, missed, status, fetching = (s.gaps, s.errors, s.mismatches), s.buffered, s.missed, s.status, s.fetching
    out: dict[str, Any] = {}
    if "connected" in step:
        out["action"] = connected(s, step["connected"])
    elif "fetched" not in step:
        msg = L4_FRAMES[step["frame"]] if "frame" in step else base64.b64decode(step["binary"]) if "binary" in step else step["message"]
        try:
            got = s.feed(msg, received=0.0)
        except UnknownVersion:
            return {"action": "stop"}, ref
        if isinstance(got, SnapshotRef):
            ref, out["action"] = got, "fetch"
        elif isinstance(got, Notice):
            out["action"] = "notice"
        elif s.status is not status:
            out["action"] = "status"
        elif isinstance(got, L4Block):
            out["action"] = "apply"
        elif (s.gaps, s.errors, s.mismatches) != before:
            out["action"] = "resync"
        else:
            out["action"] = "buffer" if s.buffered != buffered else "ignore"
        if s.fetching is not None and s.fetching is not fetching:  # a usable reference, or one kept for a fetch that a gap dropped
            ref, out["action"] = s.fetching, "fetch"
    else:
        assert ref is not None
        doc = {"keyframe": L4_DOC, "bad_keyframe": base64.b64decode(L4_CLIENT["bad_keyframe"]), None: None}[step["fetched"]]
        kf = None if doc is None else Keyframe.from_document(doc)
        blocks = s.keyframe(ref, kf, received=0.0)
        if blocks:
            out["action"], out["applied"] = "keyframe", [b.block for b in blocks[1:]]
            if s.missed != missed:
                out["missed"] = list(s.last_missed or ())
        else:
            out["action"] = "resync" if (s.gaps, s.errors, s.mismatches) != before else "ignore"
            if s.fetching is not None:  # failed: a reference that came during the fetch is fetched now
                ref, out["action"] = s.fetching, "fetch"
    if s.synced:
        out["block"] = s.block
        out["books"] = {coin: {"orders": len(bk), "c": bk.checksum} for coin, bk in sorted(s.books.items())}
    else:
        out["buffer"] = s.buffered
    if s.status is not None:
        out["status"] = s.status.state
    return out, ref


PM_STREAM: dict[str, Any] = json.loads((VECTORS / "posmap" / "stream.json").read_text())
PM_DOC = base64.b64decode(PM_STREAM["keyframe"])
PM_FRAMES = [base64.b64decode(f) for f in PM_STREAM["frames"]]
PM_CLIENT: dict[str, Any] = json.loads((VECTORS / "posmap" / "client.json").read_text())


def pm_streamer(snapshots: Snapshots, frames: int = 40) -> Any:
    """Fake PositionMap server: the first ``frames`` frames of spec/vectors/posmap/stream.json,
    its keyframe referenced after the third, a few milliseconds apart."""
    head = json.loads(PM_DOC.split(b"\n", 1)[0])
    url = snapshots.add_raw("/posmap.bin", PM_DOC)

    async def handler(ws: ServerConnection) -> None:
        with contextlib.suppress(ConnectionClosed):  # the client leaves when done
            for i, f in enumerate(PM_FRAMES[:frames]):
                if i == 3:
                    await ws.send(
                        json.dumps(
                            {
                                "type": "snapshot_ref",
                                "stream": "posmap",
                                "block": head["block"],
                                "time": head["time"],
                                "sent": 1,
                                "url": url,
                            }
                        )
                    )
                await ws.send(f)
                await asyncio.sleep(0.002)
            await ws.wait_closed()

    return handler


PM_HEAD: dict[str, Any] = json.loads(PM_DOC.split(b"\n", 1)[0])


def combined_server(snapshots: Snapshots, paths: list[str], midway: str | None = None) -> Any:
    """Fake server of an l2,posmap connection: both streams interleaved, each with its own
    reference; ``midway``: a message sent after the twentieth PositionMap frame."""
    l2_url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag(BIDS, ASKS, checksum=book_checksum(BIDS, ASKS))}))
    pm_url = snapshots.add_raw("/posmap.bin", PM_DOC)
    pm_ref = {"type": "snapshot_ref", "stream": "posmap", "block": PM_HEAD["block"], "time": PM_HEAD["time"], "url": pm_url}

    async def handler(ws: ServerConnection) -> None:
        assert ws.request is not None
        paths.append(ws.request.path)
        with contextlib.suppress(ConnectionClosed):
            await ws.send(msg(TYPE_L2, 11, {}))
            await ws.send(ref_msg(10, l2_url))
            for i, f in enumerate(PM_FRAMES[:40]):
                if i == 3:
                    await ws.send(json.dumps({**pm_ref, "sent": 1}))
                if i == 20 and midway is not None:
                    await ws.send(midway)
                await ws.send(f)
                await ws.send(msg(TYPE_L2, 12 + i, {}))
                await asyncio.sleep(0.002)
            await ws.wait_closed()

    return handler


def pm_vector_step(s: PMStreamState, step: dict[str, Any], ref: SnapshotRef | None) -> tuple[dict[str, Any], SnapshotRef | None]:
    """Run one step of spec/vectors/posmap/client.json: what the client did and its state
    afterwards, in the vector format. ``ref`` is the keyframe being fetched."""
    before, buffered, missed, status, fetching = (s.gaps, s.errors, s.mismatches), s.buffered, s.missed, s.status, s.fetching
    out: dict[str, Any] = {}
    if "connected" in step:
        out["action"] = connected(s, step["connected"])
    elif "fetched" not in step:
        msg = PM_FRAMES[step["frame"]] if "frame" in step else base64.b64decode(step["binary"]) if "binary" in step else step["message"]
        try:
            got = s.feed(msg, received=0.0)
        except UnknownVersion:
            return {"action": "stop"}, ref
        if isinstance(got, SnapshotRef):
            ref, out["action"] = got, "fetch"
        elif isinstance(got, Notice):
            out["action"] = "notice"
        elif s.status is not status:
            out["action"] = "status"
        elif isinstance(got, PMBlock):
            out["action"] = "apply"
        elif (s.gaps, s.errors, s.mismatches) != before:
            out["action"] = "resync"
        else:
            out["action"] = "buffer" if s.buffered != buffered else "ignore"
        if s.fetching is not None and s.fetching is not fetching:  # a usable reference, or one kept for a fetch that a gap dropped
            ref, out["action"] = s.fetching, "fetch"
    else:
        assert ref is not None
        doc = {"keyframe": PM_DOC, "bad_keyframe": base64.b64decode(PM_CLIENT["bad_keyframe"]), None: None}[step["fetched"]]
        blocks = s.keyframe(ref, None if doc is None else PMKeyframe.from_document(doc), received=0.0)
        if blocks:
            out["action"], out["applied"] = "keyframe", [b.block for b in blocks[1:]]
            if s.missed != missed:
                out["missed"] = list(s.last_missed or ())
        else:
            out["action"] = "resync" if (s.gaps, s.errors, s.mismatches) != before else "ignore"
            if s.fetching is not None:  # failed: a reference that came during the fetch is fetched now
                ref, out["action"] = s.fetching, "fetch"
    if s.synced:
        out["block"] = s.block
        out["markets"] = {m: {"positions": len(mp), "c": mp.checksum} for m, mp in s.books.items()}
    else:
        out["buffer"] = s.buffered
    if s.status is not None:
        out["status"] = s.status.state
    return out, ref


def as_version_2(path: Path) -> None:
    """The file with a version 2 header: ``channel`` where version 3 has ``stream``."""
    content = zstd.decompress(path.read_bytes())
    kind, received, length = _HEAD.unpack_from(content)
    head = json.loads(content[_HEAD.size : _HEAD.size + length])
    head = {"type": head["type"], "v": 2, "channel": head["stream"], "coins": head["coins"]}
    data = json.dumps(head, separators=(",", ":")).encode()
    path.write_bytes(zstd.compress(_HEAD.pack(kind, received, len(data)) + data + content[_HEAD.size + length :]))
