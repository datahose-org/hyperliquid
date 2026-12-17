"""spec/vectors/l2/stream.json, startup.json, l4/client.json, posmap/client.json, cache/join.json and
archive/playback.json: every implementation must give these results."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any

import pytest
from helpers import L4_FRAMES, PM_CLIENT, PM_FRAMES, VECTORS, as_version_2, frag, l4_vector_step, msg, pm_vector_step, vector_step

from datahose.hyperliquid.cache import Relay
from datahose.hyperliquid.cache.relay import Session
from datahose.hyperliquid.cache.server import overdue
from datahose.hyperliquid.core.archive import VERSION, ArchiveWriter
from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l2 import TYPE_L2, UnknownVersion, frame_parts
from datahose.hyperliquid.core.l4state import L4StreamState
from datahose.hyperliquid.core.posstate import PMStreamState
from datahose.hyperliquid.core.state import SnapshotRef, StreamState
from datahose.hyperliquid.live import L2Stream
from datahose.hyperliquid.proxy.render import block_ms
from datahose.hyperliquid.replay import L2Replay

CASES = [(f, c) for f in ("stream", "startup") for c in json.loads((VECTORS / "l2" / f"{f}.json").read_text())["cases"]]
# a step's input; "decoded" (what a frame or document holds) and "raw" are for people reading the file
STEP_INPUTS = ("frame", "binary", "message", "fetched", "connected", "decoded", "raw")


@pytest.mark.parametrize("case", [c for _, c in CASES], ids=[f"{f}: {c['name']}" for f, c in CASES])
def test_vector_case(case: dict[str, Any]) -> None:
    s = StreamState()
    s.connected()
    ref: SnapshotRef | None = None
    for i, step in enumerate(case["steps"]):
        got, ref = vector_step(s, step, ref)
        assert got == {k: v for k, v in step.items() if k not in STEP_INPUTS}, i


L4_CASES = json.loads((VECTORS / "l4" / "client.json").read_text())["cases"]


@pytest.mark.parametrize("case", L4_CASES, ids=[c["name"] for c in L4_CASES])
def test_l4_vector_case(case: dict[str, Any]) -> None:
    s = L4StreamState()
    s.connected()
    ref: SnapshotRef | None = None
    for i, step in enumerate(case["steps"]):
        got, ref = l4_vector_step(s, step, ref)
        assert got == {k: v for k, v in step.items() if k not in STEP_INPUTS}, i


def test_l4_frames_sent_as_live() -> None:
    """Every L4 frame of the vectors was sent a little after its block time, as on the live
    stream (tools/l4_vectors.py sets it): a replay of them shows real delays."""
    binaries = [base64.b64decode(st["binary"]) for c in L4_CASES for st in c["steps"] if "binary" in st]
    heads = [json.loads(f.partition(b"\n")[0]) for f in L4_FRAMES + binaries if f.startswith(b'{"type":"l4"')]
    assert len(heads) > len(L4_FRAMES)
    for h in heads:
        assert 0 < h["sent"] - block_ms(h["time"]) < 1000, h


@pytest.mark.parametrize("case", PM_CLIENT["cases"], ids=[c["name"] for c in PM_CLIENT["cases"]])
def test_posmap_vector_case(case: dict[str, Any]) -> None:
    s = PMStreamState()
    s.connected()
    ref: SnapshotRef | None = None
    for i, step in enumerate(case["steps"]):
        got, ref = pm_vector_step(s, step, ref)
        assert got == {k: v for k, v in step.items() if k not in STEP_INPUTS}, i


COMBINED = json.loads((VECTORS / "posmap" / "combined.json").read_text())


def test_combined_vector() -> None:
    """spec/vectors/posmap/combined.json: one connection, two streams, each judging its own messages."""
    l2, pm = StreamState(), PMStreamState()
    l2.connected()
    pm.connected()
    refs: dict[str, SnapshotRef | None] = {"l2": None, "posmap": None}
    for i, step in enumerate(COMBINED["steps"]):
        want = {k: v for k, v in step.items() if k in ("l2", "posmap")}
        got: dict[str, dict[str, Any]] = {}
        if "fetched" in step:
            name = step["fetched"]
            if name == "l2":
                got["l2"], refs["l2"] = vector_step(l2, {"fetched": step["document"]}, refs["l2"])
            else:
                got["posmap"], refs["posmap"] = pm_vector_step(pm, {"fetched": step["document"]}, refs["posmap"])
        else:
            given = {"binary": base64.b64encode(PM_FRAMES[step["frame"]]).decode()} if "frame" in step else step
            got["l2"], refs["l2"] = vector_step(l2, given, refs["l2"])
            got["posmap"], refs["posmap"] = pm_vector_step(pm, step, refs["posmap"])
        got = {
            name: {k: v for k, v in g.items() if k in ("action", "applied", "missed", "block", "buffer", "status")}
            for name, g in got.items()
        }
        assert got == want, i
        assert max((x for x in (l2.received, pm.received) if x is not None), default=None) == step["ack"], i


CACHE_CASES = json.loads((VECTORS / "cache" / "join.json").read_text())["cases"]


@pytest.mark.parametrize("case", CACHE_CASES, ids=[c["name"] for c in CACHE_CASES])
def test_cache_join_vector(case: dict[str, Any]) -> None:
    relay = Relay(L2Stream(url="ws://127.0.0.1:1", route_search=False))
    sessions: dict[str, Session] = {}
    for step in case["steps"]:
        if "block" in step:
            relay.message(envelope(msg(TYPE_L2, step["block"], {"BTC": frag([("1", "1", 1)]), "ETH": frag([("2", "1", 1)])})), 0.0)
        elif "document" in step:
            relay._add(SnapshotRef(step["document"], "1970-01-01T00:00:01.5", 1000, "https://upstream.example/x"), b"{}")
        elif "notice" in step:
            relay.message(envelope(json.dumps({"type": "notice", "id": step["notice"], "level": "info", "text": "hello", "sent": 1})), 0.0)
        elif "status" in step:
            relay.message(
                envelope(json.dumps({"type": "stream_status", "stream": "l2", "state": step["status"], "delayedS": 6, "sent": 1})), 0.0
            )
        elif "upstream" in step:
            relay.connected(0.0)
        else:
            coins = step["coins"]
            s = sessions[step["attach"]] = Session(
                step["host"], step["secure"], None if coins is None else frozenset(coins), lambda c, r: None
            )
            relay.attach(s, step["from"])
    got: dict[str, list[Any]] = {}
    for name, s in sessions.items():
        got[name] = []
        while not s.queue.empty():
            m = _decoded(s.queue.get_nowait())
            got[name].append(
                [m["type"], m["block"], list(m["coins"])]
                if m["type"] == "l2"
                else ["snapshot_ref", m["block"], m["url"]]
                if m["type"] == "snapshot_ref"
                else ["notice", m["id"]]
                if m["type"] == "notice"
                else ["stream_status", m["state"]]
            )
    assert got == case["expect"]


ACK_CASES = json.loads((VECTORS / "cache" / "acks.json").read_text())["cases"]


@pytest.mark.parametrize("case", ACK_CASES, ids=[c["name"] for c in ACK_CASES])
def test_cache_acks_vector(case: dict[str, Any]) -> None:
    newest: dict[str, int] = {}
    first: float | None = None
    acked: int | None = None
    for step in case["steps"]:
        if "block" in step:
            newest[step["stream"]] = step["block"]
            first = step["at"] if first is None else first
        elif "ack" in step:
            acked = max(acked or 0, step["ack"])
        elif "expect" in step:
            why = overdue(max(newest.values(), default=None), first, acked, step["at"])
            assert {None: "open", "acks are too far behind the stream": "behind"}.get(why, why and "no ack") == step["expect"], step


def _decoded(m: str | bytes) -> dict[str, Any]:
    """A message a program got: text, or an L2 frame's header and its markets."""
    if isinstance(m, str):
        return dict(json.loads(m))
    env = envelope(m)
    assert env.head is not None
    return {**env.head, "coins": {name: None for name, _ in frame_parts(m, env.body)}}


PLAYBACK = json.loads((VECTORS / "archive" / "playback.json").read_text())


def _write(path: Path, file: dict[str, Any]) -> Path:
    if "bytes" in file:
        path.write_bytes(base64.b64decode(file["bytes"]))
        return path
    w = ArchiveWriter(path.open("wb"), "l2", file["coins"], 1.0)
    for i, r in enumerate(file["records"]):
        at = 1.0 + i / 1000
        if "record" in r:
            w._write(r["record"]["kind"], at, base64.b64decode(r["record"]["data"]))
        elif "partial" in r:
            w._z.write(base64.b64decode(r["partial"]))
        elif "message" in r:
            w.message(r["message"], at)
        elif "binary" in r:
            w.message(base64.b64decode(r["binary"]), at)
        elif "connected" in r:
            w.connected(at)
        elif "document" in r:
            w.document(r["document"]["reference"], base64.b64decode(r["document"]["binary"]), at)
        elif "file_document" in r:
            w.file_document(r["file_document"]["reference"], base64.b64decode(r["file_document"]["binary"]), at)
        else:
            w.failed(r["failed"], at)
    w.close()
    if file.get("v", VERSION) == 2:
        as_version_2(path)
    return path


@pytest.mark.parametrize("case", PLAYBACK["cases"], ids=[c["name"] for c in PLAYBACK["cases"]])
async def test_archive_playback_vector(case: dict[str, Any], tmp_path: Path) -> None:
    """spec/vectors/archive/playback.json: every player must give these blocks."""
    paths = [_write(tmp_path / f"{i}.dharc.zst", file) for i, file in enumerate(case["files"])]
    for p in case["play"]:
        got: list[int] = []
        played = [paths[i] for i in p["files"]]
        replay = L2Replay(played, speed=0)
        try:
            async for b in replay.blocks():
                got.append(b.block)
        except UnknownVersion:
            assert p.get("stop"), p
        else:
            assert not p.get("stop"), p
        assert got == p["blocks"], p
        names = [d.split(":")[0] for d in replay.damaged]
        assert names == [paths[i].name for i in p.get("damaged", [])], p
