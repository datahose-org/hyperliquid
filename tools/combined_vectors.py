"""Builds spec/vectors/posmap/combined.json: one connection that carries two streams, L2 and
PositionMap (spec/posmap.md section 1), as a client sees it, with one stream stalling while the
other goes on. The expected actions and states are written here by hand from the spec, not
computed by our client; tests/test_vectors.py checks our client against them.

    python tools/combined_vectors.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from l2_vectors import b64, decoded_frame, decoded_snapshot, document, frame

OUT = Path(__file__).resolve().parent.parent / "spec" / "vectors" / "posmap" / "combined.json"
K = 1244570040  # the block of vectors/posmap/stream.json's keyframe; the L2 snapshot is of it too
GOOD_C = 49022  # the checksum of a book with the one bid 100.0 × 1.0 (vectors/l2/startup.json)


def _text(m: dict[str, Any]) -> str:
    return json.dumps(m, separators=(",", ":"))


def _time(block: int) -> str:
    return f"2026-12-04T00:01:{56 + block - K:02d}.100000000"


def l2(block: int) -> dict[str, str]:
    """The L2 frame of ``block`` (base64), and what it decodes to."""
    m = {"block": block, "time": _time(block), "sent": 1796342517000 + block - K, "coins": {}}
    return {"binary": b64(frame(m)), "decoded": decoded_frame(m)}


def ref(block: int, stream: str) -> str:
    return _text(
        {"type": "snapshot_ref", "stream": stream, "block": block, "time": _time(block), "sent": 1796342518000, "url": f"https://x/{block}"}
    )


def status(state: str, stream: str) -> str:
    return _text({"type": "stream_status", "stream": stream, "state": state, "delayedS": 6, "sent": 1796342519000})


_SNAPSHOT = {"block": K, "time": _time(K), "coins": {"BTC": {"b": [["100.0", "1.0", 1]], "a": [], "c": GOOD_C}}}
SNAPSHOT = {"document": b64(document(_SNAPSHOT)), "decoded": decoded_snapshot(_SNAPSHOT)}


def wait(*buffer: int) -> dict[str, Any]:
    return {"buffer": list(buffer)}


def at(block: int, status: str | None = None) -> dict[str, Any]:
    return {"block": block, **({"status": status} if status else {})}


def step(given: dict[str, Any], ack: int | None, **streams: dict[str, Any]) -> dict[str, Any]:
    return {**given, **streams, "ack": ack}


STEPS = [
    # joining: each stream takes its own messages and references, ignores the other's
    step({**l2(K + 1)}, K + 1, l2={"action": "buffer", **wait(K + 1)}, posmap={"action": "ignore", **wait()}),
    step({"frame": 0}, K + 1, l2={"action": "ignore", **wait(K + 1)}, posmap={"action": "buffer", **wait(K + 1)}),
    step({"message": ref(K, "l2")}, K + 1, l2={"action": "fetch", **wait(K + 1)}, posmap={"action": "ignore", **wait(K + 1)}),
    step({"message": ref(K, "posmap")}, K + 1, l2={"action": "ignore", **wait(K + 1)}, posmap={"action": "fetch", **wait(K + 1)}),
    step({"fetched": "l2", **SNAPSHOT}, K + 1, l2={"action": "snapshot", "applied": [K + 1], **at(K + 1)}),
    step({"fetched": "posmap", "document": "keyframe"}, K + 1, posmap={"action": "keyframe", "applied": [K + 1], **at(K + 1)}),
    # PositionMap stalls upstream: its status names it, L2 goes on; the ack follows the stream ahead
    step(
        {"message": status("delayed", "posmap")},
        K + 1,
        l2={"action": "ignore", **at(K + 1)},
        posmap={"action": "status", **at(K + 1, "delayed")},
    ),
    step({**l2(K + 2)}, K + 2, l2={"action": "apply", **at(K + 2)}, posmap={"action": "ignore", **at(K + 1, "delayed")}),
    step({**l2(K + 3)}, K + 3, l2={"action": "apply", **at(K + 3)}, posmap={"action": "ignore", **at(K + 1, "delayed")}),
    step(
        {"message": status("recovered", "posmap")},
        K + 3,
        l2={"action": "ignore", **at(K + 3)},
        posmap={"action": "status", **at(K + 1, "recovered")},
    ),
    step({"frame": 1}, K + 3, l2={"action": "ignore", **at(K + 3)}, posmap={"action": "apply", **at(K + 2, "recovered")}),
    step({"frame": 2}, K + 3, l2={"action": "ignore", **at(K + 3)}, posmap={"action": "apply", **at(K + 3, "recovered")}),
    # now L2 stalls, PositionMap goes on
    step(
        {"message": status("delayed", "l2")},
        K + 3,
        l2={"action": "status", **at(K + 3, "delayed")},
        posmap={"action": "ignore", **at(K + 3, "recovered")},
    ),
    step({"frame": 3}, K + 4, l2={"action": "ignore", **at(K + 3, "delayed")}, posmap={"action": "apply", **at(K + 4, "recovered")}),
    step({"frame": 4}, K + 5, l2={"action": "ignore", **at(K + 3, "delayed")}, posmap={"action": "apply", **at(K + 5, "recovered")}),
    # a resumed connection: both stay in sync, a status belongs to the connection it came on
    step({"connected": "resume"}, K + 5, l2={"action": "keep", **at(K + 3)}, posmap={"action": "keep", **at(K + 5)}),
    step({**l2(K + 4)}, K + 5, l2={"action": "apply", **at(K + 4)}, posmap={"action": "ignore", **at(K + 5)}),
    step({"frame": 5}, K + 6, l2={"action": "ignore", **at(K + 4)}, posmap={"action": "apply", **at(K + 6)}),
]

DESCRIPTION = (
    "One connection with two streams, l2 and posmap (spec/posmap.md section 1; streams=l2,posmap), as a "
    "client sees it: joining both, PositionMap stalling upstream while L2 goes on, then L2 stalling while PositionMap "
    'goes on, and a resumed connection. Steps in order, each one input: "message" (a text message), "binary" (an L2 '
    'frame, base64; "decoded" shows what it holds), "frame" (an index into the frames of vectors/posmap/stream.json), '
    '"fetched" (the stream whose fetch ended, with "document": the L2 snapshot document, base64, or "keyframe": the '
    'keyframe of vectors/posmap/stream.json), or "connected" ("resume", l2.md rule 10). Then per stream the message '
    'reached ("l2", "posmap"; a fetch only its own): its "action" as in '
    'vectors/l2/stream.json and vectors/posmap/client.json, and its state afterwards: in sync its "block", waiting '
    'its "buffer", and "status", the state of its newest stream status on this connection while there is one. '
    '"ack": the block an ack sends now, the highest block received in either stream (l2.md rule 9).'
)


def main() -> None:
    OUT.write_text(json.dumps({"description": DESCRIPTION, "steps": STEPS}, indent=1) + "\n")


if __name__ == "__main__":
    main()
