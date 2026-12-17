"""Smoke test of an installed wheel: the package data is there and the codecs work from it.

    python -I tools/wheel_smoke.py spec      # with the Python the wheel is installed in

Checks that ``datahose.hyperliquid`` comes from the installed wheel (not this checkout), that
its L4 dictionaries are byte for byte those of the spec, that it decodes the compressed frames
of spec/vectors/l4/stream.json, and that it plays back spec/vectors/archive/l4.dharc.zst.
Run with ``-I``, so that nothing of this checkout is imported instead.
"""

from __future__ import annotations

import asyncio
import base64
import json
import sys
from importlib.resources import files
from pathlib import Path


def main(spec: Path) -> None:
    import datahose.hyperliquid as package
    from datahose.hyperliquid.core import L4Block, L4StreamState, SnapshotRef
    from datahose.hyperliquid.replay import L4Replay, open_replay

    where = Path(package.__file__).resolve()
    assert "site-packages" in where.parts, f"imported from {where}, not from the installed wheel"

    packaged = files("datahose.hyperliquid.core").joinpath("l4dict")
    for name in ("diffs.zdict", "statuses.zdict"):
        assert packaged.joinpath(name).read_bytes() == (spec / "l4dict" / name).read_bytes(), f"{name} differs from the spec's"
    l2_dict = files("datahose.hyperliquid.core").joinpath("l2dict", "l2.zdict").read_bytes()
    assert l2_dict == (spec / "l2dict" / "l2.zdict").read_bytes(), "l2.zdict differs from the spec's"

    stream = json.loads((spec / "vectors" / "l4" / "stream.json").read_text())
    document = base64.b64decode(stream["keyframe"])
    frames = [base64.b64decode(frame) for frame in stream["frames"]]
    head = json.loads(document.split(b"\n", 1)[0])
    state = L4StreamState()
    assert state.feed(frames[0]) is None
    reference = state.feed(
        json.dumps(
            {"type": "snapshot_ref", "stream": "l4", "block": head["block"], "time": head["time"], "sent": 0, "url": "https://example.com"}
        )
    )
    assert isinstance(reference, SnapshotRef)
    snapshot, first = state.keyframe(reference, document)
    assert snapshot.snapshot
    blocks = [first, *(state.feed(frame) for frame in frames[1:])]
    for got, want in zip(blocks, stream["blocks"], strict=True):
        assert isinstance(got, L4Block), f"block {want['block']}"
        assert (got.block, got.diffs, got.statuses) == (want["block"], want["diffs"] or [], want["statuses"] or []), (
            f"block {want['block']}"
        )

    archive = json.loads((spec / "vectors" / "archive" / "l4.json").read_text())
    replay = open_replay([spec / "vectors" / "archive" / "l4.dharc.zst"], speed=0)
    assert isinstance(replay, L4Replay)

    async def play() -> list[int]:
        return [b.block async for b in replay.blocks()]

    assert asyncio.run(play()) == archive["blocks"], "archive playback"
    print(f"datahose-hyperliquid {package.__version__} from {where.parent}: dictionaries, L4 decoding and archive playback OK")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
