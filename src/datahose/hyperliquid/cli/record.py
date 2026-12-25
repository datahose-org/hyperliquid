"""``datahose record``: record a stream into archive files, to play back later."""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from pathlib import Path
from typing import Any, Final

from datahose.hyperliquid.cli import common
from datahose.hyperliquid.cli.main import EXIT_OK, CliError
from datahose.hyperliquid.live import Stopped, until_refused
from datahose.hyperliquid.record import Recorder
from datahose.hyperliquid.stream import Combined, Stream

NAME: Final[str] = "record"
HELP: Final[str] = "record a stream into archive files, to play back later"
DESCRIPTION: Final[str] = """\
Record a stream into archive files, to play back later with --source
replay:FILE (in any command and the examples). Any source records: the live
stream, a cache process, or a recording played back (use --speed 0 for that).
The files hold the messages as they arrived; --coins on a recording played
back sets the markets its readers keep, but doesn't make the files smaller:
for that, record the live stream with --coins.

A file holds the stream exactly as this machine received it, and a new file
starts every hour (named like l4-2026-12-01T05.dharc.zst, the UTC hour). Each
file plays back on its own, from the first full copy of the books in it (one
comes about every 30 seconds). Recording runs until --minutes are over or
Ctrl-C. Two streams on one connection (--streams l2,posmap) give a series of
files for each; --source replay:FOLDER --streams l2,posmap plays them back
together.

examples:
  datahose record --streams l4 --coins BTC,ETH --out archive
  datahose record --coins BTC --minutes 15
  datahose record --streams posmap --out archive
  datahose record --streams l2,posmap --coins BTC --out archive
  datahose record --source replay:archive --speed 0 --out copy
"""


def add_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument("--out", type=Path, default=Path("."), metavar="DIR", help="folder for the files (default: the current one)")
    p.add_argument("--minutes", type=common.minutes_arg, metavar="N", help="stop after N minutes (default: run until Ctrl-C)")
    common.add_source_flags(p)


async def _record(stream: Stream[Any, Any] | Combined, out: Path, minutes: float | None, quiet: bool) -> tuple[Recorder, int]:
    blocks = 0
    loop = asyncio.get_running_loop()
    with Recorder(stream, out) as rec:
        source = until_refused(stream)  # a refused token can't come right by waiting
        try:
            async with asyncio.timeout(None if minutes is None else minutes * 60) as limit:

                def stop() -> None:  # Ctrl-C: the normal way to end
                    limit.reschedule(loop.time())

                with common.stop_signals(stop):
                    async for b in source:
                        blocks += 1
                        if blocks == 1 and not quiet:
                            print(f"In sync at block {getattr(b, 'block', '?')}; recording into {rec.files[-1]}", file=sys.stderr)
        except TimeoutError:
            if not limit.expired():  # not our time running out: a failure inside (a file's read, say)
                raise
        finally:
            await source.aclose()
    return rec, blocks


def run(args: argparse.Namespace) -> int:
    stream = common.open_source(args)
    first = stream.main if isinstance(stream, Combined) else stream
    what = f"the {stream.STREAM} stream" + (f" of {', '.join(first.coins)}" if first.coins else " (all markets)")
    if not args.quiet:
        print(f"Recording {what} into {args.out}; Ctrl-C stops.", file=sys.stderr)
    started = time.time()
    try:
        rec, blocks = asyncio.run(_record(stream, args.out, args.minutes, args.quiet))
    except Stopped as e:
        raise CliError(str(e)) from None
    size = sum(f.stat().st_size for f in rec.files if f.exists())
    print(f"Recorded {blocks} blocks in {time.time() - started:.0f} s, {size / 1e6:.1f} MB:")
    for f in rec.files:
        print(f"  {f}")
    return EXIT_OK
