"""``datahose check``: does the stream reach this machine, and do the books match the server's?"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Final

from datahose import hyperliquid
from datahose.hyperliquid.cli import common
from datahose.hyperliquid.cli.main import EXIT_FAILED, EXIT_INTERRUPTED, EXIT_OK
from datahose.hyperliquid.core.l2 import printable
from datahose.hyperliquid.live import LiveStream, Stopped
from datahose.hyperliquid.routes import DNS, Route
from datahose.hyperliquid.stream import Combined, PMKind, Stream

NAME: Final[str] = "check"
LIVE_SECONDS: Final[float] = 10.0
ALL: Final[float] = float("inf")  # a replay: every block to the end
HELP: Final[str] = "check that the stream works on this machine"
DESCRIPTION: Final[str] = """\
Check that the Datahose Hyperliquid stream works on this machine.

Connects to the stream, loads the order books, then checks every block for a
few seconds: each book must match the server's checksum. Prints a report and
exits with 0 if the check passes, 1 if it fails, 130 if stopped early (Ctrl-C);
missing blocks and a damaged recording are warnings in the report and alone
don't make it fail.

The books start from a full copy, and a new one is published about every 30
seconds: the check waits for the next one, keeping the blocks that arrive
meanwhile, then applies them and follows live.

--streams l4 checks the L4 stream (every order, with its owner) instead,
--streams posmap the PositionMap stream (every account's open positions),
--streams l2,posmap (or l4,posmap) both streams on one connection.

The stream needs your access token in the DATAHOSE_TOKEN environment variable.

examples:
  datahose check
  datahose check --coins BTC,ETH --seconds 60
  datahose check --streams l4 --coins BTC
  datahose check --streams posmap --coins BTC,ETH
  datahose check --streams l2,posmap --coins BTC
"""


def add_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--seconds",
        type=common.seconds_arg,
        metavar="N",
        help="how long to check blocks once the books are loaded (default: 10; a replay: to its end)",
    )
    p.add_argument(
        "--wait",
        type=common.seconds_arg,
        default=90,
        metavar="N",
        help="give up if the books aren't loaded within N seconds (default: %(default)s)",
    )
    common.add_source_flags(p)


@dataclass
class Part:
    """What the check saw of one stream."""

    loaded: float | None = None  # time.time() when the first snapshot was applied
    loaded_received = 0.0  # its block's receive time (recorded, for a replay)
    snapshot_block: int = 0
    blocks: int = 0  # blocks applied after the first snapshot
    delays: list[float] = field(default_factory=list)  # seconds from our server to here, live blocks only


@dataclass
class Result:
    wait: float
    started: float = field(default_factory=time.time)
    parts: dict[str, Part] = field(default_factory=dict)  # by stream
    interrupted: bool = False
    timed_out: bool = False  # the time ran out (--wait, or --seconds once loaded)
    stopped: str = ""  # why the stream ended for good (e.g. the server no longer serves this client version)

    def part(self, stream: str) -> Part:
        return self.parts.setdefault(stream, Part())


def _say(text: str) -> None:
    print(text, file=sys.stderr, flush=True)  # progress: stderr, so stdout holds only the report


def _streams(source: Stream[Any, Any] | Combined) -> tuple[Stream[Any, Any], ...]:
    """The streams a source gives: one, or the two of a :class:`Combined`; the first one's
    connection (or files) is the source's."""
    return source.streams if isinstance(source, Combined) else (source,)


def _books(stream: Stream[Any, Any]) -> tuple[str, str]:
    """What the stream's state is called, and the unit a checksum covers."""
    return ("positions", "market") if stream.STREAM == PMKind.STREAM else ("books", "book")


def _what(source: Stream[Any, Any] | Combined) -> str:
    """What loads, for progress lines: "books", or each stream's when there are two."""
    streams = _streams(source)
    return _books(streams[0])[0] if len(streams) == 1 else " and ".join(f"{s.STREAM} {_books(s)[0]}" for s in streams)


async def _when_connected(source: Stream[Any, Any] | Combined, say: Callable[[str], None]) -> None:
    first = _streams(source)[0]
    while not first.connected_at:
        await asyncio.sleep(0.1)
    if isinstance(first, LiveStream):
        say(f"Connected. Waiting for the next full copy of the {_what(source)} (one comes about every 30 seconds)...")
    else:
        say(f"Opened. Waiting for the first full copy of the {_what(source)} in the recording...")


async def _check(source: Stream[Any, Any] | Combined, seconds: float, wait: float, say: Callable[[str], None] = _say) -> Result:
    r = Result(wait)
    streams = _streams(source)
    for s in streams:
        r.part(s.STREAM)
    loop = asyncio.get_running_loop()
    blocks = source.blocks()
    connected = asyncio.create_task(_when_connected(source, say))
    try:
        async with asyncio.timeout(wait) as limit:  # until every stream is loaded, then `seconds` more

            def stop() -> None:
                r.interrupted = True
                if not limit.expired():  # a second Ctrl-C while ending
                    limit.reschedule(loop.time())

            with common.stop_signals(stop):
                async for b in blocks:
                    stream = source.stream_of(b) if isinstance(source, Combined) else source
                    p = r.part(stream.STREAM)
                    if p.loaded is None:  # a stream's first block is always a snapshot
                        p.loaded, p.snapshot_block, p.loaded_received = time.time(), b.block, b.received
                        connected.cancel()  # not "Connected" after "Books loaded", when both came quickly
                        what = _books(stream)[0].capitalize() if len(streams) == 1 else f"The {stream.STREAM} {_books(stream)[0]}"
                        if all(q.loaded is not None for q in r.parts.values()):
                            limit.reschedule(None if seconds == ALL else loop.time() + seconds)
                            how = "every block to the end" if seconds == ALL else f"blocks for {seconds:g} s"
                            say(f"{what} loaded at block {b.block}; following the stream and checking {how}...")
                        else:
                            say(f"{what} loaded at block {b.block}.")
                    elif not b.snapshot:
                        p.blocks += 1
                        if b.received >= p.loaded_received:  # not one of the blocks kept while the snapshot loaded
                            p.delays.append(b.received - b.sent / 1000)
    except TimeoutError:
        if not limit.expired():  # not our time running out: a failure inside (a file's read, say)
            raise
        r.timed_out = not r.interrupted
    except Stopped as e:  # UnknownVersion included: its message says to update
        r.stopped = str(e)
    finally:
        connected.cancel()
        await blocks.aclose()
    return r


def _plural(n: int, word: str) -> str:
    return f"{n} {word}" if n == 1 else f"{n} {word}s"


def _missed(n: int, last: tuple[int, int] | None) -> str:
    if last is None:
        return str(n)
    first, end = last
    return f"{n} (the latest: {f'block {first}' if first == end else f'blocks {first} to {end}'})"


def _way_in(r: Route) -> str | None:
    """None when there is nothing to tell: DNS, nothing measured (no search, or a cache)."""
    where = f"Cloudflare {r.colo}, {r.rtt_ms:g} ms away" if r.colo else ""
    if r.ip == DNS and not where:
        return None
    via = "the address DNS gives" if r.ip == DNS else r.ip
    return f"{via} ({where})" if where else via


def report(r: Result, source: Stream[Any, Any] | Combined, coins: list[str] | None) -> tuple[str, int]:
    """The report for stdout and the exit code."""
    streams = _streams(source)
    first = streams[0]  # the connection's (or files') stream
    two = len(streams) > 1
    live = isinstance(first, LiveStream)
    if isinstance(first, LiveStream):
        where = ("server", first.base)
    else:
        files = sum(len(getattr(s, "paths", [])) for s in streams)
        where = ("source", f"replay of {_plural(files, 'archive file')}")
    rows = [where, ("stream", source.STREAM), ("backend", hyperliquid.backend)]
    if first.connected_at:
        rows.append(("connected", f"after {first.connected_at - r.started:.1f} s"))
        if isinstance(first, LiveStream) and first.route is not None and (way := _way_in(first.route)):
            rows.append(("way in", way))
    else:
        rows.append(("connected", "no"))
    problems: list[str] = []
    warnings: list[str] = []
    delays = []
    for stream in streams:
        p = r.part(stream.STREAM)
        books, unit = _books(stream)
        label = f"{stream.STREAM} " if two else ""
        say = (lambda text, c=stream.STREAM: f"{c}: {text}") if two else (lambda text: text)
        st = stream.state
        if p.loaded is not None:
            matched = _plural(st.mismatches, unit) + " did not match" if st.mismatches else f"all {unit}s matched"
            markets = _plural(len(stream.books), "market")
            rows.append((f"{label}{books} loaded", f"after {p.loaded - r.started:.1f} s: {markets}, block {p.snapshot_block}"))
            rows.append((f"{label}blocks checked", f"{p.blocks}, {matched}"))
            rows.append((f"{label}missing blocks", _missed(st.missed, st.last_missed)))
            if len(p.delays) >= 2:
                q = statistics.quantiles(p.delays, n=20)
                delays.append((f"{label}delay", f"typically {statistics.median(p.delays) * 1000:.0f} ms, 95% under {q[-1] * 1000:.0f} ms"))
        if not r.stopped and first.connected_at and p.loaded is None and not r.interrupted:
            problems.append(
                say(f"connected, but the {books} did not load within {r.wait:g} s; try a longer --wait")
                if live
                else say(f"the {books} did not load within {r.wait:g} s of playback; try a longer --wait")
                if r.timed_out
                else say(f"the recording holds no full copy of the {books} to start from")
            )
        if st.mismatches:
            mismatched = _plural(st.mismatches, unit)
            problems.append(say(f"{mismatched} did not match the server's checksum; please report this with the log above"))
        if st.errors:
            problems.append(say(f"{_plural(st.errors, 'unreadable message')} from the server; please report this with the log above"))
        if p.loaded is not None and not p.blocks and not r.interrupted:
            problems.append(say(f"no blocks arrived after the {books} were loaded"))
        missing = sorted(set(coins or ()) - stream.books.keys()) if p.loaded is not None else []
        if missing:
            what = "not in the stream, or no open positions" if stream.STREAM == PMKind.STREAM else "not in the stream"
            problems.append(say(f"{what}: {', '.join(missing)} (market names are case-sensitive, e.g. kPEPE)"))
        for damage in getattr(stream, "damaged", ()):  # a replay's
            warnings.append(say(f"{damage}: only what came before it was checked"))
        if st.missed:
            warnings.append(say(f"{_plural(st.missed, 'missing block')}: the {books} were reloaded, their {st.LOST} are lost"))
        if p.loaded is not None and not st.synced:  # after a gap, until the next snapshot
            warnings.append(
                say(
                    f"blocks after {st.block} are missing and the {books} were still reloading when the check ended,"
                    " so the last blocks weren't checked"
                )
            )
        if st.failed_snapshots:
            warnings.append(say(f"{_plural(st.failed_snapshots, 'snapshot')} could not be loaded"))
    if any(r.part(s.STREAM).loaded is not None for s in streams):
        rows.append(("reconnects", str(first.reconnects)))
        rows += delays
        if delays:
            rows.append(("", "(from our server to you, measured with this computer's clock)" if live else "(as recorded)"))
    if first.connected_at:
        rows.append(("data received", f"{first.bytes_received / 1e6:.1f} MB"))

    rows += [("notice", printable(n.text)) for n in source.notices.values()]

    if r.stopped:
        problems.insert(0, r.stopped)
    elif isinstance(first, LiveStream) and not first.connected_at and first.refused:
        problems.insert(0, "the server refused the connection: token missing or invalid (environment variable DATAHOSE_TOKEN)")
    elif not first.connected_at and not r.interrupted:
        problems.insert(0, f"could not connect to the stream within {r.wait:g} s; check your internet connection and --url")
    if first.reconnects and first.connected_at:
        warnings.append(_plural(first.reconnects, "reconnect"))

    width = max(len(k) for k, _ in rows) + 2
    lines = ["Datahose Hyperliquid stream check", *(f"  {k:<{width}}{v}" for k, v in rows), ""]
    if problems:
        lines += ["FAILED:", *(f"  - {p}" for p in problems)]
        code = EXIT_FAILED
    elif r.interrupted:
        lines.append("Stopped early.")
        code = EXIT_INTERRUPTED
    elif warnings:
        lines.append(f"OK, with warnings: {'; '.join(warnings)}.")
        code = EXIT_OK
    else:
        lines.append("OK: the stream works on this machine." if live else "OK: the recording plays back correctly.")
        code = EXIT_OK
    return "\n".join(lines), code


def run(args: argparse.Namespace) -> int:
    source = common.open_source(args)
    seconds = args.seconds or (LIVE_SECONDS if isinstance(_streams(source)[0], LiveStream) else ALL)
    r = asyncio.run(_check(source, seconds, args.wait, (lambda _: None) if args.quiet else _say))
    text, code = report(r, source, args.coins)
    print(text)
    return code
