"""Flags and helpers shared by Hyperliquid's commands (the rules for all commands: :mod:`.main`)."""

from __future__ import annotations

import argparse
import asyncio
import signal
import ssl
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import Any, Final

from datahose.hyperliquid import tls
from datahose.hyperliquid.cli.main import CliError
from datahose.hyperliquid.core.archive import ArchiveError
from datahose.hyperliquid.live import L2_URL, L4_URL, MAX_SLOT, POSMAP_URL, check_ws_address
from datahose.hyperliquid.sources import CACHE, COMBINED, LIVE, REPLAY, SAMPLE, STREAMS, SourceError
from datahose.hyperliquid.sources import open_source as _open
from datahose.hyperliquid.stream import Combined, Stream


def source_arg(text: str) -> str:
    if text in (LIVE, CACHE, SAMPLE) or text.startswith(CACHE + ":") or (text.startswith(REPLAY) and text != REPLAY):
        return text
    raise argparse.ArgumentTypeError(f"unknown source '{text}': use '{LIVE}', '{CACHE}', '{REPLAY}FILE' or '{SAMPLE}'")


def speed_arg(text: str) -> float:
    try:
        n = float(text)
    except ValueError:
        n = -1.0
    if not 0 <= n < float("inf"):
        raise argparse.ArgumentTypeError(f"'{text}' is not a speed: 1 = as recorded, 10 = ten times faster, 0 = as fast as possible")
    return n


def coins_arg(text: str) -> list[str]:
    coins = [c.strip() for c in text.split(",") if c.strip()]
    if not coins:
        raise argparse.ArgumentTypeError("no market names: give them comma-separated, e.g. BTC,ETH")
    return coins


def url_arg(text: str) -> str:
    """By the streams' own rule (live.check_ws_address), whose message doesn't repeat it."""
    url = text.rstrip("/")
    try:
        check_ws_address(url)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None
    return url


def slot_arg(text: str) -> str:
    if not 0 < len(text) <= MAX_SLOT:
        raise argparse.ArgumentTypeError(f"'{text}' is not a connection name: 1 to {MAX_SLOT} characters")
    return text


def _positive(text: str, unit: str) -> float:
    try:
        n = float(text)
    except ValueError:
        n = 0.0
    if not n > 0 or n == float("inf"):
        raise argparse.ArgumentTypeError(f"'{text}' is not a number of {unit} above 0")
    return n


def blocks_arg(text: str) -> int:
    try:
        n = int(text)
    except ValueError:
        n = 0
    if n <= 0:
        raise argparse.ArgumentTypeError(f"'{text}' is not a number of blocks above 0")
    return n


def seconds_arg(text: str) -> float:
    return _positive(text, "seconds")


def minutes_arg(text: str) -> float:
    return _positive(text, "minutes")


STREAM_HELP: Final[dict[str, str]] = {
    "l2": "l2 (every price level)",
    "l4": "l4 (every order, with its owner)",
    "posmap": "posmap (every account's open positions)",
    "l2,posmap": "l2,posmap (both, on one connection)",
    "l4,posmap": "l4,posmap (both, on one connection)",
}


def add_source_flags(p: argparse.ArgumentParser, streams: Sequence[str] = (*STREAMS, *COMBINED)) -> None:
    """The data source flags; ``streams``: those the command handles."""
    g = p.add_argument_group("data source")
    g.add_argument(
        "--source",
        type=source_arg,
        default=LIVE,
        help="where the data comes from: 'live' (the Datahose stream), 'cache' or 'cache:HOST:PORT' (a cache process,"
        " see 'datahose cache'; on this machine unless you name a host), 'replay:FILE' (archive files from"
        " 'datahose record', comma-separated, or a folder of them) or 'sample' (a short recording we publish,"
        " downloaded once; no token needed) (default: %(default)s)",
    )
    g.add_argument(
        "--streams",
        choices=list(streams),
        metavar="NAME",
        help=f"which stream: {_or([STREAM_HELP[c] for c in streams])} (default: l2; for a replay, what the files hold)",
    )
    single = [c for c in streams if c in STREAMS]
    g.add_argument("--url", type=url_arg, default=None, help=f"address of the live stream (default: {default_urls(single)})")
    g.add_argument(
        "--coins",
        type=coins_arg,
        metavar="LIST",
        help="only these markets, comma-separated, e.g. BTC,ETH (names are case-sensitive; default: all markets)",
    )
    g.add_argument(
        "--no-route-search",
        dest="route_search",
        action="store_false",
        help="don't look for a faster way into the network than the address DNS gives",
    )
    g.add_argument("--connect-ip", metavar="IP", help="connect to this address first (DNS stays the fallback)")
    add_slot(g)
    add_insecure_plain(g)
    g.add_argument(
        "--speed",
        type=speed_arg,
        default=1.0,
        metavar="N",
        help="replay speed: 1 = as recorded, 10 = ten times faster, 0 = as fast as possible (default: 1)",
    )


def default_urls(streams: Sequence[str]) -> str:
    """Each stream's default address, for help texts: streams on one address together."""
    urls = {"l2": L2_URL, "l4": L4_URL, "posmap": POSMAP_URL}
    by_url: dict[str, list[str]] = {}
    for c in streams:
        by_url.setdefault(urls[c], []).append(c)
    return ", ".join(f"{u} for {' and '.join(cs)}" for u, cs in by_url.items())


def _or(items: list[str]) -> str:
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " or " + items[-1]


def add_slot(p: argparse.ArgumentParser | argparse._ArgumentGroup, extra: str = "") -> None:
    p.add_argument(
        "--slot",
        type=slot_arg,
        metavar="NAME",
        help=f"with an API key: a name for this program's connection (up to {MAX_SLOT} characters). Started again with"
        " the same name, it takes its old connection's place at once; two programs running with the same name push each"
        f" other out{extra} (default: a new random name at every start)",
    )


def add_insecure_plain(p: argparse.ArgumentParser | argparse._ArgumentGroup) -> None:
    p.add_argument(
        "--insecure-plain",
        action="store_true",
        help="allow unencrypted ws:// and http:// to and from addresses that aren't this machine; anyone on the way can"
        " read and change the data",
    )


def add_tls_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument("--tls-cert", metavar="FILE", help="certificate (PEM) to serve wss:// with; needs --tls-key")
    p.add_argument("--tls-key", metavar="FILE", help="private key (PEM) of the certificate")


def tls_context(args: argparse.Namespace) -> ssl.SSLContext | None:
    """The context for serving ``wss://`` from --tls-cert and --tls-key (None: neither given)."""
    if bool(args.tls_cert) != bool(args.tls_key):
        raise CliError("--tls-cert and --tls-key go together: give both")
    if not args.tls_cert:
        return None
    try:
        return tls.server_context(args.tls_cert, args.tls_key)
    except tls.PlainRefused as e:
        raise CliError(str(e)) from None


def open_source(args: argparse.Namespace) -> Stream[Any, Any] | Combined:
    streams: str | None = args.streams  # one or two: either result
    try:
        return _open(
            args.source,
            streams,
            args.coins,
            args.url,
            args.speed,
            route_search=args.route_search,
            connect_ip=args.connect_ip,
            insecure_plain=args.insecure_plain,
            slot=args.slot,
        )
    except (SourceError, ArchiveError) as e:
        raise CliError(str(e)) from None
    except OSError as e:
        raise CliError(f"can't read the archive: {e}") from None


@contextmanager
def stop_signals(stop: Callable[[], None]) -> Iterator[None]:
    """Inside a running event loop: call ``stop`` on Ctrl-C or SIGTERM, so the command can end
    cleanly. Where that isn't possible (Windows, other threads), Ctrl-C interrupts as usual."""
    loop = asyncio.get_running_loop()
    added = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop)
            added.append(sig)
        except (NotImplementedError, RuntimeError, ValueError):
            pass
    try:
        yield
    finally:
        for sig in added:
            loop.remove_signal_handler(sig)
