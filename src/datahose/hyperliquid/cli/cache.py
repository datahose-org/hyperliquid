"""``datahose cache``: keep the stream ready and serve it again, so programs start at once."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import ssl
import sys
from typing import Final

from datahose.hyperliquid.cache import HOST, PORT, Cache
from datahose.hyperliquid.cache.relay import WINDOW, window_text
from datahose.hyperliquid.cli import common
from datahose.hyperliquid.cli.main import EXIT_OK, CliError
from datahose.hyperliquid.live import LiveStream
from datahose.hyperliquid.sources import COMBINED, LIVE, STREAMS, SourceError, open_source
from datahose.hyperliquid.stream import Combined
from datahose.hyperliquid.tls import PlainRefused

log = logging.getLogger("datahose.hyperliquid.cache")

NAME: Final[str] = "cache"
HELP: Final[str] = "keep the stream ready and serve it again, so programs start at once"
DESCRIPTION: Final[str] = f"""\
Keep the live stream ready on this machine (or any machine) and serve it again,
in the same format, to any number of programs: a program that connects has its
books after one fast download from here, instead of waiting for the next full
copy from Datahose (about 30 seconds). Point a program at it with --source
cache (or --url ws://127.0.0.1:{PORT}); the access token stays here.

It serves the stream in --streams (l2, l4 or posmap; or l2,posmap or l4,posmap,
both on one connection to Datahose) for the markets in --coins (default: all of them); a program that asks for fewer gets
those (l4: all of them). Programs can only connect from this machine, unless
--listen says otherwise; to anyone else it serves wss://, so it needs
--tls-cert and --tls-key (or --insecure-plain, which leaves the data
unencrypted). TLS doesn't limit who connects: anyone who reaches the port gets
the data, so open it only behind a firewall or VPN.

Serving every L4 market (--streams l4 without --coins) is heavy: about 800 MB
of memory and half a processor core with the Rust backend, before programs
connect. Pure Python is unlikely to keep up; use the Rust backend
(datahose-hyperliquid[fast]). Use --coins unless you need every market.

examples:
  datahose cache --coins BTC,ETH
  datahose cache --streams l4,posmap --coins BTC --listen 0.0.0.0 --tls-cert c.pem --tls-key k.pem
  datahose proxy --source cache --coins BTC
"""


def add_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument("--port", type=int, default=PORT, help="port to serve on (default: %(default)s)")
    p.add_argument(
        "--listen", default=HOST, metavar="ADDRESS", help="address to serve on; 0.0.0.0 opens it to the network (default: %(default)s)"
    )
    common.add_tls_flags(p)
    p.add_argument(
        "--window",
        type=common.blocks_arg,
        default=WINDOW,
        metavar="BLOCKS",
        help=f"blocks kept for programs that rejoin after a disconnect (default: %(default)s, {window_text(WINDOW)})",
    )
    g = p.add_argument_group("data source")
    g.add_argument(
        "--streams",
        choices=[*STREAMS, *COMBINED],
        default="l2",
        metavar="NAME",
        help=f"which stream to serve: {', '.join(common.STREAM_HELP[c] for c in (*STREAMS, *COMBINED))} (default: l2)",
    )
    g.add_argument(
        "--coins",
        type=common.coins_arg,
        metavar="LIST",
        help="only these markets, comma-separated, e.g. BTC,ETH (names are case-sensitive; default: all markets)",
    )
    g.add_argument(
        "--url",
        type=common.url_arg,
        default=None,
        help=f"address of the live stream (default: {common.default_urls(STREAMS)})",
    )
    g.add_argument(
        "--no-route-search",
        dest="route_search",
        action="store_false",
        help="don't look for a faster way into the network than the address DNS gives",
    )
    g.add_argument("--connect-ip", metavar="IP", help="connect to this address first (DNS stays the fallback)")
    common.add_slot(g)
    common.add_insecure_plain(g)


def _source(args: argparse.Namespace) -> LiveStream | Combined:  # type: ignore[type-arg]
    """The upstream connection: one stream, or L2 or L4 with PositionMap on one connection, as
    an API key's product gives them."""
    if "l4" in args.streams and not args.coins:
        log.warning(
            "caching every L4 market is heavy: about 800 MB of memory and half a processor core with the Rust backend, "
            "before programs connect; pure Python is unlikely to keep up: use the Rust backend (datahose-hyperliquid[fast]). "
            "Use --coins unless you need every market."
        )
    try:
        source = open_source(
            LIVE,
            args.streams,
            args.coins,
            args.url,
            route_search=args.route_search,
            connect_ip=args.connect_ip,
            insecure_plain=args.insecure_plain,
            slot=args.slot,
        )
    except SourceError as e:
        raise CliError(str(e)) from None
    assert isinstance(source, (LiveStream, Combined))
    return source


async def _serve(cache: Cache, args: argparse.Namespace, context: ssl.SSLContext | None) -> None:
    async with cache.serve(args.listen, args.port, context, args.insecure_plain) as port:
        if not args.quiet:
            scheme = "ws" if context is None else "wss"
            print(f"Serving {', '.join(cache.relays)} at {scheme}://{args.listen}:{port}; Ctrl-C stops.", file=sys.stderr)
        run = asyncio.create_task(cache.run())

        def stop() -> None:  # Ctrl-C: the normal way to end
            run.cancel()

        with common.stop_signals(stop), contextlib.suppress(asyncio.CancelledError):
            await run
        if run.done() and not run.cancelled():
            why = "; ".join(r.stopped or "" for r in cache.relays.values())
            raise CliError(why or "the stream ended")


def run(args: argparse.Namespace) -> int:
    context = common.tls_context(args)
    source = _source(args)
    if not args.quiet:
        print(f"Connecting to the {' and '.join(args.streams.split(','))} stream; Ctrl-C stops.", file=sys.stderr)
    try:
        asyncio.run(_serve(Cache([source], args.window), args, context))
    except PlainRefused as e:
        raise CliError(str(e)) from None
    except OSError as e:
        raise CliError(f"can't serve on {args.listen}:{args.port}: {e}") from None
    return EXIT_OK
