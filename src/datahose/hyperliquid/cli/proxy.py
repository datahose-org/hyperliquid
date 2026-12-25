"""``datahose proxy``: Hyperliquid's WebSocket protocol on this machine, fed by Datahose."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import ssl
import sys
from typing import Final

from datahose.hyperliquid.cli import common
from datahose.hyperliquid.cli.main import EXIT_OK, CliError
from datahose.hyperliquid.live import LiveStream, Stopped
from datahose.hyperliquid.proxy.history import RECENT_TRADES, TRADE_HISTORY
from datahose.hyperliquid.proxy.render import with_other_sides
from datahose.hyperliquid.proxy.server import HOST, LOAD_WAIT_S, PORT, Proxy, ProxyError, datahose_stream
from datahose.hyperliquid.sources import BOOK_STREAMS, LIVE

NAME: Final[str] = "proxy"
HELP: Final[str] = "serve the stream to local programs in Hyperliquid's own format"
DESCRIPTION: Final[str] = """\
Serve the stream on this machine in Hyperliquid's WebSocket format, so programs
written for Hyperliquid get Datahose data by changing one address: connect to
ws://127.0.0.1:8765/ws instead of wss://api.hyperliquid.xyz/ws.

It serves l2Book (100 levels by default instead of 20, or any number with
"nLevels"), bbo and trades; with --streams l4 also l4Book and
untriggeredOrders, every order with its owner. The markets are fixed when it
starts (--coins); it starts once the books are loaded, and not at all if a
market isn't in the stream. Outcome markets (#...) come from Datahose's live
stream only, as a cache, another --url or a recording doesn't say whether it
holds both sides: from those, an outcome market in --coins, or outcome markets
alone, stop it from starting; otherwise it leaves them out and says so. Only
this machine can connect, unless --listen says otherwise; to anyone else it
serves wss://, so it needs --tls-cert and --tls-key (or --insecure-plain, which
leaves the data unencrypted). TLS doesn't limit who connects: anyone who
reaches the port can use it, so open it only behind a firewall or VPN.

Programs that read the order book over HTTP (POST /info, "l2Book") get it from
the proxy too, 20 levels as from Hyperliquid unless --http-levels says more.
"recentTrades" over HTTP gets every trade the proxy has seen since it started,
up to --trade-history per market, instead of Hyperliquid's last 10; other
requests go to Hyperliquid. With --repeat, an l2Book or bbo that hasn't
changed goes out again, so a program that takes a quiet book for a stuck one
(Freqtrade) keeps using it.

examples:
  datahose proxy --coins BTC,ETH
  datahose proxy --streams l4 --coins BTC
  datahose proxy --source sample --streams l4 --loop
  datahose proxy --coins BTC,ETH --http-levels 100 --repeat 1
"""


def add_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument("--port", type=int, default=PORT, help="port to serve on (default: %(default)s)")
    p.add_argument(
        "--listen", default=HOST, metavar="ADDRESS", help="address to serve on; 0.0.0.0 opens it to the network (default: %(default)s)"
    )
    common.add_tls_flags(p)
    p.add_argument("--loop", action="store_true", help="play a replay again when it ends")
    p.add_argument(
        "--wait",
        type=common.seconds_arg,
        default=LOAD_WAIT_S,
        metavar="N",
        help="give up if the books aren't loaded within N seconds (default: %(default)g)",
    )
    p.add_argument(
        "--http-levels",
        type=levels_arg,
        metavar="N",
        help="levels per side of an HTTP l2Book answer when the program doesn't ask for a number (default: 20, as Hyperliquid's)",
    )
    p.add_argument(
        "--repeat",
        type=common.seconds_arg,
        metavar="S",
        help="send an l2Book or bbo again after S seconds without a change, while new blocks come (default: only on a change)",
    )
    p.add_argument(
        "--trade-history",
        type=trade_history_arg,
        default=TRADE_HISTORY,
        metavar="N",
        help=(
            "trades kept per market for HTTP recentTrades, about 300 bytes each; 0: none, those requests go to Hyperliquid "
            "(default: %(default)s)"
        ),
    )
    common.add_source_flags(p, BOOK_STREAMS)


def levels_arg(text: str) -> int:
    try:
        n = int(text)
    except ValueError:
        n = 0
    if n <= 0:
        raise argparse.ArgumentTypeError(f"'{text}' is not a number of levels above 0")
    return n


def trade_history_arg(text: str) -> int:
    try:
        n = int(text)
    except ValueError:
        n = -1
    if n < 0 or 0 < n < RECENT_TRADES:
        raise argparse.ArgumentTypeError(f"'{text}' is not 0 or a number of trades of at least {RECENT_TRADES}")
    return n


async def _serve(proxy: Proxy, args: argparse.Namespace, context: ssl.SSLContext | None) -> None:
    await proxy.start(args.wait)
    async with proxy.serve(args.listen, args.port, context, args.insecure_plain) as port:
        if not args.quiet:
            scheme = "ws" if context is None else "wss"
            print(
                f"Serving {', '.join(proxy.markets())} ({proxy.stream.STREAM}) at {scheme}://{args.listen}:{port}/ws; Ctrl-C stops.",
                file=sys.stderr,
            )
        run = asyncio.create_task(proxy.run())

        def stop() -> None:  # Ctrl-C: the normal way to end
            run.cancel()

        with common.stop_signals(stop), contextlib.suppress(asyncio.CancelledError):
            await run
        if run.done() and not run.cancelled() and not args.quiet:
            print("The replay ended.", file=sys.stderr)


def run(args: argparse.Namespace) -> int:
    context = common.tls_context(args)
    if args.coins and args.source == LIVE and datahose_stream(args.url):
        args.coins = with_other_sides(args.coins)  # an outcome market's l2Book shows both its sides: the source carries both
    stream = common.open_source(args)
    try:
        # a replay of other files: not order books
        proxy = Proxy(stream, loop=args.loop, http_levels=args.http_levels, repeat_s=args.repeat, trade_history=args.trade_history)
    except ProxyError as e:
        raise CliError(str(e)) from None
    if isinstance(stream, LiveStream) and stream.STREAM == "l4" and not stream.coins:
        raise CliError("--streams l4 needs --coins: every market is more than pure Python decodes in real time")
    if not args.quiet:
        print(f"Loading the books ({stream.STREAM}); a new full copy comes about every 30 seconds...", file=sys.stderr)
    try:
        asyncio.run(_serve(proxy, args, context))
    except (ProxyError, Stopped) as e:
        raise CliError(str(e)) from None
    except OSError as e:
        raise CliError(f"can't serve on {args.listen}:{args.port}: {e}") from None
    return EXIT_OK
