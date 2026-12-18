"""The cache process's server: the Datahose stream and its documents, served again (spec/cache.md).

    cache = Cache([Combined(L4Stream(coins=["BTC"]), PMStream(coins=["BTC"]))])   # one connection
    async with cache.serve():          # ws://127.0.0.1:8766/subscribe?streams=l4,posmap
        await cache.run()              # until Ctrl-C

One address serves the WebSocket (``/subscribe?streams=…&coins=…&from=…``, as spec/l2.md section 1)
and the documents its references point to (``GET /documents/<stream>/<block>``, with ranges).
Off this machine it serves ``wss://`` and ``https://`` only, unless told otherwise
(:mod:`~datahose.hyperliquid.tls`).
"""

from __future__ import annotations

import asyncio
import logging
import re
import ssl
import time
from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Any, Final
from urllib.parse import parse_qs, urlsplit

from websockets import http11
from websockets.asyncio.server import ServerConnection, serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from datahose import hyperliquid
from datahose.hyperliquid import _wslog, tls
from datahose.hyperliquid.cache.relay import CLOSE_TOO_SLOW, QUEUE, Doc, Relay, Session, read
from datahose.hyperliquid.core.l2 import ACK, CLOSE_TOO_OLD, printable
from datahose.hyperliquid.live import MAX_COINS, MAX_URL, LiveStream
from datahose.hyperliquid.stream import Combined

log = logging.getLogger("datahose.hyperliquid.cache")

HOST: Final[str] = "127.0.0.1"
PORT: Final[int] = 8766
# programs older than this are told to update (close code 4010), as upstream does: the oldest
# release that reads the stream. A program that doesn't name its version is let in.
MIN_PROGRAM_VERSION: Final[tuple[int, ...]] = (1, 0, 0)
MAX_BEHIND: Final[int] = 300  # blocks an ack may be behind the stream (spec/l2.md section 5, rule 9)
FIRST_ACK_S: Final[float] = 60.0
CHECK_EVERY_S: Final[float] = 1.0
CLOSE_TIMEOUT_S: Final[float] = 1.0  # a program that doesn't answer our close is let go after this (stopping shouldn't hang)
USER_AGENT_RE: Final = re.compile(r"datahose-hyperliquid/(\d+(?:\.\d+)*)")
ACK_RE: Final = re.compile(r"^ack (\d{1,15})$")
RANGE_RE: Final = re.compile(r"^bytes=(\d+)-(\d*)$")
POSMAP: Final[str] = "posmap"
COMBINED: Final[frozenset[str]] = frozenset({"l2", "l4"})  # streams whose connection can carry posmap too
DOCUMENT_RE: Final = re.compile(r"^/documents/([a-z0-9]+)/(\d{1,15})$")


class Cache:
    """Serves the live streams in ``streams`` (one of each) to programs; a
    :class:`~datahose.hyperliquid.stream.Combined` is two of them on one upstream connection."""

    def __init__(self, streams: Iterable[LiveStream[Any, Any] | Combined], window: int | None = None) -> None:
        self.relays: dict[str, Relay] = {}
        self._upstreams: list[tuple[LiveStream[Any, Any] | Combined, list[Relay]]] = []
        sources = [(source, source.streams if isinstance(source, Combined) else (source,)) for source in streams]
        names = [stream.STREAM for _, parts in sources for stream in parts]
        if twice := next((name for name in names if names.count(name) > 1), None):
            raise ValueError(f"the {twice} stream twice")  # before any relay taps a stream
        for source, parts in sources:
            carrier = parts[0]
            assert isinstance(carrier, LiveStream)
            relays = []
            for stream in parts:
                assert isinstance(stream, LiveStream)
                r = Relay(stream, carrier=carrier) if window is None else Relay(stream, window, carrier=carrier)
                self.relays[stream.STREAM] = r
                relays.append(r)
            self._upstreams.append((source, relays))

    async def run(self) -> None:
        """Read every upstream until all have ended for good."""
        await asyncio.gather(*(read(source, relays) for source, relays in self._upstreams))

    @asynccontextmanager
    async def serve(
        self, host: str = HOST, port: int = PORT, tls_context: ssl.SSLContext | None = None, insecure_plain: bool = False
    ) -> AsyncIterator[int]:
        """Accept programs on ``host``:``port`` (0: any free port); gives the port. Off this
        machine it needs ``tls_context``, unless ``insecure_plain`` allows unencrypted; else
        :class:`~datahose.hyperliquid.tls.PlainRefused`."""
        tls.check_listen(host, tls_context is not None, insecure_plain)
        secure = tls_context is not None
        # every subscription a client sends (live.MAX_URL), not only websockets' default 8 KiB request line:
        # its setting WEBSOCKETS_MAX_LINE_LENGTH, read on every request, raised for the process
        http11.MAX_LINE_LENGTH = max(http11.MAX_LINE_LENGTH, MAX_URL + 64)

        def process(ws: ServerConnection, request: Request) -> Response | None:
            return self._request(ws, request)

        async def program(ws: ServerConnection) -> None:
            await self._program(ws, secure)

        async with serve(
            program,
            host,
            port,
            process_request=process,
            ssl=tls_context,
            max_size=1 << 16,
            compression=None,
            close_timeout=CLOSE_TIMEOUT_S,
            logger=_wslog.LOG,  # a program's token doesn't reach the log
        ) as server:
            yield server.sockets[0].getsockname()[1]

    # -- HTTP: documents, and a check of the request before the WebSocket handshake

    def _request(self, ws: ServerConnection, request: Request) -> Response | None:
        u = urlsplit(request.path)
        if u.path == "/subscribe":
            return self._check_subscription(ws, parse_qs(u.query, keep_blank_values=True))
        if m := DOCUMENT_RE.match(u.path):
            relay = self.relays.get(m.group(1))
            doc = relay.document(int(m.group(2))) if relay else None
            if doc is None:
                return ws.respond(HTTPStatus.NOT_FOUND, "no such document: it may be older than the cache process keeps\n")
            return _document(doc, request.headers.get("Range"))
        if u.path in ("/", "/ws"):
            return ws.respond(
                HTTPStatus.OK, f"Datahose cache: streams {', '.join(self.relays)}; connect a WebSocket to /subscribe (spec/cache.md)\n"
            )
        return ws.respond(HTTPStatus.NOT_FOUND, "not found\n")

    def _check_subscription(self, ws: ServerConnection, query: dict[str, list[str]]) -> Response | None:
        if "channel" in query:
            return ws.respond(HTTPStatus.BAD_REQUEST, "channel was replaced by streams (e.g. streams=l2): update the program\n")
        bad = self._check_streams((query.get("streams") or [""])[0])
        if bad:
            return ws.respond(HTTPStatus.BAD_REQUEST, bad + "\n")
        name = _streams(query)[0]
        relay = self.relays[name]
        if "from" in query and not (query["from"][0].isdigit() and len(query["from"][0]) <= 15):
            return ws.respond(HTTPStatus.BAD_REQUEST, "from must be a block number\n")
        coins = _coins(query)
        if len(coins) > MAX_COINS:
            return ws.respond(
                HTTPStatus.BAD_REQUEST, f"at most {MAX_COINS} markets per subscription (coins); leave out coins to get all markets\n"
            )
        served = relay.stream.coins
        if name == "l4" and coins and set(coins) != set(served or ()):
            # L4 frames can't be cut per program, and a program must load every market its frames carry
            what = ", ".join(sorted(served)) if served else "all markets"
            return ws.respond(HTTPStatus.BAD_REQUEST, f"this cache process serves {what} of the l4 stream, as a whole: leave out coins\n")
        return None

    def _check_streams(self, streams: str) -> str | None:
        """Why ``streams`` isn't one this cache process serves, or None. One stream, or ``l2`` or
        ``l4`` with ``posmap``; any other value is refused, as upstream refuses it (spec/cache.md
        section 2)."""
        if not self.relays:
            return "this cache process serves no stream"
        if not streams:
            return f"streams is missing: ask for one of {', '.join(self.relays)}, e.g. streams={next(iter(self.relays))}"
        wanted = streams.split(",")
        if len(wanted) > 1 and not (len(set(wanted)) == len(wanted) == 2 and POSMAP in wanted and set(wanted) - {POSMAP} <= COMBINED):
            return f"streams can be one stream, or {' or '.join(f'{c},{POSMAP}' for c in sorted(COMBINED))}: not {streams}"
        for name in wanted:
            if name not in self.relays:
                return f"this cache process doesn't serve {name}: it serves {', '.join(self.relays)}"
        return None

    # -- WebSocket: one program

    async def _program(self, ws: ServerConnection, secure: bool) -> None:
        assert ws.request is not None
        query = parse_qs(urlsplit(ws.request.path).query, keep_blank_values=True)
        names = _streams(query)
        relay = self.relays[names[0]]
        too_old = _too_old(ws.request.headers.get("User-Agent"))
        if too_old:
            await ws.close(CLOSE_TOO_OLD, close_reason(too_old))
            return
        coins = _coins(query)
        _warn_unserved(relay.stream.coins, coins)
        loop = asyncio.get_running_loop()
        s = Session(
            host=ws.request.headers.get("Host") or "",
            secure=secure,
            coins=frozenset(coins) if coins and relay.name != "l4" else None,
            close=lambda code, reason: _close_later(loop, ws, code, reason),
            # room for every window it may get at once (joining or resuming), then QUEUE behind live
            queue=asyncio.Queue(QUEUE + sum(self.relays[n].window for n in names)),
        )
        sessions = [(relay, s)]
        if len(names) > 1:  # posmap's own relay, one connection: the same queue, acks and closing
            sessions.append(
                (
                    self.relays[POSMAP],
                    Session(
                        host=s.host, secure=secure, coins=frozenset(coins) if coins else None, close=s.close, queue=s.queue, second=True
                    ),
                )
            )
        writer = loop.create_task(_write(ws, s))
        watcher = loop.create_task(_watch(sessions, s))
        resume = int(query["from"][0]) if "from" in query else None
        for r, x in sessions:
            r.attach(x, resume)
        try:
            async for raw in ws:
                m = ACK_RE.match(raw) if isinstance(raw, str) else None
                if m is None:
                    await ws.close(1008, f"only '{ACK} <block>' is understood")
                    return
                s.acked = max(s.acked or 0, int(m.group(1)))
        except ConnectionClosed:
            pass
        finally:
            for r, x in sessions:
                r.detach(x)
            writer.cancel()
            watcher.cancel()


def _streams(query: dict[str, list[str]]) -> list[str]:
    """The streams asked for (checked), the one that isn't PositionMap first."""
    return sorted(query["streams"][0].split(","), key=lambda name: name == POSMAP)


def _warn_unserved(served: Sequence[str] | None, coins: list[str]) -> None:
    """A program that names markets this cache process doesn't serve gets none of them and no error
    (spec/cache.md section 2): say so in the log, as a misspelt name looks like an empty market."""
    unserved = [c for c in coins if served is not None and c not in served]
    if unserved:
        log.warning(
            "a program asked for markets this cache process doesn't serve: %s; it serves %s", ", ".join(unserved), ", ".join(served or ())
        )


def _coins(query: dict[str, list[str]]) -> list[str]:
    return [c for c in ",".join(query.get("coins", [])).split(",") if c]  # parse_qs has decoded them


def _too_old(user_agent: str | None) -> str | None:
    """The close reason for a program whose version is older than the cache process serves."""
    m = USER_AGENT_RE.search(user_agent or "")
    if m is None:
        return None
    version = tuple(int(p) for p in m.group(1).split("."))
    if version >= MIN_PROGRAM_VERSION:
        return None
    need = ".".join(map(str, MIN_PROGRAM_VERSION))
    return f"update datahose-hyperliquid to {need} or newer: {m.group(1)} can't read this stream (this cache is {hyperliquid.__version__})"


def _close_later(loop: asyncio.AbstractEventLoop, ws: ServerConnection, code: int, reason: str) -> None:
    loop.create_task(ws.close(code, close_reason(reason)))


def close_reason(reason: str) -> str:
    """A close reason: :func:`printable`, at most 123 bytes as WebSocket allows (cut at a character)."""
    text = printable(reason, 120)
    if len(text.encode()) <= 123:
        return text
    while len(text.encode()) > 120:
        text = text[:-1]
    return text + "..."


async def _write(ws: ServerConnection, s: Session) -> None:
    try:
        while True:
            await ws.send(await s.queue.get())
    except ConnectionClosed:
        pass


async def _watch(sessions: list[tuple[Relay, Session]], s: Session) -> None:
    """Close a program whose acks (on ``s``) fall too far behind the stream, or that never acks
    (:func:`overdue`)."""
    while True:
        await asyncio.sleep(CHECK_EVERY_S)
        newest = max((r.messages[-1][0] for r, _ in sessions if r.messages), default=None)
        first = min((x.first_block for _, x in sessions if x.first_block is not None), default=None)
        if why := overdue(newest, first, s.acked, time.monotonic()):
            s.close(CLOSE_TOO_SLOW, why)


def overdue(newest: int | None, first_block: float | None, acked: int | None, now: float) -> str | None:
    """Why a program is closed for its acks at ``now``, or None (spec/cache.md section 7,
    spec/vectors/cache/acks.json). On a connection with two streams ``newest`` is the newest
    block of either, ``first_block`` when the first block message of either was sent
    (spec/posmap.md section 1)."""
    if acked is not None and newest is not None and newest - acked > MAX_BEHIND:
        return "acks are too far behind the stream"
    if acked is None and first_block is not None and now - first_block > FIRST_ACK_S:
        return "no ack within 60 seconds of the first block"
    return None


def _document(doc: Doc, range_header: str | None) -> Response:
    """The document, or the bytes a ``Range`` asks for (spec/l4.md section 2: keyframes are fetched in parts)."""
    headers = Headers({"Content-Type": "application/octet-stream", "Accept-Ranges": "bytes", "Cache-Control": "no-store"})
    body = doc.body
    status = HTTPStatus.OK
    m = RANGE_RE.match(range_header or "")
    if m:
        a = int(m.group(1))
        b = min(int(m.group(2)) if m.group(2) else len(body) - 1, len(body) - 1)
        if a >= len(body) or a > b:
            headers["Content-Range"] = f"bytes */{len(body)}"
            return Response(416, "Range Not Satisfiable", headers, b"")
        headers["Content-Range"] = f"bytes {a}-{b}/{len(body)}"
        body = body[a : b + 1]
        status = HTTPStatus.PARTIAL_CONTENT
    headers["Content-Length"] = str(len(body))
    return Response(status.value, status.phrase, headers, body)
