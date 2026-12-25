"""The proxy's WebSocket server: one source in, Hyperliquid's messages out (spec/proxy.md).

    proxy = Proxy(L4Stream(coins=["BTC"]))
    await proxy.start()            # books loaded, markets checked
    async with proxy.serve():      # ws://127.0.0.1:8765/ws
        await proxy.run()          # until the source ends

Every block goes to every subscription that it changes (sections 3 and 6). A program that
can't keep up is disconnected rather than slowing down the others. What the proxy doesn't serve
(other subscriptions, info requests) goes to Hyperliquid over a connection of that program's
own, opened when it first needs one (section 5). HTTP ``POST /info`` for the order book or the
recent trades of a market it serves is answered from its books and the trades it has seen,
everything else there goes to Hyperliquid.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import ssl
from collections import Counter
from collections.abc import AsyncGenerator, AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Final
from urllib.parse import urlsplit

from websockets.asyncio.client import ClientConnection
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed, InvalidURI
from websockets.http11 import Request, Response

from datahose.hyperliquid import _wslog, tls
from datahose.hyperliquid.core.l4state import L4Block
from datahose.hyperliquid.live import _shown as address_shown
from datahose.hyperliquid.live import check_ws_address, connect_ws, until_refused
from datahose.hyperliquid.proxy import front, render
from datahose.hyperliquid.proxy.front import HYPERLIQUID_INFO, TIMEOUT_S, front_door
from datahose.hyperliquid.proxy.history import RECENT_TRADES, TRADE_HISTORY, TradeHistory
from datahose.hyperliquid.proxy.levels import LevelBooks
from datahose.hyperliquid.proxy.render import Message, PassOn, Subscription, SubscriptionError
from datahose.hyperliquid.sources import BOOK_STREAMS
from datahose.hyperliquid.stream import Combined, Stream

log = logging.getLogger("datahose.hyperliquid.proxy")

HOST: Final[str] = "127.0.0.1"
PORT: Final[int] = 8765
PATHS: Final = frozenset({"/", "/ws"})
QUEUE: Final[int] = 1_000  # messages waiting for one program; more: it can't keep up
LOAD_WAIT_S: Final[float] = 90.0
HYPERLIQUID_WS: Final[str] = "wss://api.hyperliquid.xyz/ws"
UPSTREAM_PING_S: Final[float] = 50.0  # Hyperliquid closes a connection quiet for a minute
REPORT_S: Final[float] = 60.0  # how often the log gets what was answered here and what was passed on
REPEATED: Final = frozenset({"l2Book", "bbo"})  # sent again unchanged with repeat_s


class ProxyError(Exception):
    """The proxy can't start: the text says why, for the user."""


@dataclass(slots=True)
class Client:
    ws: ServerConnection
    subs: dict[str, Subscription] = field(default_factory=dict)
    shown: dict[str, str] = field(default_factory=dict)  # per subscription: what it last showed (as JSON)
    sent: dict[str, int] = field(default_factory=dict)  # per l2Book and bbo subscription: its last message's time
    queue: asyncio.Queue[str] = field(default_factory=lambda: asyncio.Queue(QUEUE))
    upstream: ClientConnection | None = None  # to Hyperliquid, for what the proxy passes on
    waiting: dict[str, tuple[Subscription, Any]] = field(default_factory=dict)  # subscribed during a resync: answered at the next snapshot
    outbox: asyncio.Queue[str | bytes] | None = None  # what goes there, in order; its task connects once
    tasks: list[asyncio.Task[None]] = field(default_factory=list)


@dataclass(slots=True)
class Now:
    """The last block: what every message of it carries."""

    time_ms: int = 0
    height: int = 0


def datahose_stream(address: str | None) -> bool:
    """Whether a live stream at ``address`` (None: the default) is Datahose's own: it carries every
    market it was asked for. A cache process or another relay doesn't say which markets it holds."""
    if address is None:
        return True
    u = urlsplit(address)
    return u.scheme == "wss" and (u.hostname or "").endswith(".datahose.org")


def some(coins: Sequence[str], shown: int = 5) -> list[str]:
    """The first ``shown`` of ``coins``, and how many there are in all if more."""
    return list(coins) if len(coins) <= shown else [*coins[:shown], f"... ({len(coins)} in all)"]


def outcome_refusal(coins: Sequence[str]) -> str:
    """Why outcome markets ``coins`` aren't served from this source."""
    return (
        f"{', '.join(coins)}: an outcome market's l2Book shows both its sides, so the proxy serves outcome markets "
        "from Datahose's live stream only (not from a cache process, another address or a recording)"
    )


class Proxy:
    """Serves ``stream``'s markets to local programs. ``coins``: the markets that must be there
    (None: those of the source)."""

    def __init__(
        self,
        stream: Stream[Any, Any] | Combined,
        loop: bool = False,
        hyperliquid_ws: str = HYPERLIQUID_WS,
        hyperliquid_info: str = HYPERLIQUID_INFO,
        *,
        http_levels: int | None = None,
        repeat_s: float | None = None,
        trade_history: int = TRADE_HISTORY,
        outcome_markets: bool | None = None,
    ) -> None:
        """``stream``: an L2 or L4 stream (L4 with its events), else :class:`ProxyError`. ``hyperliquid_ws``,
        ``hyperliquid_info``: where what the proxy doesn't serve goes. ``http_levels``: levels per side of
        an HTTP ``l2Book`` answer that doesn't say ``nLevels`` (None: 20, as Hyperliquid's). ``repeat_s``: an
        unchanged ``l2Book`` or ``bbo`` goes out again after that many seconds without a message (None: never).
        ``trade_history``: trades kept per market for HTTP ``recentTrades`` (0: none, those requests go to Hyperliquid).
        ``outcome_markets``: whether it serves outcome markets, whose ``l2Book`` needs both sides' books
        (None: from Datahose's live stream only; True only for a source that carries both sides of
        every outcome market it has)."""
        if isinstance(stream, Combined) or stream.STREAM not in BOOK_STREAMS:
            raise ProxyError(f"the proxy serves order books ({', '.join(BOOK_STREAMS)}), not the {stream.STREAM} stream")
        try:  # Hyperliquid's WebSocket by the rule of every address: wss://, plain ws:// only on this machine
            check_ws_address(hyperliquid_ws)  # first: a refusal below shows its host
            tls.check_url(hyperliquid_ws)
        except (ValueError, tls.PlainRefused) as e:
            raise ProxyError(f"Hyperliquid's WebSocket address: {e}") from None
        if http_levels is not None and (not isinstance(http_levels, int) or isinstance(http_levels, bool) or http_levels < 1):
            raise ProxyError(f"http_levels must be a whole number of levels, at least 1, not {http_levels!r}")
        if repeat_s is not None and (not isinstance(repeat_s, int | float) or isinstance(repeat_s, bool) or not 0 < repeat_s < math.inf):
            raise ProxyError(f"repeat_s must be a number of seconds above 0, not {repeat_s!r}")
        if not isinstance(trade_history, int) or isinstance(trade_history, bool) or (trade_history != 0 and trade_history < RECENT_TRADES):
            raise ProxyError(f"trade_history must be 0 (off) or a whole number of trades, at least {RECENT_TRADES}, not {trade_history!r}")
        if not getattr(stream, "events", True):  # its L2 books follow the book diffs
            raise ProxyError("the proxy needs the L4 stream's events: open it with events=True")
        # markets the program named (live, or a replay's filter; a replay without one follows its files)
        named = stream.coins if not getattr(stream, "_recorded", False) else None
        if outcome_markets is None:
            # a stream that doesn't show its address (one of the program's own making, say) isn't Datahose's
            base = getattr(stream, "base", None)
            outcome_markets = stream.TRANSPORT == "live" and isinstance(base, str) and datahose_stream(base)
        self.outcome_markets = outcome_markets
        if named and not outcome_markets and (outcome := [c for c in named if render.other_side(c) is not None]):
            raise ProxyError(outcome_refusal(outcome))
        if named and (lacking := [c for c in render.with_other_sides(named) if c not in named]):
            raise ProxyError(f"an outcome market's l2Book shows both its sides: add {', '.join(lacking)} to the stream's coins")
        self.stream = stream
        self.hyperliquid_ws = hyperliquid_ws
        self.hyperliquid_info = hyperliquid_info
        self.l4 = stream.STREAM == "l4"
        self.loop = loop
        self.http_levels = http_levels
        self.repeat_s = repeat_s
        self._said: set[str] = set()  # what the log has said once
        self._counts: Counter[str] = Counter()  # since the last report: answered here, passed on and why
        self.clients: dict[ServerConnection, Client] = {}
        self.now = Now()
        self.stall = render.Stall()  # whether the stream has stalled (HTTP l2Book then goes to Hyperliquid)
        self.levels = LevelBooks()  # l4: the L2 books l2Book and bbo show
        self.history = TradeHistory(trade_history)  # the trades HTTP recentTrades answers with
        self._blocks = self._source()
        self._first: Any = None
        self._served: list[str] = []

    # -- the source

    async def _source(self) -> AsyncGenerator[Any]:
        while True:
            played = False
            # closing this closes the stream's reader; a refused token can't come right by waiting
            async with contextlib.aclosing(until_refused(self.stream)) as blocks:
                async for b in blocks:
                    played = True
                    yield b
            if not self.loop or not played:  # a replay of no blocks would play again and again at once
                return
            log.info("the replay ended; playing it again")

    async def start(self, wait: float = LOAD_WAIT_S) -> None:
        """Wait for the books (at most ``wait`` seconds) and check the markets asked for. A
        failure gives the source back: it can be read again."""
        try:
            try:
                async with asyncio.timeout(wait) as limit:
                    self._first = await anext(self._blocks)
            except StopAsyncIteration:
                raise ProxyError("the source ended before its books were loaded") from None
            except TimeoutError:
                if not limit.expired():  # not our time running out: a failure inside (a file's read, say)
                    raise
                raise ProxyError(f"the books didn't load within {wait:g} s") from None
            # an outcome market is there when either side is: its l2Book shows both
            books = self.stream.books
            missing = sorted(
                c
                for c in set(self.stream.coins or ()) - set(books)
                # an outcome market not served (a recording's own markets) needn't be there
                if render.other_side(c) not in books and (self.outcome_markets or render.other_side(c) is None)
            )
            if missing:
                raise ProxyError(f"not in the stream: {', '.join(missing)} (no such market, or it has no orders; names are case-sensitive)")
            served = set(self.stream.books) | set(self.stream.coins or ())  # fixed from now on (spec/proxy.md section 1)
            if self.stream.coins is None:  # every market: an outcome market whose own side has no orders yet too
                served = set(render.with_other_sides(served))
            if not self.outcome_markets and (left := sorted(c for c in served if render.other_side(c) is not None)):
                served -= set(left)
                if not served:
                    raise ProxyError(outcome_refusal(some(left)))
                log.warning("left out: %s", outcome_refusal(some(left)))
        except BaseException:
            await self._blocks.aclose()
            raise
        self._served = sorted(served)
        self.history.serve(self._served)
        self._block(self._first)

    async def run(self) -> None:
        """Pass every block on, until the source ends."""
        report = asyncio.create_task(self._report())
        try:
            async for b in self._blocks:
                self._block(b)
        finally:
            report.cancel()

    async def _report(self) -> None:
        while True:
            await asyncio.sleep(REPORT_S)
            if line := self.report():
                log.info("last minute: %s", line)

    def report(self) -> str:
        """What was answered here and what was passed on to Hyperliquid since the last report, and
        why (empty: nothing). Counting starts again."""
        c, self._counts = self._counts, Counter()

        def part(what: str) -> str:
            reasons = sorted(((n, k[len(what) + 1 :]) for k, n in c.items() if k.startswith(what + "\t")), key=lambda r: (-r[0], r[1]))
            passed = sum(n for n, _ in reasons)
            why = f" ({', '.join(f'{k} {n}' for n, k in reasons)})" if reasons else ""
            return f"{what} here {c[what]}, passed on {passed}{why}"

        if not c:
            return ""
        return f"{part('HTTP l2Book')}; {part('HTTP recentTrades')}; {part('subscriptions')}"

    def _passed_on(self, what: str, why: str, say: str = "", level: int = logging.WARNING) -> None:
        """Counted for the report under ``what``; the log says ``say`` once, at ``level``."""
        self._counts[f"{what}\t{why}"] += 1
        self._say(say, level)

    def _say(self, text: str, level: int) -> None:
        """``text`` in the log, once."""
        if text and text not in self._said:
            self._said.add(text)
            log.log(level, "%s", text)

    def markets(self) -> list[str]:
        """The markets it serves: fixed when it starts."""
        return list(self._served)

    def _block(self, b: Any) -> None:
        self.now = Now(render.block_ms(b.time), b.block)
        self.stall.block(self.now.time_ms, self.stream.steady())  # the steady clock: setting the machine's clock doesn't count
        self.history.block(b.trades, b.snapshot)
        if self.l4:
            if b.snapshot:
                self.levels.load(self.stream.books)
            else:
                self.levels.update(b, self.stream.books)
        fresh: set[tuple[int, str]] = set()  # subscriptions answered now, with their first message
        if b.snapshot:
            for c in list(self.clients.values()):
                for key, (sub, msg) in c.waiting.items():
                    _send(c, render.subscription_response(msg))
                    c.subs[key] = sub
                    self._counts["subscriptions"] += 1
                    self._offer(c, sub, self._current(sub), again=True)
                    fresh.add((id(c), key))
                c.waiting.clear()
        cache: dict[str, Message | None] = {}  # one message per subscription and block, shared by the programs
        now: dict[str, Message | None] = {}  # what a subscription shows now, for a repeat
        stalled = self.repeat_s is not None and self.stall.at(self.stream.steady())
        for c in list(self.clients.values()):
            for key, sub in c.subs.items():
                if (id(c), key) in fresh:
                    continue
                if key not in cache:
                    cache[key] = self._message(sub, b)
                msg = cache[key]
                due = sub.type in REPEATED and render.repeat_due(c.sent.get(key), self.now.time_ms, self.repeat_s, stalled)
                if due and msg is None:
                    if key not in now:
                        now[key] = self._current(sub)
                    msg = now[key]
                self._offer(c, sub, msg, again=b.snapshot or due)

    def _message(self, sub: Subscription, b: Any) -> Message | None:
        """What block ``b`` gives ``sub``, or None."""
        if sub.type == "trades":
            items = b.trades.get(sub.coin)
            return render.trades(sub.coin, items) if items else None
        if sub.type == "l4Book" and not b.snapshot:
            assert isinstance(b, L4Block)
            diffs = [d for d in b.diffs if isinstance(d, dict) and d.get("coin") == sub.coin]
            statuses = [
                s for s in b.statuses if isinstance(s, dict) and isinstance(s.get("order"), dict) and s["order"].get("coin") == sub.coin
            ]
            return render.l4_updates(statuses, diffs, self.now.time_ms, self.now.height) if diffs or statuses else None
        if sub.type == "untriggeredOrders":
            return self._current(sub) if b.snapshot or _triggers_changed(b, sub.coin) else None
        if b.snapshot or sub.coin in b.changed:
            return self._current(sub)
        if sub.type == "l2Book" and (other := render.other_side(sub.coin)) is not None and other in b.changed:
            return self._current(sub)  # an outcome market's l2Book shows its other side too
        return None

    def _current(self, sub: Subscription) -> Message | None:
        """The subscription's view of the books now (its first message)."""
        book = self.stream.books.get(sub.coin)
        levels = self.levels.books.get(sub.coin) if self.l4 else book
        t, h = self.now.time_ms, self.now.height
        if sub.type == "l2Book":
            other = render.other_side(sub.coin)
            if other is not None:  # an outcome market: Hyperliquid's l2Book shows both sides (bbo doesn't)
                books = self.levels.books if self.l4 else self.stream.books
                return render.l2_book(sub, render.Merged(levels or _EMPTY, books.get(other) or _EMPTY), t)
            return render.l2_book(sub, levels or _EMPTY, t)
        if sub.type == "bbo":
            return render.bbo(sub.coin, levels or _EMPTY, t)
        if sub.type == "l4Book":
            return render.l4_snapshot(sub.coin, book, t, h)
        if sub.type == "untriggeredOrders":
            return render.untriggered(sub.coin, book, t, h)
        return None  # trades: nothing to show until a block trades

    def _offer(self, c: Client, sub: Subscription, msg: Message | None, again: bool = False) -> None:
        """Send ``msg`` unless it shows what this subscription last showed; ``again`` (the source
        resynced): send it anyway, as the subscription's first message again."""
        if msg is None:
            return
        if sub.type in ("l2Book", "bbo", "untriggeredOrders"):
            shown = json.dumps(_shown(msg), separators=(",", ":"))
            if c.shown.get(sub.key) == shown and not again:
                return
            c.shown[sub.key] = shown
        if sub.type in REPEATED:
            c.sent[sub.key] = msg["data"]["time"]
        _send(c, msg)

    # -- the programs

    @asynccontextmanager
    async def serve(
        self, host: str = HOST, port: int = PORT, tls_context: ssl.SSLContext | None = None, insecure_plain: bool = False
    ) -> AsyncIterator[int]:
        """Accept programs on ``host``:``port`` (0: any free port); gives the port. The
        WebSocket server itself listens on a free loopback port behind the front door.
        Off this machine it needs ``tls_context`` (``wss://``), unless ``insecure_plain``
        allows unencrypted (:mod:`~datahose.hyperliquid.tls`); else :class:`ProxyError`."""
        try:
            tls.check_listen(host, tls_context is not None, insecure_plain)
        except tls.PlainRefused as e:
            raise ProxyError(str(e)) from None
        async with serve(self._program, "127.0.0.1", 0, process_request=_paths, max_size=1 << 20, logger=_wslog.LOG) as server:
            ws_port = server.sockets[0].getsockname()[1]
            async with front_door(host, port, ws_port, self.hyperliquid_info, tls_context, self._info) as front:
                yield front

    def _info(self, body: bytes) -> bytes | None:
        """An HTTP ``POST /info`` answered here: ``l2Book`` or ``recentTrades`` of a market it serves,
        while its books are those of a block and the stream hasn't stalled (``recentTrades``: with
        at least 10 trades held). None: passed on to Hyperliquid."""
        try:
            request = json.loads(body)
            sub = render.info_subscription(request, self.http_levels or render.INFO_LEVELS)
        except ValueError:
            return None
        if sub is None:  # another request: Hyperliquid's
            return None
        what = f"HTTP {request['type']}"
        if isinstance(sub, PassOn) or sub.coin not in self._served:
            why = sub.why if isinstance(sub, PassOn) else f"{sub.coin} isn't served by this proxy"
            level = logging.ERROR if isinstance(sub, PassOn) else logging.WARNING  # outside the spec: an error
            self._passed_on(what, why, f"{what} passed on to Hyperliquid: {why}", level)
            return None
        if not self.stream.state.synced:
            self._passed_on(what, "resync")
            return None
        if self.stall.at(self.stream.steady()):
            self._passed_on(what, "stalled")
            return None
        if sub.type == "recentTrades":
            return self._recent_trades(sub.coin)
        msg = self._current(sub)
        if msg is None:
            return None
        self._counts[what] += 1
        if self.http_levels is None and "nLevels" not in request and "hint" not in self._said:
            self._said.add("hint")
            log.warning(
                "programs read order books over HTTP with %d levels per side, as from Hyperliquid; "
                "start the proxy with --http-levels 100 to give them more",
                render.INFO_LEVELS,
            )
        return json.dumps(msg["data"], separators=(",", ":")).encode()

    def _recent_trades(self, coin: str) -> bytes | None:
        what = "HTTP recentTrades"
        if not self.history.cap:
            self._passed_on(what, "trade history off")
            return None
        answer = self.history.answer(coin)
        if answer is None:  # Hyperliquid's has 10: ours has no fewer
            self._passed_on(what, f"fewer than {RECENT_TRADES} trades yet")
            return None
        self._counts[what] += 1
        return answer

    async def _program(self, ws: ServerConnection) -> None:
        c = self.clients[ws] = Client(ws)
        writer = asyncio.create_task(_write(c))
        try:
            async for raw in ws:
                self._request(c, raw)
        except ConnectionClosed:
            pass
        finally:
            del self.clients[ws]
            writer.cancel()
            for t in c.tasks:
                t.cancel()
            if c.upstream is not None:
                await c.upstream.close()

    def _request(self, c: Client, raw: str | bytes) -> None:
        try:
            msg = json.loads(raw)
        except ValueError:
            _send(c, render.error(f"Invalid message: {str(raw)[:200]}"))
            return
        method = msg.get("method") if isinstance(msg, dict) else None
        if method == "ping":
            _send(c, render.PONG)
        elif method in ("subscribe", "unsubscribe"):
            self._subscription(c, msg, method == "subscribe", raw)
        elif method == "post":
            request = msg.get("request")
            if isinstance(request, dict) and request.get("type") == "info":
                self._pass_on(c, raw)
            else:
                _send(c, render.error("trading doesn't go through the Datahose proxy: send it to Hyperliquid itself"))
        else:
            _send(c, render.error(f"Invalid message: {str(raw)[:200]}"))

    def _subscription(self, c: Client, msg: dict[str, Any], add: bool, raw: str | bytes) -> None:
        try:
            sub = render.parse_subscription(msg.get("subscription"), self.l4)
        except SubscriptionError as e:
            _send(c, render.error(str(e)))
            return
        if sub is None:  # a type Hyperliquid serves
            self._pass_on(c, raw)
            return
        if isinstance(sub, PassOn):  # one of ours, but not as we know it: Hyperliquid's answer
            kind = msg["subscription"]["type"]
            say = f"{kind} {'subscription' if add else 'unsubscribe'} passed on to Hyperliquid: {sub.why}"
            if add:  # outside the spec: an error
                self._passed_on("subscriptions", f"{kind}: {sub.why}", say, logging.ERROR)
            else:
                self._say(say, logging.ERROR)
            self._pass_on(c, raw)
            return
        if sub.coin not in self._served:
            _send(c, render.error(f"{sub.coin} isn't served by this proxy; it serves {', '.join(self.markets())}"))
            return
        if add and not self.stream.state.synced and sub.type != "trades" and sub.key not in c.subs:
            # the books aren't those of any block: answered with its first message at the next snapshot
            c.waiting.setdefault(sub.key, (sub, msg))
            return
        _send(c, render.subscription_response(msg))
        if not add and c.waiting.pop(sub.key, None) is not None:
            return
        if not add:
            c.subs.pop(sub.key, None)
            c.shown.pop(sub.key, None)
            c.sent.pop(sub.key, None)
        elif sub.key not in c.subs:
            c.subs[sub.key] = sub
            self._counts["subscriptions"] += 1
            self._offer(c, sub, self._current(sub))

    def _pass_on(self, c: Client, raw: str | bytes) -> None:
        """Send ``raw`` to Hyperliquid over the program's own connection; its answers go back
        to the program unchanged. One task per program connects and sends, in order."""
        if c.outbox is None:
            c.outbox = asyncio.Queue()
            c.tasks.append(asyncio.create_task(self._upstream(c, c.outbox)))
        c.outbox.put_nowait(raw)

    async def _upstream(self, c: Client, outbox: asyncio.Queue[str | bytes]) -> None:
        while True:
            raw = await outbox.get()
            try:
                if c.upstream is None:
                    plain = urlsplit(self.hyperliquid_ws).scheme == "ws"  # on this machine: straight there, never through a proxy
                    c.upstream = await asyncio.wait_for(
                        connect_ws(self.hyperliquid_ws, max_size=None, logger=_wslog.LOG, proxy=None if plain else True),  # no redirects
                        TIMEOUT_S,
                    )
                    for t in c.tasks[1:]:  # the earlier connection's reader and keep-alive
                        t.cancel()
                    c.tasks[1:] = [asyncio.create_task(_from_upstream(c, c.upstream)), asyncio.create_task(_keep_alive(c.upstream))]
                await c.upstream.send(raw)
            except Exception as e:  # any failure goes back to the program
                c.upstream = None
                # websockets repeats a malformed address whole in its error: shown without its query
                why = f"its address can't be used: {address_shown(self.hyperliquid_ws)}" if isinstance(e, ValueError | InvalidURI) else e
                _send(c, render.error(f"Hyperliquid isn't reachable for what this proxy passes on: {why}"))


async def _from_upstream(c: Client, up: ClientConnection) -> None:
    try:
        async for m in up:
            text = m if isinstance(m, str) else m.decode()
            if text != '{"channel":"pong"}':  # answers to our keep-alive
                _queue(c, text)
    except ConnectionClosed:
        pass
    if c.upstream is up:
        c.upstream = None
        _send(c, render.error("the connection to Hyperliquid closed; what was passed on there stopped"))


async def _keep_alive(up: ClientConnection) -> None:
    with contextlib.suppress(ConnectionClosed):
        while True:
            await asyncio.sleep(UPSTREAM_PING_S)
            await up.send('{"method":"ping"}')


class _Empty:
    def top(self, side: int, n: int = 0) -> list[Any]:
        return []

    def levels(self, side: int) -> Iterator[Any]:
        return iter(())


_EMPTY: Final = _Empty()


def _triggers_changed(b: L4Block, coin: str) -> bool:
    """Whether the block has an order status of one of the market's trigger orders: placed,
    triggered or canceled (only those change the trigger orders)."""
    for st in b.statuses:
        order = st.get("order") if isinstance(st, dict) else None
        if isinstance(order, dict) and order.get("coin") == coin and (order.get("isTrigger") or st.get("status") == "triggered"):
            return True
    return False


def _shown(msg: Message) -> Any:
    """A message without its time: what it shows."""
    data = dict(msg["data"])
    data.pop("time", None)
    data.pop("height", None)
    return data


def _send(c: Client, msg: Message) -> None:
    _queue(c, json.dumps(msg, separators=(",", ":")))


def _queue(c: Client, text: str) -> None:
    try:
        c.queue.put_nowait(text)
    except asyncio.QueueFull:
        log.warning("a program can't keep up; disconnecting it")
        asyncio.get_running_loop().create_task(c.ws.close(1013, "too slow: can't keep up with the stream"))


async def _write(c: Client) -> None:
    try:
        while True:
            await c.ws.send(await c.queue.get())
    except ConnectionClosed:
        pass


def _paths(ws: ServerConnection, request: Request) -> Response | None:
    if front.target_path(request.path) not in PATHS:  # origin or absolute form, as the front door routes
        return ws.respond(404, "not found: connect to /ws\n")
    return None
