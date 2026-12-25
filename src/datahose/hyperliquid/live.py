"""Live source: the Datahose streams over a WebSocket, as books and blocks.

    stream = L2Stream(coins=["BTC", "ETH"])      # None = all markets
    async for block in stream.blocks():
        stream.books["BTC"].top(SIDE_BID, 20)

    stream = L4Stream(coins=["BTC"])             # every order, with its owner
    async for block in stream.blocks():
        block.diffs, block.statuses, stream.books["BTC"].orders(SIDE_BID)

    stream = PMStream(coins=["BTC"])            # every account's open position
    async for block in stream.blocks():
        block.changes, stream.books["BTC"].largest(10), stream.account("0x...")

    stream = Combined(L2Stream(coins=["BTC"]), PMStream(coins=["BTC"]))   # one socket, both streams
    async for block in stream.blocks():          # a Block or a PMBlock, each stream's in order
        stream.main.books["BTC"], stream.pm.account("0x...")

Each is a :class:`LiveStream` (the transport) of its kind of stream
(:mod:`~datahose.hyperliquid.stream`): it connects, fetches a snapshot (L4: the needed parts of a
keyframe) when the stream points to one, applies every block (the stream's
:class:`~datahose.hyperliquid.core.follow.Follower`), acks, and reconnects with backoff after
any disconnect (section 5 of spec/l2.md, spec/l4.md and spec/posmap.md). On ``wss://`` addresses it first looks for the fastest way
into Cloudflare's network (:mod:`~datahose.hyperliquid.routes`). Streams that need a token
get it from the ``DATAHOSE_TOKEN`` environment variable or the ``token`` argument. A token
that is an API key (``dh_...``) is traded for a ticket before every connection (spec/l2.md
section 1); a key that is revoked, expired, doesn't cover the stream, or that another
instance of the program took over raises :class:`AccessRefused`.

Notices from Datahose (e.g. an upcoming change) go to the ``datahose.hyperliquid.notice``
logger and :attr:`L2Stream.notices`. A server that no longer serves this client version
closes with 4010: :meth:`LiveStream.blocks` then raises :class:`ClientTooOld`; a request the
server refuses (HTTP 400) raises :class:`RequestRefused`, saying why. All three are a
:class:`Stopped`: reconnecting won't help. A message, frame or keyframe of a
format version this package doesn't read raises :class:`UnknownVersion`, a
:class:`Stopped` too: update the package.
"""

from __future__ import annotations

import asyncio
import contextlib
import http.client
import importlib.util
import ipaddress
import json
import logging
import os
import random
import re
import secrets
import socket
import threading
import time
import unicodedata
import urllib.request
from collections.abc import AsyncGenerator, Callable, Iterable, Sequence
from functools import partial
from typing import Any, Final, TypeVar, cast
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urljoin, urlsplit
from urllib.request import (
    BaseHandler,
    HTTPHandler,
    HTTPRedirectHandler,
    HTTPSHandler,
    OpenerDirector,
    ProxyHandler,
    Request,
    build_opener,
    getproxies,
    proxy_bypass,
)

import websockets
from websockets.asyncio.client import ClientConnection, connect
from websockets.uri import parse_uri

from datahose.hyperliquid import __version__, _wslog, routes, tls
from datahose.hyperliquid.core import Block, SnapshotRef, StreamState
from datahose.hyperliquid.core._native import native_core
from datahose.hyperliquid.core.envelope import envelope
from datahose.hyperliquid.core.l2 import ACK_EVERY_S, CLOSE_TOO_OLD, Notice, Snapshot, ack, printable
from datahose.hyperliquid.core.l2 import Stopped as Stopped  # here for users, with the other stops
from datahose.hyperliquid.core.l2 import UnknownVersion as UnknownVersion
from datahose.hyperliquid.core.l4 import Keyframe
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState
from datahose.hyperliquid.core.posmap import Keyframe as PMKeyframe
from datahose.hyperliquid.core.posstate import PMBlock, PMStreamState
from datahose.hyperliquid.stream import B, L2Kind, L4Kind, PMKind, S, Stream, _KeyframeDocument, takes
from datahose.hyperliquid.stream import Combined as Combined  # here for users, with the live streams

log = logging.getLogger("datahose.hyperliquid.live")


OWN_THREADS_AT_ONCE: Final[int] = 16  # requests on threads of their own, at most
_OWN_THREADS = threading.BoundedSemaphore(OWN_THREADS_AT_ONCE)


async def in_own_thread(fn: Callable[..., T], *args: Any) -> T:
    """``fn(*args)`` on a daemon thread of its own: a request that hangs where nothing can
    interrupt it (a DNS lookup) holds none of the default executor's threads, which
    ``asyncio.run`` waits for on exit."""
    if not _OWN_THREADS.acquire(blocking=False):  # each one still waiting holds a thread: not without end
        raise OSError(f"{OWN_THREADS_AT_ONCE} requests are still waiting (a DNS lookup that hangs?); trying again later")
    loop = asyncio.get_running_loop()
    done: asyncio.Future[T] = loop.create_future()

    def run() -> None:
        try:
            result: Any = fn(*args)
            failed = False
        except BaseException as e:  # handed to the caller
            result, failed = e, True
        finally:
            _OWN_THREADS.release()  # when the thread ends, whatever became of the caller

        def deliver() -> None:
            if not done.done():
                (done.set_exception if failed else done.set_result)(result)

        with contextlib.suppress(RuntimeError):  # the caller's loop has closed: nobody to tell
            loop.call_soon_threadsafe(deliver)

    try:
        threading.Thread(target=run, name="datahose-request", daemon=True).start()
    except BaseException:
        _OWN_THREADS.release()
        raise
    return await done


class AddressRefused(ValueError):
    """An address the package's rules don't take (:func:`_allowed`); its message shows it without
    user, password or query."""


class Deadline:
    """A whole HTTP request within ``seconds``, its answer read too; used as a context manager
    around the request and the reading of its answer. urllib's timeout counts per socket read,
    so a server that drips its headers or its chunk framing could hold a thread for ever: at the
    deadline every socket the request opened is shut down (the blocked read returns, the request
    fails), a connection not yet made isn't made, and none is used once made too late."""

    def __init__(self, seconds: float) -> None:
        self.at = time.monotonic() + seconds
        self.seconds = seconds
        self.ended = False
        self.handles: list[socket.socket] = []  # what to shut down at the deadline
        self.timer = threading.Timer(seconds, self.end)
        self.timer.daemon = True
        self.timer.start()

    def __enter__(self) -> Deadline:
        return self

    def __exit__(self, *exc: object) -> None:
        self.timer.cancel()  # done: no thread left waiting for the deadline
        if threading.current_thread() is not self.timer:
            self.timer.join()  # at once: cancelling wakes it
        self.handles.clear()  # the connections' own sockets: urllib closes them

    def left(self) -> float:
        """Seconds left; TimeoutError when there are none."""
        left = self.at - time.monotonic()
        if left <= 0:
            raise TimeoutError(f"the request took longer than {self.seconds:g} s")
        return left

    def track(self, cls: type[http.client.HTTPConnection]) -> Any:
        deadline = self

        class Timed(cls):  # type: ignore[valid-type, misc]
            def connect(self) -> None:
                given: Any = vars(self).get("timeout")  # a number, or the socket module's "no timeout given"
                self.timeout = min(given, deadline.left()) if isinstance(given, float | int) else deadline.left()
                self.setup_handle: socket.socket | None = None

                def create(address: tuple[str, int], timeout: Any = None, source_address: Any = None) -> socket.socket:
                    sock = _connect_within(deadline, address, timeout, source_address)
                    # a duplicate until the connection is made: a proxy's CONNECT answer and the TLS
                    # handshake read from it, and TLS takes the original's descriptor; shutting a
                    # duplicate down ends the connection itself
                    self.setup_handle = sock.dup()
                    deadline.handles.append(self.setup_handle)
                    if deadline.ended:
                        sock.close()
                        deadline.check()
                    return sock

                self._create_connection = create
                try:
                    super().connect()
                finally:
                    if self.setup_handle is not None:  # made (or failed): the connection's own socket from now on
                        deadline.handles.remove(self.setup_handle)
                        self.setup_handle.close()
                if self.sock is not None:
                    # kept for the answer's body after urllib lets go; no descriptor of ours keeps it
                    # open once urllib closes it (a redirect's connection, say)
                    deadline.handles.append(self.sock)
                deadline.check()
                deadline.left()  # also when the timer's own call comes late: no connection used after the deadline

        return Timed

    def check(self) -> None:
        """TimeoutError once the deadline has ended the request: an answer cut off by it can look
        complete (a body that ends with the connection), so a reader asks after reading."""
        if self.ended:
            raise TimeoutError(f"the request took longer than {self.seconds:g} s")

    def end(self) -> None:
        self.ended = True
        for handle in self.handles:
            with contextlib.suppress(OSError):
                handle.shutdown(socket.SHUT_RDWR)


def _connect_within(deadline: Deadline, address: tuple[str, int], timeout: Any, source_address: Any) -> socket.socket:
    """socket.create_connection within ``deadline``: each address tried with the time left, not
    each with the whole timeout again (a host with several unreachable addresses)."""
    host, port = address
    error: OSError | None = None
    for family, kind, proto, _, where in socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM):
        sock = None
        try:
            sock = socket.socket(family, kind, proto)  # may fail (no IPv6 here): the next address then
            sock.settimeout(deadline.left())
            if source_address:
                sock.bind(source_address)
            sock.connect(where)
            sock.settimeout(timeout if isinstance(timeout, float | int) else None)
            return sock
        except OSError as e:
            if sock is not None:
                sock.close()
            error = e
    raise error or OSError(f"no address for {host}")


class _TimedHTTP(HTTPHandler):
    def __init__(self, deadline: Deadline) -> None:
        super().__init__()
        self.deadline = deadline

    def http_open(self, req: Request) -> Any:
        return self.do_open(self.deadline.track(http.client.HTTPConnection), req)


class _TimedHTTPS(HTTPSHandler):
    def __init__(self, deadline: Deadline) -> None:
        super().__init__()
        self.deadline = deadline

    def https_open(self, req: Request) -> Any:
        return self.do_open(self.deadline.track(http.client.HTTPSConnection), req, context=self._context)  # type: ignore[attr-defined]


def _opener(*handlers: BaseHandler, deadline: Deadline | None = None) -> OpenerDirector:
    """An environment proxy for HTTPS only: plain ``http://`` goes straight to the address, also
    after a redirect, as a proxy would see the API key and the data unencrypted, off this machine."""
    proxies = getproxies()
    https = proxies.get("https") or proxies.get("all")
    timed: list[BaseHandler] = [] if deadline is None else [_TimedHTTP(deadline), _TimedHTTPS(deadline)]
    return build_opener(_HttpsProxy({"https": https} if https else {}), *timed, *handlers)


class _HttpsProxy(ProxyHandler):
    """The environment's proxy, checked when a request goes through it (not one it bypasses):
    urllib's own error for a setting it can't parse repeats it, password included."""

    def proxy_open(self, req: Request, proxy: str, type: str) -> Any:
        if req.host and proxy_bypass(req.host):
            return None  # straight there: urllib would parse the setting even so
        try:
            vars(urllib.request)["_parse_proxy"](proxy)  # what ProxyHandler parses it with (private, no stub)
            usable = _proxy_setting_usable(proxy)
        except ValueError:
            usable = False
        if not usable:
            # a setting reconnecting won't change: Stopped, not a failed request retried for ever
            raise Stopped("the proxy set in the environment (HTTPS_PROXY, ALL_PROXY) can't be used")
        written = proxy if "://" in proxy else f"http://{proxy}"
        if urlsplit(written).port is None:  # port 80, as websockets and Rust dial an http:// proxy (urllib: 443)
            u = urlsplit(written)
            proxy = u._replace(netloc=f"{u.netloc}:80").geturl()
        return super().proxy_open(req, proxy, type)


_PROXY_SCHEMES: Final = frozenset({"http", "https", "socks", "socks4", "socks4a", "socks5", "socks5h", "ftp", "file"})


def _header_text(text: str) -> bool:
    """Text an HTTP header carries as it is, as Rust's ``HeaderValue::from_str`` takes it:
    visible ASCII, space and tab."""
    return all(c == "\t" or " " <= c <= "~" for c in text)


def _control(c: str) -> bool:
    """A control character (Unicode Cc), as Rust's ``char::is_control``, so the clients refuse the
    same text (a no-break space is not one); and a lone surrogate, which is how Python carries
    bytes of the environment or command line that aren't text (Rust's strings can't hold them)."""
    return unicodedata.category(c) in ("Cc", "Cs")


def _proxy_setting_usable(setting: str) -> bool:
    """A proxy setting both clients read the same way (Rust's fetch.rs proxy_url): no '?', '#'
    or backslash, no path after the address ("proxy/path@other" is "other" to urllib), an
    http:// proxy or a bare address. Not https://: urllib would send the proxy's password in the
    clear before any TLS (it can't speak TLS to a proxy)."""
    if any(c in setting for c in "?#\\") or any(c.isspace() or _control(c) for c in setting):
        return False  # whitespace too: " https:user:pw@host" would slip past the scheme check
    scheme, sep, rest = setting.partition(":")
    if sep and scheme.lower() in _PROXY_SCHEMES and not rest.startswith("//"):
        return False  # "https:user:pw@host" is no bare address: refused, not sent as plain HTTP
    if sep and "/" not in scheme and rest.startswith("/"):
        if scheme.lower() != "http" or not rest.startswith("//"):
            return False
        authority, _, path = rest[2:].partition("/")
        return path == "" and authority.rpartition("@")[2] != "" and _proxy_address_ok(setting)
    return "/" not in setting and setting != "" and _proxy_address_ok(f"http://{setting}")


def _proxy_address_ok(proxy: str) -> bool:
    """A proxy address both clients dial alike, as written (Rust's fetch.rs proxy_url): a plain
    host (a name or address: no escapes, which urllib would unescape, "%3A0" into a port, no
    quotes), a port (if any) that is a number other than 0, and with a user, a password too,
    both text once unescaped (not %FF), the user without ':' (Basic authentication can't carry
    it)."""
    if any(c.isspace() or _control(c) for c in proxy) or len(proxy) > 2048:
        return False  # urlsplit would drop tabs and newlines and use what is left
    try:
        u = urlsplit(proxy)
        if not u.hostname or u.port == 0:
            return False
        if u.scheme.startswith("socks") and u.port is None:
            return False  # websockets would take 80, not SOCKS's 1080: the port must be written
        userinfo, at, hostport = u.netloc.rpartition("@")
        if "%" in hostport:
            return False
        if not re.fullmatch(r"[A-Za-z0-9._\-]+(:[0-9]+)?|\[[0-9A-Fa-f:.]+\](:[0-9]+)?", hostport):
            return False  # a host both URL parsers read alike (no quotes, no other characters)
        if at:
            user, colon, password = userinfo.partition(":")
            # both parts, never one: urllib would send neither, websockets an empty one
            if not (colon and user and password) or ":" in unquote(user, errors="strict"):
                return False
            for part in (unquote(user, errors="strict"), unquote(password, errors="strict")):
                if any(_control(c) for c in part):  # HTTP Basic can't carry controls (RFC 7617)
                    return False
    except (ValueError, UnicodeDecodeError):
        return False
    return True


def _plain_authority(netloc: str) -> bool:
    """An address's authority without a user, password or escape: urllib unescapes
    "user%40host" into a user, which would go to an environment proxy unencrypted (Rust's parser
    refuses an escaped '@' in a host)."""
    return "@" not in netloc and "%" not in netloc


def _shown(url: str) -> str:
    """An address for a message: no user, password or query (a signed one, say)."""
    try:
        u = urlsplit(url)
        if u.scheme not in ("https", "http", "wss", "ws") or not u.hostname or "%" in u.netloc:  # "user:pw@host" parses as a scheme
            return "an address that can't be shown"
        return f"{u.scheme}://{u.hostname}{f':{u.port}' if u.port else ''}{u.path}"
    except ValueError:
        return "an address that can't be read"


def read_within(r: Any, limit: int, seconds: float) -> bytes:
    """A response's body as it comes: at most ``limit`` + 1 bytes (so the caller sees it went
    over), within ``seconds`` in all, else TimeoutError: one that drips can't hold a thread. One
    shorter than its Content-Length is an OSError."""
    deadline = time.monotonic() + seconds
    chunks, got = [], 0
    while got <= limit:
        chunk = r.read1(min(1 << 16, limit + 1 - got)) if hasattr(r, "read1") else r.read(limit + 1 - got)
        if time.monotonic() > deadline:
            raise TimeoutError(f"the answer took longer than {seconds:g} s")
        if not chunk:
            break
        chunks.append(chunk)
        got += len(chunk)
    announced = content_length(r.headers)
    if got <= limit and announced is not None and announced != got:  # the connection ended early
        raise OSError(f"answer unreadable: got {got} of {announced} bytes")
    return b"".join(chunks)


class _Connect(connect):
    """A stream's connection never follows a redirect: Datahose doesn't send one, and one could
    take the token to another server, or off this machine unencrypted (:mod:`tls`)."""

    def process_redirect(self, exc: Exception) -> Exception | str:
        return exc


async def connect_ws(url: str, **kwargs: Any) -> ClientConnection:
    """A WebSocket by :class:`_Connect`; a proxy setting websockets can't use is an OSError that
    doesn't repeat it (websockets' own error names the whole proxy address, password included)."""
    if kwargs.get("proxy") is True:  # the one websockets would pick, checked, then given to it
        kwargs["proxy"] = _ws_proxy_checked(url)
    try:
        return await _Connect(url, **kwargs)
    except websockets.InvalidProxy:  # a setting reconnecting won't change
        raise Stopped("the proxy set in the environment (WSS_PROXY, HTTPS_PROXY, ALL_PROXY) can't be used") from None
    except (websockets.InvalidURI, ValueError):  # their messages repeat the whole address
        raise OSError(f"the address can't be used: {_shown(url)}") from None


def ws_proxy(url: str) -> str | None:
    """The proxy for the stream's WebSocket from the environment, or None: straight there.
    NO_PROXY decided as urllib decides it for the client's own HTTPS requests (/connect): the
    written host (an IPv6 one in brackets) with the port only when written; then websockets'
    choice of proxy (WSS_PROXY, SOCKS, HTTPS_PROXY), without its own NO_PROXY check, which adds
    the default port."""
    try:
        u = urlsplit(url)
        # the authority as written (urllib's Request.host for /connect): a port only when written,
        # and written as it is (":08443" isn't ":8443" there either)
        if urllib.request.proxy_bypass(unquote(u.netloc.rpartition("@")[2])):
            return None
        proxies = urllib.request.getproxies()
    except ValueError:
        return None
    for scheme in ("wss", "socks", "https") if u.scheme == "wss" else ("ws", "socks", "https", "http"):
        proxy = proxies.get(scheme)
        if proxy is not None:  # as websockets.proxy.get_proxy picks it
            return "socks5h://" + proxy[7:] if scheme == "socks" and proxy.startswith("http://") else proxy
    return None


def _ws_proxy_checked(url: str) -> str | None:
    """:func:`ws_proxy`, refused (an OSError that doesn't repeat it) when it can't be used: a
    port of 0 (websockets would use another port, with the proxy's password), an address that
    can't be read, a SOCKS proxy without python-socks installed."""
    proxy = ws_proxy(url)
    if proxy is None:
        return None
    if "://" not in proxy and not _proxy_setting_usable(proxy):  # "https:user:pw@host" is no bare address
        raise Stopped("the proxy set in the environment (WSS_PROXY, HTTPS_PROXY, ALL_PROXY) can't be used")
    written = proxy if "://" in proxy else f"http://{proxy}"
    # a setting reconnecting won't change: Stopped, not a failed connection retried for ever
    if not _proxy_address_ok(written):
        raise Stopped("the proxy set in the environment (WSS_PROXY, HTTPS_PROXY, ALL_PROXY) can't be used")
    if urlsplit(written).scheme.startswith("socks") and importlib.util.find_spec("python_socks") is None:
        raise Stopped("a SOCKS proxy is set in the environment: install python-socks to use it (pip install python-socks)")
    return written  # a bare address as an http:// proxy, as for /connect and in Rust: websockets takes only a URL


L2_URL: Final[str] = "wss://l2.datahose.org"
L4_URL: Final[str] = "wss://l4.datahose.org"
POSMAP_URL: Final[str] = L4_URL  # served by the L4 service (spec/posmap.md section 1)
BACKOFF_MAX_S: Final[float] = 30.0
SILENCE_S: Final[float] = 30.0  # no message for this long: the connection is dead (spec/l2.md rule 11)
# a process that was suspended (SIGSTOP, laptop sleep) finds its silence timer overdue before it has read what came
# meanwhile, a close included: when the timer fires this late (not on schedule), it reads for SILENCE_GRACE_S first
SUSPENDED_S: Final[float] = 0.5
SILENCE_GRACE_S: Final[float] = 1.0
CLOSE_TIMEOUT_S: Final[float] = 2.0  # leaving a connection: wait this long for the close handshake (websockets: 10 s)
MAX_COINS: Final[int] = 1000  # markets per subscription; leave out coins for all of them (on a key for all markets)
# the longest subscription request target, path and query as sent (as Rust's): Cloudflare in front of the
# server takes URLs up to 16 KB, the cache takes as much (cache/server.py)
MAX_URL: Final[int] = 16_000
_RESUME_MAX: Final[str] = f"&from={2**64 - 1}"  # what a reconnect adds to it (rule 10)
FETCH_TIMEOUT_S: Final[float] = 30.0
CONNECT_ANSWER_MAX: Final[int] = 1 << 16  # a /connect answer: a ticket or a refusal, never more
TOKEN_ENV: Final[str] = "DATAHOSE_TOKEN"
KEY_PREFIX: Final[str] = "dh_"  # an API key: traded for a ticket at /connect (spec/l2.md section 1)
MAX_SLOT: Final[int] = 64
# close codes that end a connection for good: its API key no longer gives it (spec/l2.md section 5)
CLOSE_ACCESS: Final[dict[int, str]] = {4011: "superseded", 4012: "revoked", 4013: "subscription_expired"}
# what the user can do about each refusal of an API key (spec/l2.md section 1), added to AccessRefused's text
ACCESS_ADVICE: Final[dict[str, str]] = {
    "invalid_key": f"check the key (in {TOKEN_ENV}, unless the program passes it): it starts with {KEY_PREFIX}",
    "revoked": "this key no longer works: ask Datahose for a new one",
    "subscription_expired": "the subscription behind this key has ended: renew it to continue",
    "not_yet_valid": "the subscription behind this key hasn't started yet: try again once it has",
    "stream_not_entitled": "the key doesn't include this stream: ask only for the streams it covers"
    " (a key gives L2 with PositionMap, L4 with PositionMap, or PositionMap alone)",
    "too_many_coins": "the key is for a number of markets: name at most that many in coins (--coins)",
    "wrong_endpoint": "the key belongs to another Datahose address: connect to the one named",
    "superseded": "another program connected with the same key (or the same slot name) and took this connection's place;"
    " to run more programs than the key allows connections, let them share one through a cache process (datahose cache)",
}
USER_AGENT: Final[str] = f"datahose-hyperliquid/{__version__}"
# keyframe fetches: the header line is about 30 kB; ranges closer than SPAN_GAP are fetched as one
HEAD_BYTES: Final[int] = 1 << 16
SPAN_GAP: Final[int] = 1 << 16
MAX_SPANS: Final[int] = 32  # more requests than this: fetch the whole document

T = TypeVar("T")


class ClientTooOld(Stopped):
    """The server no longer serves this version of the client: update it."""


class RequestRefused(Stopped):
    """The server refused the request (HTTP 400), saying why."""


class AccessRefused(Stopped):
    """The API key doesn't give this stream: unknown, revoked, expired, not covering what was
    asked for, or another instance of the program uses it now (close code 4011). ``error``: the
    server's code for it, e.g. ``"revoked"`` or ``"superseded"``."""

    def __init__(self, why: str, error: str) -> None:
        super().__init__(why)
        self.error = error


class _ConnectRefused(Exception):
    """``/connect`` answered with an error (spec/l2.md section 1)."""

    def __init__(self, status: int, error: str, message: str) -> None:
        super().__init__(f"HTTP {status} {error}: {message}")
        self.status, self.error, self.message = status, error, message


def _advice(error: str, key: str | None = None) -> str:
    if error == "invalid_key" and key and (copies := key.count(KEY_PREFIX)) > 1:  # pasted twice: easy at a hidden prompt
        return f". What to do: the key holds {KEY_PREFIX} {copies} times, it was probably pasted more than once: keep one copy"
    return f". What to do: {ACCESS_ADVICE[error]}" if error in ACCESS_ADVICE else ""


_WS_ADDRESS: Final = re.compile(r"(?i:wss?)://([A-Za-z0-9._-]+|\[[0-9A-Fa-f:.]+\])(?::([0-9]{1,5}))?(/[A-Za-z0-9._~!$&'()*+,;=:@/%-]*)?")


def _ip_only(text: str) -> str:
    """An IP address as dialled (no brackets, as written in full), else ValueError that doesn't
    repeat it (it may be shown in a log): an IPv6 one may come in brackets, none with a scope
    (``%...`` takes any text). As Rust's."""
    inner = text[1:-1] if text.startswith("[") and text.endswith("]") else text
    try:
        if "%" in inner:
            raise ValueError
        return str(ipaddress.ip_address(inner))
    except ValueError:
        raise ValueError("connect_ip is an IP address") from None


def check_ws_address(url: str) -> None:
    """A WebSocket address both clients read and send alike, else ValueError that doesn't repeat it:
    ``ws://`` or ``wss://``; a host in ASCII: a name (a name beyond ASCII written as punycode,
    ``xn--``: the clients' IDNA rules differ), an IPv4 address in full (``127.1``: Rust's parser
    reads it, Python's doesn't) or an IPv6 one in brackets; a port from 1 to 65535; a path of URL
    characters (no space, nothing beyond ASCII) without dot segments (Rust's parser removes them,
    ``%2e`` too). No user or password (they would go to ``/connect`` and a proxy; the access token
    is the way in), no query or fragment (``/subscribe`` and its query follow the path). As Rust's
    ``check_ws_address``."""
    m = _WS_ADDRESS.fullmatch(url)
    host, port, path = m.groups() if m else ("", None, None)
    try:
        if host.startswith("["):
            ok = bool(ipaddress.IPv6Address(host[1:-1]))
        elif re.fullmatch(r"[0-9]+|0[xX][0-9a-fA-F]*", host.removesuffix(".").rsplit(".", 1)[-1]):
            ok = str(ipaddress.IPv4Address(host)) == host  # a name ending in a number is an address: in full
        else:
            ok = host != ""
    except ValueError:
        ok = False
    ok = ok and (port is None or 0 < int(port) < 65536)
    ok = ok and all(seg.replace("%2e", ".").replace("%2E", ".") not in (".", "..") for seg in (path or "").split("/"))
    if not ok:
        raise ValueError(
            "not a WebSocket address both clients take: ws:// or wss://, a host in ASCII (punycode for a name beyond ASCII, "
            "an IPv4 address in full), a port from 1 to 65535, a path without spaces or dot segments; no user or password "
            "(give the access token instead), query or fragment"
        )


def subscribe_url(base: str, streams: Iterable[str], coins: Iterable[str] | None) -> str:
    """Subscriber URL of ``streams`` (one, or two on one connection); market names are
    percent-encoded (outcome markets start with '#'). More than :data:`MAX_COINS` markets raise
    ValueError: subscribe to all of them instead (on a key for all markets)."""
    url = f"{base.rstrip('/')}/subscribe?streams=" + ",".join(quote(x, safe="") for x in streams)  # an address may end in /
    if coins and len(set(coins)) > MAX_COINS:
        raise ValueError(f"at most {MAX_COINS} markets per subscription; leave out coins to get all markets (on a key for all markets)")
    if coins:
        url += "&coins=" + ",".join(quote(c, safe="") for c in sorted(set(coins)))
    try:  # as sent: websockets percent-encodes what the base's path holds beyond ASCII
        target = parse_uri(url).resource_name
    except websockets.InvalidURI:  # its message repeats the address
        raise ValueError(f"not a WebSocket address (ws:// or wss://): {_shown(base)}") from None
    if len(target + _RESUME_MAX) > MAX_URL:  # long market names: more than the server takes (as Rust), resuming too
        raise ValueError(
            f"the market names make the subscription longer than {MAX_URL} characters;"
            " leave out coins to get all markets (on a key for all markets)"
        )
    return url


def _allowed(url: str, plain: bool) -> bool:
    """HTTPS; plain ``http://`` only on this machine, or anywhere with ``plain`` (``--insecure-plain``).
    Nothing else: urllib would also open file:// and ftp://. A plain authority
    (:func:`_plain_authority`)."""
    try:
        u = urlsplit(url)
        host = u.hostname or ""
    except ValueError:  # not an address (its message would repeat it, password and all)
        return False
    if not _plain_authority(u.netloc):
        return False
    return u.scheme == "https" or (u.scheme == "http" and (plain or tls.is_loopback(host)))


class _Redirects(HTTPRedirectHandler):
    """Follows a redirect only to an address the same rule allows: a document can't be moved
    from HTTPS to plain HTTP behind our back."""

    def __init__(self, plain: bool) -> None:
        self.plain = plain

    def http_error_302(self, req: Request, fp: Any, code: int, msg: str, headers: Any) -> Any:
        """Checked before urllib looks at it, and without reading the redirect's own body (it
        could be of any size, read whole before the limits of the answer apply)."""
        where = headers.get("Location") or headers.get("URI")
        try:
            target = urljoin(req.full_url, where) if where else ""
        except ValueError:  # its message would repeat the address, password and all
            raise URLError("redirected to an address that can't be read") from None
        if where and not _allowed(target, self.plain):
            # not an HTTPError: that would pass for the server's own answer (a 3xx without where to)
            raise URLError(f"redirected to {_shown(target)}, which isn't HTTPS without user or password")
        fp.read = lambda *args, **kwargs: b""
        return super().http_error_302(req, fp, code, msg, headers)

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302

    def redirect_request(self, req: Request, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Request | None:
        if not _allowed(newurl, self.plain):
            raise URLError(f"redirected to {_shown(newurl)}, which isn't HTTPS without user or password")
        if code in (307, 308) and req.get_method() == "POST":  # moved, the same request again (urllib won't)
            own = {k: v for k, v in req.header_items() if k.lower() not in ("host", "content-length", "proxy-authorization")}
            new: Request | None = Request(newurl, data=req.data, headers=own, method="POST", origin_req_host=req.origin_req_host)
        else:
            new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None:  # the proxy's credentials were for the proxy: it adds them again if the new one goes there
            for name in [k for k in new.headers if k.lower() == "proxy-authorization"]:
                del new.headers[name]
        return new


def open_url(request: Request, timeout: float, deadline: Deadline | None = None) -> Any:
    """urllib's ``urlopen`` by this package's rules, for addresses outside a stream (the sample,
    Hyperliquid's info API, Cloudflare's ranges): HTTPS, plain HTTP only on this machine, the
    address and every redirect (:func:`_allowed`); an environment proxy for HTTPS only; a
    redirect without the proxy's credentials. ``deadline``: for the whole request, its answer
    read too (:class:`Deadline`); None for a download that may take long."""
    if not _allowed(request.full_url, False):
        raise AddressRefused(f"not an HTTPS URL without user or password: {_shown(request.full_url)}")
    return _opener(_Redirects(False), deadline=deadline).open(request, timeout=timeout)


def content_length(headers: Any) -> int | None:
    """An answer's Content-Length (RFC 9112 section 6.3): None without one; every field and every
    comma-separated value ASCII digits (leading zeros allowed) and the same, else OSError: the
    answer's framing is broken, as a download cut short is."""
    fields = (
        headers.get_all("Content-Length") or ()
        if hasattr(headers, "get_all")  # an HTTP message: every field
        else [v for k, v in headers.items() if k.lower() == "content-length"]
    )
    values = {v.strip() for field in fields for v in str(field).split(",")}
    if not values:
        return None
    numbers = {v.lstrip("0") or "0" for v in values}
    if len(numbers) != 1 or not all(re.fullmatch(r"[0-9]+", v) for v in values):
        raise OSError(f"bad Content-Length: {sorted(values)}")
    digits = next(iter(numbers))
    return int(digits) if len(digits) <= 30 else 10**30  # far beyond anything received


def _get(url: str, span: tuple[int, int] | None = None, timeout: float = FETCH_TIMEOUT_S, plain: bool = False) -> tuple[int, bytes]:
    """HTTP GET: status and body; ``span`` = bytes ``[start, end)`` as a range request. Plain
    ``http://`` only on this machine, or anywhere with ``plain`` (``--insecure-plain``); the
    same for every redirect it follows. ``timeout`` bounds each read and the whole body: a server
    that sends slowly can't keep the download going for much longer than that."""
    if not _allowed(url, plain):
        raise AddressRefused(f"not an HTTPS URL without user or password: {_shown(url)}")
    headers = {"User-Agent": USER_AGENT}
    if span is not None:
        headers["Range"] = f"bytes={span[0]}-{span[1] - 1}"
    chunks = []
    try:
        with Deadline(timeout) as d, _opener(_Redirects(plain), deadline=d).open(Request(url, headers=headers), timeout=timeout) as r:
            while chunk := r.read1(1 << 20):  # what has come: the deadline is checked after every socket read
                d.left()
                chunks.append(chunk)
            d.check()  # an end the deadline made isn't the document's end
    except http.client.InvalidURL:  # its message repeats the address, query and all
        raise OSError(f"the address can't be used: {_shown(url)}") from None
    except http.client.HTTPException as e:  # a broken response or body (it ended early): a failed download
        raise OSError(f"broken response: {e!r}") from None
    body = b"".join(chunks)
    announced = content_length(r.headers)
    if announced is not None and announced != len(body):  # the connection ended early
        raise OSError(f"got {len(body)} of {announced} bytes")
    if r.status == 206 and span is not None and not (r.headers.get("Content-Range") or "").startswith(f"bytes {span[0]}-"):
        raise OSError(f"range response for the wrong bytes: {r.headers.get('Content-Range')}")
    return r.status, body


class _NoRedirects(HTTPRedirectHandler):
    """``/connect`` is never followed elsewhere: the API key would go along in the header."""

    def http_error_302(self, req: Request, fp: Any, code: int, msg: str, headers: Any) -> None:
        return None  # before urllib reads the target (its error would name it): the 3xx is the answer

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


def connect_url(base: str) -> str:
    """The ``/connect`` address of a stream address: ``wss://`` becomes ``https://``."""
    u = urlsplit(base)
    scheme = {"wss": "https", "ws": "http"}.get(u.scheme, u.scheme)
    return f"{scheme}://{u.netloc}{u.path.rstrip('/')}/connect"


def _stream_address(connect: str) -> str:
    """The stream address of a ``/connect`` address (:func:`connect_url` backwards); a
    placeholder for one that can't be read (the refusal it came with still counts)."""
    try:
        u = urlsplit(connect)
    except ValueError:
        return "an address that can't be read"
    scheme = {"https": "wss", "http": "ws"}.get(u.scheme, u.scheme)
    return f"{scheme}://{u.netloc}{u.path.removesuffix('/connect')}"


def connect_ticket(
    base: str,
    key: str,
    streams: Sequence[str],
    coins: Iterable[str] | None,
    conn_id: str,
    plain: bool = False,
    timeout: float = FETCH_TIMEOUT_S,
) -> dict[str, Any]:
    """Trade the API key ``key`` for a ticket (spec/l2.md section 1): the server's answer.
    Raises ``_ConnectRefused`` for an answer with an error."""
    url = connect_url(base)
    if not _allowed(url, plain):
        raise AddressRefused(f"not an HTTPS URL without user or password: {_shown(url)}")
    body: dict[str, Any] = {"streams": list(streams), "conn_id": conn_id, "client": USER_AGENT}
    if coins:
        body["coins"] = sorted(set(coins))
    headers = {"User-Agent": USER_AGENT, "Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    request = Request(url, data=json.dumps(body).encode(), headers=headers, method="POST")
    with Deadline(timeout) as d:  # the answer and a refusal's body too
        return _ticket(request, d, timeout)


def _ticket(request: Request, d: Deadline, timeout: float) -> dict[str, Any]:
    try:
        with _opener(_NoRedirects(), deadline=d).open(request, timeout=timeout) as r:
            got = read_within(r, CONNECT_ANSWER_MAX, d.left())
            d.check()
            if len(got) > CONNECT_ANSWER_MAX:  # before parsing: what wasn't read could make it something else
                raise OSError(f"/connect answered with more than {CONNECT_ANSWER_MAX} bytes")
            answer = json.loads(got)
    except ValueError as e:  # not JSON: retried as a failed connection
        raise OSError(f"/connect answered with something that isn't JSON: {e}") from None
    except HTTPError as e:
        try:  # bounded, so the refusal still counts when its body drips, never ends or is too large
            got = read_within(e, CONNECT_ANSWER_MAX, d.left())
            d.check()
            text = json.loads(got) if len(got) <= CONNECT_ANSWER_MAX else {}
        except (ValueError, OSError, http.client.HTTPException):  # unreadable: the status still counts
            text = {}
        if not isinstance(text, dict):
            text = {}
        message = str(text.get("message") or e.reason)
        if isinstance(text.get("endpoint"), str):  # wrong_endpoint: the key's /connect
            message += f" (the key's address: {_shown(_stream_address(text['endpoint']))})"
        raise _ConnectRefused(e.code, str(text.get("error") or "unknown"), printable(message)) from None
    except http.client.InvalidURL:  # its message repeats the address, password and all
        raise OSError(f"the address can't be used: {_shown(request.full_url)}") from None
    except http.client.HTTPException as e:  # e.g. a body cut short: retried as a failed connection
        raise OSError(f"/connect answer unreadable: {e!r}") from None
    if isinstance(answer, dict) and isinstance(answer.get("ticket"), str) and not _header_text(answer["ticket"]):
        raise OSError("/connect answered with a ticket an HTTP header can't carry")  # never repeated
    if not isinstance(answer, dict) or not isinstance(answer.get("ticket"), str):
        raise OSError("/connect answered without a ticket")
    return cast(dict[str, Any], answer)


def fetch_snapshot(
    url: str, coins: Iterable[str] | None = None, timeout: float = FETCH_TIMEOUT_S, plain: bool = False, *, raw: bool = False
) -> Snapshot | bytes:
    """GET the parts of a snapshot document a client needs: with ``coins``, only theirs, by range
    requests (spec/l2.md section 2); else the whole document."""
    if coins is None:
        body = _get(url, timeout=timeout, plain=plain)[1]
        if raw:  # the Rust backend loads the document itself: its header checked, as bytes
            _KeyframeDocument.from_document("l2", body)
            return body
        return Snapshot.from_document(body)
    result: Snapshot = _fetch_parts(Snapshot, url, coins, timeout, plain, "l2" if raw else None)
    return result


def fetch_keyframe(
    url: str, coins: Iterable[str] | None = None, timeout: float = FETCH_TIMEOUT_S, plain: bool = False, *, raw: bool = False
) -> Keyframe | _KeyframeDocument:
    """GET the parts of a keyframe document a client needs: with ``coins``, only the global
    part and theirs, by range requests (spec/l4.md section 2); else the whole document."""
    result: Keyframe | _KeyframeDocument = _fetch_parts(Keyframe, url, coins, timeout, plain, "l4" if raw else None)
    return result


def fetch_pm_keyframe(
    url: str, coins: Iterable[str] | None = None, timeout: float = FETCH_TIMEOUT_S, plain: bool = False, *, raw: bool = False
) -> PMKeyframe | _KeyframeDocument:
    """GET the parts of a PositionMap keyframe document a client needs: with ``coins``, only
    theirs, by range requests (spec/posmap.md section 2); else the whole document."""
    result: PMKeyframe | _KeyframeDocument = _fetch_parts(PMKeyframe, url, coins, timeout, plain, "posmap" if raw else None)
    return result


def _fetch_parts(kind: Any, url: str, coins: Iterable[str] | None, timeout: float, plain: bool, native_stream: str | None) -> Any:
    """The keyframe of class ``kind`` (with ``header``, ``ranges``, ``from_document`` and
    ``from_parts``) at ``url``: its header first, then the wanted parts' byte ranges."""
    get = partial(_get, plain=plain)
    native = native_core() if native_stream is not None else None
    want = None if coins is None else frozenset(coins)

    def header(data: bytes) -> tuple[dict[str, Any], int, list[tuple[str, int, int]]]:
        if native is not None and native_stream is not None:
            block, time_, version, offset, index = native.keyframe_index(native_stream, data)
            return (
                {"block": block, "time": time_, "v": version},
                offset,
                [(name, a, b) for name, a, b in index if not name or want is None or name in want],
            )
        head, offset = kind.header(data)
        return head, offset, kind.ranges(head, want)

    def whole(data: bytes) -> Any:
        if native is None:
            return kind.from_document(data, want)
        if want is None:
            assert native_stream is not None
            return _KeyframeDocument.from_document(native_stream, data)
        head, offset, ranges = header(data)
        parts = [(name, data[offset + a : offset + b]) for name, a, b in ranges]
        if any(len(part) != b - a for (_, part), (_, a, b) in zip(parts, ranges, strict=True)):
            raise OSError("truncated keyframe document")
        return kind.from_parts(head, parts)

    if want is None:
        return whole(get(url, timeout=timeout)[1])
    status, first = get(url, (0, HEAD_BYTES), timeout)
    if status != 206 or b"\n" not in first:  # no ranges served, or a longer header: the whole document
        return whole(first if status == 200 else get(url, timeout=timeout)[1])
    head, body, ranges = header(first)
    ranges = [(name, body + a, body + b) for name, a, b in ranges]
    spans = spans_of([(a, b) for _, a, b in ranges], SPAN_GAP)
    if len(spans) > MAX_SPANS:
        return whole(get(url, timeout=timeout)[1])
    got: list[tuple[int, bytes]] = []
    for a, b in spans:
        if b <= len(first):
            data = first[a:b]  # came with the header
        else:
            status, data = get(url, (a, b), timeout)
            if status == 200:  # the server stopped serving ranges: it sent the whole document
                return whole(data)
        if len(data) != b - a:
            raise OSError(f"got {len(data)} bytes of keyframe for {b - a}")
        got.append((a, data))
    return kind.from_parts(head, [(name, _cut(got, a, b)) for name, a, b in ranges])


def spans_of(ranges: list[tuple[int, int]], gap: int) -> list[tuple[int, int]]:
    """Byte ranges merged into the spans to fetch: ranges less than ``gap`` apart become one."""
    out: list[tuple[int, int]] = []
    for a, b in sorted(ranges):
        if out and a - out[-1][1] < gap:
            out[-1] = (out[-1][0], max(out[-1][1], b))
        else:
            out.append((a, b))
    return out


def _cut(got: list[tuple[int, bytes]], a: int, b: int) -> bytes:
    """Bytes ``[a, b)`` of the document out of the fetched spans."""
    for start, data in got:
        if start <= a and b <= start + len(data):
            return data[a - start : b - start]
    raise AssertionError("range outside the fetched spans")  # spans_of covers every range


async def _fetching(what: str, url: str, get: Callable[..., T], *args: Any) -> T | None:
    """``get(url, *args)`` in a thread; None (logged) if it fails. The client then waits for the
    next reference. An unknown encoding version is raised: retrying won't help."""
    try:
        return await asyncio.wait_for(in_own_thread(get, url, *args), FETCH_TIMEOUT_S)
    except UnknownVersion:
        raise
    except HTTPError as e:  # logged without the reference's query (it may be signed)
        if e.code == 403:  # permanent: retrying with the next reference won't help
            log.error(
                "%s download refused (403): %s. The server may block this client's User-Agent; please report this.", what, _shown(url)
            )
        else:
            log.warning("%s fetch failed: %s: HTTP %s %s", what, _shown(url), e.code, e.reason)
        return None
    except (TimeoutError, OSError, ValueError) as e:  # OSError includes HTTP errors (404 once expired), ValueError unreadable documents
        log.warning("%s fetch failed: %s: %s", what, _shown(url), e)
        return None


def _route_search_possible(url: str) -> bool:
    """Only for wss:// to a host name on port 443, and not through a proxy (the proxy picks the way in)."""
    u = urlsplit(url)
    host = u.hostname or ""
    try:
        ipaddress.ip_address(host)
        return False
    except ValueError:
        pass
    port = 443 if u.port is None else u.port  # a written :0 is port 0, as in Rust
    # the probes reach port 443 only: another port is never searched; and never past the proxy
    # websockets itself would use for the stream
    return u.scheme == "wss" and bool(host) and port == 443 and ws_proxy(url) is None


def _describe(r: routes.Route) -> str:
    where = f" ({r.colo}, {r.rtt_ms:g} ms)" if r.colo else ""
    return f"{r.ip}{where}"


def _cancel(*tasks: asyncio.Task[Any] | None) -> None:
    for t in tasks:
        if t is None:
            continue
        if t.done() and not t.cancelled():
            t.exception()  # retrieved, so asyncio doesn't log it
        t.cancel()


_STEADY_BASE: Final[float] = time.time() - time.monotonic()  # Stream.steady(): the wall clock at the start


class LiveStream(Stream[S, B]):
    """Reconnecting WebSocket client of one stream (exponential backoff with jitter). Its
    kind defines the rules and how snapshots load; :meth:`fetch` how they're fetched."""

    URL: str  # where the stream is served: the default for ``url``
    TRANSPORT = "live"

    def __init__(
        self,
        coins: Iterable[str] | None = None,
        url: str | None = None,
        ping_timeout: float | None = 20.0,
        silence_timeout: float | None = SILENCE_S,
        route_search: bool = True,
        connect_ip: str | None = None,
        token: str | None = None,
        insecure_plain: bool = False,
        slot: str | None = None,
    ) -> None:
        """``url``: address of the stream; default: :attr:`URL`, the stream's own service. A
        ``ws://`` address that isn't on this machine is refused (``ValueError``) unless
        ``insecure_plain`` is set; it then warns (:mod:`~datahose.hyperliquid.tls`).

        ``ping_timeout``: seconds without a pong before the connection counts as dead
        (raise it on slow machines that can't keep up with all markets; None = never).
        ``silence_timeout``: seconds without any message before it counts as dead too (pongs can
        still come from a connection the server has closed; None = never).

        ``route_search``: look for a faster way into Cloudflare's network than the address DNS
        gives (:mod:`~datahose.hyperliquid.routes`; a few seconds about once a day, cached).
        ``connect_ip``: connect to this address first instead. DNS is always the fallback.

        ``token``: access token, sent in the ``Authorization`` header (spec/l2.md section 1);
        default: the ``DATAHOSE_TOKEN`` environment variable, if set. An API key (``dh_...``)
        is traded for a ticket at the service's ``/connect`` before every connection.
        ``slot``: with an API key, the name of this connection among the key's (its
        ``conn_id``, 1–64 characters); a new connection of the same name takes the place of the
        old one at once. Default: a random name, the same on every reconnect of this stream.

        For PositionMap on the same connection as L2 or L4, see
        :class:`~datahose.hyperliquid.stream.Combined`."""
        super().__init__(coins)
        base = self.base = url or self.URL
        check_ws_address(base)  # first: a refusal below shows its host
        tls.check_url(base, insecure_plain)  # also refuses port 0
        if connect_ip is not None:
            connect_ip = _ip_only(connect_ip)
        if connect_ip and urlsplit(base).scheme in tls.PLAIN_SCHEMES:
            # the address connected to, not the URL's, decides whether plain is allowed
            bracketed = f"[{connect_ip}]" if ":" in connect_ip and not connect_ip.startswith("[") else connect_ip
            tls.check_url(f"ws://{bracketed}", insecure_plain)
        self.insecure_plain = insecure_plain
        self.has_token = False  # set below, with the headers
        self.url = subscribe_url(base, [self.STREAM], self.coins)
        self.host = urlsplit(base).hostname or ""
        self.route_search = route_search and _route_search_possible(base)
        self.connect_ip = connect_ip
        token = token if token is not None else os.environ.get(TOKEN_ENV)
        if token and not _header_text(token):  # as Rust checks it: never repeated
            raise ValueError(f"the access token holds characters an HTTP header can't (a line break?): check {TOKEN_ENV}")
        self._key = token if token and token.startswith(KEY_PREFIX) else None  # sent to /connect only
        self._headers = (
            {"Authorization": f"Bearer {token}"} if token and not self._key else None
        )  # kept out of the URL, which ends up in logs
        self.has_token = bool(token)
        if slot is not None and not 0 < len(slot) <= MAX_SLOT:
            raise ValueError(f"slot: 1-{MAX_SLOT} characters")
        self.slot = slot or f"py-{secrets.token_hex(8)}"
        self._streams = [self.STREAM]
        self.refused = False  # the last connection attempt got HTTP 401: token missing or invalid
        self.stop_on_refused = False  # a 401 ends blocks() with AccessRefused (until_refused) instead of a slow retry
        self.route: routes.Route | None = None  # the way in of the current connection
        self._routes: list[routes.Route] = []
        self._routes_at = 0.0
        self.ping_timeout = ping_timeout
        self.silence_timeout = silence_timeout

    def clock(self) -> float:
        return time.time()

    def steady(self) -> float:
        return _STEADY_BASE + time.monotonic()

    async def _route_list(self) -> list[routes.Route]:
        stale = time.monotonic() - self._routes_at > routes.CACHE_TTL_S
        if not self._routes or (self.route_search and stale):
            self._routes_at = time.monotonic()
            if self.connect_ip:
                self._routes = [routes.Route(self.connect_ip, "", 0.0), routes.Route(routes.DNS, "", 0.0)]
            elif self.route_search:
                log.info("looking for the fastest way to %s (a few seconds, about once a day)", self.host)
                self._routes = await routes.cached_routes(self.host)
            else:
                self._routes = [routes.Route(routes.DNS, "", 0.0)]
        return self._routes

    def _combine(self, rider: Stream[Any, Any]) -> None:
        """One connection for both streams (spec/posmap.md section 1): this stream's, asking for
        both (``streams``); every reference and status names its stream, and the notices are the
        connection's, kept once."""
        if set(rider.coins or ()) != set(self.coins or ()):
            raise ValueError("both streams of a connection have the same markets: give them the same coins")
        streams = [self.STREAM, rider.STREAM]
        self.url = subscribe_url(self.base, streams, self.coins)  # first: a refusal leaves this stream as it was
        self._streams = streams
        rider.state.notices = self.state.notices
        if isinstance(rider, LiveStream):  # its keyframes come over this connection's rules, as in Rust
            rider.insecure_plain = self.insecure_plain

    def _resume_from(self, lanes: Sequence[Stream[Any, Any]]) -> int | None:
        """In sync: the last applied block, to ask the server for the blocks after it (rule 10).
        Two streams: the older of those in sync (the other ignores the blocks it has)."""
        synced = [s.state.block for s in lanes if s.state.synced]
        return min(synced) if synced else None

    async def _open(self, resume: int | None = None) -> ClientConnection:
        """Connect over the first way in that works; DNS is always last, and its error is raised.
        An HTTP answer through an address of our own isn't taken for the server's: some Cloudflare
        addresses answer every request for a host they don't serve with a refusal of their own
        (403), so the next way is tried, and once one connects the addresses that refused are
        dropped. When DNS refuses too, its answer is the server's and the addresses stay."""
        url = self.url if resume is None else f"{self.url}&from={resume}"
        ways = list(await self._route_list())  # first: a route search must not use up the ticket's minute
        headers = self._headers
        if self._key:  # a ticket for this connection; the key itself never goes to /subscribe
            got = await asyncio.wait_for(
                in_own_thread(connect_ticket, self.base, self._key, self._streams, self.coins, self.slot, self.insecure_plain),
                2 * FETCH_TIMEOUT_S,  # its own timeout first: a refusal whose body stalls still counts as one
            )
            headers = {"Authorization": f"Bearer {got['ticket']}"}
        refused: list[tuple[routes.Route, int]] = []
        for r in ways:
            extra: dict[str, Any] = {} if r.ip == routes.DNS else {"host": r.ip}  # same host name for TLS and the Host header
            try:
                ws = await connect_ws(
                    url,
                    logger=_wslog.LOG,
                    # plain ws:// straight to the address: a proxy would see the token unencrypted; an
                    # address of our own (connect_ip, a route) too: the proxy would pick its own way
                    proxy=True if urlsplit(url).scheme == "wss" and r.ip == routes.DNS else None,
                    max_size=None,
                    compression=None,  # frames are already compressed (spec/l2.md section 1)
                    ping_timeout=self.ping_timeout,
                    close_timeout=CLOSE_TIMEOUT_S,  # a dead connection mustn't hold up the reconnect
                    additional_headers=headers,
                    user_agent_header=USER_AGENT,
                    **extra,
                )
            except websockets.InvalidStatus as e:
                if r.ip == routes.DNS:
                    raise  # the server's own answer
                log.info("via %s the answer was HTTP %d, trying the next way", r.ip, e.response.status_code)
                refused.append((r, e.response.status_code))
                continue
            except (TimeoutError, OSError, websockets.WebSocketException) as e:
                if r.ip == routes.DNS:
                    raise
                log.warning("could not connect via %s (%s), trying the next way", r.ip, e)
                self._drop_route(r)
                continue
            for bad, status in refused:
                log.warning("%s answered HTTP %d for %s without serving it: not used again", bad.ip, status, self.host)
                self._drop_route(bad)
            self.route = r
            return ws
        raise OSError("no way to connect")  # unreachable: DNS is always in the list

    def _drop_route(self, r: routes.Route) -> None:
        """Stop using a way in that didn't work; a searched one is looked for again next time."""
        self._routes.remove(r)
        if self.route_search:
            routes.forget(self.host)

    def _refetch(self, fetch: asyncio.Task[Any] | None, ref: SnapshotRef | None) -> tuple[asyncio.Task[Any] | None, SnapshotRef | None]:
        """Download what the rules fetch now: cancel a download they dropped (a resync, or a gap
        made its snapshot useless), start the one they took."""
        want = self.state.fetching
        if want == ref:
            return fetch, ref
        _cancel(fetch)
        return (None if want is None else asyncio.create_task(self.fetch(want))), want

    async def _play(self, lanes: Sequence[Stream[Any, Any]]) -> AsyncGenerator[Any]:
        backoff = 1.0
        while True:
            try:
                resume = self._resume_from(lanes)
                ws = await self._open(resume)
                self.refused = False
                async with ws:
                    assert self.route is not None
                    resuming = "" if resume is None else f", resuming after block {resume}"
                    log.info("connected to %s via %s%s", _shown(self.url), _describe(self.route), resuming)
                    self.connected_at = time.time()
                    carried = [cast(LiveStream[Any, Any], lane) for lane in lanes]  # all of this transport (Combined)
                    for lane in carried:
                        lane.state.connected(resume is not None)
                    for tap in self.taps:
                        tap.connected(self.connected_at)
                    acked_at = time.monotonic()
                    # read the stream while a snapshot downloads: its messages are buffered meanwhile;
                    # a download per stream the connection carries
                    recv: asyncio.Task[str | bytes] | None = None
                    acking: asyncio.Task[None] | None = None
                    fetch: list[asyncio.Task[Any] | None] = [None] * len(carried)
                    ref: list[SnapshotRef | None] = [None] * len(carried)
                    names = [lane.STREAM for lane in carried]
                    heard = time.monotonic()  # last message
                    try:
                        while True:
                            if recv is None:
                                recv = asyncio.create_task(ws.recv())
                            deadline = None if self.silence_timeout is None else heard + self.silence_timeout
                            wait = None if deadline is None else max(0.0, deadline - time.monotonic())
                            tasks = [t for t in (recv, *fetch) if t]
                            done, _ = await asyncio.wait(tasks, timeout=wait, return_when=asyncio.FIRST_COMPLETED)
                            if not done and deadline is not None and time.monotonic() - deadline > SUSPENDED_S:
                                # fired late: this process was suspended; first what came meanwhile
                                done, _ = await asyncio.wait(tasks, timeout=SILENCE_GRACE_S, return_when=asyncio.FIRST_COMPLETED)
                            if not done:
                                rcvd = ws.protocol.close_rcvd
                                if rcvd is not None:  # a close came, its connection not yet torn down: the close counts
                                    raise websockets.ConnectionClosedError(rcvd, ws.protocol.close_sent, ws.protocol.close_rcvd_then_sent)
                                raise TimeoutError(f"no message for {self.silence_timeout:g} s")
                            for i, lane in enumerate(carried):
                                task, r = fetch[i], ref[i]
                                if task not in done or r is None:
                                    continue
                                # each buffered block applied once the one before is taken; the taps get what the client got
                                for block in lane._load_for(self.taps, r, task.result(), None, time.time()):
                                    backoff = 1.0
                                    yield block
                                    heard = time.monotonic()  # time the program spent with the block isn't silence
                                fetch[i], ref[i] = lane._refetch(None, None)  # a failure may take a reference that came meanwhile
                            if recv not in done:
                                continue
                            raw = recv.result()  # raises when the connection closed
                            recv = None
                            heard = time.monotonic()
                            self.bytes_received += len(raw)
                            received = time.time()
                            env = envelope(raw)  # read once, for the taps and each stream
                            for tap in self.taps:
                                tap.message(env, received)
                            got = []
                            owner = env.owner(self.STREAM)
                            for i, lane in enumerate(carried):  # each stream takes its own messages, not the other's
                                if takes(owner, lane.STREAM, names):
                                    got.append(lane.state.feed(env, received))
                                    fetch[i], ref[i] = lane._refetch(fetch[i], ref[i])
                            # the server closes clients whose acks fall behind (slow or dead readers);
                            # last block received, so a client waiting for a snapshot isn't taken for a slow one
                            last = max((lane.state.received for lane in carried if lane.state.received is not None), default=None)
                            if last is not None and time.monotonic() - acked_at >= ACK_EVERY_S:
                                acked_at = time.monotonic()
                                # alongside the blocks: they are taken (B moved on, a resume starts after
                                # them), so the program gets them even while the send waits for a closing
                                # connection or fails; a close it ran into counts after them
                                acking = asyncio.create_task(ws.send(ack(last)))
                            for g in got:
                                if g is not None and not isinstance(g, (SnapshotRef, Notice)):
                                    backoff = 1.0
                                    yield g
                                    heard = time.monotonic()  # time the program spent with the block isn't silence
                            if acking is not None:
                                sending, acking = acking, None
                                await sending
                    finally:
                        _cancel(recv, acking, *fetch)
            except _ConnectRefused as e:
                if e.status == 400:
                    why = f"the server refused the request (/connect, HTTP 400): {e.message}"
                    log.error("%s", why)
                    raise RequestRefused(why) from e
                if e.status in (401, 403):  # retrying won't help: tell the user
                    why = f"the server refused the API key ({e.error}): {e.message}"
                    why += _advice(e.error, self._key)
                    log.error("%s", why)
                    raise AccessRefused(why, e.error) from e
                if e.status in (409, 429) or e.status >= 500:  # retried with backoff
                    log.warning("could not get a ticket: %s", e)
                else:  # outside the protocol (a redirect, 404): retried too, but someone should look
                    log.error("could not get a ticket, unexpected answer: %s", e)
            except websockets.InvalidStatus as e:
                if e.response.status_code == 400:  # retrying won't help
                    why = "the server refused the request (HTTP 400): " + printable((e.response.body or b"").decode("utf-8", "replace"))
                    log.error("%s", why)
                    raise RequestRefused(why) from e
                if e.response.status_code == 401 and self._key:  # the ticket expired: a new one, at the usual pace
                    log.warning("the server refused the ticket (HTTP 401), getting a new one")
                elif e.response.status_code != 401:
                    log.warning("disconnected: %s", e)
                else:  # retrying slowly: a new token may be set on the server's side
                    self.refused = True
                    backoff = BACKOFF_MAX_S
                    if self._headers:
                        log.error("the server refused the token (HTTP 401): check %s", TOKEN_ENV)
                    else:
                        log.error("this stream needs a token (HTTP 401): set the %s environment variable", TOKEN_ENV)
                    if self.stop_on_refused:
                        raise AccessRefused(token_refusal(self.has_token), "unauthorized") from e
            except websockets.ConnectionClosed as e:
                if e.rcvd is not None and e.rcvd.code == CLOSE_TOO_OLD:  # reconnecting won't help
                    why = f"datahose-hyperliquid {__version__} can no longer read the stream; please update it"
                    if e.rcvd.reason:
                        why += f" (server: {printable(e.rcvd.reason)})"
                    log.error("%s", why)
                    raise ClientTooOld(why) from e
                if e.rcvd is not None and e.rcvd.code in CLOSE_ACCESS:  # the key no longer gives this connection
                    why = f"the server closed the connection ({CLOSE_ACCESS[e.rcvd.code]}): {printable(e.rcvd.reason)}"
                    why += _advice(CLOSE_ACCESS[e.rcvd.code])
                    log.error("%s", why)
                    raise AccessRefused(why, CLOSE_ACCESS[e.rcvd.code]) from e
                log.warning("disconnected: %s", e)
            except (TimeoutError, OSError, websockets.WebSocketException) as e:  # incl. other refused handshakes
                log.warning("disconnected: %s", e)
            self.reconnects += 1
            await asyncio.sleep(backoff * (0.5 + random.random()))
            backoff = min(backoff * 2, BACKOFF_MAX_S)


class L2Stream(L2Kind, LiveStream[StreamState, Block]):
    """The live L2 stream."""

    URL = L2_URL

    async def fetch(self, ref: SnapshotRef) -> Snapshot | bytes | None:
        """The snapshot, only the subscribed markets' parts of it."""
        return await _fetching(
            "snapshot", ref.url, partial(fetch_snapshot, plain=self.insecure_plain, raw=self.state._rust_backend), self.coins
        )


class L4Stream(L4Kind, LiveStream[L4StreamState, L4Block]):
    """The live L4 stream. Its keyframes come with the subscribed markets' parts only.

    ``events``: False leaves the blocks' book diffs and order statuses out, for a program that
    reads only the books (:class:`~datahose.hyperliquid.core.l4state.L4StreamState`)."""

    URL = L4_URL

    def __init__(
        self,
        coins: Iterable[str] | None = None,
        url: str | None = None,
        ping_timeout: float | None = 20.0,
        silence_timeout: float | None = SILENCE_S,
        route_search: bool = True,
        connect_ip: str | None = None,
        token: str | None = None,
        insecure_plain: bool = False,
        events: bool = True,
        slot: str | None = None,
    ) -> None:
        self.events = events
        super().__init__(coins, url, ping_timeout, silence_timeout, route_search, connect_ip, token, insecure_plain, slot)

    async def fetch(self, ref: SnapshotRef) -> Keyframe | _KeyframeDocument | None:
        return await _fetching(
            "keyframe", ref.url, partial(fetch_keyframe, plain=self.insecure_plain, raw=self.state._rust_backend), self.coins
        )


class PMStream(PMKind, LiveStream[PMStreamState, PMBlock]):
    """The live PositionMap stream. Its keyframes come with the subscribed markets' parts only."""

    URL = POSMAP_URL

    async def fetch(self, ref: SnapshotRef) -> PMKeyframe | _KeyframeDocument | None:
        return await _fetching(
            "keyframe", ref.url, partial(fetch_pm_keyframe, plain=self.insecure_plain, raw=self.state._rust_backend), self.coins
        )


def token_refusal(has_token: bool) -> str:
    """Why a stream refused for its token (HTTP 401) can't be read: only a token set anew helps."""
    if has_token:
        return f"the server refused the token (HTTP 401): check {TOKEN_ENV}"
    return f"this stream needs a token (HTTP 401): set {TOKEN_ENV}"


def until_refused(source: Stream[Any, Any] | Combined) -> AsyncGenerator[Any]:
    """``source.blocks()``, ending with :class:`AccessRefused` when a live source is refused for
    its token (HTTP 401). The stream itself keeps trying, slowly, as a program may wait for a
    token set anew on the server's side; the commands and the proxy stop instead, as waiting
    can't help them. It stays so for the source's later reads."""
    carrier = source.main if isinstance(source, Combined) else source
    if isinstance(carrier, LiveStream):
        carrier.stop_on_refused = True
    return source.blocks()
