"""The proxy's front door: one port for WebSocket programs and Hyperliquid's HTTP API.

Hyperliquid's SDKs use one address for both: WebSocket at ``/ws`` and HTTP ``POST /info``. The
WebSocket library only handles GET requests, so this front door reads each request's head:
a WebSocket upgrade is relayed byte for byte to the proxy's WebSocket server; ``POST /info`` is
answered by the proxy when it can (an order book it serves), else passed on to Hyperliquid and
its answer returned (spec/proxy.md sections 4 and 5); trading (``/exchange``) is refused.
"""

from __future__ import annotations

import asyncio
import contextlib
import http.client
import logging
import re
import ssl
import threading
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Final
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request

from datahose.hyperliquid.live import USER_AGENT, AddressRefused, Deadline, _shown, content_length, open_url, read_within

log = logging.getLogger("datahose.hyperliquid.proxy")

HYPERLIQUID_INFO: Final[str] = "https://api.hyperliquid.xyz/info"
MAX_HEAD: Final[int] = 64 * 1024
MAX_BODY: Final[int] = 1 << 20
MAX_ANSWER: Final[int] = MAX_BODY * 64  # Hyperliquid's answers passed on, at most
TIMEOUT_S: Final[float] = 15.0
FORWARDING_AT_ONCE: Final[int] = 4  # /info requests passed on at a time; more are answered 503 at once
Answer = Callable[[bytes], bytes | None]  # a POST /info body: the proxy's own answer, or None: passed on


@asynccontextmanager
async def front_door(
    host: str,
    port: int,
    ws_port: int,
    info_url: str = HYPERLIQUID_INFO,
    tls: ssl.SSLContext | None = None,
    answer: Answer = lambda body: None,
) -> AsyncIterator[int]:
    """Serve on ``host``:``port`` (0: any free port), WebSocket upgrades going to the server on
    127.0.0.1:``ws_port``; gives the port. With ``tls`` the door is ``wss://`` and ``https://``
    (it ends the encryption; the relay to the server behind it stays on this machine).
    ``answer``: the proxy's own answers to ``POST /info``."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), TIMEOUT_S)
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError, ConnectionError):
            writer.close()
            return
        lines = head.decode("latin-1").split("\r\n")
        method, _, rest = lines[0].partition(" ")
        target = rest.partition(" ")[0]
        path = target_path(target)
        fields = [(k.strip().lower(), v.strip()) for k, _, v in (line.partition(":") for line in lines[1:] if line)]
        headers = dict(fields)
        try:
            if headers.get("upgrade", "").lower() == "websocket":
                await _relay(head, reader, writer, ws_port)
            else:
                await _http(method, path, fields, reader, writer, info_url, answer)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle, host, port, limit=MAX_HEAD, ssl=tls)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        with contextlib.suppress(Exception):
            await server.wait_closed()


async def _relay(head: bytes, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, ws_port: int) -> None:
    up_reader, up_writer = await asyncio.open_connection("127.0.0.1", ws_port)
    up_writer.write(head)

    async def pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
        try:
            while data := await src.read(1 << 16):
                dst.write(data)
                await dst.drain()
        except ConnectionError:
            pass
        finally:
            with contextlib.suppress(Exception):
                if dst.can_write_eof():
                    dst.write_eof()
                else:  # an encrypted connection has no half-close: closing is the only way to say we're done
                    dst.close()

    try:
        await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
    finally:
        up_writer.close()


async def _http(
    method: str,
    path: str,
    fields: list[tuple[str, str]],
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    info_url: str,
    answer: Answer,
) -> None:
    try:
        body = await _read_body(fields, reader, writer)
    except _Refused as e:
        status, ctype, reply = e.status, "text/plain", e.text
    else:
        status, ctype, reply = await _route(method, path, body, info_url, answer)
    reason = {
        200: "OK",
        400: "Bad Request",
        403: "Forbidden",
        404: "Not Found",
        408: "Request Timeout",
        413: "Payload Too Large",
        502: "Bad Gateway",
    }.get(status, "")
    head = f"HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {len(reply)}\r\nConnection: close\r\n\r\n"
    writer.write(head.encode() + reply)
    await writer.drain()


class _Refused(Exception):
    def __init__(self, status: int, text: bytes) -> None:
        super().__init__(status)
        self.status, self.text = status, text


async def _read_body(fields: list[tuple[str, str]], reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bytes:
    """The request's body, at most :data:`MAX_BODY` bytes, within :data:`TIMEOUT_S`: chunked (RFC
    9112 section 7.1, as hyper reads it in Rust), else by its Content-Length (ASCII digits), else
    none. Framing is checked first (RFC 9112 section 6.3): another transfer coding, chunked with
    a Content-Length, or Content-Lengths that disagree are refused, never read as no body. A
    client that waits for ``100 Continue`` gets it once the framing is fine."""
    framed = any(k == "transfer-encoding" for k, _ in fields)  # also an empty one: it frames nothing
    codings = [c.strip().lower() for k, v in fields if k == "transfer-encoding" for c in v.split(",") if c.strip()]
    lengths = {v.strip() for k, value in fields if k == "content-length" for v in value.split(",")}
    if framed and (codings != ["chunked"] or lengths):
        raise _Refused(400, b"unsupported Transfer-Encoding\n")
    if len(lengths) > 1:
        raise _Refused(400, b"Content-Lengths that disagree\n")
    length = None
    if lengths:
        text = next(iter(lengths))
        if not re.fullmatch(r"[0-9]+", text):
            raise _Refused(400, b"bad Content-Length\n")
        digits = text.lstrip("0") or "0"
        if len(digits) > len(str(MAX_BODY)) or int(digits) > MAX_BODY:
            raise _Refused(413, b"request too large\n")
        length = int(digits)
    if not codings and not length:
        return b""
    if any(k == "expect" and v.lower() == "100-continue" for k, v in fields):
        writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
        await writer.drain()
    try:
        async with asyncio.timeout(TIMEOUT_S):
            if length is not None:
                return await reader.readexactly(length)
            return await _chunked(reader)
    except TimeoutError:
        raise _Refused(408, b"the body didn't come in time\n") from None
    except asyncio.LimitOverrunError:  # a chunk line longer than a request head may be
        raise _Refused(400, b"bad chunk\n") from None


async def _chunked(reader: asyncio.StreamReader) -> bytes:
    body = b""
    while True:
        size = (await reader.readuntil(b"\r\n")).split(b";", 1)[0].strip()
        if not re.fullmatch(rb"[0-9A-Fa-f]{1,16}", size):
            raise _Refused(400, b"bad chunk size\n")
        n = int(size, 16)
        if len(body) + n > MAX_BODY:
            raise _Refused(413, b"request too large\n")
        if n == 0:
            break
        body += await reader.readexactly(n)
        if await reader.readexactly(2) != b"\r\n":
            raise _Refused(400, b"bad chunk\n")
    while await reader.readuntil(b"\r\n") != b"\r\n":  # trailer fields, if any
        pass
    return body


async def _route(method: str, path: str, body: bytes, info_url: str, answer: Answer) -> tuple[int, str, bytes]:
    if method == "POST" and path == "/info":
        own = answer(body)
        if own is not None:
            return 200, "application/json", own
        return await _forward_aside(info_url, body)
    if path == "/exchange":
        return 403, "text/plain", b"trading doesn't go through the Datahose proxy: send it to Hyperliquid itself\n"
    if method == "GET" and path in ("/", "/ws"):
        return 200, "text/plain", b"Datahose proxy: connect a WebSocket to /ws (spec/proxy.md)\n"
    return 404, "text/plain", b"not found\n"


_FORWARDING = threading.BoundedSemaphore(FORWARDING_AT_ONCE)  # /info requests being passed on


async def _forward_aside(url: str, body: bytes) -> tuple[int, str, bytes]:
    """:func:`_forward` on a thread of its own, :data:`FORWARDING_AT_ONCE` at most (more: 503 at
    once, nothing queued), within 2 x :data:`TIMEOUT_S` (502). Its own threads, daemons: an
    upstream that stalls holds none of the stream's threads, and doesn't hold up the exit. A
    thread gives its place back itself when it ends, whatever became of the caller."""
    if not _FORWARDING.acquire(blocking=False):
        return 503, "text/plain", b"busy: too many /info requests waiting for Hyperliquid\n"
    loop = asyncio.get_running_loop()
    done: asyncio.Future[tuple[int, str, bytes]] = loop.create_future()

    def run() -> None:
        try:
            answer = _forward(url, body)
        except Exception as e:  # anything _forward doesn't answer itself: still an answer
            answer = 502, "text/plain", f"Hyperliquid's info API didn't answer: {e}\n".encode()
        finally:
            _FORWARDING.release()
        with contextlib.suppress(RuntimeError):  # the caller's loop has closed: nobody to answer
            loop.call_soon_threadsafe(lambda: done.done() or done.set_result(answer))  # type: ignore[func-returns-value]

    try:
        threading.Thread(target=run, name="datahose-info", daemon=True).start()
    except BaseException:
        _FORWARDING.release()
        raise
    try:
        return await asyncio.wait_for(asyncio.shield(done), 2 * TIMEOUT_S)
    except TimeoutError:
        return 502, "text/plain", f"Hyperliquid's info API didn't answer within {2 * TIMEOUT_S:g} s\n".encode()


def target_path(target: str) -> str:
    """A request target's path, in origin or absolute form (RFC 9112 section 3.2); empty for an
    absolute form that isn't an address (a bad IPv6 host, say)."""
    try:
        return urlsplit(target).path if "://" in target else target.split("?", 1)[0]
    except ValueError:
        return ""


def _forward(url: str, body: bytes) -> tuple[int, str, bytes]:
    try:
        req = Request(url, data=body, headers={"Content-Type": "application/json", "User-Agent": USER_AGENT}, method="POST")
    except ValueError:  # its message would repeat the whole address
        return 502, "text/plain", f"the address of Hyperliquid's info API can't be used: {_shown(url)}\n".encode()
    with Deadline(TIMEOUT_S) as d:  # the whole answer: one that drips can't hold a worker
        return _forward_within(req, d)


def _forward_within(req: Request, d: Deadline) -> tuple[int, str, bytes]:
    try:
        try:
            with open_url(req, timeout=TIMEOUT_S, deadline=d) as r:
                status, ctype = r.status, r.headers.get("Content-Type", "application/json")
                body = read_within(r, MAX_ANSWER, d.left())
                d.check()
                announced = r.headers
        except HTTPError as e:  # an error's answer is limited as any other
            if 300 <= e.code < 400:  # a redirect not followed: no answer to pass on
                raise OSError(f"redirected ({e.code}) where it can't be followed") from None
            status, ctype = e.code, e.headers.get("Content-Type", "text/plain")
            body = read_within(e, MAX_ANSWER, d.left())
            d.check()
            announced = e.headers
        if len(body) > MAX_ANSWER:
            raise OSError(f"an answer larger than {MAX_ANSWER} bytes")
        length = content_length(announced)
        if length is not None and length != len(body):
            raise OSError(f"got {len(body)} of {length} bytes")  # cut short: no answer
        return status, ctype, body
    except (URLError, OSError, TimeoutError, ValueError, http.client.HTTPException) as e:  # a body cut short, an address refused
        # an address urllib or http.client can't use is repeated whole in their message: not shown
        unsafe = isinstance(e, ValueError | http.client.InvalidURL) and not isinstance(e, AddressRefused)
        why = f"its address can't be used: {_shown(req.full_url)}" if unsafe else str(e)
        log.warning("Hyperliquid's info API didn't answer: %s", why)
        return 502, "text/plain", f"Hyperliquid's info API didn't answer: {why}\n".encode()
