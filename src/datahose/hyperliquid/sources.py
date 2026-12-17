"""Open any source by name, the way the ``--source`` flag names it.

    stream = open_source("live", streams="l4", coins=["BTC"])
    stream = open_source("live", streams="posmap", coins=["BTC"])    # every account's position
    stream = open_source("replay:archive/l4-2026-12-01T05.dharc.zst,archive/l4-2026-12-01T06.dharc.zst")
    stream = open_source("replay:archive", streams="l4", speed=10)    # every l4 file in the folder

    stream = open_source("cache:192.0.2.7:8766", streams="l4", coins=["BTC"])      # a cache process
    stream = open_source("live", streams="l2,posmap", coins=["BTC"])     # both streams, one connection

``live``: the Datahose stream (:mod:`~datahose.hyperliquid.live`). ``cache[:HOST[:PORT]]``: a
cache process (:mod:`~datahose.hyperliquid.cache`), by default on this machine: the same
stream, and it starts at once. ``replay:FILE,...``: archive
files played back (:mod:`~datahose.hyperliquid.replay`); a folder stands for its files of the
stream, in order. ``sample``: a short recording we publish, downloaded once (no access token
needed). Whatever the source, the result is a :class:`~datahose.hyperliquid.stream.Stream` of
the stream; for two streams (``l2,posmap`` or ``l4,posmap``) a
:class:`~datahose.hyperliquid.stream.Combined` of both: one connection live, a replay merges the
two streams' files.
"""

from __future__ import annotations

import ipaddress
import logging
import os
import re
import socket
import time
from collections.abc import Iterable
from http.client import HTTPException, InvalidURL
from pathlib import Path
from typing import Any, Final, Literal, overload
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request

from datahose.hyperliquid import routes, tls
from datahose.hyperliquid.cache.server import HOST as CACHE_HOST
from datahose.hyperliquid.cache.server import PORT as CACHE_PORT
from datahose.hyperliquid.core.archive import SUFFIX, NoHeader, file_order
from datahose.hyperliquid.core.l2 import Stopped
from datahose.hyperliquid.live import USER_AGENT, L2Stream, L4Stream, PMStream, _control, _shown, content_length, open_url, ws_proxy
from datahose.hyperliquid.replay import open_replay, read_header
from datahose.hyperliquid.stream import WITH_POSMAP, Combined, L2Kind, L4Kind, PMKind, Stream

log = logging.getLogger("datahose.hyperliquid.sources")

LIVE: Final[str] = "live"
CACHE: Final[str] = "cache"
REPLAY: Final[str] = "replay:"
SAMPLE: Final[str] = "sample"
SAMPLE_URL: Final[str] = "https://github.com/datahose-org/hyperliquid/releases/download/sample/{stream}" + SUFFIX
SAMPLE_MAX_BYTES: Final[int] = 500_000_000
LIVE_CLASSES: Final[dict[str, type[L2Stream] | type[L4Stream] | type[PMStream]]] = {
    L2Stream.STREAM: L2Stream,
    L4Stream.STREAM: L4Stream,
    PMStream.STREAM: PMStream,
}
STREAMS: Final[tuple[str, ...]] = tuple(LIVE_CLASSES)
COMBINED: Final[tuple[str, ...]] = tuple(f"{c},{PMKind.STREAM}" for c in WITH_POSMAP)  # two streams of one source
BOOK_STREAMS: Final[tuple[str, ...]] = (L2Stream.STREAM, L4Stream.STREAM)  # order books: what the proxy serves


OneStream = Literal["l2", "l4", "posmap"]
TwoStreams = Literal["l2,posmap", "posmap,l2", "l4,posmap", "posmap,l4"]


class SourceError(ValueError):
    """A source that can't be opened: the message says why, for the user."""


@overload
def open_source(
    source: str = ...,
    streams: OneStream | None = ...,
    coins: Iterable[str] | None = ...,
    url: str | None = ...,
    speed: float = ...,
    events: bool = ...,
    **live: Any,
) -> Stream[Any, Any]: ...


@overload
def open_source(
    source: str,
    streams: TwoStreams,
    coins: Iterable[str] | None = ...,
    url: str | None = ...,
    speed: float = ...,
    events: bool = ...,
    **live: Any,
) -> Combined: ...


@overload
def open_source(
    source: str = ...,
    streams: str | None = ...,
    coins: Iterable[str] | None = ...,
    url: str | None = ...,
    speed: float = ...,
    events: bool = ...,
    **live: Any,
) -> Stream[Any, Any] | Combined: ...


def open_source(
    source: str = LIVE,
    streams: str | None = None,
    coins: Iterable[str] | None = None,
    url: str | None = None,
    speed: float = 1.0,
    events: bool = True,
    **live: Any,
) -> Stream[Any, Any] | Combined:
    """``streams``: ``l2``, ``l4`` or ``posmap``, or ``l2,posmap`` or ``l4,posmap`` for both (a
    :class:`~datahose.hyperliquid.stream.Combined`); None: ``l2`` live, what the files hold for a
    replay. ``url`` and ``live`` (e.g. ``route_search``, ``token``) apply to the live stream,
    ``speed`` to a replay. ``events``: False leaves the L4 blocks' book diffs and order statuses
    out (:class:`~datahose.hyperliquid.core.l4state.L4StreamState`); other streams ignore it."""
    coins = None if coins is None else list(coins)  # once: each stream of two takes it
    if streams is not None and "," in streams:
        return _combined(source, streams, coins, url, speed, events, **live)
    if source == CACHE or source.startswith(CACHE + ":"):
        if url is not None:
            raise SourceError("--url and --source cache... both say where the stream comes from: use one")
        url = cache_url(source)
        # through a proxy (wss:// only), or with an address of its own (tried before DNS), only
        # the connection can tell
        if not (url.startswith("wss:") and ws_proxy(url)) and not live.get("connect_ip"):
            _probe(url)
        source = LIVE
        live["route_search"] = False  # a cache process is a plain address, not Cloudflare
        live["token"] = ""  # and the access token is Datahose's: a cache process never gets it
    if source == LIVE:
        name = streams or L2Kind.STREAM
        if name not in LIVE_CLASSES:
            raise SourceError(f"unknown stream {name!r}: use {' or '.join(LIVE_CLASSES)}")
        try:
            if name == L4Kind.STREAM:
                live["events"] = events
            return LIVE_CLASSES[name](coins=coins, url=url, **live)
        except ValueError as e:  # e.g. too many markets
            raise SourceError(str(e)) from None
    if source.startswith(REPLAY) or source == SAMPLE:
        paths = [sample_file(streams or L2Kind.STREAM)] if source == SAMPLE else replay_files(source.removeprefix(REPLAY), streams)
        replay = open_replay(paths, coins, speed, events)
        if streams is not None and streams != replay.STREAM:
            raise SourceError(f"{paths[0]} holds the {replay.STREAM} stream, not {streams}")
        return replay
    raise SourceError(f"unknown source {source!r}: use '{LIVE}', '{CACHE}', '{REPLAY}FILE' or '{SAMPLE}'")


def _combined(source: str, streams: str, coins: list[str] | None, url: str | None, speed: float, events: bool, **live: Any) -> Combined:
    """Both ``streams`` (``l2,posmap`` or ``l4,posmap``, either order) from ``source``."""
    names = streams.split(",")
    main = next((c for c in names if c in WITH_POSMAP), None)
    if sorted(names) != sorted([str(main), PMKind.STREAM]):
        raise SourceError(f"unknown streams {streams!r}: two come together only as {' or '.join(COMBINED)}")
    assert main is not None
    parts: list[Stream[Any, Any]] = []
    for c in (main, PMKind.STREAM):
        if source.startswith(REPLAY):
            parts.append(open_replay(_of_stream(replay_files(source.removeprefix(REPLAY), c), c), coins, speed, events))
        else:  # live, a cache process, or the sample (all its streams are recorded at the same time)
            part = open_source(source, c, coins, url, speed, events, **live)
            assert isinstance(part, Stream)  # one stream
            parts.append(part)
    try:
        return Combined(*parts)
    except ValueError as e:
        raise SourceError(str(e)) from None


def _of_stream(paths: list[Path], stream: str) -> list[Path]:
    """The files of ``paths`` that hold ``stream`` (named files may hold either)."""
    held = [p for p in paths if _stream_of(p) == stream]
    if not held:
        raise SourceError(f"no {stream} archive files among the files given")
    return held


def _stream_of(path: Path) -> str:
    """The stream a file's header names; a file without a header (empty, cut off), the one its
    name starts with: played back, it is skipped and reported."""
    try:
        return read_header(path).stream
    except NoHeader:
        return path.name.split("-", 1)[0]


def cache_url(source: str) -> str:
    """The stream address of ``cache``, ``cache:HOST`` or ``cache:HOST:PORT``: ``ws://`` on this
    machine, ``wss://`` anywhere else (for plain ``ws://`` elsewhere, give ``--url`` and
    ``--insecure-plain`` with ``--source live``)."""
    where = source.removeprefix(CACHE).removeprefix(":")
    if not where.isascii() or any(c in where for c in "/?#@\\%") or any(c.isspace() or _control(c) for c in where) or where.endswith(":"):
        # HOST[:PORT] only, as in Rust: nothing urlsplit would drop or strip, no empty port
        raise SourceError("that isn't a cache address: use cache, cache:HOST or cache:HOST:PORT (a port other than 0)")
    try:
        u = urlsplit("//" + (where or f"{CACHE_HOST}:{CACHE_PORT}"))
        host, port = u.hostname, CACHE_PORT if u.port is None else u.port
        # a host ending in a number is an IPv4 address, in full as Rust's parser makes it (127.1, 0x7f.1)
        if host and re.fullmatch(r"[0-9]+|0x[0-9a-f]*", host.removesuffix(".").rsplit(".", 1)[-1]):
            try:
                host = socket.inet_ntoa(socket.inet_aton(host.removesuffix(".")))
            except OSError:  # not an address (127.0.0.256)
                host = None
        if host and "[" in where:  # brackets hold an IPv6 address, nothing else (as in Rust)
            host = str(ipaddress.IPv6Address(host))
        extra = u.path or u.query or u.fragment or u.username is not None  # HOST[:PORT] only, as in Rust
    except ValueError:
        host, port, extra = None, 0, True
    if not host or port == 0 or extra:  # the source isn't repeated: it may hold a password
        raise SourceError("that isn't a cache address: use cache, cache:HOST or cache:HOST:PORT (a port other than 0)")
    return f"{'ws' if tls.is_loopback(host) else 'wss'}://{f'[{host}]' if ':' in host else host}:{port}"


def _probe(url: str) -> None:
    """Fail clearly when nothing listens where the cache process should be."""
    u = urlsplit(url)
    try:
        socket.create_connection((u.hostname or "", u.port or CACHE_PORT), timeout=3).close()
    except OSError:
        raise SourceError(f"no cache process at {u.hostname}:{u.port}: start one with 'datahose cache'") from None


def replay_files(spec: str, stream: str | None) -> list[Path]:
    """The files of ``replay:FILE,...``; a folder stands for its archive files of ``stream``
    (None: the one stream it holds files of), oldest first."""
    out: list[Path] = []
    for part in filter(None, spec.split(",")):
        p = Path(part)
        if p.is_dir():
            out += _folder_files(p, stream)
        elif p.is_file():
            out.append(p)
        else:
            raise SourceError(f"no such file or folder: {p}")
    if not out:
        raise SourceError("replay: needs a file or folder, e.g. replay:l4-2026-12-01T05.dharc.zst")
    return out


def _folder_files(folder: Path, stream: str | None) -> list[Path]:
    by_stream = {c: sorted(folder.glob(f"{c}*{SUFFIX}"), key=lambda p: file_order(p.name)) for c in ([stream] if stream else STREAMS)}
    held = [c for c, files in by_stream.items() if files]
    if not held:
        raise SourceError(f"no {stream + ' ' if stream else ''}archive files ({SUFFIX}) in {folder}")
    if len(held) > 1:
        raise SourceError(f"{folder} holds {' and '.join(held)} archive files: choose one with --streams")
    return by_stream[held[0]]


def sample_file(stream: str, url: str | None = None) -> Path:
    """The sample recording of a stream: downloaded once from the project's GitHub release,
    then kept in the cache folder (delete it there to get a newer one)."""
    path = routes.cache_file().parent / "sample" / f"{stream}{SUFFIX}"
    if path.exists():
        return path
    url = url or SAMPLE_URL.format(stream=stream)
    log.info("downloading the %s sample (once) from %s", stream, _shown(url))
    path.parent.mkdir(parents=True, exist_ok=True)
    # a download of its own: two programs fetching the sample at once don't share a file
    part = path.with_name(f"{path.name}.part-{os.getpid()}-{time.time_ns()}")
    try:
        with open_url(Request(url, headers={"User-Agent": USER_AGENT}), timeout=60) as r, part.open("wb") as f:
            got = 0
            while chunk := r.read(1 << 20):
                got += len(chunk)
                if got > SAMPLE_MAX_BYTES:
                    raise SourceError(f"the sample at {_shown(url)} is larger than expected; not using it")
                f.write(chunk)
            announced = content_length(r.headers)
            if announced is not None and announced != got:  # the connection ended early
                raise OSError(f"got {got} of {announced} bytes")
        os.replace(part, path)
    except HTTPError as e:
        if e.code == 404:
            raise SourceError(f"there is no {stream} sample at {_shown(url)} yet; record your own with 'datahose record'") from None
        raise SourceError(f"can't download the {stream} sample ({e}): {_shown(url)}") from None
    except SourceError:
        raise
    except Stopped as e:  # a proxy setting the download can't use: the source's error, for the user
        raise SourceError(f"can't download the {stream} sample ({e})") from None
    except (URLError, OSError, HTTPException, ValueError) as e:  # HTTPException: e.g. a cut-off chunk
        # an address http.client or urllib can't use is repeated whole in their messages
        why = "the address can't be used" if isinstance(e, InvalidURL | ValueError) and not isinstance(e, OSError) else e
        raise SourceError(f"can't download the {stream} sample ({why}): {_shown(url)}") from None
    finally:
        part.unlink(missing_ok=True)  # gone once in place; else what came of a failed download
    return path
