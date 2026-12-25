"""Finding the fastest way into Cloudflare's network for the stream's host name.

The stream runs on Cloudflare. DNS answers with the addresses Cloudflare assigned to the host,
and some networks route those to a far-away Cloudflare location while other Cloudflare
addresses enter nearby. Cloudflare serves a host name on almost all of its addresses (the TLS
server name and the Host header pick the site), so the client can connect to them; the few that
answer a host with a refusal of their own are left out (:func:`served`).

:func:`discover` probes one or two addresses from every block of Cloudflare's published ranges
(fetched from Cloudflare at each search, :func:`current_ranges`), plus the DNS answer, and ranks
them by round-trip time. It only uses the standard library, so
``python -m datahose.hyperliquid.routes HOST`` prints the table on any machine with Python.
Results are cached (:func:`cached_routes`); the DNS path always stays the last fallback, and is
all that is left when the ranges can't be had.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
import random
import socket
import ssl
import sys
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Final
from urllib.request import Request

from datahose.hyperliquid.core.l2 import Stopped

log = logging.getLogger("datahose.hyperliquid.routes")

# Cloudflare's published address ranges, one per line; no copy is built in, they change over time
RANGES_URLS: Final[tuple[str, ...]] = ("https://www.cloudflare.com/ips-v4", "https://www.cloudflare.com/ips-v6")
RANGES_TIMEOUT_S: Final[float] = 3.0
RANGES_MAX_BYTES: Final[int] = 65_536
RANGES_MAX_AGE_S: Final[float] = 30 * 86_400.0  # a cached copy is used this long when the fetch fails
MAX_CANDIDATES: Final[int] = 200  # probes per search, whatever the ranges look like
PROBE_TIMEOUT_S: Final[float] = 3.0
CACHE_TTL_S: Final[float] = 86_400.0
KEEP: Final[int] = 3  # addresses tried before DNS
# DNS is kept unless another address is faster by this much (and by this share of DNS's time)
MIN_GAIN_MS: Final[float] = 5.0
MIN_GAIN_SHARE: Final[float] = 0.2
DNS: Final[str] = "DNS"


@dataclass(frozen=True, slots=True)
class Route:
    """One way in: ``ip`` (or :data:`DNS` for the host's own answer), where it enters, how fast."""

    ip: str
    colo: str
    rtt_ms: float


def parse_ranges(text: str) -> list[str]:
    """The valid network ranges in ``text``, one per line; anything else is skipped. Ranges wider
    than /8 (IPv4) or /16 (IPv6) are skipped too: no real list has them."""
    out = []
    for line in text.splitlines():
        try:
            net = ipaddress.ip_network(line.strip(), strict=False)
        except ValueError:
            continue
        if net.prefixlen >= (8 if net.version == 4 else 16) and net.num_addresses > 2:
            out.append(str(net))
    return list(dict.fromkeys(out))


def candidates(ranges: Sequence[str], per_block: int = 2, rng: random.Random | None = None, limit: int = MAX_CANDIDATES) -> list[str]:
    """``per_block`` addresses from every /16 (IPv4) or /32 (IPv6) inside ``ranges``, at most
    ``limit`` (a random pick from them)."""
    rng = rng or random.Random()
    out: list[str] = []
    for r in ranges:
        net = ipaddress.ip_network(r)
        size = 16 if net.version == 4 else 32
        blocks = net.subnets(new_prefix=size) if net.prefixlen < size else iter([net])
        for b in blocks:
            hosts = b.num_addresses - 2
            out.extend(str(b.network_address + 1 + rng.randrange(hosts)) for _ in range(per_block))
            if len(out) > 50 * limit:  # don't walk a huge range to the end just to sample from it
                break
    return out if len(out) <= limit else rng.sample(out, limit)


def _fetch_text(url: str, timeout: float) -> str:
    from datahose.hyperliquid.live import Deadline, open_url, read_within  # here: live imports this module

    req = Request(url, headers={"User-Agent": "datahose-hyperliquid route search"})
    with Deadline(timeout) as d, open_url(req, timeout=timeout, deadline=d) as r:  # the whole request: none holds a thread
        text = read_within(r, RANGES_MAX_BYTES, d.left())[:RANGES_MAX_BYTES]
        d.check()
        return text.decode("ascii", "replace")


async def fetch_ranges(timeout: float = RANGES_TIMEOUT_S) -> list[str]:
    """Cloudflare's current ranges, [] if they can't be had in ``timeout`` seconds."""

    async def one(url: str) -> list[str]:
        try:
            from datahose.hyperliquid.live import in_own_thread  # here: live imports this module

            return parse_ranges(await asyncio.wait_for(in_own_thread(_fetch_text, url, timeout), timeout))
        except (OSError, TimeoutError, ValueError, Stopped) as e:  # OSError includes HTTP errors; Stopped: a proxy setting
            # the ranges are a nicety: without them the stream connects through DNS, as without a search
            log.info("could not fetch %s: %s", url, e)
            return []

    lists = await asyncio.gather(*(one(u) for u in RANGES_URLS))
    return [r for rs in lists for r in rs]


async def current_ranges() -> list[str]:
    """Fresh ranges (and cache them); else the cached ones, up to :data:`RANGES_MAX_AGE_S` old;
    else [] (only DNS is left)."""
    now = time.time()
    fresh = await fetch_ranges()
    data = _load()
    if fresh:
        data["ranges"] = {"at": now, "list": fresh}
        _save(data)
        return fresh
    try:
        cached = data["ranges"]
        if now - float(cached["at"]) <= RANGES_MAX_AGE_S:
            ranges = parse_ranges("\n".join(str(r) for r in cached["list"]))
            if ranges:
                log.info("using the cached copy of Cloudflare's address ranges")
                return ranges
    except (KeyError, TypeError, ValueError):
        pass
    log.warning("Cloudflare's address ranges are not available; connecting through the DNS address")
    return []


async def _get(host: str, ip: str | None, path: str, timeout: float) -> str | None:
    """The start of the answer to ``GET https://host<path>`` at ``ip`` (None: the address DNS
    gives); None without one."""
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection(ip or host, 443, ssl=ssl.create_default_context(), server_hostname=host)
            try:
                writer.write(f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode())
                return (await reader.read(4096)).decode("latin-1")
            finally:
                writer.close()
    except (OSError, TimeoutError, ValueError):  # ssl.SSLError is an OSError
        return None


async def colo_of(host: str, ip: str, timeout: float = PROBE_TIMEOUT_S) -> str | None:
    """The Cloudflare location that answers ``https://host/cdn-cgi/trace`` at ``ip``; None if
    ``ip`` doesn't answer it. Every Cloudflare address answers it, also for a host it doesn't
    serve (:func:`served`)."""
    body = await _get(host, ip, "/cdn-cgi/trace", timeout)
    if body is None or not body.startswith("HTTP/1.1 200"):
        return None
    return next((line[5:] for line in body.splitlines() if line.startswith("colo=")), None)


async def status_of(host: str, ip: str | None, timeout: float = PROBE_TIMEOUT_S) -> int | None:
    """The HTTP status ``GET https://host/`` gets at ``ip`` (None: the address DNS gives); None
    without an answer."""
    head = (await _get(host, ip, "/", timeout) or "").split(None, 2)
    return int(head[1]) if len(head) > 1 and head[0].startswith("HTTP/") and head[1].isdigit() else None


async def served(host: str, paths: list[Route], keep: int = KEEP) -> list[Route]:
    """``paths`` (connect order, DNS last) without the addresses that don't serve ``host``, at most
    ``keep`` of them: some Cloudflare addresses answer every request for a host they don't serve
    with a refusal of their own (403). An address is kept when ``GET /`` gets the status it gets at
    the address DNS gives; without that answer only DNS is left."""
    ips = [p for p in paths if p.ip != DNS]
    if not ips:
        return paths
    want, *got = await asyncio.gather(status_of(host, None), *(status_of(host, p.ip) for p in ips))
    kept = [p for p, status in zip(ips, got, strict=True) if want is not None and status == want]
    return [*kept[:keep], *(p for p in paths if p.ip == DNS)]


async def rtt_ms(ip: str, tries: int = 3, timeout: float = PROBE_TIMEOUT_S) -> float | None:
    """Fastest of ``tries`` TCP connects to ``ip``:443 (one round trip each)."""
    loop = asyncio.get_running_loop()
    best = None
    for _ in range(tries):
        try:
            async with asyncio.timeout(timeout):
                t0 = loop.time()
                _, writer = await asyncio.open_connection(ip, 443)
                t = (loop.time() - t0) * 1000
            writer.close()
        except (OSError, TimeoutError):
            continue
        best = t if best is None else min(best, t)
    return None if best is None else round(best, 1)


async def probe(host: str, ip: str, timing: asyncio.Semaphore) -> Route | None:
    """Where ``ip`` enters and how fast, if it serves ``host``. All addresses are checked at
    once, but timed a few at a time (``timing``): many TLS handshakes at once would skew the times."""
    colo = await colo_of(host, ip)
    if colo is None:
        return None
    async with timing:
        rtt = await rtt_ms(ip)
    return None if rtt is None else Route(ip, colo, rtt)


async def resolve(host: str) -> list[str]:
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    except OSError:
        return []
    return list(dict.fromkeys(str(i[4][0]) for i in infos))


async def discover(host: str, ips: list[str] | None = None) -> list[Route]:
    """Every address that serves ``host``, fastest first; the DNS answer comes back as ``ip=DNS``."""
    dns_ips = await resolve(host)
    if ips is None:
        ranges = await current_ranges()
        ips = candidates(ranges) if ranges else []
    timing = asyncio.Semaphore(4)
    found = await asyncio.gather(*(probe(host, ip, timing) for ip in dict.fromkeys([*dns_ips, *ips])))
    paths = [p for p in found if p is not None]
    dns = [p for p in paths if p.ip in dns_ips]
    rest = sorted((p for p in paths if p.ip not in dns_ips), key=lambda p: p.rtt_ms)
    if dns:
        best = min(dns, key=lambda p: p.rtt_ms)
        rest.append(Route(DNS, best.colo, best.rtt_ms))
    return sorted(rest, key=lambda p: p.rtt_ms)


def choose(paths: list[Route], keep: int = KEEP) -> list[Route]:
    """Connect order: up to ``keep`` addresses clearly faster than DNS, then DNS (always last)."""
    dns = next((p for p in paths if p.ip == DNS), None)
    if dns is None:
        return [*[p for p in paths if p.ip != DNS][:keep], Route(DNS, "", 0.0)]
    better = [p for p in paths if p.ip != DNS and dns.rtt_ms - p.rtt_ms >= max(MIN_GAIN_MS, MIN_GAIN_SHARE * dns.rtt_ms)]
    return [*better[:keep], dns]


def cache_file() -> Path:
    base = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
    return Path(base) / "datahose" / "hyperliquid" / "routes.json"


def _load() -> dict[str, Any]:
    try:
        data = json.loads(cache_file().read_text())
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _save(data: dict[str, Any]) -> None:
    f = cache_file()
    try:
        f.parent.mkdir(parents=True, exist_ok=True)
        tmp = f.with_suffix(".tmp")
        tmp.write_text(json.dumps(data))
        tmp.replace(f)
    except OSError:
        pass  # no cache: search again next time


def _read_cache(host: str, now: float) -> list[Route] | None:
    try:
        entry = _load()["routes"][host]
        if now - entry["at"] > CACHE_TTL_S:
            return None
        return [Route(**p) for p in entry["routes"]]
    except (KeyError, TypeError, ValueError):
        return None


def _write_cache(host: str, paths: list[Route], now: float) -> None:
    data = _load()
    if not isinstance(data.get("routes"), dict):
        data["routes"] = {}
    data["routes"][host] = {"at": now, "routes": [asdict(p) for p in paths]}
    _save(data)


def forget(host: str) -> None:
    """Drop the cached result, e.g. when a cached address stopped working."""
    _write_cache(host, [], 0.0)


async def cached_routes(host: str) -> list[Route]:
    """:func:`choose` over :func:`discover`, the addresses checked by :func:`served`, cached for
    :data:`CACHE_TTL_S` per host."""
    now = time.time()
    paths = _read_cache(host, now)
    if paths:
        return paths
    paths = await served(host, choose(await discover(host), keep=2 * KEEP))
    _write_cache(host, paths, now)
    return paths


def main(argv: list[str] | None = None) -> int:
    """Print every address that serves HOST, fastest first."""
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print("usage: python -m datahose.hyperliquid.routes HOST", file=sys.stderr)
        return 2

    async def search(host: str) -> tuple[list[Route], list[Route]]:
        paths = await discover(host)
        return paths, await served(host, choose(paths, keep=2 * KEEP))

    paths, order = asyncio.run(search(args[0]))
    for p in paths:
        print(f"{p.rtt_ms:7.1f} ms  {p.colo:4}  {p.ip}")
    print(f"{len(paths)} paths; connect order: {', '.join(p.ip for p in order)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
