from __future__ import annotations

import ipaddress
import random
from pathlib import Path

import pytest

from datahose.hyperliquid import routes
from datahose.hyperliquid.routes import DNS, Route


def test_candidates_inside_the_ranges() -> None:
    ranges = ("104.16.0.0/14", "198.51.100.0/24", "2001:db8::/31")
    got = routes.candidates(ranges, per_block=2, rng=random.Random(1))
    # /14 = four /16 blocks, the /24 is one block, the IPv6 /31 is two /32 blocks; two each
    assert len(got) == 2 * (4 + 1 + 2)
    nets = [ipaddress.ip_network(r) for r in ranges]
    for ip in got:
        a = ipaddress.ip_address(ip)
        assert any(a in n for n in nets if n.version == a.version)
        assert a not in [n.network_address for n in nets]
    assert len(routes.candidates(["10.0.0.0/8"], limit=50)) == 50  # capped: a /8 would give 512


def test_parse_ranges_skips_junk() -> None:
    text = "192.0.2.0/24\r\n\n<html>oops</html>\n198.51.100.7/24\n2001:db8::/32\n0.0.0.0/0\n::/0\n203.0.113.1\n192.0.2.0/24\n"
    # 198.51.100.7/24 is read as its network; too-wide ranges and single addresses are skipped
    assert routes.parse_ranges(text) == ["192.0.2.0/24", "198.51.100.0/24", "2001:db8::/32"]


@pytest.mark.parametrize(
    ("found", "order"),
    [
        # a far-away DNS answer: the clearly faster addresses first, DNS last
        ([Route("a", "NRT", 0.4), Route("b", "NRT", 0.5), Route("c", "NRT", 1), Route("d", "NRT", 2), Route(DNS, "SIN", 66)],
         ["a", "b", "c", DNS]),
        # DNS already enters nearby: small gains aren't worth leaving it
        ([Route("a", "SIN", 1.3), Route(DNS, "SIN", 1.4)], [DNS]),
        ([Route("a", "FRA", 16), Route(DNS, "FRA", 20)], [DNS]),  # 4 ms: under MIN_GAIN_MS
        ([Route("a", "FRA", 70), Route(DNS, "AMS", 90)], ["a", DNS]),  # 20 ms but only 22 %: enough
        ([Route("a", "NRT", 1)], ["a", DNS]),  # DNS didn't answer the probe: still the last resort
        ([], [DNS]),
    ],
)  # fmt: skip
def test_choose(found: list[Route], order: list[str]) -> None:
    assert [r.ip for r in routes.choose(found)] == order


async def test_discover_ranks_and_folds_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    where = {"192.0.2.1": ("SIN", 66.0), "192.0.2.2": ("SIN", 70.0), "198.51.100.1": ("NRT", 0.4), "198.51.100.2": ("NRT", 2.0)}

    async def resolve(host: str) -> list[str]:
        return ["192.0.2.1", "192.0.2.2"]

    async def colo_of(host: str, ip: str, timeout: float = 0) -> str | None:
        return where[ip][0] if ip in where else None  # 203.0.113.1 doesn't serve the host

    async def rtt_ms(ip: str, tries: int = 3, timeout: float = 0) -> float | None:
        return where[ip][1]

    monkeypatch.setattr(routes, "resolve", resolve)
    monkeypatch.setattr(routes, "colo_of", colo_of)
    monkeypatch.setattr(routes, "rtt_ms", rtt_ms)
    got = await routes.discover("stream.example", ["198.51.100.2", "198.51.100.1", "203.0.113.1", "192.0.2.1"])
    assert got == [Route("198.51.100.1", "NRT", 0.4), Route("198.51.100.2", "NRT", 2.0), Route(DNS, "SIN", 66.0)]


async def test_served_keeps_the_addresses_that_answer_like_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    # 198.51.100.2 is a Cloudflare address that answers the host with its own 403 (seen 2026-12-21)
    status = {None: 404, "198.51.100.1": 404, "198.51.100.2": 403, "198.51.100.3": None, "198.51.100.4": 404, "198.51.100.5": 404}

    async def status_of(host: str, ip: str | None, timeout: float = 0) -> int | None:
        return status[ip]

    monkeypatch.setattr(routes, "status_of", status_of)
    found = [Route(f"198.51.100.{i}", "NRT", 0.4) for i in range(1, 6)] + [Route(DNS, "SIN", 66.0)]
    got = await routes.served("stream.example", found, keep=2)
    assert [r.ip for r in got] == ["198.51.100.1", "198.51.100.4", DNS]
    status[None] = None  # DNS's address didn't answer: nothing to compare with, DNS alone
    assert [r.ip for r in await routes.served("stream.example", found)] == [DNS]
    assert await routes.served("stream.example", [Route(DNS, "SIN", 66.0)]) == [Route(DNS, "SIN", 66.0)]


async def test_cache(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    calls = 0

    async def status_of(host: str, ip: str | None, timeout: float = 0) -> int | None:
        return 404

    async def discover(host: str, ips: list[str] | None = None) -> list[Route]:
        nonlocal calls
        calls += 1
        return [Route("198.51.100.1", "NRT", 0.4), Route(DNS, "SIN", 66.0)]

    monkeypatch.setattr(routes, "discover", discover)
    monkeypatch.setattr(routes, "status_of", status_of)
    want = [Route("198.51.100.1", "NRT", 0.4), Route(DNS, "SIN", 66.0)]
    assert await routes.cached_routes("stream.example") == want
    assert await routes.cached_routes("stream.example") == want and calls == 1  # from the cache
    assert (tmp_path / "datahose" / "hyperliquid" / "routes.json").exists()

    routes.forget("stream.example")  # e.g. the cached address stopped working
    assert await routes.cached_routes("stream.example") == want and calls == 2

    monkeypatch.setattr(routes, "CACHE_TTL_S", -1.0)  # expired
    assert await routes.cached_routes("stream.example") == want and calls == 3

    (tmp_path / "datahose" / "hyperliquid" / "routes.json").write_text("not json")
    assert await routes.cached_routes("other.example") == want and calls == 4  # a broken cache is ignored


async def test_current_ranges_fresh_then_cached_then_dns_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    fetched: list[str] = ["192.0.2.0/24"]

    async def fetch_ranges(timeout: float = 0) -> list[str]:
        return list(fetched)

    monkeypatch.setattr(routes, "fetch_ranges", fetch_ranges)
    assert await routes.current_ranges() == ["192.0.2.0/24"]  # fresh, and now cached
    fetched.clear()  # Cloudflare unreachable
    assert await routes.current_ranges() == ["192.0.2.0/24"]  # the cached copy
    monkeypatch.setattr(routes, "RANGES_MAX_AGE_S", -1.0)
    assert await routes.current_ranges() == []  # too old: DNS only
    (tmp_path / "datahose" / "hyperliquid" / "routes.json").unlink()
    monkeypatch.setattr(routes, "RANGES_MAX_AGE_S", 1e9)
    assert await routes.current_ranges() == []  # never fetched: DNS only


async def test_fetch_ranges_failure_is_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(url: str, timeout: float) -> str:
        raise OSError("no network")

    monkeypatch.setattr(routes, "_fetch_text", fail)
    assert await routes.fetch_ranges() == []


async def test_without_ranges_only_dns(monkeypatch: pytest.MonkeyPatch) -> None:
    async def current_ranges() -> list[str]:
        return []

    async def resolve(host: str) -> list[str]:
        return ["192.0.2.1"]

    async def colo_of(host: str, ip: str, timeout: float = 0) -> str | None:
        return "SIN"

    async def rtt_ms(ip: str, tries: int = 3, timeout: float = 0) -> float | None:
        return 60.0

    for name, f in (("current_ranges", current_ranges), ("resolve", resolve), ("colo_of", colo_of), ("rtt_ms", rtt_ms)):
        monkeypatch.setattr(routes, name, f)
    assert await routes.discover("stream.example") == [Route(DNS, "SIN", 60.0)]
