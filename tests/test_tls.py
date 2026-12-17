"""Encryption off this machine (tls.py): plain only on loopback, else wss/https or --insecure-plain."""

from __future__ import annotations

import asyncio
import json
import logging
import ssl
import subprocess
import threading
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import pytest
from helpers import VECTORS, msg, snapshot_doc
from test_cli import run
from test_proxy_server import ask, l2_archive
from websockets.asyncio.client import connect
from websockets.asyncio.server import ServerConnection, serve

from datahose.hyperliquid import tls
from datahose.hyperliquid.core.l2 import TYPE_L2, Snapshot
from datahose.hyperliquid.live import L2Stream, fetch_snapshot
from datahose.hyperliquid.proxy.server import Proxy, ProxyError
from datahose.hyperliquid.replay import L2Replay

ARCHIVE = VECTORS / "archive" / "l4.dharc.zst"


@pytest.fixture
def cert(tmp_path: Path) -> tuple[Path, Path]:
    """A self-signed certificate for localhost and 127.0.0.1, and its key."""
    crt, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    try:
        cmd = ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out", str(crt), "-days", "1"]
        subprocess.run(
            [*cmd, "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], check=True, capture_output=True
        )
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("openssl isn't available")
    return crt, key


LOOPBACK = ["localhost", "127.0.0.1", "127.1.2.3", "::1", "[::1]"]
ELSEWHERE = ["0.0.0.0", "::", "192.168.1.5", "example.org", ""]


@pytest.mark.parametrize(("host", "loopback"), [*((h, True) for h in LOOPBACK), *((h, False) for h in ELSEWHERE)])
def test_is_loopback(host: str, loopback: bool) -> None:
    assert tls.is_loopback(host) is loopback


@pytest.mark.parametrize("url", ["ws://localhost:1", "ws://127.0.0.1:1", "http://[::1]/x", "wss://example.org", "https://example.org/x"])
def test_url_allowed(url: str, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, "datahose.hyperliquid.tls"):
        tls.check_url(url)
    assert caplog.records == []


@pytest.mark.parametrize(("url", "use"), [("ws://example.org", "wss"), ("http://192.168.1.5:8766/x", "https")])
def test_plain_url_off_this_machine(url: str, use: str, caplog: pytest.LogCaptureFixture) -> None:
    with pytest.raises(tls.PlainRefused, match=f"not encrypted and not on this machine: use {use}://"):
        tls.check_url(url)
    with caplog.at_level(logging.WARNING, "datahose.hyperliquid.tls"):
        tls.check_url(url, insecure_plain=True)
    assert [r.levelno for r in caplog.records] == [logging.WARNING] and "INSECURE" in caplog.records[0].getMessage()


def test_listen_rules(caplog: pytest.LogCaptureFixture) -> None:
    tls.check_listen("127.0.0.1", False)
    tls.check_listen("0.0.0.0", True)
    with pytest.raises(tls.PlainRefused, match=r"can't serve unencrypted on 0\.0\.0\.0"):
        tls.check_listen("0.0.0.0", False)
    with caplog.at_level(logging.WARNING, "datahose.hyperliquid.tls"):
        tls.check_listen("0.0.0.0", False, insecure_plain=True)
    assert "INSECURE" in caplog.text


def test_server_context_needs_a_working_pair(tmp_path: Path, cert: tuple[Path, Path]) -> None:
    assert isinstance(tls.server_context(*cert), ssl.SSLContext)
    with pytest.raises(tls.PlainRefused, match="can't use the certificate"):
        tls.server_context(tmp_path / "missing.pem", cert[1])


def test_live_stream_refuses_plain_off_this_machine() -> None:
    with pytest.raises(ValueError, match="not encrypted"):
        L2Stream(url="ws://stream.example")
    assert L2Stream(url="ws://stream.example", insecure_plain=True).insecure_plain
    L2Stream(url="ws://127.0.0.1:1")
    L2Stream(url="wss://stream.example")
    # the address connected to decides, not the URL's host (as in Rust)
    for ip in ("192.168.1.5", "2001:db8::1"):
        with pytest.raises(ValueError, match="not encrypted"):
            L2Stream(url="ws://127.0.0.1:1", connect_ip=ip)
    L2Stream(url="ws://localhost:1", connect_ip="::1")
    L2Stream(url="wss://stream.example", connect_ip="192.168.1.5")


def test_documents_over_plain_http_need_the_flag() -> None:
    with pytest.raises(ValueError, match="not an HTTPS URL"):
        fetch_snapshot("http://snapshots.invalid/10.bin")
    with pytest.raises(OSError):  # allowed: it tries to connect (the name doesn't exist)
        fetch_snapshot("http://snapshots.invalid/10.bin", plain=True)


async def test_client_over_wss_trusts_what_the_user_trusts(
    cert: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Trust is the user's: the system store, or SSL_CERT_FILE; we add nothing."""

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.wait_closed()

    async def first_block(url: str) -> int | str:
        s = L2Stream(url=url, route_search=False, silence_timeout=2)
        blocks = s.blocks()
        try:
            return (await asyncio.wait_for(anext(blocks), 1.5)).block
        except TimeoutError:
            return "no block"
        finally:
            await blocks.aclose()

    async with serve(handler, "localhost", 0, ssl=tls.server_context(*cert)) as server:
        url = f"wss://localhost:{server.sockets[0].getsockname()[1]}"
        monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "nothing.pem"))
        assert await first_block(url) == "no block"  # not trusted
        monkeypatch.setenv("SSL_CERT_FILE", str(cert[0]))
        # a snapshot isn't needed: block 11 alone is buffered, and nothing is yielded before a snapshot,
        # so look at the connection itself
        s = L2Stream(url=url, route_search=False)
        ws = await s._open()
        async with ws:
            assert await asyncio.wait_for(ws.recv(), 2) == msg(TYPE_L2, 11, {})


async def test_proxy_refuses_to_serve_plain_off_this_machine(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    proxy = Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0))
    await proxy.start(5)
    with pytest.raises(ProxyError, match=r"can't serve unencrypted on 0\.0\.0\.0"):
        async with proxy.serve("0.0.0.0", 0):
            pass
    with caplog.at_level(logging.WARNING, "datahose.hyperliquid.tls"):
        async with proxy.serve("0.0.0.0", 0, insecure_plain=True) as port, connect(f"ws://127.0.0.1:{port}/ws") as ws:
            assert await ask(ws, {"method": "ping"}) == {"channel": "pong"}
    assert "INSECURE" in caplog.text


async def test_proxy_serves_wss_and_https(tmp_path: Path, cert: tuple[Path, Path]) -> None:
    proxy = Proxy(L2Replay([l2_archive(tmp_path / "l2.dharc.zst")], speed=0))
    await proxy.start(5)
    trust = ssl.create_default_context(cafile=str(cert[0]))
    async with proxy.serve("0.0.0.0", 0, tls.server_context(*cert)) as port:
        async with connect(f"wss://localhost:{port}/ws", ssl=trust) as ws:
            assert await ask(ws, {"method": "ping"}) == {"channel": "pong"}
            sub = {"type": "l2Book", "coin": "BTC"}
            first = await ask(ws, {"method": "subscribe", "subscription": sub})
            assert first["channel"] == "subscriptionResponse"
            assert json.loads(await asyncio.wait_for(ws.recv(), 5))["channel"] == "l2Book"

        def get() -> bytes:
            with urllib.request.urlopen(f"https://localhost:{port}/", context=trust, timeout=5) as r:
                return r.read()  # type: ignore[no-any-return]

        assert b"Datahose proxy" in await asyncio.to_thread(get)
        with pytest.raises(ssl.SSLError):  # a client that doesn't trust the certificate
            async with connect(f"wss://localhost:{port}/ws", ssl=ssl.create_default_context()):
                pass


def test_cli_refuses_plain_url_and_listen(capsys: pytest.CaptureFixture[str]) -> None:
    assert run(["check", "--url", "ws://stream.example"]) == 1
    assert "ws://stream.example is not encrypted and not on this machine" in capsys.readouterr().err
    assert run(["proxy", "--source", f"replay:{ARCHIVE}", "--speed", "0", "--listen", "0.0.0.0", "--port", "0"]) == 1
    assert "can't serve unencrypted on 0.0.0.0" in capsys.readouterr().err


def test_cli_tls_flags(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    assert run(["proxy", "--tls-cert", "c.pem"]) == 1
    assert "--tls-cert and --tls-key go together" in capsys.readouterr().err
    assert run(["proxy", "--tls-cert", str(tmp_path / "c.pem"), "--tls-key", str(tmp_path / "k.pem")]) == 1
    assert "can't use the certificate" in capsys.readouterr().err


OK = snapshot_doc(1, {})


class Redirecting:
    """A local HTTP server: GET /<name> answers 302 to ``where[name]``; GET /ok answers 200 with a snapshot document."""

    def __init__(self) -> None:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        self.where: dict[str, str] = {}
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                name = self.path.lstrip("/")
                if name in outer.where:
                    self.send_response(302)
                    self.send_header("Location", outer.where[name])
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(OK)))
                self.end_headers()
                self.wfile.write(OK)

            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"


@pytest.fixture
def redirecting() -> Iterator[Redirecting]:
    r = Redirecting()
    threading.Thread(target=r.server.serve_forever, daemon=True).start()
    yield r
    r.server.shutdown()


def test_a_redirect_to_plain_http_off_this_machine_is_not_followed(redirecting: Redirecting) -> None:
    redirecting.where["away"] = "http://snapshots.invalid/doc"
    redirecting.where["file"] = "file:///etc/passwd"
    redirecting.where["near"] = f"{redirecting.base}/ok"
    redirecting.where["secure"] = "https://snapshots.invalid/doc"
    with pytest.raises(urllib.error.URLError, match="isn't HTTPS"):
        fetch_snapshot(f"{redirecting.base}/away")
    with pytest.raises(urllib.error.URLError, match="isn't HTTPS"):  # checked before urllib would look at it
        fetch_snapshot(f"{redirecting.base}/file")
    got = fetch_snapshot(f"{redirecting.base}/near")  # this machine: fine
    assert isinstance(got, Snapshot) and got.document() == OK
    with pytest.raises(urllib.error.URLError):  # allowed, so it tries (the name doesn't exist)
        fetch_snapshot(f"{redirecting.base}/secure")
    with pytest.raises(urllib.error.URLError) as e:  # with the flag, plain is allowed too
        fetch_snapshot(f"{redirecting.base}/away", plain=True)
    assert not isinstance(e.value, urllib.error.HTTPError)


def test_an_https_refusal_that_drips_ends_at_the_deadline(cert: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    # TLS takes over the socket's descriptor: the deadline still reaches it
    import socketserver
    import time

    from datahose.hyperliquid import live

    context = tls.server_context(*cert)

    class Drip(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            try:
                with context.wrap_socket(self.request, server_side=True) as conn:
                    conn.recv(65536)
                    conn.sendall(b"HTTP/1.1 401 Unauthorized\r\nTransfer-Encoding: chunked\r\n\r\n")
                    for _ in range(200):  # chunk framing that never ends
                        conn.sendall(b"0")
                        time.sleep(0.05)
            except OSError:
                return

    server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Drip)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("SSL_CERT_FILE", str(cert[0]))
    started = time.monotonic()
    try:
        with pytest.raises((OSError, live._ConnectRefused)):
            live.connect_ticket(f"wss://localhost:{server.server_address[1]}", "dh_k", ["l2"], None, "bot-1", timeout=1)
    finally:
        server.shutdown()
    assert time.monotonic() - started < 4
