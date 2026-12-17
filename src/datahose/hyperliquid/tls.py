"""Encryption rules for everything that listens or connects off this machine.

On this machine (loopback), plain ``ws://`` and ``http://`` are fine. On any other address
the program uses ``wss://`` and ``https://``: nobody knows what a router forwards, so a plain
port may be reachable from anywhere. ``insecure_plain`` (``--insecure-plain``) switches that
off; the program then warns at every start.
"""

from __future__ import annotations

import ipaddress
import logging
import ssl
from pathlib import Path
from urllib.parse import urlsplit

log = logging.getLogger("datahose.hyperliquid.tls")

PLAIN_SCHEMES = frozenset({"ws", "http"})


class PlainRefused(ValueError):
    """Unencrypted traffic off this machine, not allowed: the message says why and what to do."""


def is_loopback(host: str) -> bool:
    """This machine: ``localhost`` or a loopback address (127.0.0.0/8, ::1)."""
    try:
        return host == "localhost" or ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


def check_url(url: str, insecure_plain: bool = False) -> None:
    """Refuse a ``ws://`` or ``http://`` address that isn't on this machine, or one that isn't
    an address (urlsplit's message would repeat it, password and all)."""
    try:
        u = urlsplit(url)
        port = u.port  # read: a bad port raises here, not later with the address in its message
    except ValueError:
        raise PlainRefused("the address can't be read") from None
    if port == 0:  # websockets would take it for 443, Rust for 0: refused in both
        raise PlainRefused("port 0 in the address")
    if u.scheme not in PLAIN_SCHEMES or is_loopback(u.hostname or ""):
        return
    if not insecure_plain:
        raise PlainRefused(
            f"{u.scheme}://{u.hostname} is not encrypted and not on this machine: use {'wss' if u.scheme == 'ws' else 'https'}://, "
            "or add --insecure-plain (insecure_plain=True) to send everything unencrypted anyway"
        )
    log.warning("INSECURE: talking to %s://%s without encryption (--insecure-plain)", u.scheme, u.hostname)


def check_listen(host: str, encrypted: bool, insecure_plain: bool = False) -> None:
    """Refuse to serve unencrypted on an address that isn't this machine."""
    if encrypted or is_loopback(host):
        return
    if not insecure_plain:
        raise PlainRefused(
            f"can't serve unencrypted on {host}: anyone who can reach that port could read or change the data. "
            "Give a certificate and key (--tls-cert and --tls-key) to serve wss://, "
            "or add --insecure-plain to serve unencrypted anyway"
        )
    log.warning("INSECURE: serving on %s without encryption (--insecure-plain); anyone who can reach it can read and change the data", host)


def server_context(cert: str | Path, key: str | Path) -> ssl.SSLContext:
    """The context for serving ``wss://`` and ``https://`` with this certificate and key."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    try:
        ctx.load_cert_chain(cert, key)
    except (OSError, ssl.SSLError) as e:
        raise PlainRefused(f"can't use the certificate {cert} with the key {key}: {e}") from None
    return ctx
