"""Datahose for Hyperliquid: receive and decode the Datahose Hyperliquid stream.

- :mod:`datahose.hyperliquid.core`  wire format, books and stream logic, no I/O
- :mod:`datahose.hyperliquid.live`  live source: the Datahose stream over a WebSocket
- :mod:`datahose.hyperliquid.cli`   the ``datahose`` command
"""

from typing import TYPE_CHECKING

from datahose.hyperliquid._backend import get_backend

__version__ = "1.1.0"

if TYPE_CHECKING:
    backend: str


def __getattr__(name: str) -> str:
    if name == "backend":
        return get_backend()[0]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
