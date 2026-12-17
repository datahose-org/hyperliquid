"""Select the optional native backend on first use."""

from __future__ import annotations

import logging
import os
from importlib import import_module
from threading import RLock
from types import ModuleType

log = logging.getLogger("datahose.hyperliquid.core")
_EXTENSION = "datahose.hyperliquid_rs"
_selection: tuple[str, ModuleType | None] | None = None
_lock = RLock()


class InvalidBackend(ValueError):
    """The backend setting is invalid."""


class BackendUnavailable(ImportError):
    """The required Rust backend could not be loaded."""


def get_backend() -> tuple[str, ModuleType | None]:
    global _selection
    if _selection is None:
        with _lock:
            if _selection is None:
                from datahose.hyperliquid import __version__

                extension = select(__version__)
                _selection = ("python" if extension is None else "rust", extension)
                log.info("Datahose Hyperliquid core backend: %s", _selection[0])
    return _selection


def select(version: str) -> ModuleType | None:
    choice = os.environ.get("DATAHOSE_BACKEND", "auto")
    if choice not in ("auto", "python", "rust"):
        raise InvalidBackend("DATAHOSE_BACKEND must be auto, python or rust")
    if choice == "python":
        return None
    try:
        native = import_module(_EXTENSION)
    except ImportError as e:
        if choice == "rust":
            raise BackendUnavailable(f"the Rust backend requires datahose-hyperliquid-fast=={version}") from e
        if not isinstance(e, ModuleNotFoundError) or e.name != _EXTENSION:
            log.warning("could not import the Rust backend, using Python: %s", e)
        return None

    installed = getattr(native, "__version__", None)
    if installed == version:
        return native
    log.warning("Rust backend version %s does not match datahose-hyperliquid %s", installed, version)
    if choice == "rust":
        raise BackendUnavailable(f"the Rust backend requires datahose-hyperliquid-fast=={version}")
    return None
