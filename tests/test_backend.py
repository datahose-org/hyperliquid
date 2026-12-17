from __future__ import annotations

import subprocess
import sys
import tomllib
from pathlib import Path
from types import ModuleType

import pytest

from datahose.hyperliquid import __version__, _backend


def test_backend_selection(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    native = ModuleType("datahose.hyperliquid_rs")
    monkeypatch.setattr(native, "__version__", __version__, raising=False)
    monkeypatch.setattr(_backend, "import_module", lambda _: native)

    monkeypatch.delenv("DATAHOSE_BACKEND", raising=False)
    assert _backend.select(__version__) is native
    monkeypatch.setenv("DATAHOSE_BACKEND", "python")
    assert _backend.select(__version__) is None
    monkeypatch.setenv("DATAHOSE_BACKEND", "rust")
    assert _backend.select(__version__) is native

    monkeypatch.setattr(native, "__version__", "different")
    with pytest.raises(ImportError, match="datahose-hyperliquid-fast"):
        _backend.select(__version__)
    monkeypatch.setenv("DATAHOSE_BACKEND", "auto")
    caplog.clear()
    assert _backend.select(__version__) is None
    assert len(caplog.records) == 1 and "does not match" in caplog.text


def test_uninstalled_backend(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    def missing(name: str) -> ModuleType:
        raise ModuleNotFoundError(name=name)

    monkeypatch.setattr(_backend, "import_module", missing)
    monkeypatch.setenv("DATAHOSE_BACKEND", "auto")
    assert _backend.select(__version__) is None and not caplog.records
    monkeypatch.setenv("DATAHOSE_BACKEND", "rust")
    with pytest.raises(ImportError, match="datahose-hyperliquid-fast"):
        _backend.select(__version__)


def test_release_versions_match() -> None:
    root = Path(__file__).resolve().parents[1]
    cargo = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    python = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    fast = tomllib.loads((root / "fast" / "Cargo.toml").read_text(encoding="utf-8"))
    assert cargo["workspace"]["package"]["version"] == __version__
    assert python["project"]["optional-dependencies"]["fast"] == [f"datahose-hyperliquid-fast=={__version__}"]
    assert fast["dependencies"]["datahose-hyperliquid-core"]["version"] == f"={__version__}"


def test_every_crate_carries_the_license_texts() -> None:
    # cargo packages only the crate's own folder: without them a crates.io download has no license text
    root = Path(__file__).resolve().parents[1]
    members = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]["members"]
    for crate in members:
        for name in ("LICENSE-MIT", "LICENSE-APACHE"):
            assert (root / crate / name).read_bytes() == (root / name).read_bytes(), f"{crate}/{name}"


def test_backend_is_selected_and_logged_on_first_use() -> None:
    script = """
import logging
import os

os.environ["DATAHOSE_BACKEND"] = "invalid"
import datahose.hyperliquid as package
from datahose.hyperliquid.core import StreamState

try:
    StreamState()
except ValueError as error:
    assert "DATAHOSE_BACKEND" in str(error)
else:
    raise AssertionError("expected a backend configuration error on first use")
os.environ["DATAHOSE_BACKEND"] = "python"
logging.basicConfig(level=logging.INFO)
assert package.backend == "python"
StreamState()
StreamState()
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
    assert result.stderr.count("Datahose Hyperliquid core backend: python") == 1
