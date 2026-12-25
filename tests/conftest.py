from __future__ import annotations

import threading
from collections.abc import Iterator

import pytest
from helpers import Snapshots


@pytest.fixture(autouse=True)
def no_ambient_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """A developer's own key in DATAHOSE_TOKEN stays out: with it the client asks /connect for a ticket, which the
    test servers don't answer. Tests of the token set it themselves."""
    monkeypatch.delenv("DATAHOSE_TOKEN", raising=False)


@pytest.fixture
def snapshots() -> Iterator[Snapshots]:
    s = Snapshots()
    threading.Thread(target=s.server.serve_forever, daemon=True).start()
    yield s
    s.server.shutdown()
