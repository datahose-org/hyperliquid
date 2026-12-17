from __future__ import annotations

import threading
from collections.abc import Iterator

import pytest
from helpers import Snapshots


@pytest.fixture
def snapshots() -> Iterator[Snapshots]:
    s = Snapshots()
    threading.Thread(target=s.server.serve_forever, daemon=True).start()
    yield s
    s.server.shutdown()
