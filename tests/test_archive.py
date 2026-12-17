"""Archive files (spec/archive.md) against spec/vectors/archive/."""

from __future__ import annotations

import hashlib
import io
import json

import pytest
from helpers import L4_DOC, VECTORS

from datahose.hyperliquid.core.archive import (
    K_BINARY,
    K_CONNECTED,
    K_DOCUMENT,
    K_FAILED,
    K_FILE_DOCUMENT,
    K_TEXT,
    ArchiveError,
    ArchiveWriter,
    Header,
    file_name,
    read_archive,
)
from datahose.hyperliquid.core.l4 import Keyframe
from datahose.hyperliquid.core.l4state import L4Block, L4StreamState

VECTOR = json.loads((VECTORS / "archive" / "l4.json").read_text())
FILE = (VECTORS / "archive" / "l4.dharc.zst").read_bytes()


class Kept(io.BytesIO):
    def close(self) -> None:  # keep the bytes readable after the writer closes
        pass


def test_vector_records() -> None:
    head, records = read_archive(io.BytesIO(FILE))
    assert head == Header("l4", None)
    got = [
        {"kind": r.kind, "received": r.received_ns, "length": len(r.data), "sha256": hashlib.sha256(r.data).hexdigest()} for r in records
    ]
    assert got == VECTOR["records"]


def test_vector_as_recorded() -> None:
    """What a recorder writes (tools/l4_vectors.py builds it so): records in the order they
    arrived, and every message received a little after our server sent it."""
    records = list(read_archive(io.BytesIO(FILE))[1])
    assert [r.received_ns for r in records] == sorted(r.received_ns for r in records)
    for r in records:
        if r.kind in (K_TEXT, K_BINARY):
            sent = json.loads(r.data.partition(b"\n")[0])["sent"] / 1000
            assert 0 < r.received - sent < 1


def test_vector_has_a_failed_fetch() -> None:
    kinds = [r["kind"] for r in VECTOR["records"]]
    assert kinds.count(K_FAILED) == 1 and kinds.index(K_FAILED) < kinds.index(K_DOCUMENT)


def test_vector_plays_back() -> None:
    """Section 4, by hand: what the replay source does."""
    s = L4StreamState()
    blocks: list[int] = []
    for r in read_archive(io.BytesIO(FILE))[1]:
        if r.kind == K_CONNECTED:
            s.connected()
        elif r.kind in (K_TEXT, K_BINARY):
            if isinstance(got := s.feed(r.message(), r.received), L4Block):
                blocks.append(got.block)
        elif r.kind == K_DOCUMENT and (ref := s.take(r.reference)) is not None:
            blocks += [b.block for b in s.keyframe(ref, Keyframe.from_document(r.document), r.received)]
    assert blocks == VECTOR["blocks"] and s.errors == s.gaps == s.mismatches == 0


def test_write_read() -> None:
    out = Kept()
    w = ArchiveWriter(out, "l2", ["BTC", "#1"], 1700000000.25)
    w.connected(1700000000.5)
    w.message('{"type":"l2"}', 1700000001.0)
    w.flush()  # a file being written is readable up to the last flush
    head, records = read_archive(io.BytesIO(out.getvalue()))
    assert head == Header("l2", ("BTC", "#1")) and [r.kind for r in records] == [K_CONNECTED, K_TEXT]
    w.message(b"\x00\x01", 1700000001.5)
    w.document(1220034960, L4_DOC, 1700000002.0)
    w.failed(1220034990, 1700000003.0)
    w.file_document(1220034960, L4_DOC, 1700000004.0)
    w.close()
    every = list(read_archive(io.BytesIO(out.getvalue()))[1])
    assert [(r.kind, r.received, r.message()) for r in every[1:3]] == [
        (K_TEXT, 1700000001.0, '{"type":"l2"}'),
        (K_BINARY, 1700000001.5, b"\x00\x01"),
    ]
    assert (every[3].kind, every[3].reference, every[3].document) == (K_DOCUMENT, 1220034960, L4_DOC)
    assert (every[4].kind, every[4].reference) == (K_FAILED, 1220034990)
    assert (every[5].kind, every[5].reference, every[5].document) == (K_FILE_DOCUMENT, 1220034960, L4_DOC)


def test_damaged_files() -> None:
    with pytest.raises(ArchiveError, match="not an archive"):
        read_archive(io.BytesIO(b"plain text"))
    out = Kept()
    w = ArchiveWriter(out, "l4", None, 1.0)
    w.flush()
    w.message(bytes(range(256)) * 4, 2.0)
    w.close()
    _, records = read_archive(io.BytesIO(out.getvalue()[:-20]))  # cut off after a flush: what came before is good
    with pytest.raises(ArchiveError):
        list(records)
    future = Kept()
    ArchiveWriter(future, "l4", None, 1.0).close()
    doc = future.getvalue()
    with pytest.raises(ArchiveError):
        read_archive(io.BytesIO(doc[:4]))


def test_file_name() -> None:
    assert file_name("l4", 1764565200.0 + 59) == "l4-2025-12-01T05.dharc.zst"
