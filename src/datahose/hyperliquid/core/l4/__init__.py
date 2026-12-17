"""L4 wire format, as a client receives it (spec/l4.md section 7).

Server → client: one binary WebSocket message per block, a JSON header line and the encoded
block::

    {"type":"l4","v":6,"block":N,"time":"...","sent":<ms>}\\n<encoded block>

and ``snapshot_ref`` text messages whose ``url`` points to a keyframe document. Every frame
changes the decoder state the next one is decoded with, so frames must be decoded in order,
starting after a keyframe (:meth:`Keyframe.decoder`).

Decoded events are the content of spec/l4.md section 4, in the shape of the node's own events:
book diffs ``{"user","oid","coin","side","px","raw_book_diff"}``, order statuses
``{"time","user","status","order":{..}}`` (the node's ``hash``, ``builder`` and the order's
``children`` left out), trades as in L2.

The parts: :mod:`.header` (header lines), :mod:`.frame` (the decoder), :mod:`.keyframe`
(keyframe documents), :mod:`.book` (a market's state), :mod:`.text` (events sent as JSON text),
:mod:`.values` (decimals, times); what L4 shares with PositionMap is in :mod:`..wire`.
"""

from datahose.hyperliquid.core.l4.book import Attrs, CoinState, Trigger, default_attrs, order_fields, order_hash
from datahose.hyperliquid.core.l4.frame import Decoded, Decoder
from datahose.hyperliquid.core.l4.header import (
    READS,
    TYPE_KEYFRAME,
    TYPE_L4,
    VERSION,
    frame_header,
    frame_header_of,
    keyframe_header,
    keyframe_ranges,
)
from datahose.hyperliquid.core.l4.keyframe import Keyframe, keyframe_parts
from datahose.hyperliquid.core.l4.text import raw_status_fields
from datahose.hyperliquid.core.l4.values import FMT_EXACT, SIDE_A, SIDE_B, Dec, dec_key, dec_parse, dec_parse_sz, dec_str
from datahose.hyperliquid.core.wire import ChecksumMismatch, DecodeError, FrameHeader, UnknownVersion

__all__ = [
    "FMT_EXACT",
    "READS",
    "SIDE_A",
    "SIDE_B",
    "TYPE_KEYFRAME",
    "TYPE_L4",
    "VERSION",
    "Attrs",
    "ChecksumMismatch",
    "CoinState",
    "Dec",
    "DecodeError",
    "Decoded",
    "Decoder",
    "FrameHeader",
    "Keyframe",
    "Trigger",
    "UnknownVersion",
    "dec_key",
    "dec_parse",
    "dec_parse_sz",
    "dec_str",
    "default_attrs",
    "frame_header",
    "frame_header_of",
    "keyframe_header",
    "keyframe_parts",
    "keyframe_ranges",
    "order_fields",
    "order_hash",
    "raw_status_fields",
]
