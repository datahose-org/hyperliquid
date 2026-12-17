"""Events sent as JSON text: parsed, checked and reduced (spec/l4.md sections 7.1 and 7.11)."""

from __future__ import annotations

import json
import re
from typing import Any, Final

from datahose.hyperliquid.core.l4.book import Attrs
from datahose.hyperliquid.core.l4.values import SIDE_A, SIDE_B, Dec, dec_parse, dec_parse_sz
from datahose.hyperliquid.core.wire import M64, DecodeError

_WS = re.compile(r"[ \t\n\r]*")
_JSON = json.JSONDecoder()


def json_value(raw: str | bytes) -> Any:
    """A JSON text from the frame, parsed: one that isn't JSON can't be decoded."""
    try:
        return json.loads(raw)
    except ValueError:
        raise DecodeError("text that isn't JSON") from None


def json_text(t: str) -> str:
    """A raw JSON text for a table (section 7.1), checked."""
    json_value(t)
    return t


def _parse_hex(s: Any, n: int) -> bytes | None:
    if not isinstance(s, str) or len(s) != 2 + 2 * n or not s.startswith("0x") or any(c not in "0123456789abcdef" for c in s[2:]):
        return None
    return bytes.fromhex(s[2:])


def _members(s: str, i: int) -> dict[str, tuple[int, int]] | None:
    """Key -> (start, end) of each value of the JSON object at ``s[i]``; None on a duplicate key."""
    out: dict[str, tuple[int, int]] = {}
    i = _WS.match(s, i + 1).end()  # type: ignore[union-attr]
    if s[i] == "}":
        return out
    while True:
        if s[i] != '"':
            raise ValueError("expected a key")
        key, i = _JSON.raw_decode(s, i)
        i = _WS.match(s, i).end()  # type: ignore[union-attr]
        if s[i] != ":":
            raise ValueError("expected :")
        i = _WS.match(s, i + 1).end()  # type: ignore[union-attr]
        _, j = _JSON.raw_decode(s, i)
        if key in out:
            return None
        out[key] = (i, j)
        i = _WS.match(s, j).end()  # type: ignore[union-attr]
        if s[i] == ",":
            i = _WS.match(s, i + 1).end()  # type: ignore[union-attr]
        elif s[i] == "}":
            return out
        else:
            raise ValueError("expected , or }")


_ORDER_KEYS: Final = (
    "side",
    "limitPx",
    "sz",
    "oid",
    "timestamp",
    "triggerCondition",
    "isTrigger",
    "triggerPx",
    "isPositionTpsl",
    "reduceOnly",
    "orderType",
    "origSz",
    "tif",
)


def raw_status_fields(raw: str) -> tuple[int, bytes, str, int, Dec, Dec, Attrs] | None:
    """What an order status sent as JSON text changes in the state, None if it changes
    nothing (a field missing, of the wrong type, or a value that isn't exact)."""
    try:
        ev = _members(raw, _WS.match(raw, 0).end())  # type: ignore[union-attr]
        if ev is None or any(k not in ev for k in ("user", "status", "order")):
            return None

        def sub(m: dict[str, tuple[int, int]], k: str) -> str:
            return raw[m[k][0] : m[k][1]]

        if raw[ev["order"][0]] != "{":
            return None
        o = _members(raw, ev["order"][0])
        if o is None or any(k not in o for k in _ORDER_KEYS):
            return None
        val = {k: json.loads(sub(o, k)) for k in _ORDER_KEYS}
        user = json.loads(sub(ev, "user"))
        cloid_raw = json.loads(sub(o, "cloid")) if "cloid" in o else None
    except (ValueError, IndexError):
        return None
    # strings are taken as they stand in the text: one with an escape sequence doesn't count
    strs = [("user", sub(ev, "user"))] + [(k, sub(o, k)) for k in ("side", "limitPx", "sz", "triggerPx", "origSz")]
    if "cloid" in o and cloid_raw is not None:
        strs.append(("cloid", sub(o, "cloid")))
    if any(not t.startswith('"') or "\\" in t for _, t in strs):
        return None
    oid, ts = sub(o, "oid"), sub(o, "timestamp")
    if not _is_int(oid, 0, M64) or not _is_int(ts, -(1 << 63), (1 << 63) - 1):
        return None
    if any(not isinstance(val[k], bool) for k in ("isTrigger", "isPositionTpsl", "reduceOnly")):
        return None
    side = {"A": SIDE_A, "B": SIDE_B}.get(val["side"])
    addr = _parse_hex(user, 20)
    limit_px, sz, orig_sz, tpx = (
        dec_parse(val["limitPx"]),
        dec_parse_sz(val["sz"]),
        dec_parse_sz(val["origSz"]),
        dec_parse(val["triggerPx"]),
    )
    cloid = None
    if cloid_raw is not None:
        cb = _parse_hex(cloid_raw, 16)
        if cb is None:
            return None
        cloid = int.from_bytes(cb, "big")
    if side is None or addr is None or limit_px is None or sz is None or orig_sz is None or tpx is None:
        return None
    a = Attrs(
        int(ts),
        orig_sz,
        sub(o, "triggerCondition"),
        val["isTrigger"],
        tpx,
        val["isPositionTpsl"],
        val["reduceOnly"],
        sub(o, "orderType"),
        cloid=cloid,
        tif=sub(o, "tif"),
    )
    return int(oid), addr, sub(ev, "status"), side, limit_px, sz, a


def _is_int(t: str, lo: int, hi: int) -> bool:
    return re.fullmatch(r"-?(0|[1-9][0-9]*)", t) is not None and lo <= int(t) <= hi


def reduced_status(raw: str | bytes) -> Any:
    """An order status sent as JSON text, as decoded content: without ``hash``, ``builder``
    and the order's ``children``."""
    ev = json_value(raw)
    if isinstance(ev, dict):
        ev.pop("hash", None)
        ev.pop("builder", None)
        if isinstance(ev.get("order"), dict):
            ev["order"].pop("children", None)
    return ev


def line_events(line: bytes) -> list[dict[str, Any]]:
    try:
        events: list[dict[str, Any]] = json.loads(line)["events"]
        return events
    except (ValueError, KeyError, TypeError):
        raise DecodeError("unreadable raw line") from None
