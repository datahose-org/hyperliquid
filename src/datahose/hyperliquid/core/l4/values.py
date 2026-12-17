"""Numbers and texts of the L4 encoding: decimals, node times, sides (spec/l4.md section 7.1)."""

from __future__ import annotations

import struct
from typing import Any, Final

from datahose.hyperliquid.core.wire import M64, DecodeError

SIDE_B: Final[int] = 0
SIDE_A: Final[int] = 1
SIDES: Final = ("B", "A")

FMT_EXACT: Final[int] = 0xFF
DEC_MAX: Final[int] = 1 << 60
MAX_FRAC: Final[int] = 18
EXACT_MAX_LEN: Final[int] = 80
DEC_FMT_MAX: Final[int] = MAX_FRAC + 1
TS_FMT_MAX: Final[int] = 10
_NS: Final[int] = 1_000_000_000

# a decimal: (value, format) with format = fraction digits + 1 (0: no point), or
# (text, FMT_EXACT) for a size too large for a number
Dec = tuple[Any, int]
ZERO: Final[Dec] = (0, 0)
TPX_NONE: Final[Dec] = (0, 2)  # "0.0"


def _plain_decimal(s: str) -> tuple[str, str | None] | None:
    ip, dot, fp = s.partition(".")
    if not ip or (len(ip) > 1 and ip[0] == "0") or not ip.isascii() or not ip.isdigit():
        return None
    if dot:
        if not fp or len(fp) > MAX_FRAC or not fp.isascii() or not fp.isdigit():
            return None
        return ip, fp
    return ip, None


def dec_parse(s: str) -> Dec | None:
    """A decimal string as a number; None if it isn't a plain decimal or doesn't fit."""
    p = _plain_decimal(s)
    if p is None:
        return None
    ip, fp = p
    v = int(ip + (fp or ""))
    if v >= DEC_MAX:
        return None
    return (v, 0 if fp is None else len(fp) + 1)


def dec_parse_sz(s: str) -> Dec | None:
    """A size: a number if it fits, else its exact text (at most 80 characters)."""
    d = dec_parse(s)
    if d is not None:
        return d
    if len(s) > EXACT_MAX_LEN or _plain_decimal(s) is None:
        return None
    return (s, FMT_EXACT)


def dec_str(d: Dec) -> str:
    v, fmt = d
    if fmt == FMT_EXACT:
        return str(v)
    if fmt == 0:
        return str(v)
    scale = fmt - 1
    s = str(v).rjust(scale + 1, "0")
    return s[: len(s) - scale] + "." + s[len(s) - scale :]


def dec_key(d: Dec) -> int:
    """The value scaled to 18 fraction digits: equal prices share a key whatever their text."""
    v, fmt = d
    if fmt == FMT_EXACT:
        return (1 << 128) - 1
    return int(v) * int(10 ** (MAX_FRAC - min(max(fmt - 1, 0), MAX_FRAC)))


def dec_bytes(d: Dec) -> bytes:
    v, fmt = d
    if fmt == FMT_EXACT:
        return b"\0" * 8 + b"\xff" + str(v).encode()
    return struct.pack("<QB", v, fmt)


def dec_fmt(fmt: int) -> int:
    if fmt > DEC_FMT_MAX:
        raise DecodeError(f"decimal format {fmt} out of range")
    return fmt


def dec_add(base: int, delta: int, fmt: int) -> Dec:
    v = base + delta
    if not 0 <= v <= M64:
        raise DecodeError("decimal out of range")
    return (v, dec_fmt(fmt))


def ts_str(ns: int, fmt: int) -> str:
    """Node timestamp text ``2026-11-13T00:04:15.685485949``: ``fmt`` - 1 fraction digits."""
    secs, frac = divmod(ns, _NS)
    days, tod = divmod(secs, 86400)
    y, m, d = _civil_from_days(days)
    s = f"{y:04d}-{m:02d}-{d:02d}T{tod // 3600:02d}:{tod // 60 % 60:02d}:{tod % 60:02d}"
    if fmt > 0:
        s += "." + f"{frac:09d}"[: fmt - 1]
    return s


def _civil_from_days(z: int) -> tuple[int, int, int]:
    z += 719468
    era = z // 146097
    doe = z - era * 146097
    yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    d = doy - (153 * mp + 2) // 5 + 1
    m = mp + 3 if mp < 10 else mp - 9
    return yoe + era * 400 + (m <= 2), m, d


def hex_text(b: bytes) -> str:
    return "0x" + b.hex()
