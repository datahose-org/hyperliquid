"""Positions as a client delivers them (spec/posmap.md section 3): per market and per account.

:class:`MarketPositions` is a read-only view of the client's state of one market: it reads
that state on every access, so it is always current. Sizes and cost bases stay integers
(:attr:`Position.s8`, :attr:`Position.e`); the :class:`~decimal.Decimal` properties are for
display.
"""

from __future__ import annotations

import heapq
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal

from datahose.hyperliquid.core._native import NativePMView
from datahose.hyperliquid.core.posmap import COST_UNIT, SIZE_UNIT, Positions


@dataclass(frozen=True, slots=True)
class Position:
    """One account's position in one market. In a block's changes, ``s8`` = 0 means it closed."""

    market: str
    account: str  # 0x-prefixed address, lowercase
    s8: int  # signed size in units of 10⁻⁸ of the base asset: positive long, negative short
    e: int  # cost basis in units of 10⁻⁶ of the collateral; 0 with s8 ≠ 0: unknown

    @property
    def size(self) -> Decimal:
        """Signed size, as Hyperliquid's API shows it (``szi``)."""
        return Decimal(f"{self.s8}E-8")  # from text: exact, whatever the caller's decimal context (as Rust)

    @property
    def cost(self) -> Decimal | None:
        """Cost basis in the market's collateral (USDC for most markets); None if unknown."""
        return Decimal(f"{self.e}E-6") if self.e or not self.s8 else None

    @property
    def entry_px(self) -> Decimal | None:
        """Entry price, as Hyperliquid computes ``entryPx`` (its API rounds it for display); None
        if the cost basis is unknown or the position closed."""
        if not self.s8 or not self.e:
            return None
        return Decimal(self.e * SIZE_UNIT) / Decimal(abs(self.s8) * COST_UNIT)

    @property
    def closed(self) -> bool:
        return self.s8 == 0


def address(account: str) -> bytes | None:
    """The 20 bytes of a 0x address (any case), or None if it isn't one."""
    try:
        addr = bytes.fromhex(account.lower().removeprefix("0x"))
    except ValueError:
        return None
    return addr if len(addr) == 20 else None


class MarketPositions:
    """Every open position of one market."""

    __slots__ = ("_p", "market")

    def __init__(self, market: str, positions: Positions) -> None:
        self.market = market
        self._p = positions

    @property
    def _held(self) -> dict[bytes, tuple[int, int]]:
        return self._p.markets.get(self.market, {})  # a market that emptied is dropped, and new when it fills again

    def _position(self, addr: bytes) -> Position:
        s8, e = self._held[addr]
        return Position(self.market, "0x" + addr.hex(), s8, e)

    def get(self, account: str) -> Position | None:
        """The position of ``account`` (0x address, any case), or None."""
        addr = address(account)
        return None if addr is None or addr not in self._held else self._position(addr)

    def __iter__(self) -> Iterator[Position]:
        """Positions by account address."""
        for addr in sorted(self._held):
            yield self._position(addr)

    def largest(self, n: int = 0) -> list[Position]:
        """The n largest positions by absolute size (0 = all), largest first."""
        held = self._held

        def key(addr: bytes) -> tuple[int, bytes]:
            return -abs(held[addr][0]), addr

        addrs = heapq.nsmallest(n, held, key) if n else sorted(held, key=key)
        return [self._position(a) for a in addrs]

    def open_interest(self) -> tuple[int, int]:
        """Total long size and total short size (positive), in units of 10⁻⁸; equal on a
        consistent book."""
        longs = sum(s8 for s8, _ in self._held.values() if s8 > 0)
        shorts = -sum(s8 for s8, _ in self._held.values() if s8 < 0)
        return longs, shorts

    @property
    def checksum(self) -> int:
        """The market checksum of spec/posmap.md section 4, as the frames carry it."""
        return self._p.sums.get(self.market, 0)

    def __len__(self) -> int:
        return len(self._held)

    def __bool__(self) -> bool:
        return bool(self._held)


class _RustMarketPositions(MarketPositions):
    __slots__ = ("_view",)

    def __init__(self, view: NativePMView) -> None:
        self._view = view
        self.market = view.market()

    def get(self, account: str) -> Position | None:
        return self._view.get(account)

    def __iter__(self) -> Iterator[Position]:
        yield from self._view.positions()

    def largest(self, n: int = 0) -> list[Position]:
        return self._view.largest(n)

    def open_interest(self) -> tuple[int, int]:
        return self._view.open_interest()

    @property
    def checksum(self) -> int:
        return self._view.checksum()

    def __len__(self) -> int:
        return self._view.len()

    def __bool__(self) -> bool:
        return len(self) != 0
