"""Reads 100 price levels per side of the order book, through the Datahose proxy.

An example of reading depth, not a strategy to trade: it enters long when the bids within
0.5% of the mid price outweigh the asks there by 2 to 1, and only when the levels it got cover
that band (the log says "whole" or "cut short"). Hyperliquid's own 20 levels cover far less
than 100 do; on the busiest markets even 100 may not reach 0.5%.

    datahose proxy --coins BTC,ETH --http-levels 100 --repeat 1
    freqtrade trade -c config.json -c examples/freqtrade/datahose.json \
        --strategy BookDepthExample --strategy-path examples/freqtrade --dry-run \
        --db-url sqlite:///dryrun-datahose.sqlite -v

Order books only exist while the bot runs (dry-run or live), not in backtests: there the
strategy never enters.
"""

from __future__ import annotations

import logging
from typing import Any, ClassVar

from freqtrade.strategy import IStrategy
from pandas import DataFrame

logger = logging.getLogger(__name__)

LEVELS = 100  # per side: as many as datahose.json's ws_orderbook_depth
BAND = 0.005  # the part of the book weighed: within 0.5% of the mid price
RATIO = 2.0  # bids over asks in the band to enter


def weigh(bids: list[list[float]], asks: list[list[float]]) -> tuple[bool, float, float]:
    """Whether the levels reach past the band on both sides, and the bid and ask sizes in it.
    A book with fewer levels than asked isn't taken for the whole book: while the Datahose
    stream has stalled, the book is Hyperliquid's own 20 levels."""
    mid = (bids[0][0] + asks[0][0]) / 2
    low, high = mid * (1 - BAND), mid * (1 + BAND)
    bid_size = sum(size for price, size in bids if price >= low)
    ask_size = sum(size for price, size in asks if price <= high)
    return bids[-1][0] < low and asks[-1][0] > high, bid_size, ask_size


class BookDepthExample(IStrategy):  # type: ignore[misc]  # Freqtrade has no type information
    timeframe = "1m"
    minimal_roi: ClassVar[dict[str, float]] = {"0": 0.01}
    stoploss = -0.02
    process_only_new_candles = True

    def populate_indicators(self, dataframe: DataFrame, metadata: dict[str, Any]) -> DataFrame:
        return dataframe

    def populate_entry_trend(self, dataframe: DataFrame, metadata: dict[str, Any]) -> DataFrame:
        dataframe["enter_long"] = 0
        if self.dp.runmode.value not in ("dry_run", "live") or dataframe.empty:
            return dataframe
        book = self.dp.orderbook(metadata["pair"], LEVELS)
        bids, asks = book["bids"], book["asks"]
        if not bids or not asks:
            return dataframe
        whole, bid_size, ask_size = weigh(bids, asks)
        logger.info(
            "%s: %d/%d levels, band %s, bids %.4g, asks %.4g",
            metadata["pair"],
            len(bids),
            len(asks),
            "whole" if whole else "cut short",
            bid_size,
            ask_size,
        )
        if whole and ask_size > 0 and bid_size / ask_size >= RATIO:
            dataframe.loc[dataframe.index[-1], "enter_long"] = 1
        return dataframe

    def populate_exit_trend(self, dataframe: DataFrame, metadata: dict[str, Any]) -> DataFrame:
        dataframe["exit_long"] = 0
        return dataframe
