# Freqtrade: WebSocket order books with 100 levels

Freqtrade reads Hyperliquid's order book for entry and exit prices, depth checks and
strategies (`dp.orderbook`). On Hyperliquid it reads 20 levels over HTTP: Freqtrade turned
its WebSocket books off for Hyperliquid only, because Hyperliquid's own WebSocket book
often doesn't change for a while on a quiet market, and Freqtrade takes a book without
news for 5 seconds for a stuck one.

With `datahose proxy` and two settings Freqtrade already has, it reads the proxy's book
over WebSocket instead: 100 levels per side, from the stream's newest block. No change to
Freqtrade itself.

**Who gains:** strategies that read the book every loop on many pairs, use its depth
(`check_depth_of_market`, `dp.orderbook(pair, 100)`), or need more than 20 levels. A
strategy that prices from the ticker, or reads the best price only once a minute, gains
little.

Tested with Freqtrade 2026.11 (CCXT 4.5.98), in dry-run mode.

## Start

1. Start the proxy with the markets of your pair list, keep it running:

   ```sh
   datahose proxy --coins BTC,ETH --http-levels 100 --repeat 1
   ```

   - `--repeat 1`: a book that hasn't changed is sent again after a second, as long as new
     blocks come, so Freqtrade keeps using it on quiet markets. When the stream stops, the
     repeats stop too, and Freqtrade falls back to HTTP after 5 seconds, as it should.
   - `--http-levels 100`: Freqtrade's HTTP reads (its fallback) get 100 levels instead
     of 20 when the proxy answers them from its own books.

2. Add [datahose.json](datahose.json) to your configuration, as a second `-c` (here from
   the repository folder; give its path from wherever you run Freqtrade). Start in dry-run
   mode, which simulates orders: `--dry-run` enforces it whatever your configuration says,
   and `--db-url` keeps its simulated trades out of a live bot's database.

   ```sh
   freqtrade trade -c config.json -c examples/freqtrade/datahose.json --dry-run --db-url sqlite:///dryrun-datahose.sqlite -v
   ```

   Your own `config.json` stays as it is (`"name": "hyperliquid"`, your keys, pairs and
   pricing). Freqtrade merges the two. If its exchange section sets `enable_ws` to `false`,
   or to `{"orderbook": false, …}`, remove that or set `orderbook` to `true`: it turns
   WebSocket books off whatever `datahose.json` says.

3. Look for Freqtrade's own lines (`-v` shows them):

   ```
   Overriding exchange._ft_has with config params, result: {... 'ws_orderbook_depth': 100, ... 'ws_enabled': {'ohlcv': True, 'orderbook': True} ...}
   Using websocket orderbook for BTC/USDC:USDC
   ```

   No "Using websocket orderbook" lines: check `enable_ws` (step 2) and that the proxy
   serves the pair's market.

## What datahose.json sets

| Key | What it does |
|---|---|
| `ccxt_config.urls.api.public` | Freqtrade's information requests over HTTP go to the proxy: order books are answered there; everything else (markets, candles, and account reads such as balance and positions, which are information requests too) it passes on to Hyperliquid unchanged. |
| `ccxt_config.urls.api.private` | Signed requests (orders, cancels, leverage) go straight to Hyperliquid, never through the proxy. |
| `ccxt_config.urls.api.ws.public` | Freqtrade's WebSocket (books, candles) goes to the proxy. |
| `_ft_has_params.ws_enabled` | Turns WebSocket books on for Hyperliquid (Freqtrade's default there: candles only); candles stay on. |
| `_ft_has_params.ws_orderbook_depth` | The WebSocket book's depth Freqtrade expects: the proxy sends 100 levels. |
| `_ft_has_params.l2_limit_range` | The depths Freqtrade may ask for: up to 100 (Hyperliquid's default here: 20). |

`_ft_has_params` changes Freqtrade's internal settings for an exchange. Freqtrade warns
about it: "Using `_ft_has_params` overrides may lead to unexpected behavior, and may even
break your bot. We will not be able to provide support for issues caused by custom settings
in `_ft_has_params`." So **problems with this setup come to us, not to Freqtrade**:
[open an issue](https://github.com/datahose-org/hyperliquid/issues).

## Why it is safe

Freqtrade checks every WebSocket book before it uses it, and reads over HTTP instead when

- no update came within 5 seconds (`orderbook_max_age`): the Datahose stream stopped or
  fell behind. HTTP reads go to the proxy, which passes them on to Hyperliquid while its
  stream has stalled, so the bot gets Hyperliquid's own book (20 levels);
- the book has fewer levels than asked: a market whose whole book is smaller than 100
  levels per side, read with 100. With `--http-levels 100` that HTTP read gets the whole book
  when the proxy answers it from its own books; while its stream has stalled (no new block
  for 2 seconds, sooner than Freqtrade's 5) it is Hyperliquid's 20 levels.

This covers the stream, not the proxy itself: Freqtrade reads all its market data through
the proxy, so if the proxy stops, so does its market data (see Limitations).

The proxy serves a request only when it recognises it exactly. If a later Freqtrade or CCXT
version asks differently, the request goes to Hyperliquid and the proxy logs why: at worst
no gain, never a wrong book.

## Example strategy

[BookDepthExample.py](BookDepthExample.py) reads 100 levels per side and weighs the bids
and asks within 0.5% of the mid price. It is an example of reading depth, not a strategy
to trade.

```sh
freqtrade trade -c config.json -c examples/freqtrade/datahose.json --strategy BookDepthExample --strategy-path examples/freqtrade --dry-run --db-url sqlite:///dryrun-datahose.sqlite -v
```

Its log line per pair and candle shows the levels it got and whether they cover the band:

```
BTC/USDC:USDC: 100/100 levels, band cut short, bids 635.4, asks 527.7
ETH/USDC:USDC: 100/100 levels, band whole, bids 1.832e+04, asks 1.856e+04
```

The band counts as whole only when the levels reach past it on both sides: a market whose
whole book lies within 0.5% of its mid price shows "cut short" too (the strategy can't tell
a whole book from a cut one).

## Limitations

- Keep the proxy running while Freqtrade runs: all its market data goes through it. If the
  proxy stops, Freqtrade's reads fail until it is back.
- Order books exist only while the bot runs (dry-run or live), not in backtests.
- Start the proxy with every market of your pair list. A pair it doesn't serve still works,
  over Hyperliquid.
- `process_throttle_secs` (under `internals`) is a whole number of seconds: Freqtrade's loop,
  and with it its book reads for pricing, comes at most once a second.
- Orderflow (`use_public_trades`) stays off for Hyperliquid in Freqtrade.

How the proxy's books compare with Hyperliquid's own API, measured on your machine:
[compare_api.py](../python/l2/compare_api.py). The setup in short, with what goes where:
[Freqtrade on datahose.org](https://datahose.org/docs/freqtrade/). Keys:
[limited free beta until 20 January 2027](https://datahose.org/beta).
