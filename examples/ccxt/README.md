# CCXT: deeper books, every block, and the market's trade history

CCXT reaches Hyperliquid through two addresses for market data (HTTP and WebSocket) and
one for orders. Point the market data at `datahose proxy` on your machine and keep orders
on Hyperliquid: order books, best bid and ask, trades and the market's trade history then
come from the Datahose stream, everything else from Hyperliquid as before. No change to
CCXT itself.

**Who gains:** programs that read depth or flow: market makers, scanners that watch many
markets, arbitrage and flow bots, anything that needs more than 20 levels, every change of
the book, or the market's trades of the last minutes. A program that checks one price now
and then gains little.

Tested with CCXT 4.5.98 (Python), the latest release on 22 December 2026.

## Start

1. Start the proxy with the markets your program uses, keep it running:

   ```sh
   datahose proxy --coins BTC,ETH
   ```

   Without `--coins` it serves every market (a scanner, say).

2. Give CCXT the proxy's addresses for market data, Hyperliquid's for orders:

   ```python
   import ccxt.pro

   exchange = ccxt.pro.hyperliquid(
       {
           "urls": {
               "api": {
                   "public": "http://127.0.0.1:8765",  # HTTP market data: the proxy
                   "private": "https://api.hyperliquid.xyz",  # orders: Hyperliquid itself
                   "ws": {"public": "ws://127.0.0.1:8765/ws"},  # WebSocket market data: the proxy
               }
           }
       }
   )
   ```

   The `watch_` methods need CCXT's asynchronous class `ccxt.pro.hyperliquid`;
   `ccxt.hyperliquid` takes the same settings for the `fetch_` methods.

## The examples

| example | what it shows |
|---|---|
| [order_book.py](order_book.py) | one market's book as deep as you ask: over HTTP once, then over WebSocket at every block that changes it |
| [trades.py](trades.py) | the market's trades since the proxy started, as CCXT trades, then each trade as it comes |
| [scanner.py](scanner.py) | every market's book at 100 levels on one instance, ranked by how far it leans to one side within 1% of the mid price (or as far as both sides' levels reach) |

```sh
pip install ccxt
python examples/ccxt/order_book.py BTC/USDC:USDC --levels 1000
python examples/ccxt/trades.py BTC/USDC:USDC --minutes 5 --follow
python examples/ccxt/scanner.py --levels 100 --every 5      # proxy without --coins
```

## Depth: as many levels as you ask

Hyperliquid's `l2Book` has 20 levels per side, over HTTP and over WebSocket. The proxy
sends 100 per side over WebSocket by default and any number with `nLevels`; over HTTP 20,
or any number with `nLevels`.

```python
# WebSocket: CCXT puts params over its subscription, so nLevels reaches the proxy
book = await exchange.watch_order_book(
    "BTC/USDC:USDC",
    params={"subscription": {"type": "l2Book", "coin": "BTC", "nLevels": 1000}},
)
# HTTP: CCXT adds params to the request
book = await exchange.fetch_order_book("BTC/USDC:USDC", params={"nLevels": 1000})
```

`limit` (`watch_order_book(symbol, 50)`) does nothing here: CCXT neither sends it nor cuts its
book to it. Ask for the depth with `nLevels`, or take `book["bids"][:50]`. Give the
WebSocket subscription the market's name as Hyperliquid has it: a perpetual's base name
(`BTC`, `xyz:XYZ100`), a spot market's id (`@107`); `order_book.py` shows how to read it from
CCXT's market. CCXT keeps one subscription per symbol: on one instance, the first depth
asked for a market is the one it gets.

The WebSocket book comes at every block that changes it: Bitcoin about 11 times a second
(Evidence, below). Start the proxy with `--http-levels 100` to give `fetch_order_book` calls
without `nLevels` 100 levels too.

## Trade history: the market's trades, not just yours

CCXT's `fetch_trades` on Hyperliquid reads one account's fills (`userFills`, with your
wallet address), not the market's trades: without an address it refuses. The market's
trades come only from `watch_trades`, from the moment you subscribe.

Hyperliquid has a request for the market's trades, `recentTrades`, every participant's,
with both addresses: its answer has the last 10 (for Bitcoin, a few seconds). CCXT doesn't
call it, but its implicit API sends it, and the proxy answers it from the stream with every
trade it has seen since it started, up to 10,000 per market (`--trade-history`):

```python
market = exchange.market("BTC/USDC:USDC")
raw = await exchange.publicPostInfo({"type": "recentTrades", "coin": "BTC"})
trades = exchange.parse_trades(raw, market, since, limit)  # CCXT's trades, oldest first
```

- The history starts when the proxy does: start it early, keep it running.
- Until the proxy has seen 10 trades of a market, the request goes to Hyperliquid (its 10):
  you never get fewer than without the proxy.
- After a gap in the stream (the proxy reconnected and missed blocks) the trades in the gap
  are lost, so the history starts again rather than have a hole; also while the stream has
  stalled (no new block for 2 seconds) the request goes to Hyperliquid.
- Memory: about 300 bytes per trade, so up to 3 MB for a market once the proxy has seen
  10,000 of its trades; `--trade-history 1000` keeps less, `0` none.

## What goes where

| CCXT method | its request to Hyperliquid | through the proxy |
|---|---|---|
| `watch_order_book` | WebSocket `l2Book` | the stream: 100 levels (or `nLevels`), every block that changes the book |
| `fetch_order_book` | HTTP `l2Book` | the stream's newest block: 20 levels (or `nLevels`, or `--http-levels`) |
| `watch_bids_asks` | WebSocket `bbo` | the stream: every block that changes the best bid or ask |
| `watch_trades` | WebSocket `trades` | the stream: every trade, block by block |
| `publicPostInfo({"type": "recentTrades", …})` | HTTP `recentTrades` | the stream: every trade since the proxy started (Hyperliquid: the last 10) |
| `fetch_trades` | HTTP `userFills` (one account's) | passed on: as from Hyperliquid |
| `load_markets`, `fetch_ohlcv`, tickers, funding, account reads | HTTP `meta`, `candleSnapshot`, … | passed on: as from Hyperliquid |
| `watch_ticker(s)`, `watch_ohlcv`, account streams | WebSocket `allMids`, `candle`, … | passed on: as from Hyperliquid |
| `create_order`, `cancel_order`, … | HTTP `/exchange` (signed) | never: straight to Hyperliquid |
| `create_order_ws` and the other `_ws` order methods | WebSocket `post` action | refused: use the HTTP methods, or a second instance with Hyperliquid's addresses |

What the proxy answers itself doesn't count against Hyperliquid's request limits, however
often the program asks.

## Many markets on one instance

Hyperliquid allows each IP address 10 WebSocket connections and 1000 subscriptions, and
weighs its HTTP requests (an `l2Book` 2 of 1200 a minute). The proxy answers the markets it
serves itself: a scanner like [scanner.py](scanner.py) watches every perpetual market's book
at 100 levels over one connection to the proxy, and none of those subscriptions reaches
Hyperliquid (only `load_markets` does, once).

## Evidence

Measured on 22 December 2026, CCXT 4.5.98, the proxy (Rust) on a workstation in New
Zealand, live stream:

- **Depth** (`watch_order_book` on Bitcoin, 20 updates each): default 100/100 levels;
  `nLevels` 100, 1000, 5000: 100/100, 1000/1000, 5000/5000. `fetch_order_book`: 20 by
  default; `nLevels` 50, 1000, 5000: exactly that many. A `fetch_order_book` of 1000 levels
  took 7 ms with CCXT's rate limiter off (`"enableRateLimit": False`), about 130 ms apart
  with it on: CCXT paces its calls as if they went to Hyperliquid. Leave it on unless every
  HTTP request your program sends is one the proxy answers: the others (markets, candles,
  account reads) still go to Hyperliquid and count against its limit.
- **Trade history** ([check_trades.py](check_trades.py), 10 minutes, Bitcoin and Ether):
  over the 607 seconds both covered, the proxy's `recentTrades` held every trade CCXT's
  `watch_trades` got straight from Hyperliquid (Bitcoin 2249, Ether 716), none missing and
  none extra, newest first, and every one of Hyperliquid's own last 10 up to the proxy's
  newest trade.
- **Many markets** ([scanner.py](scanner.py)'s watch loop, two minutes; CPU from
  `/proc`): every active perpetual market CCXT lists (375, HIP-3
  markets included) at 100 levels per side on one instance, against a proxy serving every
  market (1480): all 375 books updating, about 980 updates a second in all, Bitcoin 10.8 and
  Ether 10.2 a second, the median market 1.7. CPU (one core = 100%): CCXT 46%, the proxy 55%
  (7% before the scanner connected); the proxy's memory 77 MB.

## Version changes

The proxy serves a request only when it recognises it exactly: no field but those it knows
(`type`, `coin`, and an `l2Book`'s options), each value in range. If a later CCXT version
asks differently, the request goes to
Hyperliquid and the proxy logs why, once (`-v` adds a line a minute with what it answered
and what it passed on): at worst no gain, never a wrong book or wrong trades.

## Limitations

- Keep the proxy running while your program runs: its market data goes through it.
- Start the proxy with every market you watch. On the WebSocket, CCXT treats an error from
  the proxy (a market it doesn't serve) as the answer to every request waiting on that
  connection: those raise once, the subscriptions keep working, and the next call goes on.
- No WebSocket orders on that instance (above).
- The trade history covers the time the proxy has run, at most `--trade-history` trades per
  market.
- `fetch_trades` stays one account's fills: call `recentTrades` as above for the market's.

How the proxy's books compare with Hyperliquid's own API, measured on your machine:
[compare_api.py](../python/l2/compare_api.py). The setup in short:
[CCXT on datahose.org](https://datahose.org/docs/ccxt/). Keys:
[limited free beta until 20 January 2027](https://datahose.org/beta).
