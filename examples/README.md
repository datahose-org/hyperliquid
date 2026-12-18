# Examples

Choose how your code connects.

- [python/](python/): your code uses the `datahose-hyperliquid` package directly. You get every
  block as it arrives, and the books kept for you.
- [rust/](rust/): your code uses the native Rust crate. Set up the Cargo project in
  [Getting started](../docs/getting-started.md#rust).
- [proxy/](proxy/): your code talks to `datahose proxy` on your own machine, in Hyperliquid's
  own WebSocket format. Works from any language, without our package; code written for
  Hyperliquid only changes its address.

The direct Python examples are grouped by stream. `l2/` reads price levels, and
`l4/` follows individual orders and their owners.

| example | what it shows | only with L4 | live stream | replay |
|---|---|---|---|---|
| [python/l2/watch_market.py](python/l2/watch_market.py) | one market, a line per block: best prices, price levels, trades | | yes | yes |
| [python/l4/watch_orders.py](python/l4/watch_orders.py) | one market, a line per block: orders placed, removed and resized, orders at the best prices | individual orders | yes | yes |
| [python/l4/watch_owner.py](python/l4/watch_owner.py) | who is most active in one market; then one of them: their orders, order statuses and trades as they happen | who owns an order | yes | yes |
| [rust/watch_market.rs](rust/watch_market.rs) | BTC's best bid and ask after each L2 block | | yes | yes |
| [proxy/watch_l2book.py](proxy/watch_l2book.py) | one market's l2Book with a plain WebSocket library: 100 levels instead of Hyperliquid's 20 | | yes | yes |
| [proxy/watch_l4book.py](proxy/watch_l4book.py) | one market's l4Book: every order, with its owner, block by block | individual orders | yes | yes |
| [proxy/hyperliquid_sdk.py](proxy/hyperliquid_sdk.py) | Hyperliquid's own Python SDK, pointed at the proxy | | yes | yes |

Run the direct Python examples from the repository folder with the package installed.
Set `DATAHOSE_TOKEN` for live data.

```
export DATAHOSE_TOKEN='your-token'
python examples/python/l2/watch_market.py BTC
python examples/python/l4/watch_orders.py BTC
python examples/python/l4/watch_owner.py BTC        # who is most active
python examples/python/l4/watch_owner.py BTC top    # follow the most active
```

On a key for one connection, run one live example at a time: a second one takes over the
connection and the first stops with `AccessRefused` `superseded`. To run several at once,
start a cache process once for the key's stream and market, and give each example
`--source cache` ([the sources guide](../docs/sources.md#connect-live)):

```sh
datahose cache --streams l4 --coins BTC                         # an L4 key, in one terminal
python examples/python/l4/watch_orders.py BTC --source cache    # in others, as many as you like
python examples/python/l4/watch_owner.py BTC --source cache
```

With an L2 key, start `datahose cache --streams l2 --coins BTC` in one terminal and, while
it runs, `python examples/python/l2/watch_market.py BTC --source cache` in others.

For a token-free first run, use the L2 sample with `watch_market.py` or run
`cargo run -- sample` from the Rust example project.

```sh
python examples/python/l2/watch_market.py BTC --source sample --count 5
```

The direct Python examples also accept `--source replay:FILE` for archives from
`datahose record`. Use `--speed 0` to replay as fast as possible and `--count N` to
stop after N blocks.

```
python examples/python/l4/watch_orders.py BTC --source replay:archive --speed 10
```

The proxy examples read from `datahose proxy`; `watch_l2book.py` and `watch_l4book.py`
stop after `--count N` book messages. Use `--streams l4` when running `watch_l4book.py`.
To try the L2 proxy without a token, start it in one terminal and subscribe from another.

```sh
datahose proxy --source sample --streams l2 --loop
```

```sh
python examples/proxy/watch_l2book.py BTC --count 5
```

## Graphs in your browser

[python/graphs/](python/graphs/) draws what the streams make possible: order book
depth (L2), open positions by entry price and the largest profits and losses (L2
with PositionMap), where the most active traders have orders (L4), and positions
against the orders resting near them (L4 with PositionMap). One Python file per
graph, needing nothing beyond this package. See [Graph examples](../docs/graphs.md).

```sh
python examples/python/graphs/index.py BTC --source sample --loop
```
