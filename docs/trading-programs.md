# Trading programs through the proxy

`datahose proxy` speaks Hyperliquid's own API on your machine, so trading programs
built for Hyperliquid can use Datahose data by changing their addresses. Their orders
keep going to Hyperliquid directly.

![The proxy on your machine answers order books, best bid and ask and trades from the Datahose stream; other public requests pass through to Hyperliquid unchanged; orders go to Hyperliquid directly](img/proxy.svg)

Each tested program has a page on datahose.org with an easy start, a diagram and a
table of what goes through the proxy and what goes to Hyperliquid, and what the program
gains:

| Program | What it gains |
|---|---|
| [Freqtrade](https://datahose.org/docs/freqtrade/) | book reads for entry and exit prices answered on your machine from the latest block, as often as it asks, none counted against Hyperliquid's request limit; with [two settings](../examples/freqtrade/), WebSocket order books with 100 levels instead of 20 over HTTP |
| [CCXT](https://datahose.org/docs/ccxt/) | order books with 100 levels (or as many as it asks) updated every block, best bid and ask, trades; the market's trade history since the proxy started instead of Hyperliquid's last 10; [examples and evidence](../examples/ccxt/) |
| [Hyperliquid Python SDK](https://datahose.org/docs/hyperliquid-sdk/) | deeper order books every block, with one address changed |

Only tested programs are listed. For the proxy itself, see
[Recording, proxy and cache](tools.md#serve-a-local-proxy) and the
[proxy specification](../spec/proxy.md).
