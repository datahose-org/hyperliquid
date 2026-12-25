# Recording, proxy and cache

The `datahose` commands below come in two versions with the same commands, flags
and output: a Rust program, the faster one, and the Python command, which runs
wherever Python does (it needs `--coins` to proxy the live L4 stream: every market is
more than pure Python decodes in real time). Get the Rust program in one of three ways:

- with the Python package: `python -m pip install "datahose-hyperliquid[fast]"`,
  and the `datahose` command runs it ([unless told otherwise](../spec/api.md#9-the-rust-backend))
- on its own, without Python: download it for your platform from the
  [release page](https://github.com/datahose-org/hyperliquid/releases)
- built from source: `cargo install datahose-hyperliquid-cli`

`datahose --version` ends in `(Rust)` when the Rust program runs. Rust programs can
read the resulting archives and connect to a cache. A program in any language can
use the proxy with Hyperliquid-compatible WebSocket subscriptions.

## Record and play an archive

Record a sample into hourly archive files and replay it without a token.

```sh
datahose record --source sample --streams l2 --speed 0 --out archive
datahose check --source replay:archive --streams l2 --speed 0
```

The check counts fewer blocks than the recorder, one fewer for the sample: it counts the
blocks after a snapshot, not the snapshots themselves; the first loads the books (the
"loaded … block" line).

To record 15 minutes of live L4 data, set `DATAHOSE_TOKEN` and run:

```sh
datahose record --streams l4 --coins BTC,ETH --minutes 15 --out archive
```

The recorder writes messages as received. When recording a cache or re-recording
an archive, a market filter limits what the new archive's readers keep, but the
stored messages still carry the markets they came with. To make a smaller file,
filter the live source with `--coins` so Datahose sends fewer markets.

In Python, use `with Recorder(source, Path("archive")):` around the code that
iterates over the source. From a Rust application, use the CLI to create the
archive, then read it with `open_replay` or `open_source`. See
[Live streams and replay](sources.md#replay-a-recording).

## Serve a local proxy

![The proxy on your machine answers order books, best bid and ask and trades from the Datahose stream; other public requests pass through to Hyperliquid unchanged; orders go to Hyperliquid directly](img/proxy.svg)

Run the proxy against a sample to try it without a token.

```sh
datahose proxy --source sample --streams l2 --loop
```

Point a WebSocket client at `ws://127.0.0.1:8765/ws`. For a Hyperliquid SDK that
accepts a base URL, use `http://127.0.0.1:8765`. Try the
[proxy examples](../examples/README.md) from a checkout.

The proxy sends `l2Book` when the levels it shows change, 100 per side by default.
Request a different depth with `nLevels`. A quiet market's book can go unchanged for
seconds or minutes; some programs (Freqtrade) then take it for a stuck one. With
`--repeat 1` the proxy sends an unchanged `l2Book` or `bbo` again after a second, as
long as new blocks come; when the stream stops, the repeats stop too. Start the proxy with `--streams l4`
to offer `l4Book` too. Its first message for a busy market can be several
megabytes. Set your WebSocket client's message size limit accordingly
(`max_size=None` with Python's `websockets` disables the limit).

Programs that read the order book over HTTP (`POST /info` with `"type": "l2Book"`, as
CCXT's `fetch_order_book` and Freqtrade do) get it from the proxy too, for the markets
it serves: the book of the latest block, 20 levels per side as from Hyperliquid, or
more with `nLevels`. Freqtrade, and CCXT's `fetch_order_book` unless you pass
`params={"nLevels": …}`, don't send `nLevels`: start the proxy with `--http-levels 100`
to give them 100 levels. These answers don't count against Hyperliquid's request limit, however
often the program asks. The proxy starts serving once its first books are loaded; while it
waits for the next snapshot after a gap later on, or while the stream has stalled (no new block for
2 seconds, or blocks arriving late while it reconnects), such a request goes to Hyperliquid and gets
its current book, also during a replay of older data.

An outcome market (`#14920`) has two sides, each a market of its own (`#14921` is the other
side). Hyperliquid's `l2Book` of one side also shows the other side's orders, mirrored (a bid at
0.98 on `#14921` is an ask at 0.02 on `#14920`), and so does the proxy's: name one side in
`--coins` and it reads both (one market on a key) and serves both. It serves outcome markets from
Datahose's live stream only: a cache process, another `--url` or a recording doesn't say whether
it holds both sides. Its `bbo` shows the side's own
orders only, as Hyperliquid's does. Its trades are the stream's: Hyperliquid's list the other
side's trades too, mirrored.

`POST /info` with `"type": "recentTrades"` gets the market's trades from the proxy too:
every trade it has seen since it started, newest first, up to 10,000 per market
(`--trade-history`; about 300 bytes each in memory), where Hyperliquid answers with the last
10. Until the proxy has seen 10 trades of a market, after a gap in the stream (the trades in
the gap are lost, so it starts again), and while the stream has stalled, the request goes to
Hyperliquid. CCXT's `fetch_trades` reads one account's fills, not the market's trades;
call `exchange.publicPostInfo({"type": "recentTrades", "coin": "BTC"})` to get them.
[Trading programs](trading-programs.md) links to the setup for Freqtrade, CCXT and
Hyperliquid's Python SDK on datahose.org; [the proxy](https://datahose.org/docs/proxy/) there says in short what
it serves and what it passes on.

The proxy serves L2 or L4, live or from replay. It passes through supported public
info requests and subscriptions such as `allMids`, and any order book request it doesn't
recognise exactly (a field it doesn't know, an option out of range): Hyperliquid answers
those, and the proxy logs why once. With `-v` it logs every minute how many HTTP `l2Book` and `recentTrades` requests and
`l2Book`, `bbo` and `trades` subscriptions it answered itself and how many it passed on. Those answers come from Hyperliquid
now, also while the proxy plays back a recording: an HTTP `l2Book` for a market the
proxy doesn't serve, or with an option out of range, gets Hyperliquid's live book.
Send trading requests directly to Hyperliquid. For encrypted access from other machines, set `--listen`,
`--tls-cert` and `--tls-key`. TLS encrypts the connection but doesn't limit who
connects: anyone who reaches the port can use the proxy, so open it only behind
a firewall or VPN. The `--insecure-plain` flag serves unencrypted
connections and logs a warning at startup. [Proxy specification](../spec/proxy.md)

## Share a live connection with a cache

![The cache on your machine holds the one connection for your key and keeps the books current; several programs, the proxy among them, read from it without a key and have their books at once](img/cache.svg)

A cache holds the access token, keeps the books current and serves the initial
books immediately once it has them. Set `DATAHOSE_TOKEN` in the shell that runs
the cache.

```sh
datahose cache --streams l2 --coins BTC,ETH
```

The cache uses one connection to Datahose, also for L2 or L4 with PositionMap
(`--streams l2,posmap` or `l4,posmap`), so a key for one connection is enough. With
an API key, add `--slot NAME` so a restarted cache takes its old connection's place
at once.

In another shell, use the cache as a source for a client or the proxy.

```sh
datahose check --source cache --streams l2 --coins BTC
datahose proxy --source cache --coins BTC
python examples/python/l2/watch_market.py BTC --source cache
```

Run `cargo run -- cache` from the Rust example project. Both clients can also
select a remote cache with `cache:HOST` or `cache:HOST:PORT`. Several programs on one key, short:
[connect with a key](https://datahose.org/docs/connect/) on datahose.org.

The cache defaults to loopback on port 8766. For encrypted access from other
machines, set `--listen`, `--tls-cert` and `--tls-key`. The connecting program
must trust the certificate. TLS doesn't limit who connects: anyone who reaches
the port gets the data your key pays for, so open it only behind a firewall or
VPN. As with the proxy, `--insecure-plain` serves
unencrypted connections and logs a warning at startup.

A cache serves one stream, or L2 or L4 together with PositionMap: `--streams l2`,
`l4`, `posmap`, `l2,posmap` or `l4,posmap`. A program may ask for both streams or
either one. Select the markets at startup with `--coins` (a key for a number of markets
needs them named). An L2 or PositionMap client may select a subset of the cached markets. An
L4 client must take the cache's whole L4 feed. After the markets a program gets from a cache
change (the cache restarted with other `--coins`, or the program moved to another cache),
restart the program, and any proxy on the cache, so it starts with fresh books.

In one test, caching all L4 markets with the Python command and the Rust backend used
about 800 MB of memory and half a CPU core before any client connected. The cost varies with the number of
markets and orders. Use `--coins` when you only need a few markets. For details, see
the [cache specification](../spec/cache.md).

The Python cache takes subscriptions as long as the clients send (up to 16,000 characters,
1000 markets with long names): it raises the `websockets` library's request line limit
(`WEBSOCKETS_MAX_LINE_LENGTH`, 8 KiB by default) to that for the process it runs in, which
matters only when the cache runs inside a program of yours that serves WebSockets itself.
