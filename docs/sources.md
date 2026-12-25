# Live streams and replay

Both clients can read the same sources. The Python `open_source(name, ...)` and Rust
`open_source(name, SourceOptions { ... }).await` accept the source names used by
`datahose check --source`.

| Source name | What it reads |
|---|---|
| `live` | Datahose, with an access token |
| `cache`, `cache:HOST` or `cache:HOST:PORT` | A Datahose cache, with no token |
| `replay:FILE` | An archive file, comma-separated files, or a folder |
| `sample` | A sample archive downloaded on first use, with no token |

## Connect live

Set `DATAHOSE_TOKEN` in the environment before starting the client. Keep the token out
of source code and version control. To pass it explicitly in code, use the Python
`token` argument or the Rust `token` option. A live client reconnects automatically
and tries to resume from where it left off ([Stream health](stream-health.md#delayed-data-and-reconnects)).
Keys and plans, short: [connect with a key](https://datahose.org/docs/connect/) on datahose.org.

**API keys.** A Datahose API key (it starts with `dh_`) goes in the same place. The
client trades it for a short-lived ticket before every connection, so the key itself
never appears in a stream URL. A key covers one product and allows a set number of
connections. On a key for one connection, the newest connection wins: if a second copy
of your program starts with the same key, the first one stops with `AccessRefused`
(Python) or `Stopped::AccessRefused` (Rust), error `superseded`, and doesn't reconnect.
It also stops that way when the key is revoked, the subscription ends, or the key
doesn't cover the streams or markets asked for; the message says which, and
what to do about it. To keep the connection's place across restarts of your program,
give it a name: the Python `slot` argument, the Rust `slot` option or `--slot NAME` on
the command line (up to 64 characters). A restarted program with the same name takes
over its old connection at once; two programs running with the same name push each
other out.

**Market limit.** Passing more than 1,000 distinct market names in `coins` to a live
stream constructor raises `ValueError` in Python and returns `Error::ValueError`
in Rust. Both checks run before connecting. Omit `coins` to subscribe to all markets; that
needs a key for all markets.

**Keys for a number of markets.** A key for 3 or 10 markets covers that many on each
connection, and the program names them in `coins` (or `--coins`). Leaving `coins` out, or
naming more, is refused with `too_many_coins`. Which markets is up to the program: to switch,
stop the stream and start a new one with the new `coins`. An outcome market counts as one
market, whether you name one of its sides (`#14920`) or both (`#14921` is its other side).

To check the connection and read one market, use:

```sh
datahose check --source live --streams l2 --coins BTC
python examples/python/l2/watch_market.py BTC --source live
```

From the Cargo project created in [Getting started](getting-started.md#rust), run
`cargo run -- live` for the Rust example.

On a direct connection, the client can look for a faster address than DNS provides.
Its first search can add a few seconds to startup, and it caches the result for a day.
`datahose check` reports the selected route under “way in”. To skip the search, use
`--no-route-search` in the CLI, `route_search=False` in Python, or
`route_search: false` in Rust. To try a specific address first, use
`--connect-ip IP`, `connect_ip="IP"`, or `connect_ip: Some("IP".into())` respectively.
DNS remains the fallback.

## Replay a recording

Put the archive files in a folder and specify which stream to read. Use `--speed 1`
for the recorded pace, `--speed 10` for ten times that pace, or `--speed 0` to play
as fast as possible.

```sh
datahose check --source replay:archive --streams l2 --speed 0
python examples/python/l2/watch_market.py BTC --source replay:archive --speed 10
```

Run `cargo run -- replay:/path/to/archive` from the Rust example project using the
absolute path to the archive. The example uses the recorded pace.

Use `open_replay` in Python or Rust when you already have a list of archive paths.
In Python, set the pace with `speed`. In Rust, use `ReplayOptions::speed` or
`SourceOptions::speed` with `open_source`. Read `damaged` in Python or `damaged()` in
Rust after playback to identify archives that were skipped or played only up to
the point of damage.

## Read books and positions together

Pair either L2 or L4 with PositionMap for the same set of markets. Live, they share
one connection. Replay reads two series of archive files, preserving each stream's
block order.

```sh
datahose check --streams l2,posmap --coins BTC
datahose record --streams l2,posmap --coins BTC --out archive
datahose check --source replay:archive --streams l2,posmap --speed 0
```

- **Python** — Pass `streams="l2,posmap"` to `open_source`, or construct
  `Combined` from an `L2Stream` and a `PMStream`. Use `stream_of(block)` to identify
  the stream for each yielded block.
- **Rust** — Set `streams: Some("l2,posmap".into())` in `SourceOptions` and match
  `AnyBlock::L2` and `AnyBlock::Pm`. With typed streams, use `Combined::new` and
  match `CombinedBlock::Main` and `CombinedBlock::Pm`. Call `stream_of(&block)`
  if you need the stream name.

While iterating, read the books from the source that produced the block. Each
stream has its own state and may load its first snapshot at a different time.
The sample's streams were recorded at the same time, so `--source sample` plays
`l2,posmap` and `l4,posmap` too.
