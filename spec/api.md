# Programming interface

The wire specifications ([l2.md](l2.md), [l4.md](l4.md), [posmap.md](posmap.md),
[archive.md](archive.md), [cache.md](cache.md), [proxy.md](proxy.md)) say what Datahose sends
and how a client must handle it. This document says what a client library offers a program:
the names, what they give, and how they behave. Every implementation follows it:

| Implementation | What it is |
|---|---|
| **Python** | The package `datahose-hyperliquid`, pure Python. |
| **Python with the Rust backend** | The same package, with the Rust core doing the decoding (section 9). Programs see no difference but speed. |
| **Rust** | The crates `datahose-hyperliquid-core` (the core) and `datahose-hyperliquid` (the sources), the same concepts in Rust's idioms (section 10). |

Names below are Python's. A name this document doesn't list is internal: it may change
without notice. Where this document and the code disagree, this document is right.

## 1. Layers

Everything is a **source** (it delivers blocks and keeps books) or a **sink** (it consumes a
source). Each sink says which sources it takes (section 8).

| Layer | Python module | Rust crate | What |
|---|---|---|---|
| core | `datahose.hyperliquid.core` | `datahose-hyperliquid-core` | Data types, books, the client rules of each stream. No I/O. |
| sources | `.live`, `.replay`, `.sources`, `.stream` | `datahose-hyperliquid` | The live stream (also from a cache process), archive files played back, opening any of them by name. |
| sinks | `.record`, `.proxy`, `.cache` | none | Recording archive files, the local proxy, the cache process. |

The Rust library crates are the core and the sources. The sinks are a Python library only:
they are tools a program of any language reaches through the `datahose` command and the
network. The `datahose` program in Rust (crate `datahose-hyperliquid-cli`) has sinks of its
own behind the same commands, not offered as a library (section 9).

A **stream** is one of `l2` (price levels), `l4` (orders with owners) and `posmap`
(positions). A **market** (`coin`) is named as in the wire format, e.g. `BTC`, `xyz:XYZ100`.

Where the names are, in Python:

| Module | Names |
|---|---|
| `datahose.hyperliquid.core` | `SIDE_BID`, `SIDE_ASK`, `Level`, `Trade`, `Block`, `L4Block`, `PMBlock`, `Book`, `L4Book`, `Order`, `MarketPositions`, `Position`, `StreamState`, `L4StreamState`, `PMStreamState`, `SnapshotRef`, `Notice`, `StreamStatus`, `Stopped`, `UnknownVersion`, `ProtocolError`, `DecodeError` |
| `datahose.hyperliquid.live` | `L2Stream`, `L4Stream`, `PMStream`, `Combined`, `AccessRefused`, `ClientTooOld`, `RequestRefused`, `Stopped`, `UnknownVersion` |
| `datahose.hyperliquid.replay` | `L2Replay`, `L4Replay`, `PMReplay`, `open_replay` |
| `datahose.hyperliquid.sources` | `open_source`, `SourceError` |
| `datahose.hyperliquid.stream` | `Stream`, `Combined`, `Tap` |
| `datahose.hyperliquid.record` | `Recorder` |
| `datahose.hyperliquid.proxy` | `Proxy`, `ProxyError` |
| `datahose.hyperliquid.cache` | `Cache` |
| `datahose.hyperliquid.core.archive` | `ArchiveError` |

## 2. Values

- **Prices and sizes** are decimal strings exactly as the stream sends them. Never turn them
  into floats to add or compare them. `Position` (section 4) also offers decimal values.
- **Times:** `time` is the block time as text, as the stream sends it
  (`2026-11-13T18:00:51.475405351`). `sent` is milliseconds since 1970-01-01 UTC.
  `received` is seconds since 1970-01-01 UTC as a float (Python's `time.time()`): when the
  message arrived, or for a replay when it arrived while recording.
- **Sides:** `SIDE_BID` = 0, `SIDE_ASK` = 1.
- **A level** is a tuple `(px, sz, n)`: price, total size, number of orders.
- **A trade** is the trade object of l2.md section 3, as a mapping.
- **Addresses** are `0x` and 40 lowercase hex digits. Methods that take one accept any case.

## 3. Blocks

`Stream.blocks()` (section 6) gives one object per block. Its fields can't be set; its
collections (`trades`, L4's `diffs` and `statuses`) are the client's own, not copies: read
them, don't change them.

**`Block`** (L2):

| Field | Meaning |
|---|---|
| `block`, `time`, `sent`, `received` | The block, as in section 2. |
| `changed` | The markets whose book changed (a set). |
| `trades` | The block's trades, by market. |
| `snapshot` | True for the block a snapshot brought: the books were replaced, and `changed` holds every market before and after. |

**`L4Block`**: the fields of `Block`, and `diffs` (book diffs) and `statuses` (order
statuses), each a list of the events of l4.md section 4 in the order they happened. A
keyframe's block has no events. Both lists are empty when the client was made with
`events=False` (section 5). `moved`: (market, side, price) of every level an order left
without a book diff at that price: a new order with the oid of a resting one takes its place
(l4.md section 7.10), and this one rested at another side or price. Rare; with `events=False`
too.

**`PMBlock`**: `block`, `time`, `sent`, `received`, `changed`, `snapshot` as in `Block`, and
`changes`: by market, the positions that changed, with their new values (`s8` 0: closed).

## 4. Books

Books returned by a client are **read-only views**. They show the state after the last block
given and can be kept across blocks and snapshots. Read them on the thread that runs the client:
a client and its books are not made to be used from several threads at once.

**`Book`** (one L2 market):

| Member | Gives |
|---|---|
| `top(side, n=0)` | The best `n` levels of `side` (0: all), best first: bids high to low, asks low to high. |
| `levels(side)` | Every level of `side`, best first, one at a time. A walk kept across blocks gives each later level as it is then, and skips a level gone by then. |
| `best(side)` | The best level of `side`, or none. |
| `level(side, px)` | The level of `side` at price `px`, or none when nothing rests there. `px` is digits with at most one `.`, and matches by value: `"1.5"` finds `"1.50"`; other text finds none. |
| `depth()` | Number of levels: (bids, asks). |
| `checksum` | The book checksum of l2.md section 4. |
| truth value | False for an empty book. |

An owned `Book` can maintain a program's own levels. Construct one with `Book(bids, asks)`
in Python or `Book::new(bids, asks)` in Rust. Its `apply(side, levels)` replaces the given
levels and removes those whose size is `"0"`. A live view rejects `apply`.

**`L4Book`** (one L4 market): `top`, `levels`, `best`, `level`, `depth` and `checksum` as
`Book` (a level of an L4 book is one price queue, its price the text of the queue's first
order), and:

| Member | Gives |
|---|---|
| `orders(side=None, users=None)` | Resting orders, best price first, each queue in fill order; optionally one side, or the orders of `users` (a collection of addresses; Rust: `&[Address]`) only. A single address string raises `TypeError`, text that isn't `0x` and 40 hex digits `ValueError`. One order at a time: a caller that stops early doesn't pay for the orders after. It shows the orders of the block it started in: once a block changes them (the market is in `L4Block.changed`) or a snapshot replaces the book, its next step raises `RuntimeError`; start a new one (Rust walks differently, section 10.3). Once finished, it stays finished. |
| `order(oid)` | One resting order, or none. |
| `triggers(users=None)` | Trigger orders waiting for their trigger, by order id; optionally those of `users` only, as in `orders`. |
| `details(oid)` | A resting order as the order object of l4.md section 4, with its `user`. |
| `snapshot()` | Every resting order's `details`: bids, then asks, as `l4Book`'s snapshot holds them. |
| `trigger_snapshot()` | The trigger orders as (user, order object), by order id, as `untriggeredOrders` holds them. |
| `len()` | Number of resting orders. |

An **`Order`** has `oid`, `user`, `side`, `px` (limit price), `sz` (size left) and
`timestamp` (when it was placed, as in l4.md section 4; a trigger order that fired: the block
it fired in).

**`MarketPositions`** (one PositionMap market):

| Member | Gives |
|---|---|
| iterating | Every open position, by account address. |
| `get(account)` | One account's position, or none. |
| `largest(n=0)` | The `n` largest positions by absolute size (0: all), largest first, with ties by account address. |
| `open_interest()` | Total long and total short size, in units of 10⁻⁸. |
| `checksum` | The market checksum of posmap.md section 4. |
| `len()` | Number of open positions. |

A **`Position`** has `market`, `account`, `s8` (signed size in units of 10⁻⁸) and `e` (cost
basis in units of 10⁻⁶; 0 with `s8` ≠ 0: unknown), and as decimals `size`, `cost` and
`entry_px` (none when unknown), and `closed`.

## 5. Client state

The rules of a stream's client (l2.md section 5, applied by l4.md and posmap.md section 5)
without any I/O: messages go in, books and blocks come out. `StreamState` (L2),
`L4StreamState` and `PMStreamState`, each made with `coins` (the markets to keep; none: all).
`L4StreamState` also takes `events` (default true). With `events=False`, its blocks have no book
diffs or order statuses. The books, `changed` and `trades` stay the same. This is for programs
that read only the books, and it saves most of the cost of the Rust backend's blocks.
This is the layer the Rust backend replaces (section 9).

| Member | Does |
|---|---|
| `connected(resume=False)` | A new connection. `resume`: the source asked for the blocks after `block` (l2.md rule 10); in sync, the books are kept. |
| `feed(msg, received=None)` | One message (text or bytes, or its envelope). Gives the applied block, a `SnapshotRef` to fetch, a new `Notice`, or none. |
| `snapshot(ref, body, received=None)` (L2), `keyframe(ref, keyframe, received=None)` (L4, PositionMap) | The result of fetching `ref` (none: the fetch failed). Gives the snapshot's block and the buffered blocks applied after it, all at once. |
| `join(ref, content, received=None)` | The same, but one block at a time: each buffered block is applied only when the one before it has been taken. |
| `books` | Every market's book (section 4). L4 also `book(coin)`; PositionMap also `market(coin)` and `account(account)` (that account's positions, by market). |
| `synced`, `block` | In sync, and the last block applied. |
| `received` | The last block received, applied or not (what an ack sends). |
| `fetching` | The reference being fetched, or none. |
| `buffered` | The blocks waiting while not in sync. |
| `notices`, `status` | As on a stream (section 6). |
| `gaps`, `snapshots`, `failed_snapshots`, `errors`, `mismatches`, `unknown`, `missed`, `last_missed` | Counts: gaps, snapshots loaded, snapshots that couldn't be used, unreadable messages, checksum mismatches, messages of an unknown type, blocks missed, and the latest missed range. |

`feed` raises `UnknownVersion` for a message of a format version this client doesn't read
(the client must stop). Every other problem with a message is handled as the wire rules say,
counted (above) and never raised: some messages are ignored (a message of an unknown type),
others make the state resync (a gap, a checksum mismatch).

`SnapshotRef` has `block`, `time`, `sent` and `url`. An **envelope**
(`core.envelope.envelope(msg)`) is a message whose JSON has been read once, for everybody who
handles it; passing it instead of the message saves reading it again.

## 6. Streams

A **stream object** reads one stream from one transport:

| | Live | Archive files |
|---|---|---|
| L2 | `L2Stream` | `L2Replay` |
| L4 | `L4Stream` | `L4Replay` |
| PositionMap | `PMStream` | `PMReplay` |

| Member | Gives |
|---|---|
| `blocks()` | An asynchronous iterator of every block in order. The first is a snapshot (L4, PositionMap: keyframe) block. **Until the program asks for the next block, the books are those after the block it has.** The books are live views: a block kept longer doesn't keep its books. After a resync, a snapshot block comes again. One `blocks()` reads a stream at a time (both streams of a `Combined`): from its first block until it ends or is closed, another one raises `ValueError` (Rust: `Error::ValueError`). |
| `books` | Every market's book after the last block given. Stale while the stream resyncs. L4 also `book(coin)`; PositionMap also `market(coin)` and `account(account)`. |
| `notices` | Notices from Datahose so far, by id, oldest first. Each one is also logged once (logger `datahose.hyperliquid.notice`). |
| `status` | The newest stream status of this connection (`delayed` or `recovered`), or none. Also logged (logger `datahose.hyperliquid.status`). |
| `coins` | The markets the stream keeps (none: all). |
| `state` | The client state (section 5), for its counts. |
| `taps` | Taps (section 7): they see what the stream receives. |
| `fetch(ref)` | Asynchronously, the content of the snapshot `ref` names (none if it can't be had). Live: downloaded, of the stream's markets only. A replay: the document the archive holds for `ref`, once playback reaches it, so it only ends while the program goes on reading `blocks()`; it gives none when playback isn't running. |
| `document(content)` | Fetched content as a document's bytes, as an archive holds it. A binary keyframe may carry its checked header with the whole document or hold compressed parts for selected markets. |
| `clock()` | Now, as `received` counts it: the current time live, the time of the record being played in a replay. |
| `connected_at`, `reconnects`, `bytes_received` | When the current connection started, reconnects so far, bytes received. |
| `STREAM`, `TRANSPORT` | `l2`, `l4` or `posmap`; `live` or `replay`. |

**Live streams** are made with `coins`, and optionally `url` (default: the stream's service;
a cache process's address works the same; `ws://` or `wss://`, a host in ASCII (punycode for a
name beyond ASCII, an IPv4 address in full, an IPv6 one in brackets), a port from 1 to 65535, a
path without spaces or dot segments, and no user, password, query or fragment, else
`ValueError`; cases in [vectors/addresses/](vectors/addresses/), with those of cache
addresses and `connect_ip`), `token` (default: the `DATAHOSE_TOKEN`
environment variable), `ping_timeout`, `silence_timeout`, `route_search`, `connect_ip`,
`insecure_plain` and `slot` (`connect_ip` an IP address, else `ValueError`), and for `L4Stream` `events` (section 5). They reconnect by themselves and resume where they were.
A token that is an API key (`dh_...`) is traded for a ticket at the service's `/connect`
before every connection (l2.md section 1); `slot` names the connection among the key's
(`conn_id`, 1–64 characters; default: a random name kept across reconnects; anything else
raises `ValueError`). `blocks()` raises
`ClientTooOld` (the server no longer serves this version), `RequestRefused` (the server
refused the request for good), `AccessRefused` (the API key doesn't give the stream: its
`error` is the server's code, e.g. `revoked`, `subscription_expired`, `too_many_coins`,
or `superseded` when another connection of a one-connection key took over) or
`UnknownVersion` (a format version this client doesn't read): reconnecting won't help, the
program must stop. All four are `Stopped`, as is a plain `Stopped` for a proxy set in the
environment that the requests would go through but can't be used.

**Replays** are made with `paths` (the files, played one after the other), `coins` (none:
each file's own markets) and `speed` (1: the recorded pace; 10: ten times faster; 0: as fast
as possible; at any speed, what comes before playback is first in sync, both streams' for a
`Combined`, plays at once, and the pace runs from the record that brings it in sync:
spec/archive.md section 4), and for `L4Replay` `events` (section 5). `open_replay(paths, coins=None,
speed=1.0, events=True)` makes the one of the stream the files hold. `damaged`: the files played only up to damage, or skipped (no header), with why.

**`Combined(main, pm)`** reads two streams of one transport together: `main` (L2 or L4) and
`pm` (PositionMap), of the same markets. Live, one connection carries both; a replay merges
both series of files. `blocks()` gives every block of both, each stream's in order;
`stream_of(block)` tells whose. `STREAM` (`l2,posmap` or `l4,posmap`), `streams`, `notices`
and `taps` (`main`'s, which see both). Live, `pm` takes `main`'s connection settings
(`insecure_plain` among them). A stream belongs to one `Combined`, and can't be combined while
its own `blocks()` reads it: `ValueError` (Rust: the streams are moved in).

**`open_source(source="live", streams=None, coins=None, url=None, speed=1.0, events=True, **live)`** opens
any source by the name the `--source` flag uses: `live`, `cache` or `cache:HOST[:PORT]`,
`replay:FILE,...` (a folder stands for its files of the stream), or `sample`. `streams` as the
`--streams` flag names them: one stream, or `l2,posmap` or `l4,posmap` for a `Combined`
(also of the sample, whose streams are recorded at the same time).
`speed` applies to replays and the sample, as for `open_replay`; `events` applies to L4 only. Raises `SourceError` with a message for the user.

## 7. Taps

A **tap** sees everything a source receives, as it receives it. Add it to a stream's `taps`.

| Called | When |
|---|---|
| `connected(received)` | A new connection. |
| `message(env, received)` | Every message, as an envelope. |
| `fetched(ref, content, received, stream)` | A fetch of the client's ended: its content, or none if it failed. `stream`: the one of a combined connection that fetched. |

A tap is called while the source reads: it must be quick. A replay calls taps as a live
connection would: the copies an hourly file starts with aren't passed on again, and on a
combined replay the connection's notices and new connections only once.

## 8. Sinks

The sinks are a Python library only (section 1).

**`Recorder(source, out)`** records any source (a stream or a `Combined`) into hourly archive
files in the folder `out` (archive.md section 3); used as a context manager, or closed with
`close()`. `files`: every file, oldest first. It records while the program reads the source's
blocks. The files hold the messages as they arrived; the source's markets go into each
header.

**`Proxy(stream, loop=False, *, http_levels=None, repeat_s=None, trade_history=10000, outcome_markets=None)`** serves an
L2 or L4 stream, live or replayed, to local programs in Hyperliquid's WebSocket protocol, and
answers HTTP `POST /info` for its order books and recent trades (proxy.md sections 4 and 5);
`http_levels`: levels per side of an HTTP `l2Book` answer without `nLevels` (None: 20),
`repeat_s`: repeats of an unchanged `l2Book` or `bbo` (proxy.md section 3; None: off),
`trade_history`: trades kept per market for HTTP `recentTrades` (0: none; otherwise at least 10,
else `ProxyError`), `outcome_markets`: whether it serves outcome markets (None: from Datahose's
live stream only, proxy.md section 1; True only for a source that holds both sides of every
outcome market it has); any other source (PositionMap, a `Combined`), and an L4
stream opened with `events=False` (its L2 books follow the book diffs), raises `ProxyError`, as
does a stream whose `coins` (live, or a replay's filter) name one side of an outcome market but
not the other (its `l2Book` shows both, proxy.md section 3), or name one it doesn't serve. `await start()` waits for the books, `async with serve(host, port, ...)`
accepts programs (giving the port), `await run()` passes every block on until the source ends.
Raises `ProxyError` with a message for the user.

**`Cache(streams)`** serves live streams (at most one of each stream) again to any number of
programs (cache.md): `async with serve(host, port, ...)` and `await run()`. A `Combined` in
`streams` is its two streams on one upstream connection. It serves the markets its streams
carry. A proxy reading it serves no outcome markets (proxy.md section 1).

## 9. The Rust backend

The Rust core can do the work of section 5 behind the Python API: the envelope, the three
client states, their decoders and their books. Everything else stays Python. A program
can ask which backend runs using `datahose.hyperliquid.backend`.

- **Distribution:** `datahose-hyperliquid-fast`, importing as `datahose.hyperliquid_rs`,
  installed with `pip install "datahose-hyperliquid[fast]"`, with prebuilt wheels.
- **Choice:** the environment variable `DATAHOSE_BACKEND`: `auto` (default; the Rust backend
  when it is installed at exactly the package's own version, else Python), `python`, or
  `rust` (require the matching backend). A version mismatch logs one warning. In `auto` mode
  the client then uses Python. In `rust` mode it raises `ImportError`.
- **Which one runs:** the client selects a backend when it first creates a state, reads an
  envelope or is asked for `datahose.hyperliquid.backend` (`"python"` or `"rust"`). An invalid
  setting raises `ValueError` at that point. The client logs its choice once (logger
  `datahose.hyperliquid.core`) and `datahose check` shows it.
- **Same types:** blocks, `SnapshotRef`, `Notice`, `StreamStatus`, `Order`, `Position` and
  every error are the Python package's classes, so `isinstance` and `except` work with either
  backend. Books (`Book`, `L4Book`, `MarketPositions`) are views into the Rust state with
  exactly the members of section 4.
- **Same behaviour:** the Python test suite runs with each backend, and every wire vector
  holds for both.
- **The `datahose` command:** the backend's package also carries the `datahose` program in
  Rust (`datahose/hyperliquid_rs/bin/datahose`, `datahose.exe` on Windows): the same commands,
  flags, output and exit codes. The installed Python command hands over to it when it is there
  at exactly the package's own version and no other chain's commands are installed;
  `DATAHOSE_BACKEND=python` keeps the Python command. `datahose --version` ends in `(Rust)`
  when the Rust program answers. (Calling the Python entry point `main()` directly never hands
  over.)

## 10. Rust

The Rust crates offer the concepts of sections 2–7 in Rust's idioms: the core crate
(sections 2–5) and the sources crate (sections 6 and 7). There are no Rust sink libraries
(section 1).
Where Python gives text or mappings because they are Python's natural values, Rust gives typed
values: numbers stay numbers, addresses stay 20 bytes, and walking a book borrows it instead
of copying it. Levels, an L4 order's details (`OrderDetails`, `UserOrder`) and events
(`Event<T>`) serialize (serde) to exactly their JSON in the wire specifications, so a program
that wants those JSON shapes gets them from the same values.

| Python | Rust |
|---|---|
| module `datahose.hyperliquid.core` | crate `datahose_hyperliquid_core` |
| class `L4Stream`, `Book`, ... | struct `L4Stream`, `Book`, ... |
| `blocks()`, an asynchronous iterator | `blocks()`, a `futures::Stream` of blocks |
| a property (`books`, `synced`) | a method (`books()`, `synced()`) |
| none (`None`) | `Option` |
| an exception | an error value (`Result`), its kind named as the Python class (`Stopped::ClientTooOld`, ...) |
| a mapping (`books`, `trades`) | a map, keys in the same order where this document gives one |
| a protocol (`Tap`) | a trait |
| keyword arguments (`coins=`, `speed=`) | an options struct with the same names |

### 10.1 Values

All of these are in the core crate's root and re-exported by the sources crate.

| Value | Rust |
|---|---|
| side | `Side`: `Side::Bid` or `Side::Ask`; `Side::BOTH` is both, bids first. Serialized as the wire's side. |
| price, size | `Decimal` (below). |
| address | `Address`, 20 bytes (`as_bytes()`). `Display` gives the text of section 2; it parses (`FromStr`) from text in any case. |
| block time | text, as the stream sends it (section 2); a block's `nanos()` reads it: nanoseconds since 1970-01-01 UTC, none for text that isn't a time. `NodeTime::parse` reads any such text. |
| a status's `time` | `NodeTime`: `nanos()` gives nanoseconds since 1970-01-01 UTC; `Display` gives the stream's text exactly. |
| `sent`, `timestamp`, a trade's `time` | `i64`, milliseconds since 1970-01-01 UTC. |
| `received` | `f64`, seconds since 1970-01-01 UTC. |
| market | `&str` to look up; `Arc<str>` where a value carries its market. |
| `oid`, `tid` | `u64`. `cloid`: `Option<u128>` (`cloid_text` gives its text). |

**`Decimal`** holds a price or size as the stream sent it:

- `Display` (and serde) gives the stream's text exactly: `"100000.0"` stays `"100000.0"`.
  The L2 checksum and removal marker use this text (l2.md section 4); the L4 checksums use the
  encoded number and its format (l4.md).
- `FromStr` takes any decimal the stream may send (digits with at most one `.`).
- Equality, hashing and order are by value: `"1.5"` equals `"1.50"`. Prices of one side of a
  book sort by value with `Ord`.
- `to_f64()` gives the nearest `f64`, for drawing and statistics, never for arithmetic that must
  be exact. `to_bigdecimal()` gives the exact value.
- Reading a price or size allocates nothing for the numbers the stream sends (below 2⁶⁰ in
  units of their last digit, at most 18 decimals); only its text costs work. A larger one, which
  the stream may send as exact text, is kept as that text.
- L2 writes each price one way only (l2.md section 2), so there equal text and equal value are
  the same. L4 may write one price two ways (`"0.27"`, `"0.270"`): both rest in one queue.

### 10.2 Blocks

`Block` (L2), `L4Block` and `PMBlock` have the fields of section 3 as public fields, with the
types of 10.1. `changed` is a `BTreeSet<String>`; `trades` an
`IndexMap<String, Vec<Event<Trade>>>`, by market, in the stream's order.

**Events.** A trade, a book diff and an order status are each an `Event<T>`: `Fields(T)`,
decoded into typed fields, or `Raw(serde_json::Value)`, an event the stream sent as the node's
JSON text (l4.md section 4) or with fields beyond the typed ones. Serializing an event gives
the event as the wire specifications deliver it (for an L4 status, with the keys l4.md section
4 removes left out): the mapping the Python package gives. `coin()` gives the market of a diff or status. For a trade, `trade()`
gives the typed `Trade` of either form (none for a raw trade without the fields of l2.md
section 3), so a program that adds up trades also counts liquidations and system trades.
Serializing the event keeps the stream's own keys either way; a `Trade` itself serializes in one
shape (`liq.user`, as the l2.md section 3 table names it).

| Wire | Rust |
|---|---|
| trade (l2.md section 3, l4.md section 4), both streams | `Trade { side, px, sz, time, hash, tid, users, liq, dir }`; `hash`: `Option<[u8; 32]>`; `users`: `[Option<Address>; 2]`, buyer and seller; `liq`: `Option<Liquidation { user, mark_px, method }>`, each field an `Option` (`user` from `user` or `liquidatedUser`, as the stream names it); `dir`: `Option<String>` |
| book diff | `BookDiff { user, oid, coin, side, px, raw_book_diff }`; `raw_book_diff` is a `RawBookDiff`: `New { sz, insert_before }`, `Update { orig_sz, new_sz }` or `Remove` |
| order status | `OrderStatus { time, user, status, order }`; `order` is an `OrderDetails` (below) |

`status`, `trigger_condition`, `order_type` and `tif` are a `Name`, the JSON value the stream
sends; `as_str()` gives the name, none for `null`.

**`PMBlock.changes`**: by market, the `Position`s that changed (10.3).

### 10.3 Books

A book (`Book`, `L4Book`, `MarketPositions`) is a cheap, cloneable handle onto the client's
state, live and stale as sections 4 and 6 say. It is `Send` and `Sync`: another thread may read
it while the stream goes on. While the stream is in sync, a read shows the books after one
applied block; while it resyncs, they are stale (and a replay that starts over shows its new
start).

Each book has two ways to read it:

- **Single reads**, methods on the book: each takes the state's lock once, briefly.
- **A read guard**, `book.read()`: holds the lock and gives everything it reads from one block,
  with walks that borrow the book instead of copying it. Its `synced()` and `block()` say
  what it shows: in sync, the books after `block()`; not in sync, stale books, which may hold
  part of a block that failed to apply.
  While a guard lives, the stream can't apply the next block: read what is needed and drop
  it. The guard can't be held across an `.await` of a task that must be `Send`, which the
  compiler checks.
- **One guard at a time:** the books of one stream share one lock. While a guard lives, take
  no second guard and call nothing else of the stream, its state or its books: either can
  wait for good behind the stream's next block.

**`Level`** `{ px: Decimal, sz: Decimal, n: u32 }`: a price level, as section 2 (an L4 level
is one price queue, as section 4).

**`Book`** (L2) and **`L4Book`**, single reads:

| Method | Gives |
|---|---|
| `best(side)` | `Option<Level>` |
| `top(side, n)` | `Vec<Level>`, the best `n` (0: all), best first |
| `level(side, &Decimal)` | `Option<Level>`, matched by value |
| `depth()` | `(usize, usize)`, levels of (bids, asks) |
| `checksum()` | `u16` |
| `is_empty()` | `bool` |

and their guard's walks:

| Guard method | Gives |
|---|---|
| `levels(side)` | every `Level` of `side`, best first |

`Book::new(bids, asks)` makes an owned book of `Level`s; `apply(side, levels)` updates it as
section 4 says (a live book returns an error).

**`L4Book`** also has:

| Method | Gives |
|---|---|
| `len()` | resting orders |
| `order(oid)` | `Option<Order>` |
| `details(oid)` | `Option<UserOrder>`: `UserOrder { user: Address, order: OrderDetails }`, serialized as the order object of l4.md section 4 with its `user` |
| `snapshot()` | `[Vec<UserOrder>; 2]`: every resting order's details, bids then asks, as `l4Book`'s snapshot holds them |
| `trigger_snapshot()` | `Vec<(Address, OrderDetails)>`: the trigger orders, by order id, as `untriggeredOrders` holds them |

| Guard method | Gives |
|---|---|
| `orders(side)` | every resting `Order` of `side`, best price first, each queue in fill order |
| `queue(side, &Decimal)` | the `Order`s of one price queue, in fill order |
| `triggers()` | the trigger `Order`s waiting for their trigger, by order id |
| `order(oid)`, `details(oid)` | as the single reads, from the guard's block |

A walk of a guard can't see the book change under it: there is no `BookChanged`. Filter by
owner with the iterator (`.filter(|o| o.user == me)`).

**`Order`** `{ oid: u64, user: Address, side: Side, px: Decimal, sz: Decimal, timestamp: i64 }`:
`px` the limit price, `sz` the size left, `timestamp` when the order was placed (a trigger
order that fired: the block it fired in; an order of a block that failed to apply: that
block's time). Reading one allocates nothing (10.1). A level's total size is added up when it
is read, exactly, written with as many decimals as the longest of its sizes (`"1.20"` and
`"0.30"` give `"1.50"`), with no allocation while it fits 2⁶⁰ units at that scale.

**`OrderDetails`** has the fields of the order object of l4.md section 4, in snake case and
typed: `coin`, `side`, `limit_px`, `sz`, `oid`, `timestamp`, `trigger_condition`, `is_trigger`,
`trigger_px`, `is_position_tpsl`, `reduce_only`, `order_type`, `orig_sz`, `tif`, `cloid`.
Serialized, it is the order object (without `user`).

**`MarketPositions`** (PositionMap), single reads:

| Method | Gives |
|---|---|
| `get(&Address)` | `Option<Position>` |
| `largest(n)` | `Vec<Position>`, as section 4 |
| `open_interest()` | `(u128, u128)`, long and short, in units of 10⁻⁸ |
| `checksum()` | `u32` |
| `len()`, `is_empty()` | open positions |

| Guard method | Gives |
|---|---|
| `iter()` | every open `Position`, by account |
| `get(&Address)` | as the single read, from the guard's block |

**`Position`** `{ account: Address, s8: i64, e: u64 }` is `Copy`: `s8` the signed size in
units of 10⁻⁸, `e` the cost basis in units of 10⁻⁶ (0 with `s8` ≠ 0: unknown). `size()` and
`cost()` give exact decimals (`BigDecimal`), `entry_px()` the quotient `cost / |size|` as a
decimal (`cost` and `entry_px` none when unknown; for a closed position, `cost` is 0 and
`entry_px` none); `size_f64()` and `entry_px_f64()` give them as
`f64`, for drawing and statistics. `closed()` is true for `s8` 0.
Its market is where it came from (the book, or the key of `PMBlock.changes`).

### 10.4 Client state

The states of section 5 are `StreamState` (L2), `L4StreamState` and `PMStreamState`, made with
`new(StateOptions)` (`coins`, `max_buffer`, `events`; `Default`: all markets, with events).

- `feed(message, received)` takes a `Message::Text` or `Message::Binary`, `feed_envelope` an
  `Envelope` made with `envelope`. Each returns `Result<Option<Feed<B>>, Error>`: a
  `Feed::Block`, a `Feed::SnapshotRef` to fetch, or a `Feed::Notice`.
- `join(ref, content, received)` takes a snapshot or keyframe document's bytes; read the books
  after each block it yields. For L4 and PositionMap, `join_keyframe_parts` takes selected
  compressed parts, and `keyframe_index` reads their byte ranges from a document header.
- Books: `books()` (every market's, a map) and `book(coin)` (L2, L4) or `market(coin)`
  (PositionMap); PositionMap also `account(&Address)`, that account's positions by market.
  A book obtained before a join goes on showing its market after it.
- The counts of section 5 are methods; `counters()` gives them all at once.

`Notice { id, level, text, sent, switch }` (`level` a `NoticeLevel`: `Info`, `Warning` or
`Error`) and `StreamStatus { state, delayed_s, sent, stream }` (`state` a `StatusState`:
`Delayed` or `Recovered`).

### 10.5 Sources

The crate `datahose-hyperliquid` (module `datahose_hyperliquid`) holds the streams of section 6
and the taps of section 7; it re-exports the core as `core` and the names of 10.1–10.4. Its
sources run on a Tokio runtime.

| Python | Rust |
|---|---|
| `L2Stream`, `L4Stream`, `PMStream` | `Live<K>` of a kind `L2Kind`, `L4Kind` or `PMKind`, named `L2Stream`, `L4Stream`, `PMStream`; made with `new(LiveOptions)` |
| `L2Replay`, `L4Replay`, `PMReplay` | `Replay<K>`, named `L2Replay`, `L4Replay`, `PMReplay`; made with `new(paths, ReplayOptions)` |
| the members of section 6 | the trait `Stream`, which both implement: `blocks()`, `books()`, `notices()`, `status()`, `coins()`, `state()`, `taps()`, `fetch(ref)`, `document(content)`, `clock()`, `connected_at()`, `reconnects()`, `bytes_received()`, `STREAM`, `TRANSPORT` |
| `book(coin)`; PositionMap `market(coin)`, `account(account)` | the same, on the streams of that kind |
| `ping_timeout`, `silence_timeout` (seconds; none: never) | `Option<Duration>` |
| a replay's `damaged` | `damaged()` |
| `Combined(main, pm)` | `Combined::new(main, pm)`, for live L2 or L4 with live PositionMap, or replays of them; `blocks()` gives `CombinedBlock::Main` or `CombinedBlock::Pm`, and `stream_of(block)` the name of the stream |
| `open_replay(...)`, `open_source(...)` | `open_replay(paths, ReplayOptions)`, `open_source(source, SourceOptions).await` (it may download the sample): a `Source` (below) |
| `Tap` | the trait `Tap`; `fetched` gets the name of the stream that fetched (`l2`, `l4` or `posmap`) |
| `ClientTooOld`, `RequestRefused`, `UnknownVersion` | `Error::Stopped` with `Stopped::ClientTooOld`, `Stopped::RequestRefused`, `Stopped::UnknownVersion` |
| `AccessRefused` and its `error` | `Error::Stopped` with `Stopped::AccessRefused { error, message }` |
| a plain `Stopped` (a proxy setting that can't be used) | `Error::Stopped` with `Stopped::Setting` |
| `ArchiveError`, `SourceError`, `ProtocolError`, `DecodeError`, `ValueError` | the `Error` variants of these names |

**`Source`**, what `open_source` gives, is an enum of the streams and `Combined`s above. Its
methods read it whatever it is: a program needn't match it.

| Method | Gives |
|---|---|
| `blocks()` | every block, an `AnyBlock`: `AnyBlock::L2`, `L4` or `Pm` |
| `streams()` | the `StreamName`s it reads (`L2`, `L4`, `PositionMap`), main stream first |
| `l2()`, `l4()`, `pm()` | `Option<StreamView<'_, L2Kind>>` (`L4Kind`, `PMKind`) of that stream: none when the source doesn't read it |
| `notices()`, `taps()`, `clock()`, `connected_at()`, `reconnects()`, `bytes_received()`, `transport()` | as on a stream; of the connection for a combined source |
| `stream()` | `l2`, `l4` or `posmap`, or both as `streams` names them (`l4,posmap`) |

A **`StreamView<K>`** of one stream is a handle that borrows the source; each of its methods
locks what it reads and lets go before it returns. It gives `synced()`, `block()`,
`counters()`, `status()` (that stream's, as section 6), `fetcher()` (that stream's, for a tap)
and its books: `books()`, and
`book(coin)` (L2, L4) or `market(coin)` and `account(&Address)` (PositionMap), the same books
as the stream's own.

- `state()` and `taps()` give the state or the taps locked: read them between blocks, one lock
  at a time, and don't keep them while waiting for the next block.
- Fetched **content** is bytes: a snapshot (L2) or keyframe (L4, PositionMap) document. A
  live stream of some markets fetches only their parts and gives them as a document of those
  markets, as an archive holds it ([archive.md](archive.md) section 2). A document is checked:
  a live `fetch` fails with `Stopped::UnknownVersion` for one of a version the client can't
  read, a replay's gives none for one it can't read.
- One `blocks()` of a stream at a time (of either stream of a `Combined` too): another one
  fails with `Error::ValueError` until the first is dropped or has ended.
- `fetcher()` gives a `Fetcher`, which fetches as `fetch` does without borrowing the stream:
  a tap keeps one to fetch while the stream plays.
- The live streams connect to the stream directly, not through an HTTP proxy.

### 10.6 What the Rust backend uses

The Rust backend (section 9) is built on the API above: it turns typed values straight into
Python objects. What only it and the sources need is in the core's module `backend`, hidden
from the documentation and not part of this API: the lazy walks of Python's `levels` and
`orders`, which lock for each step (a Python iterator may live long): `orders` ends with
`RuntimeError` once the book changed, `levels` gives each further level still
present, as it is then; joining from parts of any stream handed over one by one, including parts it
can't read and failed fetches; taking a pending reference by block; and trying a document on
a copy of the state before using it.

## 11. Errors

| Error | Means |
|---|---|
| `Stopped` | The stream can't go on and reconnecting won't help: tell the user. Its kinds: |
| `ClientTooOld` | The server no longer serves this version of the client: update it. |
| `RequestRefused` | The server refused the request for good (HTTP 400). |
| `AccessRefused` | The API key doesn't give the stream, or another connection of the key took over (l2.md section 1); `error` says which. Its message gives the server's message and ends with what the user can do about that `error`. |
| `UnknownVersion` | A message or document of a format version this client doesn't read: update it. |
| `Setting` (Rust; Python raises a plain `Stopped`) | A setting of this machine the client can't use, such as a proxy in the environment that requests would go through: fix it. |
| `ProtocolError`, `DecodeError` | A message or document that can't be read. The client rules handle these; a program sees them only when it calls the decoders itself. |
| `ArchiveError` | Not an archive file this version can read. |
| `SourceError`, `ProxyError` | A source or proxy that can't be opened or started; the message says why, for the user. |

## 12. Conformance

- The wire vectors ([vectors/](vectors/)) hold for every implementation.
- The Python test suite is the conformance test of this document: it runs with
  `DATAHOSE_BACKEND=python` and with `rust`. The Rust crates have tests that mirror it.
