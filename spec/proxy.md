# Local proxy

The proxy runs on the user's machine and speaks Hyperliquid's WebSocket protocol
(<https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket>) on
localhost. Programs written for Hyperliquid connect to it instead of `wss://api.hyperliquid.xyz/ws`
and get Datahose data: every block, more price levels, and with the L4 stream every order.
It works from any language; the program needs no Datahose code.

## 1. Running

- Address: `ws://127.0.0.1:8765/ws` by default; `/` serves the same. The proxy listens on the
  loopback address only, unless told otherwise.
- Encryption: on the loopback address the proxy speaks plain `ws://` and `http://`. On any
  other address it speaks only `wss://` and `https://`, with a certificate and key the user
  gives it; it doesn't start without them. Nobody knows what a router forwards, so an
  unencrypted port may be reachable from anywhere. The user can turn this off (the CLI's
  `--insecure-plain`); the proxy then warns every time it starts. Whether the program trusts
  the certificate is the program's business: it uses its own trust store.
- It reads one source (a live stream, a cache process, an archive played back, or the sample) of
  one stream,
  for markets fixed when it starts. With the `l4` stream it serves every subscription below;
  with `l2` all but `l4Book` and `untriggeredOrders`.
- It starts serving once its books are loaded. It doesn't start (and says why) when the
  source can't be opened or refuses (for example a missing token, or a plan that doesn't
  cover the markets), or when a market asked for isn't in the first snapshot (it doesn't
  exist, or has no orders).
- It stops, and says why, when its source ends for good while it serves: a format version it
  can't read ([l2.md](l2.md) section 6), or a server that no longer serves its version (close
  code 4010). Both mean: update it. Programs connected lose their connection.

## 2. From the program

Text frames, each one JSON object, as Hyperliquid has them:

| Message | Answer |
|---|---|
| `{"method":"subscribe","subscription":{"type":…,"coin":…,…}}` | `{"channel":"subscriptionResponse","data":<the message>}`, then the subscription's messages (section 3). |
| `{"method":"unsubscribe","subscription":{…}}` | `{"channel":"subscriptionResponse","data":<the message>}`; the messages stop. |
| `{"method":"ping"}` | `{"channel":"pong"}` |
| `{"method":"post","id":<n>,"request":{"type":"info",…}}` | Hyperliquid's answer (section 5). |

A subscription is identified by its whole `subscription` object: the same object again is
already subscribed and changes nothing; unsubscribing needs the same object.

An error is `{"channel":"error","data":"<text>"}`: an unreadable message, a market the proxy
doesn't serve (the text names those it does), an option out of range, a request to trade.

## 3. Subscriptions served

`coin` is a market name as in [l2.md](l2.md). `time` is the block time in milliseconds since
1970-01-01 UTC (the block's `time` cut to milliseconds), except in `trades`, where each trade
keeps its own `time` from the stream; `height` is the block number. Prices and
sizes are the stream's decimal strings. On the `l4` stream, a level of `l2Book` and `bbo` is
a price queue of the L4 book: equal prices written differently (`"0.27"`, `"0.270"`) are one
level ([l4.md](l4.md) section 7.1), its `px` the text of the queue's first order.

The first message of a subscription comes right after its `subscriptionResponse`. After that,
a subscription's message is sent at the end of each block that changes what it shows. When
the source resyncs (l2.md section 5), every subscription gets its first message again.

### `l2Book`

`{"type":"l2Book","coin":"BTC","nSigFigs":null,"mantissa":null,"nLevels":100}`, every field
but `type` and `coin` optional:

| Field | Meaning |
|---|---|
| `nSigFigs` | null: prices as they are. 2–5: prices grouped to that many significant figures. |
| `mantissa` | Only with `nSigFigs` 5: null or 1, 2 or 5, the size of a group in units of the fifth significant figure. |
| `nLevels` | Levels per side, a whole number, at least 1; default **100**. A number above the book's depth gives every level. Hyperliquid's own `l2Book` always has 20. |

```json
{"channel":"l2Book","data":{"coin":"BTC","time":1794592828107,"levels":[
  [{"px":"100000.0","sz":"1.5","n":3},…],
  [{"px":"100010.0","sz":"0.2","n":1},…]]}}
```

`levels` holds the bids, best (highest) first, then the asks, best (lowest) first; `n` is the
number of orders at that price. Sent when those levels change.

**Grouping** (`nSigFigs` *k*): a price *p* with *e* digits before the point (*e* = ⌊log10 *p*⌋ + 1)
falls into a group of size *u* = 10^(*e* − *k*) × *m* (*m* = `mantissa`, or 1). A bid's group
is *p* rounded down to a multiple of *u*, an ask's rounded up. Each group's `sz` is the sum
of its levels' sizes and `n` the sum of their orders. A group's `px` and `sz` are written
without an exponent, without trailing zeros after the point, and with `.0` when whole
(`"95000.0"`, `"0.0123"`, `"469.3018"`), as Hyperliquid writes them. Grouping happens first,
then `nLevels` cuts. (`tools/compare_hyperliquid.py` compares this with Hyperliquid's own
`l2Book`.)

### `bbo`

`{"type":"bbo","coin":"BTC"}`:

```json
{"channel":"bbo","data":{"coin":"BTC","time":1794592828107,"bbo":[{"px":"100000.0","sz":"1.5","n":3},{"px":"100010.0","sz":"0.2","n":1}]}}
```

The best bid and best ask, each null when that side is empty. Sent when either changes.

### `trades`

`{"type":"trades","coin":"BTC"}`:

```json
{"channel":"trades","data":[{"coin":"BTC","side":"B","px":"100010.0","sz":"0.75","time":1794592807070,"hash":"0xab…","tid":900001,"users":["0x1111…","0x2222…"]}]}
```

The market's trades of one block (l2.md section 3, l4.md section 4), with `coin` added. No
first message: a block without trades sends nothing.

### `l4Book` (stream `l4`)

`{"type":"l4Book","coin":"BTC"}`: the messages of [l4.md](l4.md) section 4. First

```json
{"channel":"l4Book","data":{"Snapshot":{"coin":"BTC","time":<ms>,"height":<block>,"levels":[[<bids>],[<asks>]]}}}
```

with every resting order as an order object with its `user` (l4.md section 4), bids best price
first, asks best price first, each price's orders in fill order; then per block with events
in the market

```json
{"channel":"l4Book","data":{"Updates":{"time":<ms>,"height":<block>,"order_statuses":[…],"book_diffs":[…]}}}
```

with the market's order statuses and book diffs of that block, in the node's order.

### `untriggeredOrders` (stream `l4`)

`{"type":"untriggeredOrders","coin":"BTC"}`:

```json
{"channel":"untriggeredOrders","data":{"coin":"BTC","time":<ms>,"height":<block>,"orders":[["<user>",<order>],…]}}
```

The market's trigger orders, sorted by `oid`. Sent when they change.

## 4. HTTP `POST /info`

Hyperliquid's SDKs and programs read order books over HTTP too: `POST /info` with
`{"type":"l2Book","coin":…}`, at the same address as the WebSocket. The proxy answers such a
request itself when

- `coin` is a market it serves,
- its books are those of a block (not during a resync), and
- the request is one it could subscribe to as `l2Book` (section 3): `nSigFigs`, `mantissa` and
  `nLevels` in range.

The answer is the `data` of the `l2Book` message the same subscription would get now, with
**20** levels per side unless `nLevels` says otherwise (Hyperliquid's own answer has 20, and it
ignores `nLevels`):

```json
{"coin":"BTC","time":1794592828107,"levels":[[{"px":"100000.0","sz":"1.5","n":3},…],[…]]}
```

`200`, `Content-Type: application/json`. Any other `POST /info` goes to Hyperliquid (section 5):
other types, a market it doesn't serve, an option out of range (Hyperliquid answers it with
its own error), or a request during a resync.

## 5. Everything else goes to Hyperliquid

So that programs (and Hyperliquid's SDKs) that also use other data work unchanged, the proxy
passes on what it doesn't serve itself:

- Subscriptions of other types (`allMids`, `candle`, `userEvents`, …) and `post` requests of
  type `info` go to Hyperliquid's WebSocket; the answers come back unchanged. Each program
  connected gets a connection to Hyperliquid of its own, opened with the first message it
  passes on and closed when the program goes, so its subscriptions, `id`s and Hyperliquid's
  limits per connection are its own, as without the proxy. When that connection fails or
  closes, the program gets an error (section 2); the next message passed on opens a new one.
- HTTP `POST /info` (Hyperliquid's REST information endpoint) that section 4 doesn't answer
  goes to `https://api.hyperliquid.xyz/info`; the answer comes back unchanged.

What Hyperliquid answers is always live, also while the proxy plays back a recording: an HTTP
`l2Book` for a market the proxy doesn't serve, or with an option out of range, gets Hyperliquid's
book of now, not the recording's.

Trading never goes through the proxy: a `post` of type `action` gets an error, and HTTP
`/exchange` gets 403. Point the program's trading at Hyperliquid itself.

## 6. Where it differs from Hyperliquid

- `l2Book` has 100 levels per side by default (Hyperliquid: 20), and any number with `nLevels`;
  over HTTP 20 by default, and any number with `nLevels` there too.
- Over HTTP, `l2Book` shows the books of the last block the proxy has, and `time` is that
  block's time.
- Messages follow the blocks of the stream: `l2Book`, `bbo` and `untriggeredOrders` are sent
  when what they show changed in a block, every block if need be. (Hyperliquid's own `l2Book`
  came every few seconds when we compared.)
- `time` is the block time, the same in every message of a block (a trade keeps its own time).
- Messages can be far larger: the first `l4Book` message of a busy market holds every
  resting order, megabytes for the busiest markets, and more as the number of orders grows.
  Many WebSocket libraries close the connection on a message above a default limit (Python's
  `websockets`: 1 MB), so a program must turn that limit off or raise it.
- Markets are those the proxy was started with.

## 7. Test vectors

[vectors/proxy/](vectors/proxy/) holds `messages.json`: cases of a book (price levels, as in
L2) or an L4 market (by a block of [vectors/l4/stream.json](vectors/l4/stream.json)), with a
subscription and the message it gives, or with an HTTP `POST /info` request (`info`) and the
proxy's answer (section 4). Compare them as JSON values (the order of fields doesn't matter).
