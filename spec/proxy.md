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
- An outcome market's `l2Book` shows both its sides (section 3), so the proxy serves outcome
  markets only from Datahose's live stream (its own `wss://….datahose.org` addresses), which
  carries every market it is asked for: named with one side, it reads the other too (the CLI
  adds it to `--coins`; the two count as one market on a key, [l2.md](l2.md) section 1) and
  serves both; with every market, both sides of every outcome market, also one whose own side
  has no orders yet. A cache process, another address and a recording don't say whether they
  hold both sides: from them the proxy serves no outcome market. It doesn't start when one is
  named, or when outcome markets are all the source has; otherwise it leaves them out and says
  so once (a recording's own markets).
- It starts serving once its books are loaded. It doesn't start (and says why) when the
  source can't be opened or refuses (for example a missing token, or a plan that doesn't
  cover the markets), or when a market asked for isn't in the first snapshot (it doesn't
  exist, or has no orders; an outcome market is there when either side is; one it doesn't
  serve, of a recording's own markets, needn't be).
- It stops, and says why, when its source ends for good while it serves: a format version it
  can't read ([l2.md](l2.md) section 6), or a server that no longer serves its version (close
  code 4010); both mean: update it. Or a reconnect refused for the token (HTTP 401): it doesn't
  retry that as a client does, as the cache process doesn't ([cache.md](cache.md) section 6),
  nor do `datahose check` and `record`. Programs connected lose their connection.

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
doesn't serve (the text names those it does), `l4Book` or `untriggeredOrders` without the `l4`
stream or without a market, a request to trade.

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

**Repeats** (off unless the user turns them on with a number of seconds *S*, the CLI's
`--repeat`): an `l2Book` or `bbo` subscription whose view hasn't changed also gets its message
at the end of the first block whose time is at least *S* seconds after the `time` of its last
message, unless the stream has stalled then (section 4). A repeat is the message the subscription
would get now, with that block's `time`. A program that takes a quiet book for a stuck one keeps
using it; a stream that stops or falls behind sends no repeats, so the program still notices.

**Recognised exactly:** the proxy serves an `l2Book`, `bbo` or `trades` subscription only when
`coin` is a market name (a string, not empty), the object has no field but those its type lists
below, and every option is in range. Any other subscription of these types goes to Hyperliquid
(section 5), which answers it as it would without the proxy. A program that changes how it asks
(a new field, another spelling) gets Hyperliquid's data, never a wrong answer. `l4Book` and
`untriggeredOrders`, which Hyperliquid doesn't serve, get an error instead.

### `l2Book`

`{"type":"l2Book","coin":"BTC","nSigFigs":null,"mantissa":null,"nLevels":100}`, every field
but `type` and `coin` optional, no other field:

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

**Grouping** (`nSigFigs` *k*), as Hyperliquid groups:

- One group size *u* for the whole book, both sides, from the best bid *b*: with *e* digits
  before its point (*e* = ⌊log10 *b*⌋ + 1), *u* = 10^(*e* − *k*) × *m* (*m* = `mantissa`, or
  1). With no bids, *b* is the best ask (unconfirmed: Hyperliquid's answers seen for such a
  book fit this and other rules alike). *u* stays the same across a power of ten: ETH at
  1,470 with `nSigFigs` 2 has *u* = 100, so a bid at 990 falls into 900, an ask at 10,050
  into 10,100.
- A bid's group is its price rounded down to a multiple of *u*, an ask's rounded up. A bid
  below *u* falls into the group *u*.
- `n` is the sum of the group's orders. `sz` is the sum of its levels' sizes, written as
  Hyperliquid writes a size: the binary64 number nearest to the sum, with 10 decimals
  (`"6964983.2999999998"` for 6964983.3). A level's size is the number its text stands for:
  that text is such a print of Hyperliquid's binary64 sum of the level's *n* orders and can be
  a few units in the last place off. With *x* the binary64 nearest to the text and *ulp* the
  distance from *x* to the next larger binary64, the size is the text rounded (half to even)
  to the fewest decimals, 0 to 10, whose nearest binary64 is within *n* × *ulp* of *x*
  (`"1963074.5999999999"` with 2 orders is 1963074.6, `"350000.1900000001"` with 2 orders
  350000.19).
- A group's `px` and `sz` are written without an exponent, without trailing zeros after the
  point, and with `.0` when whole (`"95000.0"`, `"0.0123"`, `"469.3018"`).

Grouping happens first, then `nLevels` cuts. (`tools/compare_hyperliquid.py` compares this
with Hyperliquid's own `l2Book`.)

**`spread`**: with `nSigFigs`, `data` has a fourth field after `levels`, as Hyperliquid's has:
the best ask minus the best bid of the book before grouping (exact), written as a group's `px`
(`"1.0"`, `"0.00004"`). It is left out when either side is empty. Without `nSigFigs` there is
none.

```json
{"channel":"l2Book","data":{"coin":"BTC","time":1794592828107,"levels":[[{"px":"95000.0","sz":"3.5","n":6},…],[{"px":"96000.0","sz":"2.2","n":4},…]],"spread":"1.0"}}
```

**Outcome markets** (`#E`, [l2.md](l2.md) section 1): each side of an outcome is its own market,
`#E` with *E* = 10 × outcome + side (side 0 or 1), and the other side is `#E'` with *E'* = *E*
xor 1 (`#14920` and `#14921`; the last digit's lowest bit). Buying one side at *p* is selling
the other at 1 − *p*, and Hyperliquid matches both in one book, so its `l2Book` of `#E` shows
`#E`'s levels and `#E'`'s, mirrored:

- the bids are `#E`'s bids and, at 1 − *p*, `#E'`'s asks at *p*; the asks are `#E`'s asks and,
  at 1 − *p*, `#E'`'s bids at *p*; each side best first;
- a mirrored level keeps its size and order count; its `px` is 1 − *p* written as a group's
  (above: `"0.00756"` for 1 − 0.99244);
- a price on both books is one level: `n` the sum of both, `sz` the sum of both sizes written
  as a group's (each level's size recovered from its text as above); a level of one book keeps
  its texts;
- grouping, `spread` and `nLevels` then work on this book: the step comes from its best bid
  (else its best ask), whichever book that level came from.

The books of other outcomes, also those of one question, stay apart. `bbo` and `trades` show the
market's own side only (below).

### `bbo`

`{"type":"bbo","coin":"BTC"}`, no other field:

```json
{"channel":"bbo","data":{"coin":"BTC","time":1794592828107,"bbo":[{"px":"100000.0","sz":"1.5","n":3},{"px":"100010.0","sz":"0.2","n":1}]}}
```

The best bid and best ask, each null when that side is empty. Sent when either changes. For an
outcome market, those of its own side only: Hyperliquid's `bbo` doesn't merge in the other side,
unlike its `l2Book`.

### `trades`

`{"type":"trades","coin":"BTC"}`, no other field:

```json
{"channel":"trades","data":[{"coin":"BTC","side":"B","px":"100010.0","sz":"0.75","time":1794592807070,"hash":"0xab…","tid":900001,"users":["0x1111…","0x2222…"]}]}
```

The market's trades of one block (l2.md section 3, l4.md section 4), with `coin` added. No
first message: a block without trades sends nothing. For an outcome market these are the trades
the stream has for that side; Hyperliquid's differ (section 6).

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

Hyperliquid's SDKs and programs read order books and trades over HTTP too: `POST /info`, at
the same address as the WebSocket. The proxy answers two of these requests itself, `l2Book` and
`recentTrades`; any other goes to Hyperliquid (end of this section).

### `l2Book`

`{"type":"l2Book","coin":…}`. The proxy answers such a request itself when

- `coin` is a market it serves,
- its books are those of a block (not during a resync),
- its stream hasn't stalled (below), and
- the request is one it would serve as an `l2Book` subscription (section 3, recognised
  exactly): no field but `type`, `coin`, `nSigFigs`, `mantissa` and `nLevels`, each in range.

**Stalled:** a block's delay is the time it was received minus its block time. The stream has
stalled when the last block's block time, plus the smallest delay of any block so far, is more
than **2 seconds** before now. Live, both times are on a steady clock: the current time when the
program started plus the monotonic time since, so setting the machine's clock while it runs
doesn't count (a replay: the time of the record being played). The smallest delay is what the
connection normally takes, so a clock on the program's machine that is off doesn't count either. The stream has a frame for every block, so
this holds when no block came for that long, while the stream reconnects, and while blocks that
came late are still being caught up. Then the request goes to Hyperliquid, and the program gets
Hyperliquid's book of now. It can't tell whether the stream is behind Hyperliquid itself (nothing
here to compare with), only that it is later than it has been.

The answer is the `data` of the `l2Book` message the same subscription would get now, with
**20** levels per side unless `nLevels` says otherwise (Hyperliquid's own answer has 20, and it
ignores `nLevels`). The user can start the proxy with another number for requests without
`nLevels` (the CLI's `--http-levels`): programs that don't send `nLevels` (Freqtrade, and
CCXT's `fetch_order_book` unless it is given `nLevels` in its `params`) then get that many.

```json
{"coin":"BTC","time":1794592828107,"levels":[[{"px":"100000.0","sz":"1.5","n":3},…],[…]]}
```

`200`, `Content-Type: application/json`.

### `recentTrades`

`{"type":"recentTrades","coin":"BTC"}`, no other field: Hyperliquid answers it with the
market's last 10 trades. The proxy keeps the trades of every market it serves as they come
(the `trades` of section 3; no other market's, not even one listed after it started), at most *N* per market, the oldest dropped first (*N* = 10,000
unless the user says otherwise, the CLI's `--trade-history`; 0 keeps none). It answers such a
request itself when

- `coin` is a market it serves and the request has no field but `type` and `coin` (as section 3
  recognises a subscription exactly),
- its books are those of a block and its stream hasn't stalled (as for `l2Book` above), and
- it holds at least 10 trades of that market: an answer is never shorter than Hyperliquid's.

The answer is every trade it holds of that market, newest first: the last block's trades first,
each block's trades in the reverse of the stream's order (Hyperliquid's own answer has that
order too). Each trade is as in a `trades` message, with `coin`:

```json
[{"coin":"BTC","side":"A","px":"100005.0","sz":"0.1","time":1794592808012,"hash":"0xcd…","tid":900002,"users":["0x3333…","0x1111…"]},
 {"coin":"BTC","side":"B","px":"100010.0","sz":"0.75","time":1794592807070,"hash":"0xab…","tid":900001,"users":["0x1111…","0x2222…"]}]
```

The trades held are those since the source's last snapshot block (its first block is one): a
resync (l2.md section 5) loses the trades of the blocks it skips, so it empties every market's
trades, and they gather again from the snapshot on. A resumed connection that lost no block
keeps them. They are held in memory only, so they start again when the proxy does.

`200`, `Content-Type: application/json`.

### Everything else

Any other `POST /info` goes to Hyperliquid (section 5):
other types, a market it doesn't serve, an option out of range or a field it doesn't know
(Hyperliquid answers it, or gives its own error), a request during a resync or while the
stream has stalled, and a `recentTrades` for a market of which it holds fewer than 10 trades.

## 5. Everything else goes to Hyperliquid

So that programs (and Hyperliquid's SDKs) that also use other data work unchanged, the proxy
passes on what it doesn't serve itself:

- Subscriptions of other types (`allMids`, `candle`, `userEvents`, …), those of section 3 it
  doesn't recognise exactly, and `post` requests of type `info` go to Hyperliquid's WebSocket; the answers come back unchanged. Each program
  connected gets a connection to Hyperliquid of its own, opened with the first message it
  passes on and closed when the program goes, so its subscriptions, `id`s and Hyperliquid's
  limits per connection are its own, as without the proxy. When that connection fails or
  closes, the program gets an error (section 2); the next message passed on opens a new one.
- HTTP `POST /info` (Hyperliquid's REST information endpoint) that section 4 doesn't answer
  goes to `https://api.hyperliquid.xyz/info`; the answer comes back unchanged.

What Hyperliquid answers is always live, also while the proxy plays back a recording: an HTTP
`l2Book` for a market the proxy doesn't serve, or with an option out of range, gets Hyperliquid's
book of now, not the recording's.

The proxy logs why it passed on a subscription, an HTTP `l2Book` or an HTTP `recentTrades` it
would otherwise serve, once per reason (a stall, a resync and too few trades excepted; one it
doesn't recognise exactly as an error, also when unsubscribing), and every minute how many of
these it answered itself and how many it passed on, with the reasons.

Trading never goes through the proxy: a `post` of type `action` gets an error, and HTTP
`/exchange` gets 403. Point the program's trading at Hyperliquid itself.

## 6. Where it differs from Hyperliquid

- `l2Book` has 100 levels per side by default (Hyperliquid: 20), and any number with `nLevels`;
  over HTTP 20 by default (or the number the proxy was started with), and any number with
  `nLevels` there too.
- Over HTTP, `l2Book` shows the books of the last block the proxy has, and `time` is that
  block's time.
- Over HTTP, `recentTrades` has every trade since the proxy started or last resynced, up to
  10,000 per market by default (Hyperliquid: the last 10). A `post` of `recentTrades` over the
  WebSocket still goes to Hyperliquid (section 5).
- Messages follow the blocks of the stream: `l2Book`, `bbo` and `untriggeredOrders` are sent
  when what they show changed in a block, every block if need be. (Hyperliquid's own `l2Book`
  came every few seconds when we compared.) With repeats on, an unchanged `l2Book` or `bbo`
  also comes every *S* seconds.
- `time` is the block time, the same in every message of a block (a trade keeps its own time).
- Messages can be far larger: the first `l4Book` message of a busy market holds every
  resting order, megabytes for the busiest markets, and more as the number of orders grows.
  Many WebSocket libraries close the connection on a message above a default limit (Python's
  `websockets`: 1 MB), so a program must turn that limit off or raise it.
- Markets are those the proxy was started with.
- An outcome market's `trades` (and HTTP `recentTrades`): Hyperliquid's for `#E` also list each
  trade within the other side `#E'`, mirrored (1 − price, buyer and seller swapped), with a `tid`
  of their own that the stream doesn't carry; a trade between both sides names both users, where
  the stream has `null` for the user on the other side, and when the same order (`hash`) also
  traded within one side its `tid` differs from the stream's. The proxy sends the stream's trades.

## 7. Test vectors

[vectors/proxy/](vectors/proxy/) holds `messages.json`: cases of a book (price levels, as in
L2) or an L4 market (by a block of [vectors/l4/stream.json](vectors/l4/stream.json)), with a
subscription and the message it gives, or with an HTTP `POST /info` request (`info`, with
`levels` the proxy's number for requests without `nLevels` when set) and the proxy's answer
(section 4). A case of an outcome market also has `other`, the book of its other side, which
`l2Book` merges in (section 3). Compare them as JSON values (the order of fields doesn't matter).
`history.json` holds cases of `recentTrades` (section 4): the most trades kept per market (and,
where given, the markets served; else every market), then
blocks (whether a snapshot block, the trades by market) and requests with the proxy's answer,
or null where it holds too few and the request goes to Hyperliquid.
`stalled.json` holds cases of the rule of section 4: blocks (block time, received), then the
source's clock, and whether the stream has stalled. `recognized.json` holds subscriptions and
HTTP requests for a market the proxy serves, and whether it serves them, passes them on or
answers with an error (section 3, recognised exactly). `repeat.json` holds cases of the repeat
rule of section 3: *S*, the time of the last message, the block's time, whether the stream has
stalled, and whether the message goes out again.
