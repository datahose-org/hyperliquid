# PositionMap stream

Datahose runs its own Hyperliquid nodes and delivers their market data to subscribers. It is
a datahose.org project, not affiliated with Hyperliquid. This document specifies the
**Datahose PositionMap stream**, version 2. It covers every account's open positions in every
perpetual market (Hyperliquid's own and the builder-deployed ones), block by block:

- per account and market: the signed position size and its entry cost basis, from which the
  entry price follows;
- after every block, the positions that changed in it, with their new values.

Hyperliquid itself answers position queries one account at a time (`clearinghouseState`). The
positions we send are checked continuously against the chain's own state: they are the
chain's, exactly.

Like the L2 and L4 streams ([l2.md](l2.md), [l4.md](l4.md)), it comes one block at a time over
a WebSocket, and clients join from a **keyframe**, a full copy fetched over HTTPS. Frames and
keyframes are compact binary. A checksum on every changed market lets the client detect
when its positions diverge from the stream (section 4).

Not included: margin, leverage, funding, unrealized PnL, spot balances, vault and sub-account
grouping. A position changes only by a fill, so the stream has no event for anything else.

Read this if you want to write your own client or check what ours does. Use `PMStream` in
the Python package to read positions by market or account.

## Terms

| Term | Meaning |
|---|---|
| server, client, block, resync | As in [l2.md](l2.md). This document covers the stream `posmap`. |
| market | A perpetual market by its Hyperliquid name: `BTC` for Hyperliquid's own, `<dex>:<name>` for a builder-deployed one (`xyz:NVDA`). Spot and outcome markets have no positions. |
| account | A Hyperliquid address, 20 bytes; as text lowercase hex with `0x`. |
| position | One account's holding in one market: a size and a cost basis, size never 0. |
| frame | The binary message for one block (section 2). |
| keyframe | A document with every open position after one block, fetched over HTTPS (section 2). |
| keyframe reference | A stream message that announces a new keyframe and where to fetch it. |
| in sync | The client's positions equal the server's after a known block. |

## 1. Connecting

```text
wss://<endpoint>/subscribe?streams=posmap&coins=BTC,xyz:NVDA
```

As [l4.md](l4.md) section 1, with `streams=posmap` on the L4 endpoint. `coins` limits the frames
and the keyframe parts a client needs to the markets listed (all positions in those markets);
without it the client gets every market.

### Together with L2 or L4 on one connection

```text
wss://<endpoint>/subscribe?streams=l4,posmap&coins=BTC,xyz:NVDA
```

`streams=l4,posmap` (either order) makes one connection carry both streams, and
`streams=l2,posmap` likewise with L2. A connection carries at most one of `l2` and `l4`; any
other value of `streams` gets HTTP 400 with the reason as plain text. `coins` applies to both
streams. The streams are independent; they share only the socket and the chain's block numbers.

- **Messages:** each stream has its own frames and keyframe references. A frame (binary)
  says which stream it belongs to by its `type` `l2`, `l4` or `posmap` (a frame of any other
  `type` belongs to neither), a reference or stream status
  by its `stream`, on every connection, with one stream or two. A client follows a stream by
  taking the frames, references and statuses that name it and ignoring the others: the
  other stream's frames, references and statuses. A message that names neither stream (a reference
  without a readable `stream`, say) is the `l2` or `l4` stream's: that one finds it unreadable
  and resyncs, PositionMap never sees it. Whatever keeps track of a stream's blocks or
  references without following it (a cache process, a recorder) goes by the same rule: only
  the stream's own block messages and references count, so nothing else that carries a block
  number takes the place of that block's real message. Notices belong to the connection, not
  to a stream. A
  stream status names its stream because one stream can stall while the other goes on.
- **Order:** within a stream, frames come in block order as usual. Between the streams there is
  none: the PositionMap frame of block N can come before or after the L4 frame of block N, and
  either stream can pause while the other goes on.
- **Liveness:** the other stream's frames and the acks keep the connection alive, so rule 11 of
  l2.md section 5 sees no silence when one stream stalls. The stalled stream's `delayed` status
  says so. Since both streams have a frame every block, a client may also treat 30 seconds
  with neither a frame nor a status of one stream, while the other goes on, as a dead
  connection and reconnect (rule 10).
- **State:** the client keeps the rules of section 5 for each stream on its own, with its own
  `B`, buffer, gaps and resync. A resync of one stream leaves the other alone.
- **Unknown version** in either stream: the client stops the connection and tells its user to
  update it, as for one stream.
- **Acks:** one `ack <block>` per second for the connection, with the highest block received
  in either stream ([l2.md](l2.md) section 5, rule 9).
- **Resume:** `from` is the lower of the two streams' `B`. Both streams then start after it; the
  one that was ahead ignores the frames it already has (block ≤ its `B`). A stream that isn't in
  sync doesn't count: if neither is, leave `from` out.
- **Close codes** end the connection, so they end both streams.

[vectors/posmap/combined.json](vectors/posmap/combined.json) plays these rules through: both
streams on one connection, each stalling in turn while the other goes on.

## 2. Messages

### Frame (binary)

One binary WebSocket message per block: a header line of ASCII JSON, a newline (byte `0a`),
then the sections (section 7) of the subscribed markets in which positions changed in this
block, in market name order:

```text
{"type":"posmap","v":2,"block":1244386441,"time":"2026-12-03T20:25:46.205513420","sent":1796329546300}\n
<section><section>..
```

| Field | Type | Meaning |
|---|---|---|
| `type` | string | `posmap`. |
| `v` | integer | Version of the encoding (section 7). |
| `block`, `time`, `sent` | | As in [l2.md](l2.md) section 2. |

Clients must ignore header fields they don't know.

- There is one frame for every block, in order, even when no position changed (then the frame
  ends after the newline). Block numbers go up by exactly one; anything else is a gap.
- A frame lists **values after the block**. Applying the same frame twice leaves the same positions.
  A client follows every block after the keyframe in order so it picks up all position changes.

### Keyframe reference (`"type":"snapshot_ref"`, text)

As in [l4.md](l4.md) section 2, with `stream` `posmap` and the `url` pointing to a PositionMap keyframe document
(`.../posmap/v2/<block>.bin`). A new keyframe comes about every 30 seconds today (every block
divisible by 360); the interval isn't guaranteed.

### Keyframe document

Fetched as in [l4.md](l4.md) section 2 (HTTPS `GET`, range requests answered). A header line,
a newline, then the body:

```json
{"type":"posmap_keyframe","block":1244386440,"time":"2026-12-03T20:25:46.135253296","v":2,
 "enc":"zstd","idx":[["0G",0,7890],["2Z",7890,17274],["AAVE",17274,29970],..]}
```

| Field | Type | Meaning |
|---|---|---|
| `type` | string | `posmap_keyframe`. |
| `block`, `time` | | The block after which this is the state, and its block time. |
| `v` | integer | Version of the encoding (section 7). |
| `enc` | string | `zstd`: every part is one complete zstd frame holding one section. |
| `idx` | array of `[market, start, end]` | Byte range in the body of each market's part, in market name order. Offsets count from the first byte after the newline; `end` is exclusive. A market at most once: a document that names one twice can't be used. |

Every market with open positions has a part; one that isn't in `idx` has none. A full document
is about 11 MB today and grows with the number of positions: don't build in a size limit.

## 3. Content

A section gives, for one market, positions as (account, size, cost basis):

- **size** `s8`: signed integer in units of 10⁻⁸ of the market's base asset; positive is long,
  negative short. Every Hyperliquid perp size is a whole number of these units (no market has
  more than 6 size decimals). `s8 / 10⁸` is the size as Hyperliquid's API shows it (`szi`).
- **cost basis** `e`: unsigned integer in units of 10⁻⁶ of the market's collateral (USDC for
  most markets): what the position cost to open, `Σ price × size` over its opening fills,
  reduced pro rata as it closes. Positive for longs and shorts.
- **entry price** = `e / 10⁶ / |s8 / 10⁸|`, as Hyperliquid computes `entryPx`; the API shows it
  rounded for display, so compare with a tolerance there, not here.
- **`e` = 0 with `s8` ≠ 0** means the cost basis is **unknown**. The server sends it for a position it
  had to repair from a fill that contradicted its own state (it never has on the live stream):
  `e` stays 0 while the position grows or shrinks, and is
  known again once it has been flat. A client shows no entry price for it. Checksums include `e` = 0
  like any other value.

Our client delivers positions in two views: per market (all positions, sortable by size) and
per account (all markets). Sizes and cost bases are exact; clients should keep them as integers
and divide only for display.

## 4. Checksums

Every section ends with the checksum of its market **after the block**: the sum, modulo 2³², of
`h32(item)` over **all** open positions of the market, not just the ones in the section.

- `h32(bytes)`: the CRC-32 of the bytes (as zlib computes it), then on 32-bit unsigned values
  with wrap-around: `h ^= h >> 16; h *= 0x85EBCA6B; h ^= h >> 13; h *= 0xC2B2AE35; h ^= h >> 16`.
  The same function as L4's `h16` ([l4.md](l4.md) section 7.12), all 32 bits.
- `item`: 36 bytes: the account's 20 address bytes, `s8` as a signed 64-bit little-endian
  integer, `e` as an unsigned 64-bit little-endian integer.

The sum is updated per change: subtract the old item's `h32`, add the new one's. A market whose
last position closes has checksum 0. Different positions can produce the same checksum.

## 5. Client behaviour

The rules of [l4.md](l4.md) section 5 apply, with these differences:

- **Fetched keyframe:** check that the header's block matches the reference. Load the indexed
  parts for the subscribed markets. Each part must contain exactly one section for its indexed
  market and have a checksum that matches its positions. An unreadable keyframe is a failed
  fetch (L2 rules 2 and 3). Once the keyframe passes these checks, set `B` to its block and
  apply the buffered frames after `B` in order.
- **Frames while in sync:** a frame with block `B` + 1 is applied section by section (section
  7.3); after each section compare its checksum with yours. A mismatch: resync.
- **Decoder state:** keep the current positions and their checksums. While in sync, process a
  block with a keyframe like any other block.

## 6. Compatibility

Every encoding change raises `v` in the same stream. A switch to a new `v` follows the
rollout and decoder state rules of [l4.md](l4.md) section 6. Keyframes carry their own version
and checksums. Verify a keyframe's checksums using its version. Check each frame using the
version in its header. Keyframe URLs carry `v` (`posmap/v2/`). **Versions:** 2.

## 7. Encoding

Version `v` 2.

### 7.1 Basic types

varint, signed (zigzag) and their limits as in [l4.md](l4.md) section 7.1. `u32` is four bytes,
big-endian. `text` is a varint byte length, then UTF-8.

### 7.2 Section

```text
section = market:text  n:varint  (address:20 bytes  s8:signed  e:varint){n}  checksum:u32
```

- `market`: the market's name (section Terms).
- `n` positions, ordered by address (bytewise ascending), no address twice.
- In a frame a position with `s8` = 0 (and `e` = 0) has closed: remove it. In a keyframe `s8` is
  never 0.
- `checksum`: section 4.

A section has no length field: it ends after its checksum. A frame's body is its sections one
after another; a keyframe part is exactly one section.

### 7.3 Applying a frame

For each section: for each position, remove the account's old position in that market (if any),
then add the new one unless `s8` = 0. Then compare the market's checksum (section 4) with the
section's.

### 7.4 Worked example

The section for market `BTC` with one position, account
`0x00000000000dfd47d200dc26e4e5c79b7e6de984`, size 0.1 BTC (`s8` = 10,000,000), cost basis
6,650 USDC (`e` = 6,650,000,000; entry price 66,500):

```text
item     00000000000dfd47d200dc26e4e5c79b7e6de984 8096980000000000 80f25e8c01000000
h32      0xfa3a4d3e
section  03 425443 01 00000000000dfd47d200dc26e4e5c79b7e6de984 80dac409 80e5fbe218 fa3a4d3e
```

A second position in the same market, account `0x000000236c4916f5d00f9964af6c7018cf720000`,
short 0.51306 (`s8` = −51,306,000), `e` = 12,089,779,040, has `h32` `0x7ede536b`; the market's
checksum with both is `0x7918a0a9`.

## 8. Test vectors

In [vectors/posmap/](vectors/posmap/), built like [vectors/l4/](vectors/l4/):

- `checksum.json`: items (address, `s8`, `e`), their bytes and `h32`, and a two-position market
  checksum (the worked example of section 7.4 among them).
- `stream.json`: a keyframe of five real markets (`io:GPRO`, `io:SOXL`, `para:ANTH`, `para:SMCI`,
  `xyz:GIGADEV`) and the 2,000 frames after it (about two minutes), with the positions and
  checksums expected after every block. The window holds positions opening, growing, shrinking,
  closing and flipping sides.
- `client.json`: the rules of section 5 as steps (frames, references, fetched keyframes, new
  connections) with the client's action and state after each, in the format of
  [vectors/l4/client.json](vectors/l4/client.json): join and follow, gap, unreadable frame,
  checksum mismatch, waiting for a usable reference, keyframe with a wrong checksum, positions
  opening and closing, notices, a `v` that isn't an integer and an unknown version, stream
  statuses (also of another stream, and without `stream`), references of another stream and
  without `stream`, resume after a reconnect, and a reference kept during a fetch (fetched after a
  failure or an unusable keyframe, dropped by a gap).
- `combined.json`: one connection that carries L2 and PositionMap (section 1), as steps with
  each stream's action and state and the ack after each: joining both, each stream ignoring the
  other's messages and references, PositionMap stalling (its status naming it) while L2 goes on,
  then L2 stalling while PositionMap goes on, and a resumed connection. `tools/combined_vectors.py`
  writes it; its expected results are written from this document, not from a client.
- `reference_decoder.py`: a short decoder written from this document only; it decodes
  `stream.json` and checks every expected block.
- `make_client_vectors.py`: builds `client.json` from a reference model of section 5 on top of
  `reference_decoder.py`.
