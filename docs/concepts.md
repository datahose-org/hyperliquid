# Concepts

## Choose a stream

| Stream | What you get | Use it to… |
|---|---|---|
| L2 (`l2`) | Total resting size and order count at each price, plus trades and liquidations | Read spreads or depth across the full book |
| L4 (`l4`) | Individual resting orders with owners, order statuses and trades | Follow an order or account, or see the order of execution at a price |
| PositionMap (`posmap`) | Open perpetual positions by market and account, with size and entry price when known | Follow changes in exposure for a market or account |

Market names are case-sensitive, for example `BTC` or `xyz:XYZ100`. Filter to the
markets you need with `coins` in either client or `--coins BTC,ETH` on the command line;
a key for a number of markets needs them named
([keys for a number of markets](sources.md#connect-live)). An outcome market has two sides, each
with a name of its own (`#14920`, `#14921`); on a key they count as one market.
Use decimal arithmetic for prices and sizes.

## Read the book after each block

The first L2 block comes from a snapshot, a full copy of the book. L4 and PositionMap
call their full copies keyframes. After loading the full copy, the client applies
each block's changes and then yields the block. The book views show the state after
that block until you ask for the next one. If you need an older book later, copy out
the values you need before advancing the iterator.

In Python, iterate asynchronously over `blocks()` and read `stream.books` inside the
loop. In Rust, await the next item from `blocks()` and read `stream.books()` after the
result succeeds. In both, the block's `changed` set identifies markets that changed.
A block can also carry trades even if its book did not change.

If the client cannot account for missing blocks or detects a checksum mismatch, it
resynchronizes. Book views may be stale while it does so. The next snapshot block
means the client replaced its books and can continue from that block. If your
program keeps its own derived state, use that block to rebuild it. See
[stream health](stream-health.md) for transport delays and reconnects.

## Sources and sinks

A source reads data and keeps books. Live connections, connections to a Datahose
cache, and archive replays expose the same block and book model in Python and Rust.
A sink consumes a source. For instance, a recorder writes the received messages
while the source runs. The `datahose` command has three: `record` takes any source,
`cache` serves the live stream again, and `proxy` serves one L2 or L4 source in
Hyperliquid's format. Programs in Python or Rust can replay the recordings and connect
to the cache; a program in any language can use the proxy over WebSocket. In Python,
the same sinks are also a library. [Recording, proxy and cache](tools.md)
