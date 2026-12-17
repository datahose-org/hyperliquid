# Wire format specification

This directory defines the data that Datahose sends and how a client must handle it. It
is written so that you can build your own client in any language without reading our code.
Where this text and our code disagree, this text is right and the code has a bug.

| Document | What it covers |
|---|---|
| [l2.md](l2.md) | L2 stream: the full-depth order book of every market, every block, plus trades |
| [l4.md](l4.md) | L4 stream (v6): resting orders, trigger orders, order events and trades, every block |
| [posmap.md](posmap.md) | PositionMap stream (v2): every account's open perpetual positions, every block |
| [proxy.md](proxy.md) | The local proxy: Hyperliquid's WebSocket protocol on your machine, fed by Datahose |
| [cache.md](cache.md) | The cache process: the same streams kept ready and served again, so a program starts at once |
| [archive.md](archive.md) | Archive files: a stream recorded as a client received it, to play back later |
| [api.md](api.md) | The programming interface every client library of ours offers: Python, Rust, and Python with the Rust backend |
| [vectors/](vectors/) | Test vectors: inputs and the exact results a correct client produces |

"Must" means a client that doesn't do it will show a wrong book or get disconnected.
"Should" means recommended; a client that skips it still works.
