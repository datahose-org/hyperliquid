# Datahose for Hyperliquid

[![Tests](https://github.com/datahose-org/hyperliquid/actions/workflows/tests.yml/badge.svg)](https://github.com/datahose-org/hyperliquid/actions/workflows/tests.yml)
[![Vectors](https://github.com/datahose-org/hyperliquid/actions/workflows/vectors.yml/badge.svg)](https://github.com/datahose-org/hyperliquid/actions/workflows/vectors.yml)
[![Static](https://github.com/datahose-org/hyperliquid/actions/workflows/static.yml/badge.svg)](https://github.com/datahose-org/hyperliquid/actions/workflows/static.yml)
[![Package](https://github.com/datahose-org/hyperliquid/actions/workflows/package.yml/badge.svg)](https://github.com/datahose-org/hyperliquid/actions/workflows/package.yml)

Follow Hyperliquid market data block by block, live or from recordings: every price level
and every change, where Hyperliquid's own API sends a shallow book and not every block. A
[datahose.org](https://datahose.org) project, not affiliated with Hyperliquid.

- **L2** gives every order book price level, along with trades and liquidations.
- **L4** gives every resting order with its owner, order statuses and trades.
- **PositionMap** gives open perpetual positions by market and account.

Keys: [limited free beta through 20 January 2027](https://datahose.org/beta); after that, plans
from $10/month on [datahose.org](https://datahose.org).

## What you get

- **A local proxy for the trading program you already use.** It speaks Hyperliquid's own
  API: Freqtrade, CCXT, Hyperliquid's Python SDK or your own code point their market data
  at it and get the book whenever the levels they ask for change, 100 per side or any
  depth. Orders still go to Hyperliquid.
- **The `datahose` command** runs the proxy, checks a stream, records it to archive files
  and runs a cache that several programs share on one connection. It is a Rust program,
  with a Python version that runs wherever Python does.
- **A Python package**, `datahose-hyperliquid`, that keeps the books for your program as
  blocks arrive. Its optional `fast` extra does the decoding in Rust behind the same API.
- **Rust crates**: `datahose-hyperliquid` for live streams and recordings,
  `datahose-hyperliquid-core` for the decoders and books on their own.
- **Open wire specifications** with test vectors, so a client in any other language can be
  written without reading our code.

## Try it without a token

A short recording (about 10 MB) downloads once from this project's GitHub release, then
plays back from your cache; it needs no access token. With Python 3.11 or newer, on Linux or
macOS (on Debian and Ubuntu, `sudo apt install python3-venv` first):

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install "datahose-hyperliquid[fast]"
datahose check --source sample --streams l2 --speed 0
```

The report ends in `OK: the recording plays back correctly.` On Windows, the
[getting started guide](https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md)
has the PowerShell lines.

The `fast` extra brings the Rust program, prebuilt for Linux, macOS and Windows; where
pip finds none for your system, install `datahose-hyperliquid` alone and the command
runs in pure Python.

Without Python, download the `datahose` program for your platform from the
[release page](https://github.com/datahose-org/hyperliquid/releases), or build it with
`cargo install datahose-hyperliquid-cli`. In Rust, add the client with
`cargo add datahose-hyperliquid`.

## Documentation

On datahose.org, short pages: [quick start](https://datahose.org/docs/start/), [connect with a key](https://datahose.org/docs/connect/)
(keys, one connection per key, reconnects), [the proxy](https://datahose.org/docs/proxy/), the trading programs
[Freqtrade](https://datahose.org/docs/freqtrade/), [CCXT](https://datahose.org/docs/ccxt/) and
[Hyperliquid's Python SDK](https://datahose.org/docs/hyperliquid-sdk/), and [streams and reference](https://datahose.org/docs/reference/).
The guide in this repository has everything in full:

- [Getting started with the command, Python or Rust](https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md)
- [User guide](https://github.com/datahose-org/hyperliquid/tree/main/docs)
- [Runnable examples](https://github.com/datahose-org/hyperliquid/tree/main/examples)
- [API and wire specifications](https://github.com/datahose-org/hyperliquid/tree/main/spec)
- [Contributing](https://github.com/datahose-org/hyperliquid/blob/main/CONTRIBUTING.md)

Dual-licensed under [Apache 2.0](https://github.com/datahose-org/hyperliquid/blob/main/LICENSE-APACHE)
or [MIT](https://github.com/datahose-org/hyperliquid/blob/main/LICENSE-MIT).
