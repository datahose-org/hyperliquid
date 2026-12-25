# Getting started

Read the BTC L2 book from a short recording. The sample downloads on first use and
is cached locally. Playing it back needs no Datahose access token. The same steps, short,
on datahose.org: [quick start](https://datahose.org/docs/start/); for live data, [connect with a key](https://datahose.org/docs/connect/).

## The `datahose` command

The command checks a stream, records it, runs a cache and serves the local proxy
([Recording, proxy and cache](tools.md)). It comes as a Rust program and as a Python
command with the same commands, flags and output (one exception: the Python command
needs `--coins` to proxy the live L4 stream). Install it one of these ways:

| Way | Command | Runs |
|---|---|---|
| With the Python package and its `fast` extra (standard CPython 3.11 or newer; prebuilt for Linux with glibc 2.28 or newer and macOS, x86-64 and ARM64, and Windows x86-64) | `python -m pip install "datahose-hyperliquid[fast]"` | the Rust program ([unless told otherwise](../spec/api.md#9-the-rust-backend)) |
| With the Python package only, on any platform Python runs on | `python -m pip install datahose-hyperliquid` | the Python command |
| A download, without Python | the archive for your platform from the [release page](https://github.com/datahose-org/hyperliquid/releases) | the Rust program |
| Built from source, with a Rust toolchain | `cargo install datahose-hyperliquid-cli` | the Rust program |

Install into a virtual environment so the package stays apart from the rest of your
system (on Debian and Ubuntu, `sudo apt install python3-venv` first):

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install "datahose-hyperliquid[fast]"
```

Inside the environment the command is `python` on every system. On Windows, create it with
`python -m venv .venv` (`py -m venv .venv` where `python` isn't found) and, in PowerShell, activate it with `.venv\Scripts\Activate.ps1`; where scripts
are blocked, put the environment first on the path for this session instead:
`$env:Path = "$PWD\.venv\Scripts;$env:Path"`. If pip finds no prebuilt backend for your system (Alpine Linux,
an older glibc, another processor, a free-threaded Python), install
`datahose-hyperliquid` without `[fast]`: everything then runs in pure Python. Then play
the sample:

```sh
datahose check --source sample --streams l2 --speed 0
```

The report shows whether the first book loaded, how many blocks played and which
backend did the decoding, and ends in `OK: the recording plays back correctly.` `datahose --version` ends in `(Rust)` when the Rust program
runs ([when the Python command hands over to it](../spec/api.md#9-the-rust-backend)).
`datahose help` lists the commands and `datahose help check` explains one.

## Python

The examples live in the repository. With the package installed as above, clone it and
run one:

```sh
git clone https://github.com/datahose-org/hyperliquid
cd hyperliquid
python examples/python/l2/watch_market.py BTC --source sample --count 5
```

Each line of [watch_market.py](../examples/python/l2/watch_market.py) shows the best
bid and ask, the number of price levels on each side and the number of trades in that
block. In your own code, open a source and read its books after each block:

```python
import asyncio

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID
from datahose.hyperliquid.sources import open_source


async def main() -> None:
    stream = open_source("sample", "l2", ["BTC"], speed=0)
    async for block in stream.blocks():
        book = stream.books.get("BTC")
        if book is not None:
            print(block.block, book.best(SIDE_BID), book.best(SIDE_ASK))


asyncio.run(main())
```

## Rust

Use the `datahose-hyperliquid` crate for sources and books, `futures` to iterate over
blocks and Tokio to run the client. Create a Cargo project and copy
[watch_market.rs](../examples/rust/watch_market.rs) into it:

```sh
cargo new watch-market
cd watch-market
curl -o src/main.rs https://raw.githubusercontent.com/datahose-org/hyperliquid/main/examples/rust/watch_market.rs
cargo add datahose-hyperliquid futures env_logger
cargo add tokio --features macros,rt
cargo run -- sample
```

To build against a checkout instead, copy the file from it and add the client by its
path, in place of the `cargo add datahose-hyperliquid futures env_logger` line:

```sh
cargo add --path /path/to/hyperliquid/sources
cargo add futures env_logger
```

The program prints the block number and the best BTC bid and ask after each block.
Press Ctrl-C to stop early. The [sources guide](sources.md) shows how to switch the
same examples to live data or your own recording.

## The Rust backend in Python

The `fast` extra also installs the Rust backend: when its version matches the Python
package, it handles decoding and book updates behind the same Python API. Without a
matching backend the package uses pure Python. Set `DATAHOSE_BACKEND=rust` to require
the backend, or `DATAHOSE_BACKEND=python` to use pure Python (this also makes the
`datahose` command run its Python version). Prebuilt backends exist for Linux (x86-64,
ARM64), macOS (Intel, Apple silicon) and Windows (x86-64). To build it from source, see
[Contributing](../CONTRIBUTING.md).
