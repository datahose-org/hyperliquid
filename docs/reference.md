# Reference

| Looking for | Where to find it |
|---|---|
| Public names and behavior shared by Python and Rust | [API contract](../spec/api.md) |
| Python modules, functions and classes | Docstrings in your IDE or in `help()`, for example `help(L2Stream)` after importing it from `datahose.hyperliquid.live` |
| Rust source clients and options | [Generated source crate reference](https://docs.rs/datahose-hyperliquid/) |
| Rust decoders, books and client states | [Generated core crate reference](https://docs.rs/datahose-hyperliquid-core/) |
| Command options | `datahose help` or `datahose help check`; the same for the Rust program and the Python command |
| Wire messages, archive, cache and proxy formats | [Specifications](../spec/README.md) |
| Programs you can run | [Examples](../examples/README.md) |
| The streams, the command and keys in short | [Streams and reference](https://datahose.org/docs/reference/) and [connect with a key](https://datahose.org/docs/connect/) on datahose.org |

From a checkout, generate local Rust reference docs with `cargo doc -p datahose-hyperliquid -p datahose-hyperliquid-core --no-deps --open`.
For a specific release, use the matching version on docs.rs or open this guide
from the release's Git tag.
