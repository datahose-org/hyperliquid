# datahose-hyperliquid-fast

The optional Rust backend of [`datahose-hyperliquid`](https://pypi.org/project/datahose-hyperliquid/),
the Python client of the Datahose Hyperliquid streams. A datahose.org project, not affiliated
with Hyperliquid.

Don't install it on its own: install the client with its `fast` extra, which picks the
matching version.

```sh
python -m pip install "datahose-hyperliquid[fast]"
```

Prebuilt for standard CPython 3.11 or newer on Linux (glibc 2.28 or newer) and macOS, x86-64
and ARM64, and on Windows x86-64.

It brings two things:

- the decoders, client states and books in Rust, used behind the same Python API when its
  version matches the client's (`DATAHOSE_BACKEND=python` turns it off);
- the `datahose` command as a Rust program, which the client's `datahose` command runs
  (`datahose --version` ends in `(Rust)` when it does; the conditions are in
  [the API specification, section 9](https://github.com/datahose-org/hyperliquid/blob/main/spec/api.md#9-the-rust-backend)).

See [getting started](https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md)
and the [repository](https://github.com/datahose-org/hyperliquid).

Licensed under either of Apache 2.0 or MIT, at your option.
