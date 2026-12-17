# datahose-hyperliquid-core

The decoders, books and client rules of the Datahose Hyperliquid streams (L2, L4 and
PositionMap), with no network or file I/O. A datahose.org project, not affiliated with
Hyperliquid.

> Early development. Names and interfaces may change.

Most programs want the crate [`datahose-hyperliquid`](https://crates.io/crates/datahose-hyperliquid)
instead: it connects to the live stream, a cache process or archive files, and keeps these
books for you. Use this crate on its own to bring your own transport: feed each message as it
arrives into a client state (`StreamState` for L2, `L4StreamState`, `PMStreamState`), which decodes
it, applies the snapshot and diff rules, checks the checksums and keeps the books. When it
answers with a snapshot reference (`Feed::SnapshotRef`), fetch the document at the URL the
reference gives while you keep feeding messages, then hand it to `join`. Its iterator gives
the blocks that arrived meanwhile, each applied to the books as it is given: read the books
after each one, and take them all before feeding the next message. Until `join`, the client
has no book at the start, and after a gap its books are stale.

The values are typed: numbers stay numbers, addresses stay 20 bytes, and walking a book
borrows it instead of copying it.

- [The programming interface](https://github.com/datahose-org/hyperliquid/blob/main/spec/api.md),
  sections 2 to 5 and 10 (section 10.4: feeding messages and joining a snapshot)
- [Wire specifications](https://github.com/datahose-org/hyperliquid/tree/main/spec) and their
  test vectors

Licensed under either of [Apache 2.0](https://github.com/datahose-org/hyperliquid/blob/main/LICENSE-APACHE)
or [MIT](https://github.com/datahose-org/hyperliquid/blob/main/LICENSE-MIT), at your option.
