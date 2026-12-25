//! Follow the Datahose Hyperliquid streams (L2 price levels, L4 orders with their owners,
//! PositionMap positions), live or from archive files, as books and blocks. A datahose.org
//! project, not affiliated with Hyperliquid.
//!
//! ```no_run
//! use datahose_hyperliquid::{L2Stream, LiveOptions, Side, Stream};
//! use futures::StreamExt;
//!
//! # async fn run() -> Result<(), datahose_hyperliquid::Error> {
//! let stream = L2Stream::new(LiveOptions {
//!     coins: Some(vec!["BTC".into()]),
//!     ..LiveOptions::default()
//! })?;
//! let mut blocks = stream.blocks();
//! while let Some(block) = blocks.next().await {
//!     let block = block?;
//!     if let Some(book) = stream.book("BTC") {
//!         println!("{} {:?}", block.block, book.best(Side::Bid));
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! This live stream needs an access key in `DATAHOSE_TOKEN`. To try the client without one,
//! open the `sample` recording with [`open_source`] instead: the complete program, with the
//! Cargo and Tokio setup, is in [Getting started](https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md#rust)
//! (`cargo run -- sample`).
//!
//! Each stream wraps the client state of the core crate (`datahose-hyperliquid-core`), which
//! does all decoding and book keeping; this crate adds the transport and the pacing. The
//! programming interface is that of the [API specification](https://github.com/datahose-org/hyperliquid/blob/main/spec/api.md), in Rust's idioms (its
//! section 10), shared with the Python package. The sources need a Tokio runtime.
//!
//! [`open_source`] opens any source by name: `live` (the access token comes from
//! `DATAHOSE_TOKEN`), a cache process (`cache` or `cache:HOST:PORT`), archive files
//! (`replay:FILE`) or `sample`, a short recording that needs no token.

mod archive;
mod error;
mod fetch;
mod kind;
mod live;
mod replay;
mod routes;
mod sources;
mod stream;
mod tls;
mod view;

pub use datahose_hyperliquid_core as core;
pub use datahose_hyperliquid_core::{
    Address, Block, Book, BookRead, Counters, Decimal, Envelope, Event, L4Block, L4Book,
    L4BookRead, Level, Liquidation, MarketPositions, NodeTime, Notice, NoticeLevel, Order,
    OrderDetails, PMBlock, Position, PositionsRead, Side, SnapshotRef, StatusState, StreamName,
    StreamStatus, Trade, UserOrder,
};
pub use error::{ArchiveError, DecodeError, Error, ProtocolError, SourceError, Stopped};
pub use fetch::{address_shown, allowed_outside, http_error, outside_client, Fetcher, USER_AGENT};
pub use kind::{AnyBlock, Kind, L2Kind, L4Kind, PMKind};
pub use live::{check_ws_address, token_refusal, L2Stream, L4Stream, Live, LiveOptions, PMStream};
pub use replay::{open_replay, L2Replay, L4Replay, PMReplay, Replay, ReplayOptions};
pub use sources::{open_source, Source, SourceOptions};
pub use stream::{document, takes, usable, Combine, Combined, CombinedBlock, Stream, Tap, Taps};
#[doc(hidden)]
pub use tls::client_config;
pub use view::StreamView;

/// The README's example compiles (crates.io shows the README, docs.rs this crate's docs).
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctest;
