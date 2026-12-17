//! Datahose Hyperliquid wire codecs, books and client state. No transport or filesystem I/O.
//!
//! Most programs want the crate [`datahose-hyperliquid`](https://docs.rs/datahose-hyperliquid)
//! instead, which connects to the streams and keeps these books. Use this crate to bring your
//! own transport: feed each message into a client state ([`StreamState`] for L2,
//! [`L4StreamState`], [`PMStreamState`]), which applies the wire rules and keeps the books.
//! When it answers with [`Feed::SnapshotRef`], fetch the document at the URL the reference
//! gives while you keep feeding messages, then hand it to `join`. Its iterator gives the blocks
//! that arrived meanwhile, each applied to the books as it is given: read the books after each
//! one, and take them all before feeding the next message. Until `join`, the client has no
//! book at the start, and after a gap its books are stale.
//!
//! The programming interface is that of the [API specification](https://github.com/datahose-org/hyperliquid/blob/main/spec/api.md), in Rust's idioms (its
//! section 10); the wire formats are in the
//! [specifications](https://github.com/datahose-org/hyperliquid/tree/main/spec).

mod decimal;
pub mod l2;
pub mod l4;
mod memory;
pub mod posmap;
mod state;
mod values;
mod wire;

pub use decimal::Decimal;
pub use l2::{Block, Book, BookRead};
pub use l4::{
    Event, L4Block, L4Book, L4BookRead, Liquidation, NodeTime, Order, OrderDetails, Trade,
    UserOrder,
};
pub use posmap::{MarketPositions, PMBlock, Position, PositionsRead};
#[doc(hidden)]
pub use state::shown_reference;
pub use state::{
    Counters, Feed, Join, L4StreamState, Notice, NoticeLevel, PMStreamState, SnapshotRef,
    StateOptions, StatusState, StreamName, StreamState, StreamStatus, Switch, MAX_BUFFER,
};
pub use values::{Address, Level, Side};
pub use wire::{
    envelope, keyframe_index, DecodeError, Envelope, Error, KeyframeIndex, KeyframeParts, Message,
    ProtocolError, Stopped,
};

pub(crate) const SIDE_BID: u8 = 0;
pub(crate) const SIDE_ASK: u8 = 1;

/// What the Python backend and the sources use beyond spec/api.md: not part of the interface,
/// it may change without notice.
#[doc(hidden)]
pub mod backend {
    pub use crate::l2::{levels as l2_levels, levels_by_side};
    pub use crate::l4::book::{levels as l4_levels, triggers, BookChanged, Orders};
    pub use crate::posmap::positions;
}
