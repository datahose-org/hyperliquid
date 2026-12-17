//! L4 v6 keyframes, dependent frames, and order book views (spec/l4.md).

pub(crate) mod book;
mod event;
mod frame;
mod keyframe;
mod text;

use crate::wire::{self, decode, Envelope, Result, Store};
pub use crate::Decimal;
pub(crate) use book::Market;
use book::Symbol;
pub use book::{L4Book, L4BookRead, Order};
pub use event::{
    cloid_text, Address, BookDiff, Event, Liquidation, Name, NodeTime, OrderDetails, OrderStatus,
    RawBookDiff, Side, Trade, UserOrder,
};
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeSet;

pub const VERSION: i64 = 6;
pub const CANON_EVERY: u64 = 360;

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct L4Block {
    pub block: u64,
    /// The block time as the stream sends it ([`nanos`](Self::nanos) reads it).
    pub time: String,
    pub sent: i64,
    pub received: f64,
    pub changed: BTreeSet<String>,
    pub diffs: Vec<Event<BookDiff>>,
    pub statuses: Vec<Event<OrderStatus>>,
    pub trades: IndexMap<String, Vec<Event<Trade>>>,
    pub snapshot: bool,
    /// (market, side, price) of every level an order left without a book diff at that price: a
    /// new order with the oid of a resting one takes its place (spec/l4.md section 7.10), and this
    /// one rested at another side or price. Rare; also without events.
    pub moved: Vec<(String, Side, Decimal)>,
}

impl L4Block {
    /// The block time in nanoseconds since 1970-01-01 UTC, or none for text that isn't a time.
    pub fn nanos(&self) -> Option<i64> {
        NodeTime::parse(&self.time).map(|t| t.nanos())
    }
}

#[derive(Debug)]
pub struct Decoded {
    pub block: u64,
    pub time: String,
    pub diffs: Option<Vec<Event<BookDiff>>>,
    pub statuses: Option<Vec<Event<OrderStatus>>>,
    pub trades: Option<IndexMap<String, Vec<Event<Trade>>>>,
    pub moved: Vec<(String, Side, Decimal)>,
}

/// The books and coding memories of an L4 connection. Load a new keyframe after a decode error.
#[derive(Debug, Default)]
pub struct Decoder {
    block: u64,
    block_ns: i64,
    oid_base: u64,
    tables: [Vec<Symbol>; 6],
    pub(crate) markets: Store<Market>,
    pub(crate) books_revision: u64,
}

impl Clone for Decoder {
    fn clone(&self) -> Self {
        Self {
            block: self.block,
            block_ns: self.block_ns,
            oid_base: self.oid_base,
            tables: self.tables.clone(),
            markets: Store::new(self.markets.read().unwrap().clone().into()),
            books_revision: self.books_revision,
        }
    }
}

impl Decoder {
    pub fn from_keyframe(document: &[u8]) -> Result<(Self, String)> {
        let index = wire::keyframe_index(crate::StreamName::L4, document)?;
        let decoder = Self::from_parts(index.parts(document)?)?;
        Ok((decoder, index.time))
    }

    pub(crate) fn from_parts(parts: wire::KeyframeParts<'_>) -> Result<Self> {
        let mut decoder = Self::default();
        keyframe::load(&mut decoder, parts)?;
        Ok(decoder)
    }

    pub fn block(&self) -> u64 {
        self.block
    }

    pub fn books(&self) -> IndexMap<String, L4Book> {
        self.markets
            .read()
            .unwrap()
            .iter()
            .filter(|(_, m)| !m.is_empty())
            .map(|(coin, _)| {
                (
                    coin.clone(),
                    L4Book {
                        coin: coin.clone(),
                        store: self.markets.clone(),
                    },
                )
            })
            .collect()
    }

    pub fn book(&self, coin: &str) -> Option<L4Book> {
        self.markets
            .read()
            .unwrap()
            .get(coin)
            .filter(|market| !market.is_empty())?;
        Some(L4Book {
            coin: coin.into(),
            store: self.markets.clone(),
        })
    }

    pub fn decode_message(&mut self, bytes: &[u8]) -> Result<Decoded> {
        let frame = wire::envelope(wire::Message::Binary(bytes));
        self.decode_envelope(&frame)
    }

    pub fn decode_envelope(&mut self, frame: &Envelope) -> Result<Decoded> {
        let head = wire::frame_header(frame, "l4", VERSION)?;
        self.decode_frame(head.block, frame.body())
    }

    pub(crate) fn decode_frame(&mut self, block: u64, body: &[u8]) -> Result<Decoded> {
        frame::decode_block(self, block, body)
    }
}

fn symbol(symbols: &[Symbol], id: usize) -> Result<Symbol> {
    symbols
        .get(id)
        .cloned()
        .ok_or_else(|| decode(format!("unknown table id {id}")))
}

fn add_time(base: i64, delta: i64) -> Result<i64> {
    base.checked_add(delta)
        .ok_or_else(|| decode("timestamp out of range"))
}

fn event_value(raw: &[u8]) -> Result<Value> {
    serde_json::from_slice(raw)
        .map_err(|e| decode(format!("event or table value is not JSON: {e}")))
}
