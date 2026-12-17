//! L2 frames, snapshots, and full-depth books (spec/l2.md).
//!
//! Version 2: binary frames of per-market zstd parts ([`parse_frame`]) and snapshot documents of
//! per-market zstd parts ([`load_part`]).

use crate::l4::{Event, Trade};
use crate::wire::{self, Object, Result, Shelf, Store};
use crate::{Decimal, Level, Side, SIDE_ASK, SIDE_BID};
use blake2::{
    digest::{Update, VariableOutput},
    Blake2bVar,
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::RwLockReadGuard;

/// The version of binary frames and snapshot documents.
pub const VERSION: i64 = 2;
/// `type` of a version 2 snapshot document's header.
pub const SNAPSHOT_DOCUMENT: &str = "l2_snapshot";
/// The dictionary of the frames' parts (spec/l2dict/l2.zdict); a new one comes with a new `v`.
const DICTIONARY: &[u8] = include_bytes!("../dict/l2.zdict");
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
/// Largest decompressed market entry accepted.
const MAX_ENTRY: u64 = 1 << 28;
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Block {
    pub block: u64,
    /// The block time as the stream sends it ([`nanos`](Self::nanos) reads it).
    pub time: String,
    pub sent: i64,
    pub received: f64,
    pub changed: std::collections::BTreeSet<String>,
    pub trades: IndexMap<String, Vec<Event<Trade>>>,
    pub snapshot: bool,
}

impl Block {
    /// The block time in nanoseconds since 1970-01-01 UTC, or none for text that isn't a time.
    pub fn nanos(&self) -> Option<i64> {
        crate::NodeTime::parse(&self.time).map(|t| t.nanos())
    }
}

#[derive(Clone, Debug)]
pub struct CoinChange {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub trades: Vec<Event<Trade>>,
    pub checksum: Option<u16>,
}

#[derive(Clone, Debug)]
pub struct UpdateMessage {
    pub block: u64,
    pub time: String,
    pub sent: i64,
    pub coins: IndexMap<String, CoinChange>,
    pub snapshot: bool,
}

/// The hash of one level, using its exact price and size text.
pub fn level_hash(side: u8, price: &str, size: &str, count: i64) -> u16 {
    let tag = if side == SIDE_BID { 'b' } else { 'a' };
    let mut hash = Blake2bVar::new(2).expect("supported BLAKE2b output size");
    hash.update(format!("{tag} {price} {size} {count}").as_bytes());
    let mut digest = [0; 2];
    hash.finalize_variable(&mut digest)
        .expect("matching output size");
    u16::from_be_bytes(digest)
}

fn hash_level(side: u8, px: &Decimal, sz: &Decimal, n: u32) -> u16 {
    level_hash(
        side,
        px.text(&mut [0; 40]),
        sz.text(&mut [0; 40]),
        i64::from(n),
    )
}

pub fn book_checksum(bids: &[Level], asks: &[Level]) -> u16 {
    [(SIDE_BID, bids), (SIDE_ASK, asks)]
        .into_iter()
        .flat_map(|(side, levels)| {
            levels
                .iter()
                .map(move |level| hash_level(side, &level.px, &level.sz, level.n))
        })
        .fold(0, u16::wrapping_add)
}

/// A zstd frame (with its magic) → the JSON object it holds.
fn unzstd(frame: &[u8], dictionary: Option<&[u8]>) -> Result<Value> {
    let size = zstd::zstd_safe::get_frame_content_size(frame)
        .ok()
        .flatten()
        .filter(|&n| n <= MAX_ENTRY)
        .ok_or_else(|| wire::protocol("zstd entry without valid content size"))?;
    let out = match dictionary {
        Some(d) => zstd::bulk::Decompressor::with_dictionary(d)
            .and_then(|mut z| z.decompress(frame, size as usize)),
        None => zstd::bulk::decompress(frame, size as usize),
    }
    .map_err(|e| wire::protocol(format!("zstd: {e}")))?;
    if out.len() as u64 != size {
        return Err(wire::protocol("zstd entry size mismatch"));
    }
    let value: Value = serde_json::from_slice(&out)
        .map_err(|e| wire::protocol(format!("market entry not JSON: {e}")))?;
    if !value.is_object() {
        return Err(wire::protocol("market entry must be a JSON object"));
    }
    Ok(value)
}

/// A market entry read, with the checksum rule: every snapshot market, and every market whose
/// levels change, carries its `c`.
fn entry(name: &str, value: &Value, snapshot: bool) -> Result<CoinChange> {
    let coin = coin(value)?;
    if coin.checksum.is_none() && (snapshot || !coin.bids.is_empty() || !coin.asks.is_empty()) {
        return Err(wire::protocol(format!("{name} without its checksum c")));
    }
    Ok(coin)
}

/// The (market, entry) parts of a frame's body, entries compressed, without their zstd magic.
pub fn frame_parts(body: &[u8]) -> Result<Vec<(&str, &[u8])>> {
    Ok(part_spans(body)?
        .into_iter()
        .map(|(name, entry, _)| (name, entry))
        .collect())
}

/// A frame with only the parts of the markets `keep` takes, its header line and their bytes
/// unchanged (the frame itself if it has no others): what a server sends a client that asked
/// for those markets (spec/cache.md section 5).
pub fn cut_frame<'a>(
    msg: &'a [u8],
    keep: impl Fn(&str) -> bool,
) -> Result<std::borrow::Cow<'a, [u8]>> {
    let body = msg
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| wire::protocol("frame without header line"))?
        + 1;
    let parts = part_spans(&msg[body..])?;
    if parts.iter().all(|(name, _, _)| keep(name)) {
        return Ok(std::borrow::Cow::Borrowed(msg));
    }
    let mut out = msg[..body].to_vec();
    for (_, _, part) in parts.iter().filter(|(name, _, _)| keep(name)) {
        out.extend_from_slice(part);
    }
    Ok(std::borrow::Cow::Owned(out))
}

/// A part of a frame's body: its market, its entry and the whole part's bytes.
type Part<'a> = (&'a str, &'a [u8], &'a [u8]);

fn part_spans(body: &[u8]) -> Result<Vec<Part<'_>>> {
    let mut r = wire::Reader::new(body);
    let mut parts: Vec<Part<'_>> = Vec::new();
    while !r.empty() {
        let start = body.len() - r.remaining();
        let n = r.byte().map_err(as_protocol)?;
        let name = r
            .take(usize::from(n))
            .ok()
            .filter(|_| n > 0)
            .ok_or_else(|| wire::protocol("part with an empty or cut name"))?;
        let name =
            std::str::from_utf8(name).map_err(|_| wire::protocol("market name not UTF-8"))?;
        let size = r
            .varint()
            .map_err(|_| wire::protocol("part length cut short"))?;
        let entry = usize::try_from(size)
            .ok()
            .and_then(|size| r.take(size).ok())
            .ok_or_else(|| wire::protocol(format!("entry of {name} cut short")))?;
        if parts.iter().any(|(seen, _, _)| *seen == name) {
            return Err(wire::protocol(format!("{name} with two parts")));
        }
        parts.push((name, entry, &body[start..body.len() - r.remaining()]));
    }
    Ok(parts)
}

/// An L2 frame → its message; `v` checked before anything else of it is read.
pub fn parse_frame(env: &wire::Envelope, wanted: impl Fn(&str) -> bool) -> Result<UpdateMessage> {
    let wire::Header { block, time, sent } =
        wire::frame_header(env, "l2", VERSION).map_err(as_protocol)?;
    let mut coins = IndexMap::new();
    let mut frame = Vec::new();
    for (name, part) in frame_parts(env.body())? {
        if !wanted(name) {
            continue;
        }
        frame.clear();
        frame.extend_from_slice(&ZSTD_MAGIC);
        frame.extend_from_slice(part);
        let value = unzstd(&frame, Some(DICTIONARY))?;
        coins.insert(name.to_owned(), entry(name, &value, false)?);
    }
    Ok(UpdateMessage {
        block,
        time,
        sent,
        coins,
        snapshot: false,
    })
}

/// One market's part of a version 2 snapshot document.
pub fn load_part(name: &str, part: &[u8]) -> Result<CoinChange> {
    entry(name, &unzstd(part, None)?, true)
}

pub(crate) fn as_protocol(error: wire::Error) -> wire::Error {
    match error {
        wire::Error::DecodeError(wire::DecodeError(message)) => wire::protocol(message),
        other => other,
    }
}

fn coin(value: &Value) -> Result<CoinChange> {
    let entry = value
        .as_object()
        .ok_or_else(|| wire::protocol("market entry must be an object"))?;
    let levels = |key| match entry.get(key) {
        None => Ok(Vec::new()),
        Some(v) => {
            Vec::<Level>::deserialize(v).map_err(|e| wire::protocol(format!("bad levels: {e}")))
        }
    };
    let checksum = match entry.get("c") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .ok_or_else(|| wire::protocol("checksum must be an integer from 0 to 65535"))?,
        ),
    };
    let trades = match entry.get("t") {
        None => Vec::new(),
        Some(v) => Vec::<Object>::deserialize(v)
            .map_err(|_| wire::protocol("trades must be a list of objects"))?
            .into_iter()
            .map(|trade| {
                let trade = Value::Object(trade);
                Trade::exact(&trade).map_or(Event::Raw(trade), Event::Fields)
            })
            .collect(),
    };
    Ok(CoinChange {
        bids: levels("b")?,
        asks: levels("a")?,
        trades,
        checksum,
    })
}

#[derive(Clone, Debug, Default)]
pub(crate) struct BookData {
    /// Per side: price → (size, order count). The stream writes a price one way only.
    pub sides: [BTreeMap<Decimal, (Decimal, u32)>; 2],
    pub checksum: u16,
}

impl BookData {
    pub fn apply(&mut self, side: u8, levels: Vec<Level>) {
        let book_side = &mut self.sides[usize::from(side)];
        for Level { px, sz, n } in levels {
            // removed first, so an update keeps its own spelling of the price
            if let Some((old_px, (old_size, old_count))) = book_side.remove_entry(&px) {
                self.checksum = self
                    .checksum
                    .wrapping_sub(hash_level(side, &old_px, &old_size, old_count));
            }
            if !sz.is_text_zero() {
                self.checksum = self.checksum.wrapping_add(hash_level(side, &px, &sz, n));
                book_side.insert(px, (sz, n));
            }
        }
    }

    fn levels(&self, side: Side) -> Box<dyn Iterator<Item = Level> + '_> {
        let level = |(px, (sz, n)): (&Decimal, &(Decimal, u32))| Level {
            px: px.clone(),
            sz: sz.clone(),
            n: *n,
        };
        match side {
            Side::Bid => Box::new(self.sides[0].iter().rev().map(level)),
            Side::Ask => Box::new(self.sides[1].iter().map(level)),
        }
    }
}

/// A live view of one L2 market (spec/api.md section 10.3), or a program's own book
/// ([`Book::new`]). Each method reads under the state's lock once; [`read`](Self::read) holds
/// it for a walk.
#[derive(Clone, Debug)]
pub struct Book {
    pub(crate) store: Store<BookData>,
    pub(crate) coin: String,
    pub(crate) owned: bool,
}

impl Book {
    /// A program's own book of these levels.
    pub fn new(bids: Vec<Level>, asks: Vec<Level>) -> Self {
        let book = Self {
            store: Store::default(),
            coin: String::new(),
            owned: true,
        };
        {
            let mut books = book.store.write().unwrap();
            books.synced = true;
            let data = books.entry(String::new()).or_default();
            data.apply(SIDE_BID, bids);
            data.apply(SIDE_ASK, asks);
        }
        book
    }

    /// Update an owned book made with [`Book::new`]: each level replaces the one at its price,
    /// size `"0"` removes it. A live book returns an error.
    pub fn apply(&self, side: Side, levels: Vec<Level>) -> Result<()> {
        if !self.owned {
            return Err(wire::protocol("live books are read-only"));
        }
        self.store
            .write()
            .unwrap()
            .entry(self.coin.clone())
            .or_default()
            .apply(side as u8, levels);
        Ok(())
    }

    fn with<T: Default>(&self, f: impl FnOnce(&BookData) -> T) -> T {
        self.store
            .read()
            .unwrap()
            .get(&self.coin)
            .map(f)
            .unwrap_or_default()
    }

    /// Hold the lock and read the book of one block: its walks borrow the book. Hold one guard
    /// at a time, call nothing else of the stream while it lives, and drop it soon: the stream
    /// can't apply its next block meanwhile.
    pub fn read(&self) -> BookRead<'_> {
        BookRead {
            shelf: self.store.read().unwrap(),
            coin: &self.coin,
        }
    }

    pub fn coin(&self) -> &str {
        &self.coin
    }
    pub fn checksum(&self) -> u16 {
        self.with(|b| b.checksum)
    }
    /// Price levels: (bids, asks).
    pub fn depth(&self) -> (usize, usize) {
        self.with(|b| (b.sides[0].len(), b.sides[1].len()))
    }
    pub fn is_empty(&self) -> bool {
        self.depth() == (0, 0)
    }

    /// The best `n` levels of `side` (0: all), best first.
    pub fn top(&self, side: Side, n: usize) -> Vec<Level> {
        self.with(|b| {
            b.levels(side)
                .take(if n == 0 { usize::MAX } else { n })
                .collect()
        })
    }

    pub fn best(&self, side: Side) -> Option<Level> {
        self.with(|b| b.levels(side).next())
    }

    /// The level of `side` at `price`, matched by value.
    pub fn level(&self, side: Side, price: &Decimal) -> Option<Level> {
        self.with(|b| {
            let (px, (sz, n)) = b.sides[side.index()].get_key_value(price)?;
            Some(Level {
                px: px.clone(),
                sz: sz.clone(),
                n: *n,
            })
        })
    }
}

/// A [`Book`] held for reading: everything it gives is of one block. While it lives the stream
/// can't apply its next block.
pub struct BookRead<'a> {
    shelf: RwLockReadGuard<'a, Shelf<BookData>>,
    coin: &'a str,
}

impl BookRead<'_> {
    /// In sync: the books after [`block`](Self::block). Not in sync: stale books, which may
    /// hold part of a block that failed to apply.
    pub fn synced(&self) -> bool {
        self.shelf.synced
    }

    /// The last block applied in full.
    pub fn block(&self) -> Option<u64> {
        self.shelf.block
    }

    /// Every level of `side`, best first.
    pub fn levels(&self, side: Side) -> impl Iterator<Item = Level> + '_ {
        self.shelf
            .get(self.coin)
            .into_iter()
            .flat_map(move |b| b.levels(side))
    }
}

/// Every level of `side`, best first, one at a time with the lock taken for each: Python's
/// `Book.levels`. Its prices are those of the book at the first step; a level gone by the time
/// it is reached is skipped.
pub fn levels(book: &Book, side: Side) -> impl Iterator<Item = Level> + Send + Sync + 'static {
    let book = book.clone();
    let mut prices: Option<std::vec::IntoIter<Decimal>> = None;
    std::iter::from_fn(move || {
        let prices = prices.get_or_insert_with(|| {
            let prices: Vec<Decimal> = book.with(|b| b.levels(side).map(|l| l.px).collect());
            prices.into_iter()
        });
        prices.find_map(|px| book.level(side, &px))
    })
}

/// Both sides' levels, in no particular order: Python's `Book.sides`.
pub fn levels_by_side(book: &Book) -> [Vec<Level>; 2] {
    book.with(|b| Side::BOTH.map(|side| b.levels(side).collect()))
}
