//! PositionMap v2 sections and market views (spec/posmap.md).

use crate::wire::{self, Address, Error, Reader, Result, Shelf, Store};
use indexmap::IndexMap;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLockReadGuard;

pub const VERSION: i64 = 2;

/// One account's position in one market (the market is where it came from: its book, or the
/// key of [`PMBlock::changes`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct Position {
    pub account: crate::Address,
    /// Signed size in units of 10^-8; 0: closed.
    pub s8: i64,
    /// Cost basis in units of 10^-6; 0 with `s8` ≠ 0: unknown.
    pub e: u64,
}

impl Position {
    pub(crate) fn new(account: &Address, s8: i64, e: u64) -> Self {
        Self {
            account: crate::Address(*account),
            s8,
            e,
        }
    }

    pub fn closed(&self) -> bool {
        self.s8 == 0
    }

    /// The signed size, exactly.
    pub fn size(&self) -> bigdecimal::BigDecimal {
        bigdecimal::BigDecimal::new(self.s8.into(), 8)
    }

    /// The cost basis, exactly; none when unknown (0 for a closed position).
    pub fn cost(&self) -> Option<bigdecimal::BigDecimal> {
        (self.e != 0 || self.closed()).then(|| bigdecimal::BigDecimal::new(self.e.into(), 6))
    }

    /// `cost / |size|`, as a decimal; none when unknown or closed.
    pub fn entry_px(&self) -> Option<bigdecimal::BigDecimal> {
        if self.closed() || self.e == 0 {
            return None;
        }
        Some(self.cost()? / self.size().abs())
    }

    /// The signed size as an `f64`, for drawing and statistics.
    pub fn size_f64(&self) -> f64 {
        self.s8 as f64 / 1e8
    }

    /// The entry price as an `f64`, for drawing and statistics; none when unknown or closed.
    pub fn entry_px_f64(&self) -> Option<f64> {
        (!self.closed() && self.e != 0)
            .then(|| self.e as f64 * 100.0 / self.s8.unsigned_abs() as f64)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PMBlock {
    pub block: u64,
    /// The block time as the stream sends it ([`nanos`](Self::nanos) reads it).
    pub time: String,
    pub sent: i64,
    pub received: f64,
    pub changed: BTreeSet<String>,
    pub changes: IndexMap<String, Vec<Position>>,
    pub snapshot: bool,
}

impl PMBlock {
    /// The block time in nanoseconds since 1970-01-01 UTC, or none for text that isn't a time.
    pub fn nanos(&self) -> Option<i64> {
        crate::NodeTime::parse(&self.time).map(|t| t.nanos())
    }
}

#[derive(Debug)]
pub struct Section {
    pub market: String,
    pub entries: Vec<(Address, i64, u64)>,
    pub checksum: u32,
}

pub fn position_hash(account: &Address, s8: i64, e: u64) -> u32 {
    let mut bytes = [0; 36];
    bytes[..20].copy_from_slice(account);
    bytes[20..28].copy_from_slice(&s8.to_le_bytes());
    bytes[28..].copy_from_slice(&e.to_le_bytes());
    wire::h32(&bytes)
}

fn read_section(reader: &mut Reader<'_>) -> Result<Section> {
    let market = reader.text()?.to_owned();
    let n = reader.count()?;
    if n > reader.remaining().saturating_sub(4) / 22 {
        return Err(wire::decode("truncated position section"));
    }
    let mut entries = Vec::with_capacity(n);
    for _ in 0..n {
        let account = reader.array()?;
        let s8 = reader.signed()?;
        let e = reader.varint()?;
        if entries
            .last()
            .is_some_and(|(previous, _, _)| previous >= &account)
        {
            return Err(wire::decode("position addresses out of order"));
        }
        if s8 == 0 && e != 0 {
            return Err(wire::decode("closed position has a cost basis"));
        }
        entries.push((account, s8, e));
    }
    Ok(Section {
        market,
        entries,
        checksum: u32::from_be_bytes(reader.array()?),
    })
}

/// A frame with only the sections of the markets `keep` takes, its header line and their bytes
/// unchanged (the frame itself if it has no others): what a server sends a client that asked
/// for those markets (spec/cache.md section 5).
pub fn cut_frame<'a>(
    msg: &'a [u8],
    keep: impl Fn(&str) -> bool,
) -> Result<std::borrow::Cow<'a, [u8]>> {
    let body = msg
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| wire::decode("frame without header line"))?
        + 1;
    let mut reader = Reader::new(&msg[body..]);
    let mut out = msg[..body].to_vec();
    let mut cut = false;
    while !reader.empty() {
        let start = msg.len() - reader.remaining();
        let section = read_section(&mut reader)?;
        if keep(&section.market) {
            out.extend_from_slice(&msg[start..msg.len() - reader.remaining()]);
        } else {
            cut = true;
        }
    }
    Ok(if cut {
        std::borrow::Cow::Owned(out)
    } else {
        std::borrow::Cow::Borrowed(msg)
    })
}

pub fn read_sections(body: &[u8]) -> Result<Vec<Section>> {
    let mut reader = Reader::new(body);
    let mut sections: Vec<Section> = Vec::new();
    while !reader.empty() {
        let section = read_section(&mut reader)?;
        if sections
            .last()
            .is_some_and(|previous| previous.market >= section.market)
        {
            return Err(wire::decode("position markets out of order"));
        }
        sections.push(section);
    }
    Ok(sections)
}

#[derive(Clone, Debug, Default)]
pub(crate) struct MarketData {
    pub held: BTreeMap<Address, (i64, u64)>,
    pub checksum: u32,
}

impl MarketData {
    pub(crate) fn apply(&mut self, section: &Section) -> Result<()> {
        for &(account, s8, e) in &section.entries {
            if let Some((old_s8, old_e)) = self.held.remove(&account) {
                self.checksum = self
                    .checksum
                    .wrapping_sub(position_hash(&account, old_s8, old_e));
            }
            if s8 != 0 {
                self.held.insert(account, (s8, e));
                self.checksum = self.checksum.wrapping_add(position_hash(&account, s8, e));
            }
        }
        if self.checksum != section.checksum {
            return Err(Error::ChecksumMismatch(format!(
                "{}: checksum {:#010x}, server {:#010x}",
                section.market, self.checksum, section.checksum,
            )));
        }
        Ok(())
    }
}

pub(crate) fn load_part(name: &str, part: &[u8]) -> Result<MarketData> {
    let body = wire::unzstd(part)?;
    let mut reader = Reader::new(&body);
    let section = read_section(&mut reader)?;
    reader.end()?;
    if section.market != name || section.entries.iter().any(|(_, s8, _)| *s8 == 0) {
        return Err(wire::decode(format!("invalid keyframe section for {name}")));
    }
    let mut market = MarketData::default();
    market
        .apply(&section)
        .map_err(|e| wire::decode(format!("keyframe {e}")))?;
    Ok(market)
}

/// A live view of one PositionMap market (spec/api.md section 10.3). Each method reads under the
/// state's lock once; [`read`](Self::read) holds it for a walk.
#[derive(Clone, Debug)]
pub struct MarketPositions {
    pub(crate) store: Store<MarketData>,
    pub(crate) market: String,
}

impl MarketPositions {
    fn with<T: Default>(&self, f: impl FnOnce(&MarketData) -> T) -> T {
        self.store
            .read()
            .unwrap()
            .get(&self.market)
            .map(f)
            .unwrap_or_default()
    }

    /// Hold the lock and read the market of one block: its walk borrows the positions. Hold one
    /// guard at a time, call nothing else of the stream while it lives, and drop it soon: the
    /// stream can't apply its next block meanwhile.
    pub fn read(&self) -> PositionsRead<'_> {
        PositionsRead {
            shelf: self.store.read().unwrap(),
            market: &self.market,
        }
    }

    pub fn market(&self) -> &str {
        &self.market
    }
    pub fn checksum(&self) -> u32 {
        self.with(|m| m.checksum)
    }
    /// Open positions.
    pub fn len(&self) -> usize {
        self.with(|m| m.held.len())
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, account: &crate::Address) -> Option<Position> {
        self.with(|m| m.get(account))
    }

    /// The `n` largest positions by absolute size (0: all), largest first, ties by account.
    pub fn largest(&self, n: usize) -> Vec<Position> {
        self.with(|m| {
            let mut held: Vec<_> = m.held.iter().collect();
            held.sort_by_key(|(_, (s8, _))| std::cmp::Reverse(s8.unsigned_abs()));
            if n != 0 {
                held.truncate(n);
            }
            held.into_iter()
                .map(|(a, &(s8, e))| Position::new(a, s8, e))
                .collect()
        })
    }

    /// Total long and total short size, in units of 10^-8.
    pub fn open_interest(&self) -> (u128, u128) {
        self.with(|m| {
            let (mut longs, mut shorts) = (0, 0);
            for &(s8, _) in m.held.values() {
                if s8 > 0 {
                    longs += s8 as u128;
                } else {
                    shorts += u128::from(s8.unsigned_abs());
                }
            }
            (longs, shorts)
        })
    }
}

impl MarketData {
    fn get(&self, account: &crate::Address) -> Option<Position> {
        let &(s8, e) = self.held.get(&account.0)?;
        Some(Position::new(&account.0, s8, e))
    }

    fn positions(&self) -> impl Iterator<Item = Position> + '_ {
        self.held
            .iter()
            .map(|(addr, &(s8, e))| Position::new(addr, s8, e))
    }
}

/// A [`MarketPositions`] held for reading: everything it gives is of one block. While it lives
/// the stream can't apply its next block.
pub struct PositionsRead<'a> {
    shelf: RwLockReadGuard<'a, Shelf<MarketData>>,
    market: &'a str,
}

impl PositionsRead<'_> {
    /// In sync: the positions after [`block`](Self::block). Not in sync: stale, possibly part
    /// of a block that failed to apply.
    pub fn synced(&self) -> bool {
        self.shelf.synced
    }

    /// The last block applied in full.
    pub fn block(&self) -> Option<u64> {
        self.shelf.block
    }

    /// Every open position, by account.
    pub fn iter(&self) -> impl Iterator<Item = Position> + '_ {
        self.shelf
            .get(self.market)
            .into_iter()
            .flat_map(MarketData::positions)
    }

    pub fn get(&self, account: &crate::Address) -> Option<Position> {
        self.shelf.get(self.market)?.get(account)
    }
}

/// Every open position, by account, copied under one lock: Python's iteration of
/// `MarketPositions`.
pub fn positions(market: &MarketPositions) -> Vec<Position> {
    market.with(|m| m.positions().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn varint(mut n: u64, out: &mut Vec<u8>) {
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            out.push(if n == 0 { byte } else { byte | 0x80 });
            if n == 0 {
                return;
            }
        }
    }

    fn section(market: &str, entries: &[([u8; 20], i64, u64)]) -> Vec<u8> {
        let mut out = Vec::new();
        varint(market.len() as u64, &mut out);
        out.extend_from_slice(market.as_bytes());
        varint(entries.len() as u64, &mut out);
        for (account, s8, e) in entries {
            out.extend_from_slice(account);
            varint(((s8 << 1) ^ (s8 >> 63)) as u64, &mut out);
            varint(*e, &mut out);
        }
        out.extend_from_slice(&[0; 4]);
        out
    }

    /// What spec/posmap.md section 7.2 rules out; the Python decoder refuses the same.
    #[test]
    fn sections_the_format_rules_out() {
        let (a, b) = ([1; 20], [2; 20]);
        for (body, why) in [
            (
                section("BTC", &[(b, 1, 1), (a, 1, 1)]),
                "addresses out of order",
            ),
            (
                section("BTC", &[(a, 1, 1), (a, 2, 1)]),
                "addresses out of order",
            ),
            (
                section("BTC", &[(a, 0, 5)]),
                "closed position has a cost basis",
            ),
            (
                [section("ETH", &[]), section("BTC", &[])].concat(),
                "markets out of order",
            ),
        ] {
            let error = read_sections(&body).expect_err(why).to_string();
            assert!(error.contains(why), "{error}");
        }
        let fine = [
            section("BTC", &[(a, 1, 1), (b, -1, 0)]),
            section("ETH", &[]),
        ]
        .concat();
        assert_eq!(read_sections(&fine).unwrap().len(), 2);
    }
}
