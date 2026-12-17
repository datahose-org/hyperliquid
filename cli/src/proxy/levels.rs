//! L2 books kept from an L4 stream, for `l2Book` and `bbo` of the l4 stream.
//!
//! Summing every level of an L4 book each block costs too much (thousands of levels, each a sum
//! of its orders); a block changes only a few prices. [`LevelBooks`] keeps an L2 book per market
//! and sums again only the prices of the block's book diffs.
//!
//! A level is an L4 price queue: equal prices with different text (`"0.27"`, `"0.270"`) are one
//! level (spec/l4.md section 7.1), shown with the text of its first order, as `L4Book::top` gives
//! it. That text can change when the first order does, so each level's text is kept by price, to
//! remove the level under its old text.

use datahose_hyperliquid::{core::l2::Book, Decimal, L4Block, L4Book, Level, Side};
use indexmap::IndexMap;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

#[derive(Default)]
pub struct LevelBooks {
    pub books: HashMap<String, Book>,
    /// (market, side): price (compared by value) → the level's text in `books`
    texts: HashMap<(String, Side), BTreeMap<Decimal, Decimal>>,
}

impl LevelBooks {
    /// After a keyframe: every level again.
    pub fn load(&mut self, books: &IndexMap<String, L4Book>) {
        self.books.clear();
        self.texts.clear();
        for (coin, book) in books {
            let sides = [Side::Bid, Side::Ask].map(|side| book.top(side, 0));
            for (side, levels) in [Side::Bid, Side::Ask].into_iter().zip(&sides) {
                let texts = levels
                    .iter()
                    .map(|l| (l.px.clone(), l.px.clone()))
                    .collect();
                self.texts.insert((coin.clone(), side), texts);
            }
            let [bids, asks] = sides;
            self.books.insert(coin.clone(), Book::new(bids, asks));
        }
    }

    /// After a block: the levels at the prices its book diffs touched, and those orders left when
    /// a new order of their oid took their place elsewhere (`L4Block::moved`). `diffs`: the
    /// block's book diffs as JSON.
    pub fn update(
        &mut self,
        diffs: &[Value],
        moved: &[(String, Side, Decimal)],
        books: &IndexMap<String, L4Book>,
    ) {
        let mut touched: IndexMap<(String, Side), Vec<Decimal>> = IndexMap::new();
        for (coin, side, px) in moved {
            let prices = touched.entry((coin.clone(), *side)).or_default();
            if !prices.contains(px) {
                prices.push(px.clone());
            }
        }
        for d in diffs {
            let side = match d.get("side").and_then(Value::as_str) {
                Some("B") => Side::Bid,
                Some("A") => Side::Ask,
                _ => continue,
            };
            let (Some(coin), Some(px)) = (
                d.get("coin").and_then(Value::as_str),
                d.get("px")
                    .and_then(Value::as_str)
                    .and_then(|p| p.parse::<Decimal>().ok()),
            ) else {
                continue;
            };
            let prices = touched.entry((coin.to_owned(), side)).or_default();
            if !prices.contains(&px) {
                prices.push(px);
            }
        }
        for ((coin, side), prices) in touched {
            let l4 = books.get(&coin);
            let texts = self.texts.entry((coin.clone(), side)).or_default();
            let mut levels: Vec<Level> = Vec::new();
            for px in prices {
                let now = l4.and_then(|b| b.level(side, &px));
                let old = texts.remove(&px);
                if let Some(old) = old {
                    if now
                        .as_ref()
                        .is_none_or(|n| n.px.to_string() != old.to_string())
                    {
                        levels.push(Level {
                            px: old,
                            sz: "0".parse().expect("a decimal"),
                            n: 0,
                        });
                    }
                }
                if let Some(now) = now {
                    texts.insert(now.px.clone(), now.px.clone());
                    levels.push(now);
                }
            }
            let book = self
                .books
                .entry(coin)
                .or_insert_with(|| Book::new(Vec::new(), Vec::new()));
            let _ = book.apply(side, levels);
        }
    }
}

/// The JSON of a block's book diffs.
pub fn diffs_of(block: &L4Block) -> Vec<Value> {
    block
        .diffs
        .iter()
        .filter_map(|d| serde_json::to_value(d).ok())
        .collect()
}
