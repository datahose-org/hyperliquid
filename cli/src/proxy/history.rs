//! The trades of each market since the last snapshot, for HTTP `recentTrades` (spec/proxy.md
//! section 4).
//!
//! Hyperliquid's own `recentTrades` has a market's last 10 trades. [`TradeHistory`] keeps up to
//! `cap` per market from the stream's blocks, each as the JSON text of a `trades` message's
//! trade, and answers with all of them, newest first, once it has at least 10. A snapshot block
//! empties it: the trades between the last block before a resync and the snapshot are lost, and
//! a history with a hole would look complete.

use super::render;
use datahose_hyperliquid::{Event, Trade};
use indexmap::IndexMap;
use std::collections::{HashMap, HashSet, VecDeque};

/// Hyperliquid's own `recentTrades`: the last 10; fewer here go to Hyperliquid.
pub const RECENT_TRADES: usize = 10;
/// Trades kept per market by default.
pub const TRADE_HISTORY: usize = 10_000;

/// Up to `cap` trades per market (0: none, every request goes to Hyperliquid).
pub struct TradeHistory {
    pub cap: usize,
    /// Each trade's JSON text, oldest first (boxed: no spare capacity).
    held: HashMap<String, VecDeque<Box<str>>>,
    /// The markets whose trades it keeps; `None`: every market.
    markets: Option<HashSet<String>>,
}

impl Default for TradeHistory {
    fn default() -> Self {
        Self::new(TRADE_HISTORY)
    }
}

impl TradeHistory {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            held: HashMap::new(),
            markets: None,
        }
    }

    /// Keeps only the trades of `markets` from now on: those the proxy serves, so a market listed
    /// after it started takes no memory.
    pub fn serve(&mut self, markets: &[String]) {
        self.markets = Some(markets.iter().cloned().collect());
    }

    /// A block's trades by market, in the stream's order; `snapshot`: a snapshot block, which
    /// starts every market again.
    pub fn block(&mut self, trades: &IndexMap<String, Vec<Event<Trade>>>, snapshot: bool) {
        if snapshot {
            self.held.clear();
        }
        if self.cap == 0 {
            return;
        }
        for (coin, items) in trades {
            if items.is_empty() || self.markets.as_ref().is_some_and(|m| !m.contains(coin)) {
                continue;
            }
            let held = self.held.entry(coin.clone()).or_default();
            if let Some(data) = render::trades(coin, items)["data"].as_array() {
                held.extend(data.iter().map(|t| t.to_string().into_boxed_str()));
            }
            let over = held.len().saturating_sub(self.cap);
            held.drain(..over);
        }
    }

    /// How many trades of `coin` it holds.
    pub fn held(&self, coin: &str) -> usize {
        self.held.get(coin).map_or(0, VecDeque::len)
    }

    /// The `recentTrades` answer for `coin`: every trade held, newest first; none with fewer
    /// than [`RECENT_TRADES`].
    pub fn answer(&self, coin: &str) -> Option<String> {
        let held = self.held.get(coin).filter(|h| h.len() >= RECENT_TRADES)?;
        let mut out = String::with_capacity(held.iter().map(|t| t.len() + 1).sum::<usize>() + 2);
        out.push('[');
        for (i, t) in held.iter().rev().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(t);
        }
        out.push(']');
        Some(out)
    }
}
