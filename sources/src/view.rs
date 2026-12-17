//! One stream of a source, read without knowing the source's concrete type (spec/api.md
//! section 10.5).

use crate::{
    fetch::Fetcher,
    kind::{CoreState, Kind, L2Kind, L4Kind, PMKind},
    stream::Stream,
};
use datahose_hyperliquid_core::{
    Address, Book, Counters, L4Book, MarketPositions, Position, StreamStatus,
};
use std::{collections::BTreeMap, sync::MutexGuard};

/// What a view reads of its stream: the state, and a fetcher.
trait Lane<K: Kind>: Send + Sync {
    fn state(&self) -> MutexGuard<'_, K::State>;
    fn fetcher(&self) -> Fetcher;
}

impl<S: Stream> Lane<S::Kind> for S {
    fn state(&self) -> MutexGuard<'_, <S::Kind as Kind>::State> {
        Stream::state(self)
    }
    fn fetcher(&self) -> Fetcher {
        Stream::fetcher(self)
    }
}

/// One stream of a [`Source`](crate::Source), of kind `K`: its sync state and its books. Each
/// method locks what it reads and lets go before it returns.
pub struct StreamView<'a, K: Kind> {
    lane: &'a dyn Lane<K>,
}

impl<'a, K: Kind> StreamView<'a, K> {
    pub(crate) fn of<S: Stream<Kind = K>>(stream: &'a S) -> Self {
        Self { lane: stream }
    }

    /// In sync: the books are those after [`block`](Self::block).
    pub fn synced(&self) -> bool {
        self.lane.state().synced()
    }

    /// The last block applied.
    pub fn block(&self) -> Option<u64> {
        self.lane.state().block()
    }

    /// Gaps, snapshots, errors and the other counts of spec/api.md section 5.
    pub fn counters(&self) -> Counters {
        self.lane.state().counters()
    }

    /// The newest status of this stream (`delayed` or `recovered`), or none.
    pub fn status(&self) -> Option<StreamStatus> {
        self.lane.state().status()
    }

    /// Fetches this stream's snapshots (keyframes) apart from it, as a tap does.
    pub fn fetcher(&self) -> Fetcher {
        self.lane.fetcher()
    }

    /// Every market's book after the last block given.
    pub fn books(&self) -> K::Books {
        K::books(&self.lane.state())
    }
}

impl StreamView<'_, L2Kind> {
    /// One market's book, or none.
    pub fn book(&self, coin: &str) -> Option<Book> {
        self.lane.state().book(coin)
    }
}

impl StreamView<'_, L4Kind> {
    /// One market's book, or none.
    pub fn book(&self, coin: &str) -> Option<L4Book> {
        self.lane.state().book(coin)
    }
}

impl StreamView<'_, PMKind> {
    /// One market's positions, or none.
    pub fn market(&self, coin: &str) -> Option<MarketPositions> {
        self.lane.state().market(coin)
    }

    /// That account's positions, by market.
    pub fn account(&self, account: &Address) -> BTreeMap<String, Position> {
        self.lane.state().account(account)
    }
}
