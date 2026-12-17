//! The kinds of stream (L2, L4, PositionMap) and one stream's client state as a transport uses
//! it: messages in, blocks out (spec/api.md section 5).

use crate::error::Error;
use datahose_hyperliquid_core::{
    Block, Book, Counters, Envelope, Feed, Join, L4Block, L4Book, L4StreamState, MarketPositions,
    Notice, PMBlock, PMStreamState, SnapshotRef, StateOptions, StreamState, StreamStatus,
};
use indexmap::IndexMap;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex, MutexGuard,
    },
};

pub(crate) const L2_URL: &str = "wss://l2.datahose.org";
pub(crate) const L4_URL: &str = "wss://l4.datahose.org";
/// Served by the L4 service (spec/posmap.md section 1).
pub(crate) const POSMAP_URL: &str = L4_URL;

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// A lock that a panic elsewhere doesn't poison for good: the state stays readable.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// A block of any stream: what a source opened by name gives (`open_source`).
#[derive(Debug)]
pub enum AnyBlock {
    L2(Block),
    L4(L4Block),
    Pm(PMBlock),
}

impl AnyBlock {
    /// The block number.
    pub fn block(&self) -> u64 {
        match self {
            Self::L2(b) => b.block,
            Self::L4(b) => b.block,
            Self::Pm(b) => b.block,
        }
    }

    /// The stream it is of: `l2`, `l4` or `posmap`.
    pub fn stream(&self) -> &'static str {
        match self {
            Self::L2(_) => L2Kind::STREAM,
            Self::L4(_) => L4Kind::STREAM,
            Self::Pm(_) => PMKind::STREAM,
        }
    }

    /// True for the block a snapshot (keyframe) brought.
    pub fn snapshot(&self) -> bool {
        match self {
            Self::L2(b) => b.snapshot,
            Self::L4(b) => b.snapshot,
            Self::Pm(b) => b.snapshot,
        }
    }
}

/// The core's client states, as the sources drive them.
#[doc(hidden)]
pub trait CoreState: Send + 'static {
    type Block: Send + 'static;
    fn create(options: StateOptions) -> Self;
    fn connected(&mut self, resume: bool);
    fn feed_envelope(
        &mut self,
        envelope: &Envelope,
        received: f64,
    ) -> Result<Option<Feed<Self::Block>>, datahose_hyperliquid_core::Error>;
    fn join(
        &mut self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        received: f64,
    ) -> Result<Join<Self::Block>, datahose_hyperliquid_core::Error>;
    fn synced(&self) -> bool;
    fn block(&self) -> Option<u64>;
    fn received(&self) -> Option<u64>;
    fn fetching(&self) -> Option<SnapshotRef>;
    fn take(&mut self, block: u64) -> Option<SnapshotRef>;
    fn fork(&self) -> Self;
    fn set_coins(&mut self, coins: Option<BTreeSet<String>>);
    fn notices(&self) -> IndexMap<String, Notice>;
    fn status(&self) -> Option<StreamStatus>;
    fn counters(&self) -> Counters;
    fn set_control_logging(&mut self, enabled: bool);
}

macro_rules! core_state {
    ($state:ty, $block:ty) => {
        impl CoreState for $state {
            type Block = $block;
            fn create(options: StateOptions) -> Self {
                <$state>::new(options)
            }
            fn connected(&mut self, resume: bool) {
                <$state>::connected(self, resume)
            }
            fn feed_envelope(
                &mut self,
                envelope: &Envelope,
                received: f64,
            ) -> Result<Option<Feed<$block>>, datahose_hyperliquid_core::Error> {
                <$state>::feed_envelope(self, envelope, received)
            }
            fn join(
                &mut self,
                reference: &SnapshotRef,
                content: Option<&[u8]>,
                received: f64,
            ) -> Result<Join<$block>, datahose_hyperliquid_core::Error> {
                <$state>::join(self, reference, content, received)
            }
            fn synced(&self) -> bool {
                <$state>::synced(self)
            }
            fn block(&self) -> Option<u64> {
                <$state>::block(self)
            }
            fn received(&self) -> Option<u64> {
                <$state>::received(self)
            }
            fn fetching(&self) -> Option<SnapshotRef> {
                <$state>::fetching(self)
            }
            fn take(&mut self, block: u64) -> Option<SnapshotRef> {
                <$state>::take(self, block)
            }
            fn fork(&self) -> Self {
                <$state>::fork(self)
            }
            fn set_coins(&mut self, coins: Option<BTreeSet<String>>) {
                <$state>::set_coins(self, coins)
            }
            fn notices(&self) -> IndexMap<String, Notice> {
                <$state>::notices(self)
            }
            fn status(&self) -> Option<StreamStatus> {
                <$state>::status(self)
            }
            fn counters(&self) -> Counters {
                <$state>::counters(self)
            }
            fn set_control_logging(&mut self, enabled: bool) {
                <$state>::set_control_logging(self, enabled)
            }
        }
    };
}

core_state!(StreamState, Block);
core_state!(L4StreamState, L4Block);
core_state!(PMStreamState, PMBlock);

/// A kind of stream: its name, client state, blocks and books.
pub trait Kind: sealed::Sealed + Send + Sync + 'static {
    /// `l2`, `l4` or `posmap`.
    const STREAM: &'static str;
    #[doc(hidden)]
    const URL: &'static str;
    type State: CoreState<Block = Self::Block>;
    type Block: Send + 'static;
    type Books;
    #[doc(hidden)]
    fn books(state: &Self::State) -> Self::Books;
    #[doc(hidden)]
    fn wrap(block: Self::Block) -> AnyBlock;
    #[doc(hidden)]
    fn unwrap(block: AnyBlock) -> Self::Block;
}

/// The L2 stream: every price level of every market (spec/l2.md).
pub struct L2Kind;
/// The L4 stream: every order with its owner, order statuses and trades (spec/l4.md).
pub struct L4Kind;
/// The PositionMap stream: every account's open perpetual positions (spec/posmap.md).
pub struct PMKind;

impl sealed::Sealed for L2Kind {}
impl sealed::Sealed for L4Kind {}
impl sealed::Sealed for PMKind {}

impl Kind for L2Kind {
    const STREAM: &'static str = "l2";
    const URL: &'static str = L2_URL;
    type State = StreamState;
    type Block = Block;
    type Books = IndexMap<String, Book>;
    fn books(state: &StreamState) -> Self::Books {
        state.books()
    }
    fn wrap(block: Block) -> AnyBlock {
        AnyBlock::L2(block)
    }
    fn unwrap(block: AnyBlock) -> Block {
        match block {
            AnyBlock::L2(b) => b,
            _ => unreachable!("a lane gives its own stream's blocks"),
        }
    }
}

impl Kind for L4Kind {
    const STREAM: &'static str = "l4";
    const URL: &'static str = L4_URL;
    type State = L4StreamState;
    type Block = L4Block;
    type Books = IndexMap<String, L4Book>;
    fn books(state: &L4StreamState) -> Self::Books {
        state.books()
    }
    fn wrap(block: L4Block) -> AnyBlock {
        AnyBlock::L4(block)
    }
    fn unwrap(block: AnyBlock) -> L4Block {
        match block {
            AnyBlock::L4(b) => b,
            _ => unreachable!("a lane gives its own stream's blocks"),
        }
    }
}

impl Kind for PMKind {
    const STREAM: &'static str = "posmap";
    const URL: &'static str = POSMAP_URL;
    type State = PMStreamState;
    type Block = PMBlock;
    type Books = BTreeMap<String, MarketPositions>;
    fn books(state: &PMStreamState) -> Self::Books {
        state.books()
    }
    fn wrap(block: PMBlock) -> AnyBlock {
        AnyBlock::Pm(block)
    }
    fn unwrap(block: AnyBlock) -> PMBlock {
        match block {
            AnyBlock::Pm(b) => b,
            _ => unreachable!("a lane gives its own stream's blocks"),
        }
    }
}

/// The blocks a fetched document gives: each buffered block is applied only when the one before
/// it has been taken.
pub(crate) type Catchup = Box<dyn Iterator<Item = AnyBlock> + Send>;

/// One stream's client state, whatever its kind: what a transport drives (one lane per stream
/// of a connection).
pub(crate) trait DynLane: Send + Sync {
    fn stream(&self) -> &'static str;
    fn connected(&self, resume: bool);
    /// One message; `quiet`: don't log a new notice (the connection's other stream has).
    fn feed(&self, env: &Envelope, received: f64, quiet: bool) -> Result<Option<AnyBlock>, Error>;
    /// Load a fetched document (none: the fetch failed), and whether the client could use it
    /// (what a tap is told: a document it couldn't use is a failed fetch for it too).
    fn load(
        &self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        received: f64,
    ) -> Result<(Catchup, bool), Error>;
    /// Whether loading the document on a copy of the state, and every buffered block after it,
    /// leaves the copy in sync; the state itself doesn't change.
    fn trial(
        &self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        received: f64,
    ) -> Result<bool, Error>;
    fn fetching(&self) -> Option<SnapshotRef>;
    fn synced(&self) -> bool;
    fn block(&self) -> Option<u64>;
    fn received(&self) -> Option<u64>;
    fn take(&self, block: u64) -> Option<SnapshotRef>;
    fn coins(&self) -> Option<Vec<String>>;
    fn set_coins(&self, coins: Option<Vec<String>>);
    /// Whether the state holds the notice of this id.
    fn knows_notice(&self, id: &str) -> bool;
    /// Mark the lane as read by a `blocks()`; false if one reads it already.
    fn start_reading(&self) -> bool;
    fn stop_reading(&self);
}

pub(crate) struct Lane<K: Kind> {
    state: Mutex<K::State>,
    coins: Mutex<Option<Vec<String>>>,
    reading: AtomicBool,
}

/// The lanes a `blocks()` reads, theirs until it ends: two readers of one state would take each
/// other's blocks.
pub(crate) struct Reading<'a>(Vec<&'a dyn DynLane>);

impl<'a> Reading<'a> {
    pub(crate) fn claim(lanes: &[&'a dyn DynLane]) -> Result<Self, Error> {
        let mut claimed = Reading(Vec::new());
        for lane in lanes {
            if !lane.start_reading() {
                return Err(Error::ValueError(format!(
                    "the {} stream's blocks are being read already: read one blocks() at a time",
                    lane.stream()
                ))); // `claimed` gives back what it took
            }
            claimed.0.push(*lane);
        }
        Ok(claimed)
    }
}

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        for lane in &self.0 {
            lane.stop_reading();
        }
    }
}

fn coin_set(coins: &Option<Vec<String>>) -> Option<BTreeSet<String>> {
    coins.as_ref().map(|c| c.iter().cloned().collect())
}

impl<K: Kind> Lane<K> {
    /// `coins`: none or empty, all markets.
    pub(crate) fn new(coins: Option<Vec<String>>, events: bool) -> Self {
        let coins = coins.filter(|c| !c.is_empty());
        let state = K::State::create(StateOptions {
            coins: coin_set(&coins),
            events,
            ..StateOptions::default()
        });
        Self {
            state: Mutex::new(state),
            coins: Mutex::new(coins),
            reading: AtomicBool::new(false),
        }
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, K::State> {
        lock(&self.state)
    }
}

impl<K: Kind> DynLane for Lane<K> {
    fn stream(&self) -> &'static str {
        K::STREAM
    }
    fn connected(&self, resume: bool) {
        self.state().connected(resume);
    }
    fn feed(&self, env: &Envelope, received: f64, quiet: bool) -> Result<Option<AnyBlock>, Error> {
        let mut state = self.state();
        if quiet {
            state.set_control_logging(false);
        }
        let fed = state.feed_envelope(env, received);
        if quiet {
            state.set_control_logging(true);
        }
        Ok(match fed? {
            Some(Feed::Block(block)) => Some(K::wrap(block)),
            _ => None,
        })
    }
    fn load(
        &self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        received: f64,
    ) -> Result<(Catchup, bool), Error> {
        let mut state = self.state();
        let join = state.join(reference, content, received)?;
        // installed: in sync at the snapshot's block (not a failed fetch, nor a checksum it disagrees with)
        let usable = content.is_some() && state.synced();
        Ok((Box::new(join.map(K::wrap)), usable))
    }
    fn trial(
        &self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        received: f64,
    ) -> Result<bool, Error> {
        let mut copy = self.state().fork();
        copy.join(reference, content, received)?.for_each(drop);
        Ok(copy.synced())
    }
    fn fetching(&self) -> Option<SnapshotRef> {
        self.state().fetching()
    }
    fn synced(&self) -> bool {
        self.state().synced()
    }
    fn block(&self) -> Option<u64> {
        self.state().block()
    }
    fn received(&self) -> Option<u64> {
        self.state().received()
    }
    fn take(&self, block: u64) -> Option<SnapshotRef> {
        self.state().take(block)
    }
    fn coins(&self) -> Option<Vec<String>> {
        lock(&self.coins).clone()
    }
    fn set_coins(&self, coins: Option<Vec<String>>) {
        let coins = coins.filter(|c| !c.is_empty());
        self.state().set_coins(coin_set(&coins));
        *lock(&self.coins) = coins;
    }
    fn knows_notice(&self, id: &str) -> bool {
        self.state().notices().contains_key(id)
    }
    fn start_reading(&self) -> bool {
        !self.reading.swap(true, Ordering::AcqRel)
    }
    fn stop_reading(&self) {
        self.reading.store(false, Ordering::Release);
    }
}
