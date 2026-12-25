//! What every source of a stream has in common (spec/api.md sections 6 and 7): its client
//! state, its books and its taps, kept apart from where the messages come from.
//!
//! A source is a kind of stream × a transport:
//!
//! ```text
//! L2Stream = Live<L2Kind>       L2Replay = Replay<L2Kind>
//! L4Stream = Live<L4Kind>       L4Replay = Replay<L4Kind>
//! PMStream = Live<PMKind>       PMReplay = Replay<PMKind>
//! ```

use crate::{
    error::Error,
    fetch::{self, Fetcher},
    kind::{sealed, AnyBlock, CoreState, Kind, PMKind},
};
use datahose_hyperliquid_core::{Envelope, Notice, PMBlock, SnapshotRef, StreamStatus};
use futures::{future::BoxFuture, stream::BoxStream, StreamExt, TryStreamExt};
use indexmap::IndexMap;
use std::sync::MutexGuard;

/// Sees everything a source receives, as it receives it: every new connection, every message
/// (read once, as an envelope) and every fetch of a snapshot (L4, PositionMap: keyframe) the
/// client makes. `received`: when, in seconds since 1970-01-01 UTC (a replay: as recorded). A
/// tap is called while the source reads: it must be quick.
pub trait Tap: Send {
    fn connected(&mut self, _received: f64) {}

    fn message(&mut self, _env: &Envelope, _received: f64) {}

    /// A fetch of the stream `stream` (`l2`, `l4` or `posmap`) ended and the client loaded what
    /// it got: its content, as `Stream::document` takes it, or none if the fetch failed or the
    /// client couldn't use the content (a failed fetch for it too).
    fn fetched(
        &mut self,
        _reference: &SnapshotRef,
        _content: Option<&[u8]>,
        _received: f64,
        _stream: &str,
    ) {
    }
}

/// The taps of a stream.
pub type Taps = Vec<Box<dyn Tap>>;

/// One stream's blocks and books, from any transport.
///
/// Read the state, books and taps between blocks, one guard (`state()`, `taps()`) at a time:
/// two of the same stream in one statement wait for each other for good. Don't keep a guard
/// while waiting for the next block.
pub trait Stream: Send + Sync {
    type Kind: Kind;
    /// `l2`, `l4` or `posmap`.
    const STREAM: &'static str = <Self::Kind as Kind>::STREAM;
    /// `live` or `replay`.
    const TRANSPORT: &'static str;

    /// Every block in order; the first is a snapshot (L4, PositionMap: keyframe) block. Until
    /// the program asks for the next block, the books are those after the block it has.
    fn blocks(&self) -> BoxStream<'_, Result<<Self::Kind as Kind>::Block, Error>>;

    /// Every market's book after the last block given; stale while the stream resyncs.
    fn books(&self) -> <Self::Kind as Kind>::Books {
        <Self::Kind as Kind>::books(&self.state())
    }

    /// The client state (spec/api.md section 5), for its counts.
    fn state(&self) -> MutexGuard<'_, <Self::Kind as Kind>::State>;

    /// Notices from Datahose so far, by id, oldest first (each one is also logged once).
    fn notices(&self) -> IndexMap<String, Notice> {
        self.state().notices()
    }

    /// The newest stream status of this connection (`delayed` or `recovered`), or none.
    fn status(&self) -> Option<StreamStatus> {
        self.state().status()
    }

    /// The markets the stream keeps (none: all).
    fn coins(&self) -> Option<Vec<String>>;

    /// Taps: they see what the stream receives.
    fn taps(&self) -> MutexGuard<'_, Taps>;

    /// Fetches the content of a reference, apart from the stream (see `fetch`).
    fn fetcher(&self) -> Fetcher;

    /// The content of the snapshot `reference` names, none if it can't be had. Live: downloaded,
    /// of the stream's markets only. A replay: the document the archive holds for it, once
    /// playback reaches it, so it only ends while the program goes on reading `blocks()`; none
    /// when playback isn't running.
    fn fetch(&self, reference: &SnapshotRef) -> BoxFuture<'static, Result<Option<Vec<u8>>, Error>> {
        self.fetcher().fetch(reference) // a replay's waits from the call on
    }

    /// Fetched content as a document's bytes, as an archive holds it: L2, the snapshot's JSON,
    /// decompressed; L4 and PositionMap, the keyframe document, its header checked.
    fn document(&self, content: &[u8]) -> Result<Vec<u8>, Error> {
        fetch::document(Self::STREAM, content)
    }

    /// Now, in seconds since 1970-01-01 UTC as `received` counts it: the current time live, the
    /// time of the record being played in a replay.
    fn clock(&self) -> f64;

    /// Now, on a clock that setting the machine's clock doesn't move: live, the current time when
    /// the program started plus the monotonic time since; a replay: [`Stream::clock`]. For
    /// measuring how late blocks come (the proxy's stall rule, spec/proxy.md section 4).
    fn steady(&self) -> f64 {
        self.clock()
    }

    /// When the current connection started (a replay: its playback).
    fn connected_at(&self) -> f64;

    fn reconnects(&self) -> u64;

    fn bytes_received(&self) -> u64;
}

/// A source that can carry PositionMap too, on the same transport (`Combined`): live L2 or L4
/// with live PositionMap, or replays of them.
pub trait Combine: Stream + sealed::Sealed {
    #[doc(hidden)]
    type Pm: Stream<Kind = PMKind>;
    #[doc(hidden)]
    const COMBINED: &'static str;
    #[doc(hidden)]
    fn combine(&mut self, pm: &mut Self::Pm) -> Result<(), Error>;
    #[doc(hidden)]
    fn play_both<'a>(&'a self, pm: &'a Self::Pm) -> BoxStream<'a, Result<AnyBlock, Error>>;
}

/// A block of a `Combined`: of its main stream, or of PositionMap.
#[derive(Debug)]
pub enum CombinedBlock<B> {
    Main(B),
    Pm(PMBlock),
}

/// Two streams of one transport read together: `main` (L2 or L4) and `pm` (PositionMap), of
/// the same markets (spec/posmap.md section 1). Live, one connection carries both, with
/// `main`'s address, token and settings. A replay merges `main`'s and `pm`'s archives in the
/// order they were received. Read the streams through `blocks` only, not each one's own.
pub struct Combined<M: Combine> {
    main: M,
    pm: M::Pm,
}

impl<M: Combine> Combined<M> {
    /// The streams, as `streams` names them: `l2,posmap` or `l4,posmap`.
    pub const STREAM: &'static str = M::COMBINED;
    pub const TRANSPORT: &'static str = M::TRANSPORT;

    /// Fails with `Error::ValueError` for live streams of different markets.
    pub fn new(mut main: M, mut pm: M::Pm) -> Result<Self, Error> {
        main.combine(&mut pm)?;
        Ok(Self { main, pm })
    }

    pub fn main(&self) -> &M {
        &self.main
    }

    pub fn pm(&self) -> &M::Pm {
        &self.pm
    }

    pub fn streams(&self) -> (&M, &M::Pm) {
        (&self.main, &self.pm)
    }

    /// Every block of both streams: each stream's in order, a snapshot (keyframe) block first;
    /// between the streams, in the order they arrived.
    pub fn blocks(&self) -> BoxStream<'_, Result<CombinedBlock<<M::Kind as Kind>::Block>, Error>> {
        self.main
            .play_both(&self.pm)
            .map_ok(|block| match block {
                AnyBlock::Pm(block) => CombinedBlock::Pm(block),
                other => CombinedBlock::Main(<M::Kind as Kind>::unwrap(other)),
            })
            .boxed()
    }

    /// The stream a block of `blocks` is of: `main`'s name, or `posmap`.
    pub fn stream_of<B>(&self, block: &CombinedBlock<B>) -> &'static str {
        match block {
            CombinedBlock::Main(_) => M::STREAM,
            CombinedBlock::Pm(_) => PMKind::STREAM,
        }
    }

    /// Notices from Datahose so far: they belong to the connection, not to a stream.
    pub fn notices(&self) -> IndexMap<String, Notice> {
        // the connection's: a replay's series keep their own, and one's files may end before
        // the other's notice (as Python's shared notices)
        let mut notices = self.main.notices();
        for (id, notice) in self.pm.notices() {
            notices.entry(id).or_insert(notice);
        }
        notices
    }

    /// What sees both streams: `main`'s taps.
    pub fn taps(&self) -> MutexGuard<'_, Taps> {
        self.main.taps()
    }
}

/// Whether the stream `name` of a connection that carries `names` (the first: L2 or L4) takes a
/// message of `owner` (`Envelope::owner`): its own, the connection's notices (none), and for
/// the first stream whatever names none of them (spec/posmap.md section 1).
#[doc(hidden)]
pub fn takes(owner: Option<&str>, name: &str, names: &[&str]) -> bool {
    match owner {
        None => true,
        Some(owner) => owner == name || (name == names[0] && !names.contains(&owner)),
    }
}

/// Seconds since 1970-01-01 UTC.
pub(crate) fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// [`now`] when first asked, plus the monotonic time since: setting the machine's clock doesn't
/// move it ([`Stream::steady`]).
pub(crate) fn steady_now() -> f64 {
    static START: std::sync::OnceLock<(std::time::Instant, f64)> = std::sync::OnceLock::new();
    let (at, wall) = START.get_or_init(|| (std::time::Instant::now(), now()));
    wall + at.elapsed().as_secs_f64()
}

/// Calls each tap; a stream's taps are locked only while they run.
pub(crate) fn each_tap(taps: &std::sync::Mutex<Taps>, mut call: impl FnMut(&mut dyn Tap)) {
    for tap in crate::kind::lock(taps).iter_mut() {
        call(tap.as_mut());
    }
}

/// Whether a client of `stream` (`l2`, `l4` or `posmap`) keeping `coins` would use `content` as
/// the snapshot of `reference`, the block messages `after` (from its block on) buffered: tried on
/// a fresh client state. For a fetch the client didn't make (a cache process's), judged as a tap
/// is told for the client's own fetches; a version this client doesn't read is unusable too.
/// None: it can't be tried yet (no block from its own on).
#[doc(hidden)]
pub fn usable(
    stream: &str,
    coins: Option<&[String]>,
    reference: &SnapshotRef,
    content: &[u8],
    after: &[Envelope],
) -> Option<bool> {
    match stream {
        "l2" => trial::<crate::L2Kind>(coins, reference, content, after),
        "l4" => trial::<crate::L4Kind>(coins, reference, content, after),
        _ => trial::<PMKind>(coins, reference, content, after),
    }
}

fn trial<K: Kind>(
    coins: Option<&[String]>,
    reference: &SnapshotRef,
    content: &[u8],
    after: &[Envelope],
) -> Option<bool> {
    let mut state = K::State::create(datahose_hyperliquid_core::StateOptions {
        coins: coins.map(|c| c.iter().cloned().collect()),
        ..Default::default()
    });
    state.connected(false);
    for env in after {
        if state.feed_envelope(env, 0.0).is_err() {
            return Some(false);
        }
    }
    let head =
        serde_json::json!({"type": "snapshot_ref", "stream": K::STREAM, "block": reference.block,
        "time": reference.time, "sent": reference.sent, "url": reference.url})
        .to_string();
    let env = datahose_hyperliquid_core::envelope(datahose_hyperliquid_core::Message::Text(&head));
    let taken = match state.feed_envelope(&env, 0.0) {
        Ok(Some(datahose_hyperliquid_core::Feed::SnapshotRef(taken))) => taken,
        Ok(_) => return None,
        Err(_) => return Some(false),
    };
    match state.join(&taken, Some(content), 0.0) {
        Ok(join) => {
            join.for_each(drop);
            Some(state.synced())
        }
        Err(_) => Some(false),
    }
}

/// Fetched content as a document's bytes, as `Stream::document` gives it, for a stream named
/// `l2`, `l4` or `posmap`.
#[doc(hidden)]
pub fn document(stream: &str, content: &[u8]) -> Result<Vec<u8>, Error> {
    fetch::document(stream, content)
}

#[cfg(test)]
mod tests {
    use super::{now, steady_now, takes};

    #[test]
    fn the_steady_clock_starts_at_the_current_time_and_never_goes_back() {
        let first = steady_now();
        assert!((first - now()).abs() < 5.0);
        assert!(steady_now() >= first);
    }

    #[test]
    fn owner_of_a_message() {
        let names = ["l4", "posmap"];
        assert!(takes(None, "l4", &names) && takes(None, "posmap", &names));
        assert!(takes(Some("l4"), "l4", &names) && !takes(Some("l4"), "posmap", &names));
        assert!(takes(Some("posmap"), "posmap", &names) && !takes(Some("posmap"), "l4", &names));
        assert!(takes(Some("l2"), "l4", &names) && !takes(Some("l2"), "posmap", &names));
    }
}
