//! The replay source: archive files played back as books and blocks (spec/archive.md
//! section 4). The records go through the same client rules as live ones, so a replay gives the
//! books and blocks the recording client had, with their recorded times.

use crate::{
    archive::{
        read_archive, Header, Record, Records, K_BINARY, K_CONNECTED, K_DOCUMENT, K_FAILED,
        K_FILE_DOCUMENT, K_TEXT,
    },
    error::{ArchiveError, Error},
    fetch::{check_keyframe, Fetcher, Wanted},
    kind::{lock, sealed, AnyBlock, Catchup, DynLane, Kind, L2Kind, L4Kind, Lane, PMKind, Reading},
    sources::Source,
    stream::{each_tap, now, Combine, Stream, Taps},
};
use datahose_hyperliquid_core::{
    envelope, Address, Book, Envelope, L4Book, MarketPositions, Message, Position, SnapshotRef,
};
use futures::{stream::BoxStream, StreamExt, TryStreamExt};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::{Duration, Instant},
};

const LOG: &str = "datahose.hyperliquid.replay";
/// The kinds of record played; the others are skipped.
const KINDS_PLAYED: [u8; 6] = [
    K_TEXT,
    K_BINARY,
    K_DOCUMENT,
    K_CONNECTED,
    K_FAILED,
    K_FILE_DOCUMENT,
];

/// How a replay is made (Python's keyword arguments).
#[derive(Clone, Debug)]
pub struct ReplayOptions {
    /// Only these markets; none: those the recording asked for, each file's own (so a file of
    /// other markets has its books too).
    pub coins: Option<Vec<String>>,
    /// 1: the recorded pace; 10: ten times faster; 0: as fast as possible. What comes before
    /// playback is first in sync (both streams', when played together) plays at once.
    pub speed: f64,
    /// L4: false leaves the blocks' book diffs and order statuses out (spec/api.md section 5).
    pub events: bool,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            coins: None,
            speed: 1.0,
            events: true,
        }
    }
}

/// Archive files of one stream, played back one after the other.
pub struct Replay<K: Kind> {
    lane: Lane<K>,
    core: ReplayCore,
}

/// L2 archive files played back.
pub type L2Replay = Replay<L2Kind>;
/// L4 archive files played back.
pub type L4Replay = Replay<L4Kind>;
/// PositionMap archive files played back.
pub type PMReplay = Replay<PMKind>;

/// What a replay keeps besides its client state: its files and where playback is.
struct ReplayCore {
    stream: &'static str,
    paths: Vec<PathBuf>,
    /// The markets follow each file's header.
    recorded: bool,
    speed: f64,
    playback: Mutex<Playback>,
    wanted: Arc<Wanted>,
    taps: Mutex<Taps>,
}

#[derive(Default)]
struct Playback {
    /// A block given: playback has been in sync (a snapshot the checksums reject gives none).
    played: bool,
    /// Files played back only up to damage or a cut-off record, or skipped, with why.
    damaged: Vec<String>,
    /// The time of the record being played.
    now: f64,
    /// The last block and reference the taps saw.
    tapped: (Option<u64>, Option<Vec<u8>>),
    /// Give the runtime a turn after this record: a tap's fetch starts, or goes on.
    turn: bool,
    connected_at: f64,
    bytes_received: u64,
}

impl ReplayCore {
    fn playback(&self) -> MutexGuard<'_, Playback> {
        lock(&self.playback)
    }
}

impl<K: Kind> Replay<K> {
    /// `paths`: the files, played one after the other. Fails with `Error::ArchiveError` when the
    /// first file with a header isn't of this stream, or none has one.
    pub fn new<P: Into<PathBuf>>(
        paths: impl IntoIterator<Item = P>,
        options: ReplayOptions,
    ) -> Result<Self, Error> {
        let paths: Vec<PathBuf> = paths.into_iter().map(Into::into).collect();
        if paths.is_empty() {
            return Err(Error::ValueError("no archive files given".into()));
        }
        let (path, head) = first_header(&paths)?;
        if head.stream != K::STREAM {
            return Err(ArchiveError::new(format!(
                "{} holds the {} stream, not {}",
                path.display(),
                head.stream,
                K::STREAM
            ))
            .into());
        }
        let recorded = options.coins.is_none();
        let coins = options.coins.or(head.coins);
        Ok(Self {
            lane: Lane::new(coins, options.events),
            core: ReplayCore {
                stream: K::STREAM,
                paths,
                recorded,
                speed: options.speed,
                playback: Mutex::new(Playback::default()),
                wanted: Arc::new(Wanted::default()),
                taps: Mutex::new(Vec::new()),
            },
        })
    }

    /// The files played only up to damage, or skipped (no header), with why.
    pub fn damaged(&self) -> Vec<String> {
        self.core.playback().damaged.clone()
    }

    /// How many archive files it plays.
    #[doc(hidden)]
    pub fn files(&self) -> usize {
        self.core.paths.len()
    }
}

/// A replay's records, file after file, each with the latest `received` so far (it never goes
/// back, so lanes merge by it). A file of other markets starts again, as a new connection; a
/// damaged file gives what comes before the damage (in `damaged`), then the next file goes on.
/// The first record of a file comes with what [`Start::apply`] does before it is played (not
/// when it is read: the other lane's records before it come first); a file without records
/// (of a kind played) changes nothing.
struct LaneRecords<'a> {
    core: &'a ReplayCore,
    next_path: usize,
    /// The file being read, with its header.
    current: Option<(Records, usize, Header)>,
    /// The header of the last file that gave a record.
    last: Option<Header>,
    at: f64,
    /// For the current file's first record.
    start: Option<Start>,
}

struct Next {
    at: f64,
    record: Record,
    path: usize,
    start: Option<Start>,
}

/// A file's first record is about to be played: start again (`again`: a file of other markets),
/// and follow the file's `coins`.
struct Start {
    again: bool,
    coins: Option<Vec<String>>,
}

impl Start {
    fn apply(self, lane: &dyn DynLane, core: &ReplayCore) {
        if self.again {
            lane.connected(false);
            let mut playback = core.playback();
            playback.played = false;
            // a new connection: its blocks reach the taps even where they overlap the file before
            playback.tapped = (None, None);
        }
        if core.recorded {
            // also the first file's again: a replay played again starts there
            lane.set_coins(self.coins);
        }
    }
}

impl<'a> LaneRecords<'a> {
    fn new(core: &'a ReplayCore) -> Self {
        Self {
            core,
            next_path: 0,
            current: None,
            last: None,
            at: f64::NEG_INFINITY,
            start: None,
        }
    }

    fn next(&mut self) -> Option<Result<Next, Error>> {
        loop {
            if let Some((records, path, head)) = &mut self.current {
                let path = *path;
                match records.next() {
                    Some(Ok(record)) if !KINDS_PLAYED.contains(&record.kind) => continue,
                    Some(Ok(record)) => {
                        if self.start.as_ref().is_some_and(|s| s.again) {
                            log::info!(target: LOG,
                                "{} was recorded for other markets: starting again from its first reference",
                                self.core.paths[path].display());
                        }
                        if self.start.is_some() {
                            self.last = Some(head.clone());
                        }
                        self.at = self.at.max(record.received());
                        return Some(Ok(Next {
                            at: self.at,
                            record,
                            path,
                            start: self.start.take(),
                        }));
                    }
                    Some(Err(e)) => {
                        let file = &self.core.paths[path];
                        log::warn!(target: LOG, "{}: {e}; played back what came before", file.display());
                        self.core
                            .playback()
                            .damaged
                            .push(format!("{}: {e}", name(file)));
                    }
                    None => {}
                }
                self.current = None;
                continue;
            }
            let path = self.next_path;
            let file = self.core.paths.get(path)?;
            self.next_path += 1;
            let (head, records) = match read_archive(file) {
                Ok(read) => read,
                Err(e) if e.is_no_header() => {
                    // nothing in it to play: the next file goes on
                    log::warn!(target: LOG, "{}: {e}; skipped", file.display());
                    self.core
                        .playback()
                        .damaged
                        .push(format!("{}: {e}", name(file)));
                    continue;
                }
                Err(e) => return Some(Err(e.into())),
            };
            if head.stream != self.core.stream {
                let e = format!(
                    "{} holds the {} stream, not {}",
                    file.display(),
                    head.stream,
                    self.core.stream
                );
                return Some(Err(ArchiveError::new(e).into()));
            }
            self.start = Some(Start {
                // other markets: the books of the last file don't go on
                again: self
                    .last
                    .as_ref()
                    .is_some_and(|last| !last.same_markets(&head)),
                coins: head.coins.clone(),
            });
            self.current = Some((records, path, head));
        }
    }
}

fn name(path: &Path) -> String {
    path.file_name().map_or_else(
        || path.display().to_string(),
        |n| n.to_string_lossy().into_owned(),
    )
}

/// A document's content; none (logged) if it can't be read, as for a failed fetch. A version
/// this client can't read fails.
fn read(stream: &str, doc: &[u8], path: &Path) -> Result<Option<Vec<u8>>, Error> {
    match check_keyframe(stream, doc) {
        Ok(()) => Ok(Some(doc.to_vec())),
        Err(datahose_hyperliquid_core::Error::Stopped(s)) => Err(Error::Stopped(s)),
        Err(e) => {
            log::warn!(target: LOG, "{}: unreadable document ({e})", path.display());
            Ok(None)
        }
    }
}

fn notice_id(env: &Envelope) -> Option<&str> {
    env.head()?.get("id")?.as_str()
}

fn nothing() -> Catchup {
    Box::new(std::iter::empty())
}

/// One lane of a playback: its client state, and the replay that reads its files.
#[derive(Clone, Copy)]
struct Player<'a> {
    lane: &'a dyn DynLane,
    core: &'a ReplayCore,
}

impl Player<'_> {
    /// One record through the client rules: the blocks it gives. `conn`: the replay whose taps
    /// see the records as a live connection would give them (on a Combined, the first one: the
    /// other's files repeat the connection's notices and new connections); `lanes`: the client
    /// state of every series played, this one's at `me`.
    fn step(
        self,
        r: &Record,
        path: &Path,
        conn: &ReplayCore,
        lanes: &[&dyn DynLane],
        me: usize,
    ) -> Result<Catchup, Error> {
        let own = std::ptr::eq(self.core, conn);
        let received = r.received();
        if matches!(r.kind, K_DOCUMENT | K_FILE_DOCUMENT) && self.core.wanted.wants(r.reference()) {
            self.deliver(r, path);
        }
        match r.kind {
            K_CONNECTED => {
                // a new connection may send earlier blocks again (a cache process's window)
                self.core.playback().tapped = (None, None);
                if own {
                    each_tap(&conn.taps, |tap| tap.connected(received));
                }
                // a resumed connection continues; otherwise the next block is a gap
                self.lane.connected(true);
            }
            K_TEXT | K_BINARY => {
                let env = envelope(if r.kind == K_TEXT {
                    Message::Text(std::str::from_utf8(&r.data).expect("checked when read"))
                } else {
                    Message::Binary(&r.data)
                });
                if (own || env.owner(conn.stream) == Some(self.core.stream)) && self.fresh(&env) {
                    each_tap(&conn.taps, |tap| tap.message(&env, received));
                    if env.reference().is_some() && !lock(&conn.taps).is_empty() {
                        self.core.playback().turn = true; // a tap may fetch it (a recorder)
                    }
                }
                // the connection's notice, logged once: by the first series to play it (the
                // other's file may end before it, or its clock have played it earlier)
                let quiet = env.owner(conn.stream).is_none()
                    && notice_id(&env).is_some_and(|id| {
                        lanes
                            .iter()
                            .enumerate()
                            .any(|(j, l)| j != me && l.knows_notice(id))
                    });
                if let Some(block) = self.lane.feed(&env, received, quiet)? {
                    self.core.playback().played = true;
                    return Ok(Box::new(std::iter::once(block)));
                }
            }
            K_DOCUMENT | K_FAILED | K_FILE_DOCUMENT => {
                if r.kind == K_FILE_DOCUMENT && self.core.playback().played {
                    return Ok(nothing());
                }
                // the client's fetch of that reference ended (before playback was ever in sync,
                // also the recorder's): a document to load, or none; one the client can't use
                // isn't even read
                let Some(reference) = self.lane.take(r.reference()) else {
                    return Ok(nothing());
                };
                let blocks = if r.kind == K_FILE_DOCUMENT {
                    self.try_document(&reference, r, path, conn)?
                } else {
                    let content = if r.kind == K_FAILED {
                        None
                    } else {
                        read(self.core.stream, r.document(), path)?
                    };
                    let loaded = self.lane.load(&reference, content.as_deref(), received);
                    // the taps get what the client got: none for what it couldn't use
                    let tapped = match &loaded {
                        Ok((_, false)) => None,
                        _ => content.as_deref(),
                    };
                    each_tap(&conn.taps, |tap| {
                        tap.fetched(&reference, tapped, received, self.core.stream)
                    });
                    loaded?.0
                };
                if self.lane.synced() {
                    self.core.playback().played = true; // joined: its first block is the snapshot's
                }
                return Ok(blocks);
            }
            _ => {}
        }
        Ok(nothing())
    }

    /// Not a copy a file starts with (the blocks from the reference's on, and the reference,
    /// spec/archive.md section 3): within one connection, a block message after the last one
    /// the taps saw, or a reference other than the last one with no new block since.
    fn fresh(self, env: &Envelope) -> bool {
        if env.owner(self.core.stream) != Some(self.core.stream) {
            return true; // another stream's: never a copy of this one's, nor taken for its block
        }
        let mut playback = self.core.playback();
        let (block, reference) = &playback.tapped;
        if let Some(b) = env.block() {
            if block.is_some_and(|last| b <= last) {
                return false;
            }
            playback.tapped = (Some(b), None);
        } else if env.reference().is_some() {
            if reference.as_deref() == Some(env.raw()) {
                return false;
            }
            playback.tapped = (*block, Some(env.raw().to_vec()));
        }
        true
    }

    /// A document for a reference a fetch waits for.
    fn deliver(self, r: &Record, path: &Path) {
        let content = read(self.core.stream, r.document(), path).unwrap_or_else(|e| {
            log::warn!(target: LOG, "{}: document not usable ({e})", path.display());
            None
        });
        self.core.wanted.deliver(r.reference(), content);
        self.core.playback().turn = true;
    }

    /// Load a document for the file, which the client never had: one that doesn't bring
    /// playback in sync (a version this client can't read, unusable, or a checksum disagrees,
    /// also in a buffered block applied after it) is as if it weren't there. Tried on a copy
    /// first. One that is used, the taps get as a fetch of the client's.
    fn try_document(
        self,
        reference: &SnapshotRef,
        r: &Record,
        path: &Path,
        conn: &ReplayCore,
    ) -> Result<Catchup, Error> {
        let received = r.received();
        let tried = read(self.core.stream, r.document(), path).and_then(|content| {
            Ok((
                self.lane.trial(reference, content.as_deref(), received)?,
                content,
            ))
        });
        let content = match tried {
            Ok((true, content)) => content,
            Ok((false, _)) => return Ok(nothing()),
            Err(Error::Stopped(e)) => {
                log::warn!(target: LOG, "{}: document for the file not used ({})", path.display(), Error::Stopped(e));
                return Ok(nothing());
            }
            Err(e) => return Err(e),
        };
        each_tap(&conn.taps, |tap| {
            tap.fetched(reference, content.as_deref(), received, self.core.stream)
        });
        Ok(self.lane.load(reference, content.as_deref(), received)?.0) // tried: usable
    }
}

/// Playback ends: fetches still waiting get none.
struct Stopping<'a>(Vec<&'a ReplayCore>);

impl Drop for Stopping<'_> {
    fn drop(&mut self) {
        for core in &self.0 {
            core.wanted.stop();
        }
    }
}

/// Every record of every lane's files, merged in the order they were received (a lane's own in
/// file order: by the latest time of the lane so far; at equal times, the first lane's first),
/// each through its lane's client rules, paced by that time.
fn play<'a>(players: Vec<Player<'a>>) -> BoxStream<'a, Result<AnyBlock, Error>> {
    let cores: Vec<&ReplayCore> = players.iter().map(|p| p.core).collect();
    let lanes: Vec<&dyn DynLane> = players.iter().map(|p| p.lane).collect();
    // set once this playback reads the lanes: a reader turned away stops nobody's fetches
    let playing = Arc::new(AtomicBool::new(false));
    let started = playing.clone();
    let stream = async_stream::try_stream! {
        let _reading = Reading::claim(&lanes)?;
        started.store(true, Ordering::Relaxed);
        let conn = players[0].core;
        conn.playback().connected_at = now();
        for p in &players {
            p.lane.connected(false); // a replay starts like a new connection, also when played again
            let mut playback = p.core.playback();
            playback.played = false;
            playback.damaged.clear();
            playback.tapped = (None, None);
            drop(playback);
            p.core.wanted.start();
        }
        let _stopping = Stopping(players.iter().map(|p| p.core).collect());
        let mut sources: Vec<LaneRecords<'a>> = players.iter().map(|p| LaneRecords::new(p.core)).collect();
        let mut heads: Vec<Option<Next>> = Vec::new();
        for source in &mut sources {
            heads.push(source.next().transpose()?);
        }
        // (the time of the record that first brought every lane in sync at once, when it was
        // played): the lead-in before it plays at once, what follows at the recorded pace from it
        let mut clock: Option<(f64, Instant)> = None;
        let mut i: u64 = 0;
        while let Some(lane) = earliest(&heads) {
            let Next { at, record, path, start } = heads[lane].take().expect("a record");
            pace(conn.speed, clock, at, i).await;
            if let Some(start) = start {
                start.apply(players[lane].lane, players[lane].core);
            }
            i += 1;
            if matches!(record.kind, K_TEXT | K_BINARY) {
                conn.playback().bytes_received += record.data.len() as u64;
            }
            for p in &players {
                p.core.playback().now = record.received();
            }
            let player = players[lane];
            let blocks = player.step(&record, &player.core.paths[path], conn, &lanes, lane)?;
            if clock.is_none() && lanes.iter().all(|l| l.synced()) {
                clock = Some((at, Instant::now()));
            }
            for block in blocks {
                yield block;
            }
            let turn = std::mem::take(&mut player.core.playback().turn);
            if turn {
                tokio::task::yield_now().await;
            }
            heads[lane] = sources[lane].next().transpose()?;
        }
    };
    // a playback that stops ends at once: fetches waiting for it get none
    Box::pin(stream.inspect_err(move |_| {
        if playing.load(Ordering::Relaxed) {
            for core in &cores {
                core.wanted.stop();
            }
        }
    }))
}

/// The lane whose next record comes first: the earliest time, at equal times the first lane.
fn earliest(heads: &[Option<Next>]) -> Option<usize> {
    let at = |l: usize| heads[l].as_ref().map_or(f64::INFINITY, |n| n.at);
    (0..heads.len())
        .filter(|&l| heads[l].is_some())
        .min_by(|&a, &b| at(a).total_cmp(&at(b)).then(a.cmp(&b)))
}

/// Wait until the record received at `at` is due, at `speed` times the recorded pace from
/// `clock` (the record that first brought playback in sync, played at that instant); before it
/// (not yet in sync) or at `speed` 0, at once, but let other tasks run now and then.
async fn pace(speed: f64, clock: Option<(f64, Instant)>, at: f64, i: u64) {
    if let Some((first, started)) = clock.filter(|_| speed > 0.0) {
        let due = (at - first) / speed;
        let wait = due - started.elapsed().as_secs_f64();
        if wait > 0.0 {
            // a speed near 0 makes waits longer than a Duration holds: wait for good
            tokio::time::sleep(Duration::try_from_secs_f64(wait).unwrap_or(Duration::MAX)).await;
            return;
        }
    }
    if i.is_multiple_of(64) {
        tokio::task::yield_now().await;
    }
}

impl<K: Kind> sealed::Sealed for Replay<K> {}

impl<K: Kind> Stream for Replay<K> {
    type Kind = K;
    const TRANSPORT: &'static str = "replay";

    fn blocks(&self) -> BoxStream<'_, Result<K::Block, Error>> {
        play(vec![self.player()]).map_ok(K::unwrap).boxed()
    }

    fn state(&self) -> MutexGuard<'_, K::State> {
        self.lane.state()
    }

    fn coins(&self) -> Option<Vec<String>> {
        self.lane.coins()
    }

    fn taps(&self) -> MutexGuard<'_, Taps> {
        lock(&self.core.taps)
    }

    fn fetcher(&self) -> Fetcher {
        Fetcher::replay(self.core.wanted.clone())
    }

    fn clock(&self) -> f64 {
        self.core.playback().now
    }

    fn connected_at(&self) -> f64 {
        self.core.playback().connected_at
    }

    fn reconnects(&self) -> u64 {
        0
    }

    fn bytes_received(&self) -> u64 {
        self.core.playback().bytes_received
    }
}

impl<K: Kind> Replay<K> {
    /// Whether the program named the markets (else they follow each file's header).
    pub(crate) fn coins_named(&self) -> bool {
        !self.core.recorded
    }

    fn player(&self) -> Player<'_> {
        Player {
            lane: &self.lane,
            core: &self.core,
        }
    }
}

macro_rules! combine_replay {
    ($kind:ty, $combined:literal) => {
        impl Combine for Replay<$kind> {
            type Pm = Replay<PMKind>;
            const COMBINED: &'static str = $combined;

            /// Nothing to prepare: each replay reads its own files, and playback merges them.
            fn combine(&mut self, _pm: &mut Replay<PMKind>) -> Result<(), Error> {
                Ok(())
            }

            fn play_both<'a>(
                &'a self,
                pm: &'a Replay<PMKind>,
            ) -> BoxStream<'a, Result<AnyBlock, Error>> {
                play(vec![self.player(), pm.player()])
            }
        }
    };
}

combine_replay!(L2Kind, "l2,posmap");
combine_replay!(L4Kind, "l4,posmap");

impl Replay<L2Kind> {
    /// One market's book, or none.
    pub fn book(&self, coin: &str) -> Option<Book> {
        self.lane.state().book(coin)
    }
}

impl Replay<L4Kind> {
    /// One market's book, or none.
    pub fn book(&self, coin: &str) -> Option<L4Book> {
        self.lane.state().book(coin)
    }
}

impl Replay<PMKind> {
    /// One market's positions, or none.
    pub fn market(&self, coin: &str) -> Option<MarketPositions> {
        self.lane.state().market(coin)
    }

    /// That account's positions, by market.
    pub fn account(&self, account: &Address) -> BTreeMap<String, Position> {
        self.lane.state().account(account)
    }
}

/// The first file of `paths` with a header, and its header: files without one (empty, cut
/// off) are skipped in playback too.
pub(crate) fn first_header(paths: &[PathBuf]) -> Result<(&PathBuf, Header), ArchiveError> {
    for path in paths {
        match read_archive(path) {
            Ok((head, _)) => return Ok((path, head)),
            Err(e) if e.is_no_header() => continue,
            Err(e) => return Err(e),
        }
    }
    let names: Vec<String> = paths.iter().map(|p| name(p)).collect();
    Err(ArchiveError::new(format!(
        "no archive file with a header among {}",
        names.join(", ")
    )))
}

/// The header of an archive file: its stream and markets.
pub(crate) fn read_header(path: &Path) -> Result<Header, ArchiveError> {
    read_archive(path).map(|(head, _)| head)
}

/// The replay of these files, for the stream the first one holds. `events`: L4 only.
pub fn open_replay<P: Into<PathBuf>>(
    paths: impl IntoIterator<Item = P>,
    options: ReplayOptions,
) -> Result<Source, Error> {
    let paths: Vec<PathBuf> = paths.into_iter().map(Into::into).collect();
    if paths.is_empty() {
        return Err(Error::ValueError("no archive files given".into()));
    }
    let (path, head) = first_header(&paths)?;
    let path = path.clone();
    Ok(match head.stream.as_str() {
        "l2" => Source::L2Replay(Replay::new(paths, options)?),
        "l4" => Source::L4Replay(Replay::new(paths, options)?),
        "posmap" => Source::PMReplay(Replay::new(paths, options)?),
        other => {
            return Err(
                ArchiveError::new(format!("{}: unknown stream {other:?}", path.display())).into(),
            );
        }
    })
}
