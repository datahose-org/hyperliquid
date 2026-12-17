//! One stream of the cache process: what it holds and who it serves (spec/cache.md).
//!
//! A [`Relay`] sees one live stream through a tap of its upstream connection. It keeps
//!
//! - the **window**: the last block messages, raw, as upstream sent them, in block order and
//!   without gaps (an upstream gap empties it);
//! - the **documents**: the snapshots (L4, PositionMap: keyframes) it fetched at upstream's
//!   references, each kept for at least five minutes, as upstream promises;
//! - the **programs** ([`Session`]) connected to it.
//!
//! A program that joins gets the window's messages from the newest usable document's block on,
//! then a snapshot reference pointing at the cache process itself (without a usable document:
//! the whole window, and the reference once one is usable); one that resumes with `from` gets the
//! messages after its block. After that, every upstream message goes to it as it comes.

use bytes::Bytes;
use datahose_hyperliquid::{core, Fetcher};
use datahose_hyperliquid_core::{Envelope, SnapshotRef};
use indexmap::IndexMap;
use serde_json::Value;
use std::{
    collections::{btree_map::Entry, BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};

const LOG: &str = "datahose.hyperliquid.cache";

/// The `recovered` a cache sends its programs when a delay ended with the upstream connection that
/// announced it (spec/cache.md section 6): `sent` by its own clock, `delayedS` the delay's last
/// one plus the seconds `since` the cache received it (no clock of upstream's compared with its
/// own; as Python's).
pub fn recovered_status(stream: &str, delayed: &str, since: f64, now: f64) -> Option<String> {
    let head: Value = serde_json::from_str(delayed).ok()?;
    let now_ms = (now * 1000.0) as i64;
    let lasted = head.get("delayedS")?.as_i64()? + (since.max(0.0) + 0.5) as i64;
    Some(
        serde_json::json!({"type": "stream_status", "stream": stream, "state": "recovered", "sent": now_ms, "delayedS": lasted})
            .to_string(),
    )
}

/// Measured 2026-12-04; the window's length in seconds follows from it.
pub const BLOCKS_PER_S: f64 = 14.5;
/// Block messages kept.
pub const WINDOW: usize = 2_000;
/// A document stays fetchable at least this long after its reference.
pub const DOC_KEEP: Duration = Duration::from_secs(300);
/// Messages waiting for one program; more: it can't keep up.
/// Messages waiting for one program beyond the windows it is sent at once; more: it can't keep up.
pub const QUEUE: usize = 5_000;
pub const CLOSE_TOO_SLOW: u16 = 4008;
pub const CLOSE_OVERLOADED: u16 = 1013;

/// How long `blocks` blocks are, for help texts: always what [`BLOCKS_PER_S`] says.
pub fn window_text(blocks: usize) -> String {
    let seconds = (blocks as f64 / BLOCKS_PER_S / 10.0).round() * 10.0;
    format!("about {seconds:.0} seconds at {BLOCKS_PER_S} blocks per second")
}

/// A message as a program gets it.
#[derive(Clone, Debug)]
pub struct Out {
    pub text: bool,
    pub data: Bytes,
}

impl Out {
    fn text(text: String) -> Self {
        Self {
            text: true,
            data: Bytes::from(text),
        }
    }

    fn of(env: &Envelope) -> Self {
        Self {
            text: !env.binary(),
            data: Bytes::copy_from_slice(env.raw()),
        }
    }
}

/// A snapshot (L4, PositionMap: keyframe) document of block `reference.block`, as served.
#[derive(Clone, Debug)]
pub struct Doc {
    /// Upstream's reference: the block, block time and sent time are kept.
    pub reference: SnapshotRef,
    pub body: Bytes,
    at: Instant,
}

impl Doc {
    pub fn block(&self) -> u64 {
        self.reference.block
    }
}

/// A document of the cache process's own fetch, not served until tried as a client would load
/// it, once its block is in the window.
struct Pending {
    reference: SnapshotRef,
    /// As it will be served.
    body: Bytes,
    /// As the stream's client loads it.
    content: Vec<u8>,
}

/// Where a program's connection learns to close: the code and reason.
pub type Closed = watch::Receiver<Option<(u16, String)>>;

/// A program connected to the cache process: what its streams share (one connection).
pub struct Program {
    /// The address it used (Host header): the references we send point back to it.
    pub host: String,
    /// Connected over wss://.
    pub secure: bool,
    tx: mpsc::Sender<Out>,
    close: watch::Sender<Option<(u16, String)>>,
    /// The newest block it acked.
    pub acked: Mutex<Option<u64>>,
    /// When the first block message of either of its streams was queued for it.
    pub first_block: Mutex<Option<Instant>>,
    /// When the oldest ping it hasn't answered was sent.
    pub pinged: Mutex<Option<Instant>>,
}

impl Program {
    /// A program, its outgoing queue and the receiver of its close. `windows`: the blocks of the
    /// windows it may be sent at once (joining or resuming); the queue holds them and [`QUEUE`] more.
    pub fn new(
        host: String,
        secure: bool,
        windows: usize,
    ) -> (Arc<Self>, mpsc::Receiver<Out>, Closed) {
        let (tx, rx) = mpsc::channel(QUEUE + windows);
        let (close, closed) = watch::channel(None);
        let program = Self {
            host,
            secure,
            tx,
            close,
            acked: Mutex::new(None),
            first_block: Mutex::new(None),
            pinged: Mutex::new(None),
        };
        (Arc::new(program), rx, closed)
    }

    /// Close its connection with this code and reason (the first close wins).
    pub fn close(&self, code: u16, reason: &str) {
        self.close.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some((code, close_reason(reason)));
            true
        });
    }

    /// Queue a message; `block`: a block message (it starts the first-ack deadline: before one,
    /// the program has no block to ack).
    fn put(&self, out: Out, block: bool) {
        if block {
            lock(&self.first_block).get_or_insert_with(Instant::now);
        }
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(out) {
            log::warn!(target: LOG, "a program can't keep up; disconnecting it");
            self.close(CLOSE_TOO_SLOW, "too slow: can't keep up with the stream");
        }
    }
}

/// One program on one stream.
pub struct Session {
    pub program: Arc<Program>,
    /// None: everything the cache process serves.
    pub coins: Option<Arc<BTreeSet<String>>>,
    /// The second stream of a connection with two: the first one's relay sends the notices.
    pub second: bool,
    /// Has been given its first messages (joined or resumed).
    ready: bool,
}

impl Session {
    pub fn new(program: Arc<Program>, coins: Option<Arc<BTreeSet<String>>>, second: bool) -> Self {
        Self {
            program,
            coins,
            second,
            ready: false,
        }
    }
}

#[derive(Default)]
struct State {
    /// (block, message as upstream sent it)
    messages: VecDeque<(u64, Envelope)>,
    /// Served: the client loaded them, or they were tried so.
    docs: BTreeMap<u64, Doc>,
    /// The cache process's own fetches, not yet tried.
    pending: BTreeMap<u64, Pending>,
    /// Raw, by id.
    notices: IndexMap<String, String>,
    /// Raw: the newest stream status of this upstream connection while it says delayed.
    status: Option<String>,
    /// When the cache received `status`.
    status_at: Option<Instant>,
    /// Raw, and when received: a delay the old upstream connection left on, over once blocks come again.
    ended: Option<(String, Option<Instant>)>,
    sessions: HashMap<u64, Session>,
    /// Why upstream ended for good.
    stopped: Option<String>,
    /// Documents whose reference has gone to the programs connected.
    announced: BTreeSet<u64>,
    fetching: BTreeSet<u64>,
}

/// One live stream served to any number of programs.
pub struct Relay {
    /// `l2`, `l4` or `posmap`.
    pub name: &'static str,
    /// The markets it serves; none: every market.
    pub coins: Option<Vec<String>>,
    served: Option<Arc<BTreeSet<String>>>,
    window: usize,
    keep_docs: Duration,
    fetcher: Fetcher,
    state: Mutex<State>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl Relay {
    pub fn new(
        name: &'static str,
        coins: Option<Vec<String>>,
        window: usize,
        fetcher: Fetcher,
    ) -> Arc<Self> {
        Self::with_keep(name, coins, window, DOC_KEEP, fetcher)
    }

    pub fn with_keep(
        name: &'static str,
        coins: Option<Vec<String>>,
        window: usize,
        keep_docs: Duration,
        fetcher: Fetcher,
    ) -> Arc<Self> {
        assert!(window > 0, "a window of at least one block");
        let served = coins
            .as_ref()
            .map(|c| Arc::new(c.iter().cloned().collect()));
        Arc::new(Self {
            name,
            coins,
            served,
            window,
            keep_docs,
            fetcher,
            state: Mutex::new(State::default()),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    // -- the tap: what upstream sends

    /// A new upstream connection: the window goes on if upstream resumed, else there is a gap. A
    /// delay announced on the old connection is over unless the new one announces it again.
    pub fn connected(&self) {
        let mut state = self.state();
        if let Some(status) = state.status.take() {
            state.ended = Some((status, state.status_at));
        }
    }

    /// A message of the upstream connection; `carrier`: the stream the connection is of.
    pub fn message(self: &Arc<Self>, env: &Envelope, carrier: &str) {
        if env.owner(carrier).is_some_and(|owner| owner != self.name) {
            return; // another stream's: it serves only its own stream's blocks and documents
        }
        if let Some(block) = env.block() {
            self.block(block, env);
        } else if let Some(reference) = env.reference() {
            self.reference(reference);
        } else if let (false, Some(head)) = (env.binary(), env.head()) {
            self.notice(env, head);
        }
    }

    /// The client's own fetch, which it could use (a tap is told so).
    pub fn fetched(self: &Arc<Self>, reference: &SnapshotRef, content: &[u8]) {
        if !self.state().docs.contains_key(&reference.block) {
            self.ingest(reference.clone(), content.to_vec(), true);
        }
    }

    // -- upstream → window → programs

    fn block(self: &Arc<Self>, block: u64, env: &Envelope) {
        let mut state = self.state();
        if let Some((delayed, at)) = state.ended.take() {
            // blocks again after the old connection's delay: the programs connected learn it
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0.0, |d| d.as_secs_f64());
            let since = at.map_or(0.0, |at| at.elapsed().as_secs_f64());
            if let Some(recovered) = recovered_status(self.name, &delayed, since, now) {
                for s in state.sessions.values().filter(|s| s.ready) {
                    s.program.put(Out::text(recovered.clone()), false);
                }
            }
        }
        if let Some(&(last, _)) = state.messages.back() {
            if block <= last {
                return; // a repeat
            }
            if block != last + 1 {
                log::warn!(target: LOG, "gap upstream: block {block} after {last}; the window starts again");
                state.messages.clear();
            }
        }
        while state.messages.len() >= self.window {
            state.messages.pop_front();
        }
        state.messages.push_back((block, env.clone()));
        let mut cuts = Vec::new();
        for s in state.sessions.values().filter(|s| s.ready) {
            s.program.put(self.cut(s, env, &mut cuts), true);
        }
        self.announce(&mut state); // a document may only now have its block in the window
    }

    /// Upstream announced a snapshot: fetch it now (the stream itself only does while waiting).
    fn reference(self: &Arc<Self>, reference: SnapshotRef) {
        let block = reference.block;
        {
            let mut state = self.state();
            if state.docs.contains_key(&block)
                || state.pending.contains_key(&block)
                || !state.fetching.insert(block)
            {
                return;
            }
        }
        let relay = self.clone();
        tokio::spawn(async move {
            let content = relay.fetcher.fetch(&reference).await;
            relay.state().fetching.remove(&block);
            match content {
                Ok(Some(content)) => relay.ingest(reference, content, false),
                Ok(None) => {} // logged by the fetcher
                Err(e) => {
                    log::warn!(target: LOG, "the {} document of block {block} can't be had: {e}", relay.name)
                }
            }
        });
    }

    fn valid(&self, reference: &SnapshotRef, content: &[u8]) -> bool {
        if self.state().docs.contains_key(&reference.block) {
            return false;
        }
        if self.name == "l2" {
            return true; // clients read the block of an L2 snapshot
        }
        let stream = if self.name == "l4" {
            core::StreamName::L4
        } else {
            core::StreamName::PositionMap
        };
        match core::keyframe_index(stream, content) {
            Err(e) => {
                log::error!(target: LOG, "the {} document of block {} can't be read: {e}; not keeping it", self.name, reference.block);
                false
            }
            Ok(index) if index.block != reference.block => {
                log::error!(target: LOG, "the {} document of block {} says block {}: not keeping it", self.name, reference.block, index.block);
                false
            }
            Ok(_) => true,
        }
    }

    /// The document as served: as fetched, of the markets this cache process serves only.
    fn body(&self, content: &[u8]) -> Result<Vec<u8>, String> {
        datahose_hyperliquid::document(self.name, content).map_err(|e| e.to_string())
    }

    /// Keep a fetched document (the cutting of a big snapshot is done off the event loop):
    /// `tried`, the client loaded it, served; else pending until tried ([`Self::try_pending`]).
    fn ingest(self: &Arc<Self>, reference: SnapshotRef, content: Vec<u8>, tried: bool) {
        let relay = self.clone();
        tokio::task::spawn_blocking(move || {
            if !relay.valid(&reference, &content) {
                return;
            }
            let body = match relay.body(&content) {
                Ok(body) => Bytes::from(body),
                Err(e) => {
                    log::error!(target: LOG, "the {} document of block {} can't be read: {e}; not keeping it", relay.name, reference.block);
                    return;
                }
            };
            let mut state = relay.state();
            if state.docs.contains_key(&reference.block) {
                return; // served already
            }
            if tried {
                // the client loaded it: served, in place of a candidate of the cache's own fetch
                relay.keep(&mut state, reference, body);
                relay.announce(&mut state);
            } else if let Entry::Vacant(slot) = state.pending.entry(reference.block) {
                slot.insert(Pending {
                    reference,
                    body,
                    content,
                });
                relay.announce(&mut state); // tried now if its block is in the window already
            }
        });
    }

    /// Serve a document from now on (a candidate of the same block pending goes); the oldest go
    /// after the keep time, the newest stays.
    fn keep(&self, state: &mut State, reference: SnapshotRef, body: Bytes) {
        let block = reference.block;
        let size = body.len();
        state.pending.remove(&block);
        let doc = Doc {
            reference,
            body,
            at: Instant::now(),
        };
        state.docs.insert(block, doc);
        let newest = *state.docs.keys().next_back().expect("one just added");
        state
            .docs
            .retain(|&b, d| b == newest || d.at.elapsed() <= self.keep_docs);
        let docs = &state.docs;
        state.announced.retain(|b| docs.contains_key(b));
        log::info!(target: LOG, "{} document for block {block}: {:.1} MB", self.name, size as f64 / 1e6);
    }

    /// Send every document that has become usable, and wasn't yet, to the programs connected
    /// (for those waiting: joined without one, or after a gap). A document is usable when its
    /// block is in the window, which can come after the document has been fetched.
    fn announce(&self, state: &mut State) {
        self.try_pending(state);
        let fresh: Vec<Doc> = state
            .docs
            .values()
            .filter(|d| !state.announced.contains(&d.block()) && usable_on(&state.messages, d))
            .cloned()
            .collect();
        for doc in fresh {
            state.announced.insert(doc.block());
            for s in state.sessions.values().filter(|s| s.ready) {
                s.program.put(self.reference_message(&doc, s), false);
            }
        }
    }

    fn notice(&self, env: &Envelope, head: &serde_json::Map<String, Value>) {
        let raw = String::from_utf8_lossy(env.raw()).into_owned();
        let mut state = self.state();
        match head.get("type").and_then(Value::as_str) {
            // passed on every time (the server rate-limits them), newcomers get a delay still on;
            // a status that names another stream of the connection is that stream's relay's
            Some("stream_status") => {
                let (Some(stream), Some(status)) = (
                    head.get("stream").and_then(Value::as_str),
                    head.get("state").and_then(Value::as_str),
                ) else {
                    return;
                };
                let well_formed = ["delayed", "recovered"].contains(&status)
                    && head.get("delayedS").is_some_and(Value::is_u64)
                    && head.get("sent").is_some_and(is_int);
                if !well_formed || stream != self.name {
                    return; // a broken status is dropped; another stream's is that relay's
                }
                state.status = (status == "delayed").then(|| raw.clone());
                state.status_at = Some(Instant::now());
                state.ended = None; // the new connection says for itself
                for s in state.sessions.values().filter(|s| s.ready) {
                    s.program.put(Out::text(raw.clone()), false);
                }
            }
            Some("notice") => {
                let Some(id) = head
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                else {
                    return;
                };
                let well_formed = head.get("level").is_some_and(Value::is_string)
                    && head.get("text").is_some_and(Value::is_string)
                    && head.get("sent").is_some_and(is_int);
                if !well_formed {
                    return; // a broken notice is dropped, as a client drops it
                }
                let fresh = state.notices.insert(id.to_owned(), raw.clone()).is_none();
                if fresh {
                    for s in state.sessions.values().filter(|s| s.ready && !s.second) {
                        s.program.put(Out::text(raw.clone()), false);
                    }
                }
            }
            _ => {}
        }
    }

    /// What a program that joins or resumes gets before the messages: every notice (on a
    /// connection with two streams, the first one's relay sends them), and a delay still on.
    fn held(state: &State, s: &Session) -> Vec<String> {
        let notices = state.notices.values().filter(|_| !s.second).cloned();
        notices.chain(state.status.clone()).collect()
    }

    // -- programs

    /// A program connected: resume after block `resume`, or join from a document. `id`: the
    /// program's, unique among those connected.
    pub fn attach(&self, id: u64, mut s: Session, resume: Option<u64>) {
        let mut state = self.state();
        if let Some(why) = &state.stopped {
            s.program.close(CLOSE_OVERLOADED, why);
        } else if let Some(resume) = resume.filter(|&b| resumable(&state.messages, b)) {
            for text in Self::held(&state, &s) {
                s.program.put(Out::text(text), false);
            }
            for (block, env) in &state.messages {
                if *block > resume {
                    s.program.put(self.cut(&s, env, &mut Vec::new()), true);
                }
            }
            s.ready = true;
        } else {
            self.join(&mut state, &mut s);
        }
        state.sessions.insert(id, s);
    }

    pub fn detach(&self, id: u64) {
        self.state().sessions.remove(&id);
    }

    /// The newest block in the window.
    /// The block messages it keeps.
    pub fn window(&self) -> usize {
        self.window
    }

    pub fn newest(&self) -> Option<u64> {
        self.state().messages.back().map(|(b, _)| *b)
    }

    /// Why upstream ended for good, if it did.
    pub fn stopped(&self) -> Option<String> {
        self.state().stopped.clone()
    }

    /// Try each pending document, as a client would load it with the window from its block on
    /// buffered: one it can use is served (from then on, kept as any other), one it can't is
    /// dropped, one that can't be tried yet (no readable block from its own on) waits. One the
    /// window has passed can never be used: dropped.
    fn try_pending(&self, state: &mut State) {
        let blocks: Vec<u64> = state.pending.keys().copied().collect();
        for block in blocks {
            if state
                .messages
                .front()
                .is_some_and(|(first, _)| *first > block + 1)
            {
                state.pending.remove(&block);
                log::info!(target: LOG, "the {} document of block {block} is older than the window: not kept", self.name);
                continue;
            }
            let after: Vec<Envelope> = state
                .messages
                .iter()
                .filter(|(b, _)| *b >= block)
                .map(|(_, env)| env.clone())
                .collect();
            let p = &state.pending[&block];
            let tried = datahose_hyperliquid::usable(
                self.name,
                self.coins.as_deref(),
                &p.reference,
                &p.content,
                &after,
            );
            match tried {
                None => {}
                Some(true) => {
                    let p = state.pending.remove(&block).expect("pending");
                    self.keep(state, p.reference, p.body); // announced by the caller
                }
                Some(false) => {
                    state.pending.remove(&block);
                    log::error!(target: LOG, "the {} document of block {block} isn't usable for a client; not keeping it", self.name);
                }
            }
        }
    }

    /// Give `s` the window from the newest usable document's block on, then a reference to that
    /// document. Without one, the whole window: the program buffers it and waits, kept alive by
    /// the stream, until [`Self::announce`] sends it the first usable document.
    fn join(&self, state: &mut State, s: &mut Session) {
        self.try_pending(state);
        let doc = state
            .docs
            .values()
            .rev()
            .find(|d| usable_on(&state.messages, d))
            .cloned();
        for text in Self::held(state, s) {
            s.program.put(Out::text(text), false);
        }
        for (block, env) in &state.messages {
            if doc.as_ref().is_none_or(|d| *block >= d.block()) {
                s.program.put(self.cut(s, env, &mut Vec::new()), true);
            }
        }
        s.ready = true;
        let Some(doc) = doc else {
            log::info!(target: LOG, "a program joined the {} stream, waiting for a document", self.name);
            return;
        };
        s.program.put(self.reference_message(&doc, s), false);
        state.announced.insert(doc.block());
        log::info!(target: LOG, "a program joined the {} stream at block {}", self.name, doc.block());
    }

    fn reference_message(&self, doc: &Doc, s: &Session) -> Out {
        let scheme = if s.program.secure { "https" } else { "http" };
        let r = &doc.reference;
        let url = format!(
            "{scheme}://{}/documents/{}/{}",
            s.program.host,
            self.name,
            doc.block()
        );
        let reference = serde_json::json!({"type": "snapshot_ref", "stream": self.name, "block": r.block,
            "time": r.time, "sent": r.sent, "url": url});
        Out::text(reference.to_string())
    }

    /// `env` as `s` should get it: L2 messages and PositionMap frames with only its markets, or
    /// without its own choice those the cache process serves (`cuts`: the cuts of this one
    /// message made so far, by set of markets, so programs with the same set share one); L4
    /// frames as they are (their markets are the cache process's, spec/cache.md).
    fn cut(
        &self,
        s: &Session,
        env: &Envelope,
        cuts: &mut Vec<(Arc<BTreeSet<String>>, Out)>,
    ) -> Out {
        let Some(coins) = s.coins.as_ref().or(self.served.as_ref()) else {
            return Out::of(env);
        };
        if let Some((_, out)) = cuts.iter().find(|(c, _)| c == coins) {
            return out.clone();
        }
        let out = cut_message(self.name, env, coins);
        cuts.push((coins.clone(), out.clone()));
        out
    }

    // -- upstream gone

    /// Upstream is gone for good: tell the programs, and turn new ones away the same way.
    pub fn stop(&self, why: &str) {
        let why = format!("the {} stream has ended upstream: {why}", self.name);
        log::error!(target: LOG, "{why}");
        let mut state = self.state();
        for s in state.sessions.values() {
            s.program.close(CLOSE_OVERLOADED, &why);
        }
        state.stopped = Some(why);
    }

    // -- documents

    /// Serve `body` as the document of `reference`, taken as usable (for tests: no fetch, no trial).
    #[doc(hidden)]
    pub fn add_document(&self, reference: SnapshotRef, body: Vec<u8>) {
        if self.valid(&reference, &body) {
            let mut state = self.state();
            self.keep(&mut state, reference, Bytes::from(body));
            self.announce(&mut state);
        }
    }

    pub fn document(&self, block: u64) -> Option<Doc> {
        self.state().docs.get(&block).cloned()
    }
}

/// The window continues a program at `block`: it starts at or before the next block. One that
/// ends before `block` gives it nothing old; it ignores the stream up to `block`.
fn resumable(messages: &VecDeque<(u64, Envelope)>, block: u64) -> bool {
    messages
        .front()
        .is_some_and(|(first, _)| *first <= block + 1)
}

/// A client that buffers the window can use a reference to `doc`: its buffer starts at or before
/// the block after the document's, and isn't empty (spec/l2.md section 5, rule 2).
fn usable_on(messages: &VecDeque<(u64, Envelope)>, doc: &Doc) -> bool {
    match (messages.front(), messages.back()) {
        (Some((first, _)), Some((last, _))) => *first <= doc.block() + 1 && *last >= doc.block(),
        _ => false,
    }
}

/// A block message as a program that asked for `coins` gets it (spec/cache.md section 5). One
/// that can't be read is passed on as upstream sent it: the program sees it so too, and resyncs.
pub fn cut_message(stream: &str, env: &Envelope, coins: &BTreeSet<String>) -> Out {
    let keep = |name: &str| coins.contains(name);
    match (stream, env.binary()) {
        ("l2", true) => match core::l2::cut_frame(env.raw(), keep) {
            Ok(std::borrow::Cow::Owned(cut)) => Out {
                text: false,
                data: Bytes::from(cut),
            },
            _ => Out::of(env),
        },
        ("posmap", true) => match core::posmap::cut_frame(env.raw(), keep) {
            Ok(std::borrow::Cow::Owned(cut)) => Out {
                text: false,
                data: Bytes::from(cut),
            },
            _ => Out::of(env),
        },
        _ => Out::of(env),
    }
}

/// A close reason: [`printable`], at most 123 bytes as WebSocket allows (cut at a character).
pub fn close_reason(reason: &str) -> String {
    let reason = printable(reason, 120);
    if reason.len() <= 123 {
        return reason;
    }
    let mut cut = String::new();
    for c in reason.chars() {
        if cut.len() + c.len_utf8() > 120 {
            break;
        }
        cut.push(c);
    }
    cut + "..."
}

/// An integer in JSON (not a float, not a bool).
fn is_int(v: &Value) -> bool {
    v.is_i64() || v.is_u64()
}

/// Text made safe for a close reason or a log: control characters become spaces, cut at `limit`
/// characters (a cut text ends in `...`).
pub fn printable(text: &str, limit: usize) -> String {
    let cut = text.chars().count() > limit;
    let keep = if cut { limit.saturating_sub(3) } else { limit };
    let mut out: String = text
        .chars()
        .take(keep)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if cut {
        out.push_str("...");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_program_holds_its_windows_and_a_queue_more() {
        // the windows are sent at once, before the program can read (a long resume, say)
        let (program, _queue, closed) = Program::new("127.0.0.1".into(), false, 1000);
        for _ in 0..QUEUE + 1000 {
            program.put(Out::text("x".into()), true);
        }
        assert!(closed.borrow().is_none());
        program.put(Out::text("x".into()), true);
        assert_eq!(closed.borrow().as_ref().map(|c| c.0), Some(CLOSE_TOO_SLOW));
    }

    #[test]
    fn window_text_rounds_to_ten_seconds() {
        assert_eq!(
            window_text(2000),
            "about 140 seconds at 14.5 blocks per second"
        );
    }

    #[test]
    fn printable_cuts_on_characters() {
        assert_eq!(printable("a\nb", 10), "a b");
        assert_eq!(printable("abcdefgh", 6), "abc...");
        let long = close_reason(&"é".repeat(200));
        assert!(long.len() <= 123 && long.ends_with("..."), "{long}");
    }
}
