//! The client rules in spec/l2.md section 5, shared by the three streams.

use crate::{
    l2::{self, Block, Book, BookData, UpdateMessage},
    l4::{self, Decoder, L4Block, L4Book},
    posmap::{self, MarketData, MarketPositions, PMBlock, Position},
    wire::{self, Envelope, Error, Header, Message, Object, Result, Store},
    Address, SIDE_ASK, SIDE_BID,
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};

pub const MAX_BUFFER: usize = 10_000;
const LOG: &str = "datahose.hyperliquid.core";
const NOTICE_LOG: &str = "datahose.hyperliquid.notice";
const STATUS_LOG: &str = "datahose.hyperliquid.status";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamName {
    L2,
    L4,
    PositionMap,
}

impl StreamName {
    pub fn name(self) -> &'static str {
        match self {
            Self::L2 => "l2",
            Self::L4 => "l4",
            Self::PositionMap => "posmap",
        }
    }
    fn version(self) -> i64 {
        match self {
            Self::L2 => l2::VERSION,
            Self::L4 => l4::VERSION,
            Self::PositionMap => posmap::VERSION,
        }
    }
    fn lost(self) -> &'static str {
        match self {
            Self::L2 => "trades",
            Self::L4 => "order statuses and trades",
            Self::PositionMap => "single position changes",
        }
    }
    fn snapshot(self) -> &'static str {
        if self == Self::L2 {
            "snapshot"
        } else {
            "keyframe"
        }
    }
}

#[derive(Clone, Debug)]
pub struct StateOptions {
    pub coins: Option<BTreeSet<String>>,
    pub max_buffer: usize,
    /// L4: false leaves `L4Block::diffs` and `statuses` empty (the books and `changed` stay the
    /// same), for a program that reads only the books.
    pub events: bool,
}

impl Default for StateOptions {
    fn default() -> Self {
        Self {
            coins: None,
            max_buffer: MAX_BUFFER,
            events: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub block: u64,
    pub time: String,
    pub sent: i64,
    pub url: String,
}

impl SnapshotRef {
    pub(crate) fn read(head: &Object) -> Result<Self> {
        let Header { block, time, sent } = wire::header(head)?;
        let url = head
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| wire::decode("url must be a string"))?;
        Ok(Self {
            block,
            time,
            sent,
            url: url.into(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Switch {
    pub stream: String,
    pub v: i64,
    pub at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Notice {
    pub id: String,
    pub level: NoticeLevel,
    pub text: String,
    pub sent: i64,
    pub switch: Option<Switch>,
}

impl Notice {
    fn read(head: &Object) -> Option<Self> {
        let id = head.get("id")?.as_str()?;
        if id.is_empty() {
            return None;
        }
        let level = match head.get("level")?.as_str()? {
            "info" => NoticeLevel::Info,
            "error" => NoticeLevel::Error,
            _ => NoticeLevel::Warning,
        };
        let switch = head.get("switch").and_then(|sw| {
            Some(Switch {
                stream: sw.get("stream")?.as_str()?.into(),
                v: sw.get("v")?.as_i64()?,
                at: sw.get("at")?.as_i64()?,
            })
        });
        Some(Self {
            id: id.into(),
            level,
            text: head.get("text")?.as_str()?.into(),
            sent: head.get("sent")?.as_i64()?,
            switch,
        })
    }
}

/// How much a notice matters; a level the client doesn't know is read as a warning.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum NoticeLevel {
    Info,
    Warning,
    Error,
}

impl NoticeLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }
}

/// Whether the stream is late upstream of Datahose, or flowing again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum StatusState {
    Delayed,
    Recovered,
}

impl StatusState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Delayed => "delayed",
            Self::Recovered => "recovered",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StreamStatus {
    pub state: StatusState,
    pub delayed_s: u64,
    pub sent: i64,
    pub stream: String,
}

impl StreamStatus {
    fn read(head: &Object) -> Option<Self> {
        let state = match head.get("state")?.as_str()? {
            "delayed" => StatusState::Delayed,
            "recovered" => StatusState::Recovered,
            _ => return None,
        };
        Some(Self {
            state,
            delayed_s: head.get("delayedS")?.as_u64()?,
            sent: head.get("sent")?.as_i64()?,
            stream: head.get("stream")?.as_str()?.into(),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Counters {
    pub gaps: u64,
    pub snapshots: u64,
    pub failed_snapshots: u64,
    pub errors: u64,
    pub mismatches: u64,
    pub unknown: u64,
    pub missed: u64,
    pub last_missed: Option<(u64, u64)>,
}

#[derive(Debug)]
pub enum Feed<B> {
    Block(B),
    SnapshotRef(SnapshotRef),
    Notice(Notice),
}

#[derive(Debug)]
enum Applied {
    L2(Block),
    L4(L4Block),
    PM(PMBlock),
}

#[derive(Clone, Debug)]
enum Payload {
    L2(UpdateMessage),
    Frame(Header, Envelope),
}
impl Payload {
    fn block(&self) -> u64 {
        match self {
            Self::L2(message) => message.block,
            Self::Frame(header, _) => header.block,
        }
    }
}
type Buffered = (Payload, f64);

#[derive(Debug)]
enum Books {
    L2(Store<BookData>),
    L4(Decoder),
    PM(Store<MarketData>),
}

impl Books {
    /// Marks the books stale (a resync) under their lock, for readers of a guard.
    fn set_stale(&self) {
        match self {
            Self::L2(store) => store.write().unwrap().synced = false,
            Self::L4(decoder) => decoder.markets.write().unwrap().synced = false,
            Self::PM(store) => store.write().unwrap().synced = false,
        }
    }
}

impl Clone for Books {
    fn clone(&self) -> Self {
        match self {
            Self::L2(books) => Self::L2(Store::new(books.read().unwrap().clone().into())),
            Self::L4(decoder) => Self::L4(decoder.clone()),
            Self::PM(books) => Self::PM(Store::new(books.read().unwrap().clone().into())),
        }
    }
}

enum SnapshotContent<'a> {
    Document(&'a [u8]),
    Parts(wire::KeyframeParts<'a>),
    /// Parts that couldn't be taken as given (`why`), with their version if it is an integer.
    Unreadable {
        version: Option<i64>,
        why: String,
    },
}

#[derive(Clone)]
struct Client {
    stream: StreamName,
    options: StateOptions,
    block: Option<u64>,
    received: Option<u64>,
    synced: bool,
    fetching: Option<SnapshotRef>,
    fetch_revision: u64,
    books_revision: u64,
    kept: Option<SnapshotRef>,
    usable: BTreeMap<u64, SnapshotRef>,
    buffer: VecDeque<Buffered>,
    notices: IndexMap<String, Notice>,
    status: Option<StreamStatus>,
    status_revision: u64,
    counters: Counters,
    lost_after: Option<u64>,
    generation: u64,
    diagnostics: Vec<(&'static str, log::Level, String)>,
    log_controls: bool,
    books: Books,
}

impl Client {
    fn new(stream: StreamName, options: StateOptions) -> Self {
        let books = match stream {
            StreamName::L2 => Books::L2(Store::default()),
            StreamName::L4 => Books::L4(Decoder::default()),
            StreamName::PositionMap => Books::PM(Store::default()),
        };
        Self {
            stream,
            options,
            block: None,
            received: None,
            synced: false,
            fetching: None,
            fetch_revision: 0,
            books_revision: 0,
            kept: None,
            usable: BTreeMap::new(),
            buffer: VecDeque::new(),
            notices: IndexMap::new(),
            status: None,
            status_revision: 0,
            counters: Counters::default(),
            lost_after: None,
            generation: 0,
            diagnostics: Vec::new(),
            log_controls: true,
            books,
        }
    }

    fn connected(&mut self, resume: bool) {
        self.status = None;
        if !resume || !self.synced {
            self.resync();
        }
    }

    fn resync(&mut self) {
        if self.synced && self.lost_after.is_none() {
            self.lost_after = self.block;
        }
        self.synced = false;
        self.books.set_stale();
        self.set_fetching(None);
        self.kept = None;
        self.usable.clear();
        self.buffer.clear();
        self.generation = self.generation.wrapping_add(1);
    }

    fn unreadable(&mut self, error: Error) {
        self.counters.errors += 1;
        self.diagnostics.push((
            LOG,
            log::Level::Error,
            format!("unreadable message ({error}), resyncing"),
        ));
        self.resync();
    }

    fn report_mismatch(&mut self, error: &str) {
        self.counters.mismatches += 1;
        self.diagnostics.push((LOG, log::Level::Error, format!(
            "CHECKSUM MISMATCH {error} (datahose-hyperliquid {}); resyncing. Please report this line.",
            env!("CARGO_PKG_VERSION"))));
    }

    fn feed(&mut self, env: &Envelope, received: f64) -> Result<Option<Feed<Applied>>> {
        match self.receive(env, received) {
            Err(error @ Error::Stopped(_)) => Err(error),
            Err(error) => {
                self.unreadable(error);
                Ok(None)
            }
            ok => ok,
        }
    }

    fn receive(&mut self, env: &Envelope, received: f64) -> Result<Option<Feed<Applied>>> {
        if env.binary() && env.kind().is_some_and(|kind| kind != self.stream.name()) {
            return Ok(self.unknown());
        }
        let head = env.head().ok_or_else(|| wire::decode(env.error()))?;
        if env.binary() {
            if self.stream == StreamName::L2 {
                let coins = &self.options.coins;
                let msg = l2::parse_frame(env, |name| wanted(coins, name))?;
                return Ok(self.message(Payload::L2(msg), received));
            }
            let head = wire::frame_header(env, self.stream.name(), self.stream.version())?;
            return Ok(self.message(Payload::Frame(head, env.clone()), received));
        }

        let kind = env
            .kind()
            .ok_or_else(|| wire::protocol("type must be a string"))?;
        match kind {
            "notice" => {
                if let Some(notice) = Notice::read(head) {
                    if !self.notices.contains_key(&notice.id) {
                        if self.log_controls {
                            let (level, text) = notice_line(&notice);
                            self.diagnostics.push((NOTICE_LOG, level, text));
                        }
                        self.notices.insert(notice.id.clone(), notice.clone());
                        return Ok(Some(Feed::Notice(notice)));
                    }
                }
                Ok(None)
            }
            "stream_status" => {
                if let Some(status) = StreamStatus::read(head) {
                    if status.stream != self.stream.name() {
                        return Ok(self.unknown());
                    }
                    if self.log_controls {
                        let (level, text) = status_line(&status);
                        self.diagnostics.push((STATUS_LOG, level, text));
                    }
                    self.status = Some(status);
                    self.status_revision = self.status_revision.wrapping_add(1);
                }
                Ok(None)
            }
            "snapshot_ref" => {
                // Its stream first: another stream's reference is ignored. It carries no `v`: the
                // document says its own.
                let stream = head
                    .get("stream")
                    .and_then(Value::as_str)
                    .ok_or_else(|| wire::protocol("stream must be a string"))?;
                if stream != self.stream.name() {
                    return Ok(self.unknown());
                }
                let reference = SnapshotRef::read(head).map_err(l2::as_protocol)?;
                Ok(self.offer(reference).map(Feed::SnapshotRef))
            }
            _ => Ok(self.unknown()),
        }
    }

    fn unknown(&mut self) -> Option<Feed<Applied>> {
        self.counters.unknown += 1;
        None
    }

    fn reaches(&self, block: u64) -> bool {
        self.buffer
            .front()
            .is_some_and(|(first, _)| first.block() <= block.saturating_add(1))
    }

    fn offer(&mut self, reference: SnapshotRef) -> Option<SnapshotRef> {
        if self.synced || !self.reaches(reference.block) {
            return None;
        }
        let first = self.buffer.front()?.0.block();
        self.usable
            .retain(|&block, _| block.saturating_add(1) >= first);
        self.usable.insert(reference.block, reference.clone());
        if self.fetching.is_some() {
            self.kept = Some(reference);
            return None;
        }
        self.set_fetching(Some(reference.clone()));
        Some(reference)
    }

    fn take(&mut self, block: u64) -> Option<SnapshotRef> {
        if self.synced || !self.reaches(block) {
            return None;
        }
        let reference = self.usable.get(&block)?.clone();
        if self.fetching.as_ref() != Some(&reference) {
            self.set_fetching(Some(reference));
        }
        self.fetching.clone()
    }

    fn instead(&mut self, block: u64) {
        self.usable.remove(&block);
        let next = self.kept.take().filter(|r| self.reaches(r.block));
        self.set_fetching(next);
    }

    fn set_fetching(&mut self, fetching: Option<SnapshotRef>) {
        self.fetching = fetching;
        self.fetch_revision = self.fetch_revision.wrapping_add(1);
    }

    fn failed(&mut self, reference: &SnapshotRef, error: Option<Error>) {
        self.counters.failed_snapshots += 1;
        self.instead(reference.block);
        let next = self.fetching.as_ref().map_or_else(
            || "waiting for the next one".into(),
            |r| format!("fetching the one of block {}", r.block),
        );
        let snapshot = self.stream.snapshot();
        if let Some(error) = error {
            self.diagnostics.push((
                LOG,
                log::Level::Error,
                format!(
                    "unusable {snapshot} {} ({error}), {next}",
                    shown_reference(&reference.url)
                ),
            ));
        } else {
            self.diagnostics.push((
                LOG,
                log::Level::Info,
                format!(
                    "no {snapshot} from {}, {next}",
                    shown_reference(&reference.url)
                ),
            ));
        }
    }

    fn message(&mut self, payload: Payload, received: f64) -> Option<Feed<Applied>> {
        let block = payload.block();
        self.received = Some(self.received.map_or(block, |previous| block.max(previous)));
        self.next(payload, received).map(Feed::Block)
    }

    fn buffer(&mut self, payload: Payload, received: f64) {
        if self.options.max_buffer == 0 {
            return;
        }
        if self.buffer.len() == self.options.max_buffer {
            self.buffer.pop_front();
        }
        self.buffer.push_back((payload, received));
    }

    fn next(&mut self, payload: Payload, received: f64) -> Option<Applied> {
        let block = payload.block();
        if !self.synced {
            if let Some((previous, _)) = self.buffer.back() {
                if block <= previous.block() {
                    return None;
                }
                if previous.block().checked_add(1) != Some(block) {
                    self.buffer.clear();
                }
            }
            self.buffer(payload, received);
            if let Some(reference) = &self.fetching {
                if !self.reaches(reference.block) {
                    self.instead(reference.block);
                }
            }
            return None;
        }
        let previous = self.block.expect("synced state has a block");
        if block <= previous {
            return None;
        }
        if previous.checked_add(1) != Some(block) {
            self.counters.gaps += 1;
            self.diagnostics.push((
                LOG,
                log::Level::Warn,
                format!("gap: block {block} after {previous}, resyncing"),
            ));
            self.resync();
            self.buffer(payload, received);
            return None;
        }
        match self.apply(payload, received) {
            Ok(applied) => {
                self.block = Some(block);
                Some(applied)
            }
            Err(Error::ChecksumMismatch(error)) => {
                self.report_mismatch(&error);
                self.resync();
                None
            }
            Err(error) => {
                self.unreadable(error);
                None
            }
        }
    }

    fn wanted(&self, coin: &str) -> bool {
        wanted(&self.options.coins, coin)
    }

    fn apply(&mut self, payload: Payload, received: f64) -> Result<Applied> {
        match (&mut self.books, payload) {
            (Books::L2(store), Payload::L2(msg)) => {
                let (block, mismatches) = {
                    let mut books = store.write().unwrap();
                    let before = books.len();
                    let block = msg.block;
                    let result = apply_l2(&mut books, &self.options.coins, msg, received);
                    if books.len() != before {
                        self.books_revision = self.books_revision.wrapping_add(1);
                    }
                    books.synced = result.1.is_empty();
                    if books.synced {
                        books.block = Some(block);
                    }
                    result
                };
                if let Some((first, rest)) = mismatches.split_first() {
                    for error in rest {
                        self.report_mismatch(error);
                    }
                    return Err(Error::ChecksumMismatch(first.clone()));
                }
                Ok(Applied::L2(block))
            }
            (Books::L4(decoder), Payload::Frame(head, data)) => {
                let before = decoder.books_revision;
                let decoded = decoder.decode_frame(head.block, data.body());
                if decoder.books_revision != before {
                    self.books_revision = self.books_revision.wrapping_add(1);
                }
                let decoded = decoded?;
                let wanted_event = |coin: Option<&str>| coin.is_none_or(|coin| self.wanted(coin));
                let mut diffs: Vec<_> = decoded
                    .diffs
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|e| wanted_event(e.coin()))
                    .collect();
                let changed = diffs
                    .iter()
                    .filter_map(|e| e.coin())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(str::to_owned)
                    .collect();
                let statuses = if self.options.events {
                    decoded
                        .statuses
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|e| wanted_event(e.coin()))
                        .collect()
                } else {
                    diffs.clear();
                    Vec::new()
                };
                let trades = decoded
                    .trades
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|(name, t)| !t.is_empty() && self.wanted(name))
                    .collect();
                Ok(Applied::L4(L4Block {
                    block: head.block,
                    time: decoded.time,
                    sent: head.sent,
                    received,
                    changed,
                    diffs,
                    statuses,
                    trades,
                    snapshot: false,
                    moved: decoded
                        .moved
                        .into_iter()
                        .filter(|(name, _, _)| self.wanted(name))
                        .collect(),
                }))
            }
            (Books::PM(store), Payload::Frame(head, data)) => {
                let sections = posmap::read_sections(data.body())?;
                let mut markets = store.write().unwrap();
                markets.synced = false; // until every section is applied
                let mut changes = IndexMap::new();
                for section in sections
                    .into_iter()
                    .filter(|s| wanted(&self.options.coins, &s.market))
                {
                    let was_present = markets.contains_key(&section.market);
                    let market = markets.entry(section.market.clone()).or_default();
                    let applied = market.apply(&section);
                    let present = !market.held.is_empty();
                    if !present {
                        markets.shift_remove(&section.market);
                    }
                    if was_present != present {
                        self.books_revision = self.books_revision.wrapping_add(1);
                    }
                    applied?;
                    let positions = section
                        .entries
                        .iter()
                        .map(|(a, s8, e)| Position::new(a, *s8, *e))
                        .collect();
                    changes.insert(section.market, positions);
                }
                markets.synced = true;
                markets.block = Some(head.block);
                Ok(Applied::PM(PMBlock {
                    block: head.block,
                    time: head.time,
                    sent: head.sent,
                    received,
                    changed: changes.keys().cloned().collect(),
                    changes,
                    snapshot: false,
                }))
            }
            _ => unreachable!("payload has the same stream as its state"),
        }
    }

    fn load(
        &mut self,
        reference: &SnapshotRef,
        content: SnapshotContent<'_>,
        received: f64,
    ) -> Result<Applied> {
        match content {
            SnapshotContent::Unreadable { version, why } => {
                // judged as a document: its version first (one this client doesn't read stops it)
                if let Some(version) = version {
                    wire::check_keyframe_version(
                        self.stream == StreamName::L2,
                        version,
                        self.stream.version(),
                    )?;
                }
                Err(match self.stream {
                    StreamName::L2 => wire::protocol(why),
                    _ => wire::decode(why),
                })
            }
            SnapshotContent::Parts(parts) => self.load_parts(reference, parts, received),
            SnapshotContent::Document(doc) => {
                let index = wire::keyframe_index(self.stream, doc)?;
                match_block(reference.block, index.block)?;
                self.load_parts(reference, index.parts(doc)?, received)
            }
        }
    }

    /// Replace the L2 books by a snapshot's.
    fn load_l2(&mut self, msg: UpdateMessage, received: f64) -> Result<Applied> {
        let Books::L2(store) = &mut self.books else {
            unreachable!("an L2 snapshot on the L2 stream")
        };
        let mut updated = IndexMap::new();
        let (mut block, mismatches) = apply_l2(&mut updated, &self.options.coins, msg, received);
        if let Some((first, rest)) = mismatches.split_first() {
            for error in rest {
                self.report_mismatch(error);
            }
            return Err(Error::ChecksumMismatch(first.clone()));
        }
        let mut books = store.write().unwrap();
        block.changed.extend(books.keys().cloned());
        if !books.keys().eq(updated.keys()) {
            self.books_revision = self.books_revision.wrapping_add(1);
        }
        books.markets = updated;
        books.synced = true;
        books.block = Some(block.block);
        Ok(Applied::L2(block))
    }

    fn load_parts(
        &mut self,
        reference: &SnapshotRef,
        parts: wire::KeyframeParts<'_>,
        received: f64,
    ) -> Result<Applied> {
        wire::check_keyframe_version(
            self.stream == StreamName::L2,
            parts.version,
            self.stream.version(),
        )?;
        match_block(reference.block, parts.block)?;
        // every part named, each market once: all of them, before any are left out as unwanted
        let mut names = std::collections::HashSet::new();
        if let Some(name) = parts
            .markets
            .iter()
            .map(|(name, _)| *name)
            .find(|name| name.is_empty() || !names.insert(*name))
        {
            let why = format!("market {name:?}: an empty name or two parts");
            return Err(match self.books {
                Books::L2(_) => wire::protocol(why),
                _ => wire::decode(why),
            });
        }
        let time = parts.time.to_owned();
        match &mut self.books {
            Books::L2(_) => {
                if parts.global.is_some() {
                    return Err(wire::protocol("an L2 snapshot has no global part"));
                }
                let mut coins = IndexMap::new();
                for (name, part) in parts.markets {
                    if !wanted(&self.options.coins, name) {
                        continue;
                    }
                    coins.insert(name.to_owned(), l2::load_part(name, part)?);
                }
                let msg = UpdateMessage {
                    block: parts.block,
                    time,
                    sent: reference.sent,
                    coins,
                    snapshot: true,
                };
                self.load_l2(msg, received)
            }
            Books::L4(decoder) => {
                let mut loaded = Decoder::from_parts(parts)?;
                let wanted =
                    |m: &String, b: &l4::Market| !b.is_empty() && wanted(&self.options.coins, m);
                let changed = {
                    let mut books = decoder.markets.write().unwrap();
                    let mut replacement = loaded.markets.write().unwrap();
                    let changed = books
                        .iter()
                        .chain(replacement.iter())
                        .filter(|(m, b)| wanted(m, b))
                        .map(|(m, _)| m.clone())
                        .collect();
                    let before = books
                        .iter()
                        .filter(|(name, market)| wanted(name, market))
                        .map(|(name, _)| name);
                    let after = replacement
                        .iter()
                        .filter(|(name, market)| wanted(name, market))
                        .map(|(name, _)| name);
                    if !before.eq(after) {
                        self.books_revision = self.books_revision.wrapping_add(1);
                    }
                    books.markets = std::mem::take(&mut replacement.markets);
                    books.synced = true;
                    books.block = Some(reference.block);
                    changed
                };
                loaded.markets = decoder.markets.clone();
                *decoder = loaded;
                Ok(Applied::L4(L4Block {
                    block: reference.block,
                    time,
                    sent: reference.sent,
                    received,
                    changed,
                    diffs: Vec::new(),
                    statuses: Vec::new(),
                    trades: IndexMap::new(),
                    snapshot: true,
                    moved: Vec::new(),
                }))
            }
            Books::PM(store) => {
                if parts.global.is_some() {
                    return Err(wire::decode("PositionMap has no global keyframe part"));
                }
                let mut loaded = IndexMap::new();
                for (name, part) in parts.markets {
                    if !wanted(&self.options.coins, name) {
                        continue;
                    }
                    loaded.insert(name.to_owned(), posmap::load_part(name, part)?);
                }
                loaded.retain(|_, market| !market.held.is_empty());
                let mut markets = store.write().unwrap();
                let changed = markets.keys().chain(loaded.keys()).cloned().collect();
                if !markets.keys().all(|name| loaded.contains_key(name))
                    || markets.len() != loaded.len()
                {
                    self.books_revision = self.books_revision.wrapping_add(1);
                }
                markets.markets = loaded;
                markets.synced = true;
                markets.block = Some(reference.block);
                Ok(Applied::PM(PMBlock {
                    block: reference.block,
                    time,
                    sent: reference.sent,
                    received,
                    changed,
                    changes: IndexMap::new(),
                    snapshot: true,
                }))
            }
        }
    }

    fn begin<B>(
        &mut self,
        reference: &SnapshotRef,
        content: Option<SnapshotContent<'_>>,
        received: f64,
        convert: fn(Applied) -> B,
    ) -> Result<PendingJoin<B>> {
        let mut pending = PendingJoin {
            first: None,
            buffered: VecDeque::new(),
            convert,
            generation: self.generation,
        };
        if self.fetching.as_ref() != Some(reference) {
            return Ok(pending);
        }
        self.set_fetching(None);
        let Some(content) = content else {
            self.failed(reference, None);
            return Ok(pending);
        };
        let block = match self.load(reference, content, received) {
            Ok(block) => block,
            Err(error @ Error::Stopped(_)) => return Err(error),
            Err(Error::ChecksumMismatch(error)) => {
                self.report_mismatch(&error);
                self.resync();
                return Ok(pending);
            }
            Err(error) => {
                self.failed(reference, Some(error));
                return Ok(pending);
            }
        };
        crate::memory::release();

        let current = reference.block;
        if let Some(lost) = self.lost_after.take().filter(|&lost| current > lost) {
            let count = current - lost;
            let first = lost + 1;
            self.counters.missed += count;
            self.counters.last_missed = Some((first, current));
            self.diagnostics.push((LOG, log::Level::Warn, format!(
                "missed blocks {first}..{current} ({count}): their changes are in the {}, their {} are lost",
                self.stream.snapshot(), self.stream.lost())));
        }
        self.block = Some(current);
        self.synced = true;
        self.kept = None;
        self.counters.snapshots += 1;
        self.generation = self.generation.wrapping_add(1);
        pending.first = Some(convert(block));
        pending.buffered = std::mem::take(&mut self.buffer);
        pending.generation = self.generation;
        Ok(pending)
    }
}

fn notice_line(notice: &Notice) -> (log::Level, String) {
    let mut level = match notice.level {
        NoticeLevel::Info => log::Level::Info,
        NoticeLevel::Error => log::Level::Error,
        NoticeLevel::Warning => log::Level::Warn,
    };
    let mut text = "notice from Datahose".to_owned();
    if let Some(switch) = &notice.switch {
        let stream_name = printable(&switch.stream);
        let reads = [StreamName::L2, StreamName::L4, StreamName::PositionMap]
            .iter()
            .any(|stream| stream.name() == switch.stream && stream.version() == switch.v);
        if reads {
            level = log::Level::Info;
            text.push_str(&format!(
                " (this version already reads {stream_name} version {})",
                switch.v
            ));
        } else {
            level = level.min(log::Level::Warn);
            let when = chrono::DateTime::from_timestamp_millis(switch.at).map_or_else(
                || switch.at.to_string(),
                |date| date.format("%Y-%m-%d %H:%M UTC").to_string(),
            );
            text.push_str(&format!(
                " (this version can't read {stream_name} version {}, sent from {when} on: update it)",
                switch.v
            ));
        }
    }
    text.push_str(": ");
    text.push_str(&printable(&notice.text));
    (level, text)
}

fn printable(raw: &str) -> String {
    let mut text = String::new();
    let cut = raw.chars().nth(1000).is_some();
    for c in raw.chars().take(if cut { 997 } else { 1000 }) {
        let hidden = (c.is_whitespace() && c != ' ')
            || c.is_control()
            || (c != '\\' && c != '\'' && c != '"' && c.escape_debug().next() == Some('\\'));
        text.push(if hidden { ' ' } else { c });
    }
    if cut {
        text.push_str("...");
    }
    text
}

fn status_line(status: &StreamStatus) -> (log::Level, String) {
    let seconds = status.delayed_s;
    if status.state == StatusState::Delayed {
        (
            log::Level::Warn,
            format!("stream delayed for {seconds} s upstream of Datahose; data will catch up"),
        )
    } else {
        (
            log::Level::Info,
            format!("stream flowing again after {seconds} s"),
        )
    }
}

fn with_diagnostics<T>(client: &Mutex<Client>, run: impl FnOnce(&mut Client) -> T) -> T {
    let (result, diagnostics) = {
        let mut client = client.lock().unwrap();
        let result = run(&mut client);
        (result, std::mem::take(&mut client.diagnostics))
    };
    // A log handler can read the state as it reports a message.
    for (target, level, message) in diagnostics {
        log::log!(target: target, level, "{message}");
    }
    result
}

fn wanted(coins: &Option<BTreeSet<String>>, name: &str) -> bool {
    coins
        .as_ref()
        .is_none_or(|coins| coins.is_empty() || coins.contains(name))
}

fn match_block(expected: u64, block: u64) -> Result<()> {
    if expected == block {
        Ok(())
    } else {
        Err(wire::decode(format!(
            "block {block}, reference said {expected}"
        )))
    }
}

fn apply_l2(
    books: &mut IndexMap<String, BookData>,
    coins: &Option<BTreeSet<String>>,
    message: UpdateMessage,
    received: f64,
) -> (Block, Vec<String>) {
    let mut changed = BTreeSet::new();
    let mut trades = IndexMap::new();
    let mut mismatches = Vec::new();
    for (name, change) in message.coins.into_iter().filter(|(n, _)| wanted(coins, n)) {
        if message.snapshot || !change.bids.is_empty() || !change.asks.is_empty() {
            let book = books.entry(name.clone()).or_default();
            book.apply(SIDE_BID, change.bids);
            book.apply(SIDE_ASK, change.asks);
            changed.insert(name.clone());
        }
        if !message.snapshot && !change.trades.is_empty() {
            trades.insert(name.clone(), change.trades);
        }
        let sum = books.get(&name).map_or(0, |book| book.checksum);
        if let Some(server) = change.checksum.filter(|&c| c != sum) {
            mismatches.push(format!(
                "{name} block {}: server {server}, ours {sum}",
                message.block
            ));
        }
    }
    let block = Block {
        block: message.block,
        time: message.time,
        sent: message.sent,
        received,
        changed,
        trades,
        snapshot: message.snapshot,
    };
    (block, mismatches)
}

/// A catch-up iterator. The associated books show the last block yielded.
pub struct Join<B> {
    client: Arc<Mutex<Client>>,
    pending: PendingJoin<B>,
}

impl<B> Iterator for Join<B> {
    type Item = B;
    fn next(&mut self) -> Option<B> {
        with_diagnostics(&self.client, |client| self.pending.next(client))
    }
}

struct PendingJoin<B> {
    first: Option<B>,
    buffered: VecDeque<Buffered>,
    convert: fn(Applied) -> B,
    generation: u64,
}

impl<B> PendingJoin<B> {
    fn next(&mut self, client: &mut Client) -> Option<B> {
        if self.generation != client.generation {
            return None;
        }
        if self.first.is_some() {
            return self.first.take();
        }
        while let Some((payload, received)) = self.buffered.pop_front() {
            let next = client.next(payload, received);
            self.generation = client.generation;
            if let Some(block) = next {
                return Some((self.convert)(block));
            }
        }
        None
    }
}

macro_rules! stream_state {
    ($state:ident, $block:ident, $kind:ident, $variant:ident, $snapshot:ident) => {
        pub struct $state(Arc<Mutex<Client>>);

        impl Default for $state {
            fn default() -> Self {
                Self::new(StateOptions::default())
            }
        }

        impl $state {
            pub fn new(options: StateOptions) -> Self {
                Self(Arc::new(Mutex::new(Client::new(
                    StreamName::$kind,
                    options,
                ))))
            }
            pub fn connected(&mut self, resume: bool) {
                self.0.lock().unwrap().connected(resume);
            }
            pub fn feed(
                &mut self,
                message: Message<'_>,
                received: f64,
            ) -> Result<Option<Feed<$block>>> {
                self.feed_envelope(&wire::envelope(message), received)
            }
            pub fn feed_envelope(
                &mut self,
                envelope: &Envelope,
                received: f64,
            ) -> Result<Option<Feed<$block>>> {
                Ok(
                    with_diagnostics(&self.0, |client| client.feed(envelope, received))?.map(
                        |value| match value {
                            Feed::Block(applied) => Feed::Block(Self::applied(applied)),
                            Feed::SnapshotRef(reference) => Feed::SnapshotRef(reference),
                            Feed::Notice(notice) => Feed::Notice(notice),
                        },
                    ),
                )
            }
            fn applied(applied: Applied) -> $block {
                match applied {
                    Applied::$variant(block) => block,
                    _ => unreachable!("matching stream"),
                }
            }
            pub fn $snapshot(
                &mut self,
                reference: &SnapshotRef,
                content: Option<&[u8]>,
                received: f64,
            ) -> Result<Vec<$block>> {
                Ok(self.join(reference, content, received)?.collect())
            }
            pub fn join(
                &mut self,
                reference: &SnapshotRef,
                content: Option<&[u8]>,
                received: f64,
            ) -> Result<Join<$block>> {
                self.join_content(reference, content.map(SnapshotContent::Document), received)
            }

            /// Join on snapshot parts a caller couldn't take as given (a binding converting
            /// another language's values, say), judged as a document would be: a reference no
            /// longer fetched first (ignored), then `version` (one this client doesn't read stops
            /// it), else a failed fetch for `why`.
            #[doc(hidden)]
            pub fn join_unreadable_parts(
                &mut self,
                reference: &SnapshotRef,
                version: Option<i64>,
                why: String,
                received: f64,
            ) -> Result<Join<$block>> {
                self.join_content(
                    reference,
                    Some(SnapshotContent::Unreadable { version, why }),
                    received,
                )
            }

            fn join_content(
                &mut self,
                reference: &SnapshotRef,
                content: Option<SnapshotContent<'_>>,
                received: f64,
            ) -> Result<Join<$block>> {
                let pending = with_diagnostics(&self.0, |client| {
                    client.begin(reference, content, received, Self::applied)
                })?;
                Ok(Join {
                    client: self.0.clone(),
                    pending,
                })
            }

            pub fn synced(&self) -> bool {
                self.0.lock().unwrap().synced
            }
            pub fn block(&self) -> Option<u64> {
                self.0.lock().unwrap().block
            }
            pub fn received(&self) -> Option<u64> {
                self.0.lock().unwrap().received
            }

            #[doc(hidden)]
            pub fn books_revision(&self) -> u64 {
                self.0.lock().unwrap().books_revision
            }
            #[doc(hidden)]
            pub fn fetch_revision(&self) -> u64 {
                self.0.lock().unwrap().fetch_revision
            }
            #[doc(hidden)]
            pub fn fork(&self) -> Self {
                Self(Arc::new(Mutex::new(self.0.lock().unwrap().clone())))
            }

            pub fn fetching(&self) -> Option<SnapshotRef> {
                self.0.lock().unwrap().fetching.clone()
            }
            pub fn buffered(&self) -> Vec<u64> {
                self.0
                    .lock()
                    .unwrap()
                    .buffer
                    .iter()
                    .map(|(message, _)| message.block())
                    .collect()
            }
            pub fn notices(&self) -> IndexMap<String, Notice> {
                self.0.lock().unwrap().notices.clone()
            }
            pub fn status(&self) -> Option<StreamStatus> {
                self.0.lock().unwrap().status.clone()
            }

            #[doc(hidden)]
            pub fn status_revision(&self) -> u64 {
                self.0.lock().unwrap().status_revision
            }

            pub fn counters(&self) -> Counters {
                self.0.lock().unwrap().counters
            }

            pub fn gaps(&self) -> u64 {
                self.counters().gaps
            }
            pub fn snapshots(&self) -> u64 {
                self.counters().snapshots
            }
            pub fn failed_snapshots(&self) -> u64 {
                self.counters().failed_snapshots
            }
            pub fn errors(&self) -> u64 {
                self.counters().errors
            }
            pub fn mismatches(&self) -> u64 {
                self.counters().mismatches
            }
            pub fn unknown(&self) -> u64 {
                self.counters().unknown
            }
            pub fn missed(&self) -> u64 {
                self.counters().missed
            }
            pub fn last_missed(&self) -> Option<(u64, u64)> {
                self.counters().last_missed
            }

            #[doc(hidden)]
            pub fn set_control_logging(&mut self, enabled: bool) {
                self.0.lock().unwrap().log_controls = enabled;
            }
            pub fn set_coins(&mut self, coins: Option<BTreeSet<String>>) {
                let mut client = self.0.lock().unwrap();
                if client.options.coins != coins {
                    client.options.coins = coins;
                    if client.stream == StreamName::L4 {
                        client.books_revision = client.books_revision.wrapping_add(1);
                    }
                }
            }
            pub fn take(&mut self, block: u64) -> Option<SnapshotRef> {
                self.0.lock().unwrap().take(block)
            }
        }
    };
}

stream_state!(StreamState, Block, L2, L2, snapshot);
stream_state!(L4StreamState, L4Block, L4, L4, keyframe);
stream_state!(PMStreamState, PMBlock, PositionMap, PM, keyframe);

impl StreamState {
    /// The parts of a snapshot document a live fetch of some markets got.
    pub fn join_keyframe_parts(
        &mut self,
        reference: &SnapshotRef,
        parts: wire::KeyframeParts<'_>,
        received: f64,
    ) -> Result<Join<Block>> {
        self.join_content(reference, Some(SnapshotContent::Parts(parts)), received)
    }

    pub fn book(&self, coin: &str) -> Option<Book> {
        let client = self.0.lock().unwrap();
        let Books::L2(store) = &client.books else {
            unreachable!()
        };
        let present = store.read().unwrap().contains_key(coin);
        present.then(|| Book {
            store: store.clone(),
            coin: coin.into(),
            owned: false,
        })
    }

    pub fn books(&self) -> IndexMap<String, Book> {
        let client = self.0.lock().unwrap();
        let Books::L2(store) = &client.books else {
            unreachable!()
        };
        let markets = store.read().unwrap();
        markets
            .keys()
            .map(|coin| {
                (
                    coin.clone(),
                    Book {
                        store: store.clone(),
                        coin: coin.clone(),
                        owned: false,
                    },
                )
            })
            .collect()
    }
}

impl L4StreamState {
    pub fn join_keyframe_parts(
        &mut self,
        reference: &SnapshotRef,
        parts: wire::KeyframeParts<'_>,
        received: f64,
    ) -> Result<Join<L4Block>> {
        self.join_content(reference, Some(SnapshotContent::Parts(parts)), received)
    }

    pub fn books(&self) -> IndexMap<String, L4Book> {
        let client = self.0.lock().unwrap();
        let Books::L4(decoder) = &client.books else {
            unreachable!()
        };
        let mut books = decoder.books();
        books.retain(|coin, _| client.wanted(coin));
        books
    }
    pub fn book(&self, coin: &str) -> Option<L4Book> {
        let client = self.0.lock().unwrap();
        let Books::L4(decoder) = &client.books else {
            unreachable!()
        };
        client.wanted(coin).then(|| decoder.book(coin)).flatten()
    }
}

impl PMStreamState {
    pub fn join_keyframe_parts(
        &mut self,
        reference: &SnapshotRef,
        parts: wire::KeyframeParts<'_>,
        received: f64,
    ) -> Result<Join<PMBlock>> {
        self.join_content(reference, Some(SnapshotContent::Parts(parts)), received)
    }

    pub fn books(&self) -> BTreeMap<String, MarketPositions> {
        let client = self.0.lock().unwrap();
        let Books::PM(store) = &client.books else {
            unreachable!()
        };
        let markets = store.read().unwrap();
        markets
            .keys()
            .map(|market| {
                (
                    market.clone(),
                    MarketPositions {
                        store: store.clone(),
                        market: market.clone(),
                    },
                )
            })
            .collect()
    }
    pub fn market(&self, name: &str) -> Option<MarketPositions> {
        let client = self.0.lock().unwrap();
        let Books::PM(store) = &client.books else {
            unreachable!()
        };
        if !store.read().unwrap().contains_key(name) {
            return None;
        }
        Some(MarketPositions {
            store: store.clone(),
            market: name.into(),
        })
    }
    /// That account's positions, by market.
    pub fn account(&self, account: &Address) -> BTreeMap<String, Position> {
        let client = self.0.lock().unwrap();
        let Books::PM(store) = &client.books else {
            unreachable!()
        };
        let markets = store.read().unwrap();
        markets
            .iter()
            .filter_map(|(name, market)| {
                let (s8, e) = *market.held.get(&account.0)?;
                Some((name.clone(), Position::new(&account.0, s8, e)))
            })
            .collect()
    }
}

/// A reference's address for a log: without its query or fragment, where a signature goes (as
/// the HTTP fetches log it; Python's `shown_reference`).
pub fn shown_reference(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or(url)
}
