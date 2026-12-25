//! The local proxy: one source in, Hyperliquid's WebSocket messages out (spec/proxy.md).
//!
//! Every block goes to every subscription that it changes (sections 3 and 6). A program that
//! can't keep up is disconnected rather than slowing down the others. What the proxy doesn't
//! serve (other subscriptions, info requests) goes to Hyperliquid over a connection of that
//! program's own, opened when it first needs one (section 5). One port serves the WebSocket
//! (`/` and `/ws`) and Hyperliquid's HTTP `POST /info`: the order book and the recent trades of a
//! market it serves are answered from its books and the trades it has seen, everything else
//! there goes to Hyperliquid; trading (`/exchange`) is refused.

pub mod history;
pub mod levels;
pub mod render;

use bytes::Bytes;
use datahose_hyperliquid::{core::l2::Book, AnyBlock, L4Block, L4Book, Source};
use futures::{SinkExt, StreamExt};
use history::{TradeHistory, RECENT_TRADES};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, header, service::service_fn, Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use indexmap::IndexMap;
use levels::LevelBooks;
use render::{Parsed, Subscription};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot, watch},
};
use tokio_rustls::TlsAcceptor;
use yawc::{close::CloseCode, frame::OpCode, Frame, HttpRequestBuilder, Options, WebSocket};

const LOG: &str = "datahose.hyperliquid.proxy";

pub const HOST: &str = "127.0.0.1";
pub const PORT: u16 = 8765;
/// Messages waiting for one program; more: it can't keep up.
const QUEUE: usize = 1_000;
pub const LOAD_WAIT_S: f64 = 90.0;
pub const HYPERLIQUID_WS: &str = "wss://api.hyperliquid.xyz/ws";
pub const HYPERLIQUID_INFO: &str = "https://api.hyperliquid.xyz/info";
/// Hyperliquid closes a connection quiet for a minute.
const UPSTREAM_PING: Duration = Duration::from_secs(50);
const MAX_BODY: usize = 1 << 20;
/// `/info` requests passed on to Hyperliquid at a time (as the Python proxy).
pub const FORWARDING_AT_ONCE: usize = 4;
/// Hyperliquid's answers passed on, at most (as the Python proxy).
const MAX_ANSWER: usize = MAX_BODY * 64;
/// Answers from Hyperliquid of any size (as the sources' limit: yawc doubles it).
const NO_LIMIT: usize = usize::MAX / 4;
const MAX_MESSAGE: usize = 1 << 20;
const TIMEOUT: Duration = Duration::from_secs(15);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// How often the log gets what was answered here and what was passed on.
const REPORT: Duration = Duration::from_secs(60);
/// Sent again unchanged with `repeat_s`.
const REPEATED: [&str; 2] = ["l2Book", "bbo"];

/// The last block: what every message of it carries.
#[derive(Clone, Copy, Default)]
struct Now {
    time_ms: i64,
    height: u64,
}

struct Client {
    subs: IndexMap<String, Subscription>,
    /// Subscribed while the source resyncs: answered with their first message at the next
    /// snapshot (their message to answer kept).
    waiting: IndexMap<String, (Subscription, Value)>,
    /// Being closed: its messages aren't handled any more.
    closing: bool,
    /// Per subscription: what it last showed (as JSON).
    shown: HashMap<String, String>,
    /// Per l2Book and bbo subscription: its last message's time.
    sent: HashMap<String, i64>,
    tx: mpsc::Sender<String>,
    close: watch::Sender<Option<(u16, String)>>,
    /// To Hyperliquid, for what the proxy passes on: which connection (a count), the messages
    /// to send there, and the task that runs it (ended with the program).
    upstream: Option<(
        u64,
        mpsc::UnboundedSender<String>,
        tokio::task::JoinHandle<()>,
    )>,
}

impl Client {
    fn send(&self, msg: &Value) {
        self.queue(msg.to_string());
    }

    fn queue(&self, text: String) {
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(text) {
            log::warn!(target: LOG, "a program can't keep up; disconnecting it");
            self.close.send_if_modified(|c| {
                let fresh = c.is_none();
                c.get_or_insert((1013, "too slow: can't keep up with the stream".into()));
                fresh
            });
        }
    }
}

#[derive(Default)]
struct State {
    clients: HashMap<u64, Client>,
    now: Now,
    /// Whether the stream has stalled (HTTP `l2Book` then goes to Hyperliquid).
    stall: render::Stall,
    /// l4: the L2 books l2Book and bbo show.
    levels: LevelBooks,
    /// The trades HTTP `recentTrades` answers with.
    history: TradeHistory,
    /// What the log has said once.
    said: HashSet<String>,
    /// Since the last report: answered here, passed on and why (`what` or `what\twhy`).
    counts: HashMap<String, u64>,
}

/// What the reading loop handles between blocks.
enum Asked {
    /// A program's message: (program, its text).
    Message(u64, String),
    /// An HTTP `POST /info` body, and where the answer from the books goes (JSON text; none:
    /// passed on).
    Info(Bytes, oneshot::Sender<Option<String>>),
}

/// Serves a source's markets to local programs.
pub struct Proxy {
    source: Arc<Source>,
    /// Whether it serves outcome markets, whose `l2Book` needs both sides' books.
    outcome_markets: bool,
    l4: bool,
    pub hyperliquid_ws: String,
    pub hyperliquid_info: String,
    /// Levels per side of an HTTP `l2Book` answer that doesn't say `nLevels` (none: 20, as
    /// Hyperliquid's).
    pub http_levels: Option<usize>,
    /// An unchanged `l2Book` or `bbo` goes out again after that many seconds without a message
    /// (none: never).
    pub repeat_s: Option<f64>,
    /// Trades kept per market for HTTP `recentTrades` (0: none, those requests go to
    /// Hyperliquid); set before it runs.
    pub trade_history: usize,
    state: Mutex<State>,
    ids: AtomicU64,
    /// The markets it serves, fixed at the first block (with those asked for).
    served: Mutex<Vec<String>>,
    /// What programs send, handled by the reading loop between blocks, in the order it came:
    /// the books, their block and its time are the same for every answer.
    requests: (
        mpsc::UnboundedSender<Asked>,
        Mutex<Option<mpsc::UnboundedReceiver<Asked>>>,
    ),
    /// Places for `/info` requests passed on to Hyperliquid ([`FORWARDING_AT_ONCE`]).
    forwarding: tokio::sync::Semaphore,
}

/// Whether a live stream at `address` (none: the default) is Datahose's own: it carries every
/// market it was asked for. A cache process or another relay doesn't say which markets it holds.
pub fn datahose_stream(address: Option<&str>) -> bool {
    address.is_none_or(|a| {
        url::Url::parse(a).is_ok_and(|u| {
            u.scheme() == "wss" && u.host_str().is_some_and(|h| h.ends_with(".datahose.org"))
        })
    })
}

/// The first five of `coins`, and how many there are in all if more.
fn some(coins: &[String]) -> Vec<String> {
    const SHOWN: usize = 5;
    if coins.len() <= SHOWN {
        return coins.to_vec();
    }
    let mut out = coins[..SHOWN].to_vec();
    out.push(format!("... ({} in all)", coins.len()));
    out
}

/// Why outcome markets `coins` aren't served from this source.
fn outcome_refusal(coins: &[String]) -> String {
    format!(
        "{}: an outcome market's l2Book shows both its sides, so the proxy serves outcome markets \
         from Datahose's live stream only (not from a cache process, another address or a recording)",
        coins.join(", ")
    )
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(|e| e.into_inner())
}

impl Proxy {
    /// A proxy of an L2 or L4 source (one stream), else the reason it can't be. An L4 source
    /// keeps its events (`SourceOptions::events`, the default): its L2 books follow the book diffs.
    /// Outcome markets only from Datahose's live stream.
    pub fn new(source: Arc<Source>) -> Result<Self, String> {
        let outcome_markets =
            source.transport() == "live" && datahose_stream(source.base().as_deref());
        Self::with_outcome_markets(source, outcome_markets)
    }

    /// As [`Proxy::new`]; `outcome_markets`: whether it serves outcome markets, true only for a
    /// source that carries both sides of every outcome market it has.
    pub fn with_outcome_markets(
        source: Arc<Source>,
        outcome_markets: bool,
    ) -> Result<Self, String> {
        let stream = source.stream();
        if !["l2", "l4"].contains(&stream) {
            return Err(format!(
                "the proxy serves order books (l2, l4), not the {stream} stream"
            ));
        }
        // markets the program named (live, or a replay's filter; a replay without one follows its files)
        if let Some(coins) = source.coins().filter(|_| source.coins_named()) {
            let outcome: Vec<String> = coins
                .iter()
                .filter(|c| render::other_side(c).is_some())
                .cloned()
                .collect();
            if !outcome_markets && !outcome.is_empty() {
                return Err(outcome_refusal(&outcome));
            }
            let lacking: Vec<String> = render::with_other_sides(&coins)
                .into_iter()
                .filter(|c| !coins.contains(c))
                .collect();
            if !lacking.is_empty() {
                return Err(format!(
                    "an outcome market's l2Book shows both its sides: add {} to the stream's coins",
                    lacking.join(", ")
                ));
            }
        }
        Ok(Self {
            outcome_markets,
            l4: stream == "l4",
            source,
            hyperliquid_ws: HYPERLIQUID_WS.into(),
            hyperliquid_info: HYPERLIQUID_INFO.into(),
            http_levels: None,
            repeat_s: None,
            trade_history: history::TRADE_HISTORY,
            state: Mutex::new(State::default()),
            ids: AtomicU64::new(0),
            served: Mutex::new(Vec::new()),
            requests: {
                let (tx, rx) = mpsc::unbounded_channel();
                (tx, Mutex::new(Some(rx)))
            },
            forwarding: tokio::sync::Semaphore::new(FORWARDING_AT_ONCE),
        })
    }

    /// The markets it serves: fixed when it starts (spec/proxy.md section 1).
    pub fn markets(&self) -> Vec<String> {
        self.served
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The markets the books hold now.
    fn books_now(&self) -> Vec<String> {
        let mut names: Vec<String> = if self.l4 {
            self.l4_books().into_keys().collect()
        } else {
            self.source
                .l2()
                .map(|v| v.books().into_keys().collect())
                .unwrap_or_default()
        };
        names.sort();
        names
    }

    fn l4_books(&self) -> IndexMap<String, L4Book> {
        self.source.l4().map(|v| v.books()).unwrap_or_default()
    }

    fn l2_book(&self, coin: &str) -> Option<Book> {
        if self.l4 {
            lock(&self.state).levels.books.get(coin).cloned()
        } else {
            self.source.l2().and_then(|v| v.book(coin))
        }
    }

    /// Whether the books are those of a block (not during a resync).
    fn synced(&self) -> bool {
        if self.l4 {
            self.source.l4().is_some_and(|v| v.synced())
        } else {
            self.source.l2().is_some_and(|v| v.synced())
        }
    }

    /// An HTTP `POST /info` answered here (JSON text): `l2Book` or `recentTrades` of a market it
    /// serves, while its books are those of a block and the stream hasn't stalled
    /// (`recentTrades`: with at least 10 trades held). None: passed on to Hyperliquid.
    fn info(&self, body: &[u8]) -> Option<String> {
        let request: Value = serde_json::from_slice(body).ok()?;
        let levels = self.http_levels.unwrap_or(render::INFO_LEVELS);
        // l2Book or recentTrades: one of the types it answers
        let what = format!("HTTP {}", request["type"].as_str().unwrap_or_default());
        let what = what.as_str();
        let sub = match render::info_subscription(&request, levels) {
            Parsed::Other => return None, // another request: Hyperliquid's
            Parsed::PassOn(why) => {
                // outside the spec: an error
                let say = format!("{what} passed on to Hyperliquid: {why}");
                self.passed_on(what, &why, &say, log::Level::Error);
                return None;
            }
            Parsed::Serve(sub) => sub,
        };
        if !self.markets().contains(&sub.coin) {
            let why = format!("{} isn't served by this proxy", sub.coin);
            let say = format!("{what} passed on to Hyperliquid: {why}");
            self.passed_on(what, &why, &say, log::Level::Warn);
            return None;
        }
        if !self.synced() {
            self.passed_on(what, "resync", "", log::Level::Info);
            return None;
        }
        if lock(&self.state).stall.at(self.source.steady()) {
            self.passed_on(what, "stalled", "", log::Level::Info);
            return None;
        }
        if sub.kind == "recentTrades" {
            return self.recent_trades(&sub.coin);
        }
        let answer = self.current(&sub)?.get_mut("data").map(Value::take)?;
        let mut state = lock(&self.state);
        *state.counts.entry(what.into()).or_default() += 1;
        if self.http_levels.is_none()
            && request.get("nLevels").is_none()
            && state.said.insert("hint".into())
        {
            log::warn!(target: LOG,
                "programs read order books over HTTP with {} levels per side, as from Hyperliquid; \
                 start the proxy with --http-levels 100 to give them more",
                render::INFO_LEVELS
            );
        }
        Some(answer.to_string())
    }

    fn recent_trades(&self, coin: &str) -> Option<String> {
        const WHAT: &str = "HTTP recentTrades";
        let mut state = lock(&self.state);
        let why = if state.history.cap == 0 {
            "trade history off".to_owned()
        } else if let Some(answer) = state.history.answer(coin) {
            *state.counts.entry(WHAT.into()).or_default() += 1;
            return Some(answer);
        } else {
            // Hyperliquid's has 10: ours has no fewer
            format!("fewer than {RECENT_TRADES} trades yet")
        };
        drop(state);
        self.passed_on(WHAT, &why, "", log::Level::Info);
        None
    }

    /// Counted for the report under `what`; the log says `say` once, at `level`.
    fn passed_on(&self, what: &str, why: &str, say: &str, level: log::Level) {
        *lock(&self.state)
            .counts
            .entry(format!("{what}\t{why}"))
            .or_default() += 1;
        self.say(say, level);
    }

    /// `text` in the log, once.
    fn say(&self, text: &str, level: log::Level) {
        if !text.is_empty() && lock(&self.state).said.insert(text.to_owned()) {
            log::log!(target: LOG, level, "{text}");
        }
    }

    /// What was answered here and what was passed on to Hyperliquid since the last report, and
    /// why (empty: nothing). Counting starts again.
    pub fn report(&self) -> String {
        let counts = std::mem::take(&mut lock(&self.state).counts);
        if counts.is_empty() {
            return String::new();
        }
        let part = |what: &str| {
            let prefix = format!("{what}\t");
            let mut reasons: Vec<(u64, &str)> = counts
                .iter()
                .filter_map(|(k, n)| k.strip_prefix(&prefix).map(|why| (*n, why)))
                .collect();
            reasons.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(b.1)));
            let passed: u64 = reasons.iter().map(|r| r.0).sum();
            let why = if reasons.is_empty() {
                String::new()
            } else {
                let each: Vec<String> = reasons.iter().map(|(n, k)| format!("{k} {n}")).collect();
                format!(" ({})", each.join(", "))
            };
            let here = counts.get(what).copied().unwrap_or(0);
            format!("{what} here {here}, passed on {passed}{why}")
        };
        format!(
            "{}; {}; {}",
            part("HTTP l2Book"),
            part("HTTP recentTrades"),
            part("subscriptions")
        )
    }

    /// Read the source, every block passed on: the first block within `wait` (then the markets
    /// asked for are checked), then until it ends (`again`: a replay plays again).
    pub async fn run(
        self: &Arc<Self>,
        wait: Duration,
        again: bool,
        started: impl FnOnce(&Self) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut first = true;
        let mut started = Some(started);
        let mut requests = self
            .requests
            .1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or("the proxy runs once")?;
        lock(&self.state).history = TradeHistory::new(self.trade_history);
        let mut report = tokio::time::interval_at(tokio::time::Instant::now() + REPORT, REPORT);
        loop {
            // a refused token can't come right by waiting
            let mut blocks = self.source.blocks_until_refused();
            loop {
                let next = if first {
                    match tokio::time::timeout(wait, blocks.next()).await {
                        Ok(next) => next,
                        Err(_) => {
                            return Err(format!(
                                "the books didn't load within {} s",
                                crate::commands::common::number(wait.as_secs_f64())
                            ))
                        }
                    }
                } else {
                    tokio::select! {
                        next = blocks.next() => next,
                        Some(asked) = requests.recv() => {
                            match asked {
                                Asked::Message(id, raw) => self.request(id, &raw),
                                Asked::Info(body, reply) => {
                                    let _ = reply.send(self.info(&body));
                                }
                            }
                            continue;
                        }
                        _ = report.tick() => {
                            let line = self.report();
                            if !line.is_empty() {
                                log::info!(target: LOG, "last minute: {line}");
                            }
                            continue;
                        }
                    }
                };
                let Some(block) = next else { break };
                let block = block.map_err(|e| e.to_string())?;
                if first {
                    first = false;
                    self.check_markets()?;
                    self.block(&block);
                    if let Some(started) = started.take() {
                        started(self)?;
                    }
                    continue;
                }
                self.block(&block);
            }
            if first {
                return Err("the source ended before its books were loaded".into());
            }
            if !again {
                return Ok(());
            }
            log::info!(target: LOG, "the replay ended; playing it again");
        }
    }

    fn check_markets(&self) -> Result<(), String> {
        let have = self.books_now();
        let mut missing: Vec<String> = self
            .source
            .coins()
            .unwrap_or_default()
            .into_iter()
            // an outcome market is there when either side is: its l2Book shows both; one not
            // served (a recording's own markets) needn't be there
            .filter(|c| {
                let other = render::other_side(c);
                !have.contains(c)
                    && !other.as_ref().is_some_and(|o| have.contains(o))
                    && (self.outcome_markets || other.is_none())
            })
            .collect();
        missing.sort();
        missing.dedup(); // a market named twice (--coins, or a recording's header)
        if missing.is_empty() {
            let mut served = have;
            match self.source.coins() {
                Some(coins) => served.extend(coins),
                // every market: an outcome market whose own side has no orders yet too
                None => served = render::with_other_sides(&served),
            }
            served.sort();
            served.dedup();
            if !self.outcome_markets {
                let (left, rest): (Vec<String>, Vec<String>) = served
                    .into_iter()
                    .partition(|c| render::other_side(c).is_some());
                served = rest;
                if !left.is_empty() {
                    if served.is_empty() {
                        return Err(outcome_refusal(&some(&left)));
                    }
                    log::warn!(target: LOG, "left out: {}", outcome_refusal(&some(&left)));
                }
            }
            lock(&self.state).history.serve(&served);
            *self.served.lock().unwrap_or_else(|e| e.into_inner()) = served;
            return Ok(());
        }
        Err(format!(
            "not in the stream: {} (no such market, or it has no orders; names are case-sensitive)",
            missing.join(", ")
        ))
    }

    fn block(&self, block: &AnyBlock) {
        let (time, height, snapshot, trades) = match block {
            AnyBlock::L2(b) => (b.time.as_str(), b.block, b.snapshot, &b.trades),
            AnyBlock::L4(b) => (b.time.as_str(), b.block, b.snapshot, &b.trades),
            AnyBlock::Pm(_) => return,
        };
        let diffs = match block {
            AnyBlock::L4(b) => levels::diffs_of(b),
            _ => Vec::new(),
        };
        let moved: &[_] = match block {
            AnyBlock::L4(b) => &b.moved,
            _ => &[],
        };
        let statuses = match block {
            AnyBlock::L4(b) => statuses_of(b),
            _ => Vec::new(),
        };
        {
            let mut state = lock(&self.state);
            let time_ms = render::block_ms(time);
            state.now = Now { time_ms, height };
            state.stall.block(time_ms, self.source.steady()); // setting the machine's clock doesn't count
            state.history.block(trades, snapshot);
            if self.l4 {
                let books = self.l4_books();
                if snapshot {
                    state.levels.load(&books);
                } else {
                    state.levels.update(&diffs, moved, &books);
                }
            }
        }
        let view = BlockView {
            block,
            diffs: &diffs,
            statuses: &statuses,
        };
        // subscriptions made during the resync: answered now, each with its first message
        let mut fresh: Vec<(u64, String)> = Vec::new();
        if snapshot {
            let waiting: Vec<(u64, Subscription, Value)> = lock(&self.state)
                .clients
                .iter_mut()
                .flat_map(|(id, c)| {
                    c.waiting
                        .drain(..)
                        .map(|(_, (s, m))| (*id, s, m))
                        .collect::<Vec<_>>()
                })
                .collect();
            for (id, sub, msg) in waiting {
                let first = self.current(&sub);
                let mut state = lock(&self.state);
                if let Some(c) = state.clients.get_mut(&id) {
                    c.send(&render::subscription_response(&msg));
                    c.subs.insert(sub.key.clone(), sub.clone());
                    offer(c, &sub, first.as_ref(), true);
                    *state.counts.entry("subscriptions".into()).or_default() += 1;
                    fresh.push((id, sub.key));
                }
            }
        }
        // one message per subscription and block, shared by the programs
        let mut cache: HashMap<String, Option<Value>> = HashMap::new();
        // what a subscription shows now, for a repeat
        let mut now: HashMap<String, Option<Value>> = HashMap::new();
        let (time_ms, stalled) = {
            let state = lock(&self.state);
            let stalled = self.repeat_s.is_some() && state.stall.at(self.source.steady());
            (state.now.time_ms, stalled)
        };
        let subs: Vec<(u64, Subscription)> = lock(&self.state)
            .clients
            .iter()
            .flat_map(|(id, c)| c.subs.values().map(|s| (*id, s.clone())))
            .collect();
        for (id, sub) in subs {
            if fresh.iter().any(|(i, k)| *i == id && *k == sub.key) {
                continue; // its first message has just gone out with its answer
            }
            if !cache.contains_key(&sub.key) {
                cache.insert(sub.key.clone(), self.message(&sub, &view));
            }
            let last = lock(&self.state)
                .clients
                .get(&id)
                .and_then(|c| c.sent.get(&sub.key).copied());
            let due = REPEATED.contains(&sub.kind.as_str())
                && render::repeat_due(last, time_ms, self.repeat_s, stalled);
            let mut msg = cache[&sub.key].as_ref();
            if due && msg.is_none() {
                if !now.contains_key(&sub.key) {
                    now.insert(sub.key.clone(), self.current(&sub));
                }
                msg = now[&sub.key].as_ref();
            }
            let mut state = lock(&self.state);
            if let Some(c) = state.clients.get_mut(&id) {
                offer(c, &sub, msg, snapshot || due);
            }
        }
    }

    /// What a block gives `sub`, or none.
    fn message(&self, sub: &Subscription, b: &BlockView<'_>) -> Option<Value> {
        let (snapshot, changed, trades) = match b.block {
            AnyBlock::L2(x) => (x.snapshot, &x.changed, &x.trades),
            AnyBlock::L4(x) => (x.snapshot, &x.changed, &x.trades),
            AnyBlock::Pm(_) => return None,
        };
        match sub.kind.as_str() {
            "trades" => trades
                .get(&sub.coin)
                .filter(|t| !t.is_empty())
                .map(|t| render::trades(&sub.coin, t)),
            "l4Book" if !snapshot => {
                let of = |v: &Value| v.get("coin").and_then(Value::as_str) == Some(&sub.coin);
                let diffs: Vec<Value> = b.diffs.iter().filter(|d| of(d)).cloned().collect();
                let statuses: Vec<Value> = b
                    .statuses
                    .iter()
                    .filter(|s| s.get("order").is_some_and(of))
                    .cloned()
                    .collect();
                if diffs.is_empty() && statuses.is_empty() {
                    return None;
                }
                let now = lock(&self.state).now;
                Some(render::l4_updates(statuses, diffs, now.time_ms, now.height))
            }
            "untriggeredOrders" => {
                (snapshot || triggers_changed(b.statuses, &sub.coin)).then(|| self.current(sub))?
            }
            _ => {
                // an outcome market's l2Book shows its other side too
                let other = (sub.kind == "l2Book")
                    .then(|| render::other_side(&sub.coin))
                    .flatten()
                    .is_some_and(|o| changed.contains(&o));
                (snapshot || changed.contains(&sub.coin) || other).then(|| self.current(sub))?
            }
        }
    }

    /// The subscription's view of the books now (its first message).
    fn current(&self, sub: &Subscription) -> Option<Value> {
        let now = lock(&self.state).now;
        let (t, h) = (now.time_ms, now.height);
        match sub.kind.as_str() {
            "l2Book" => {
                let own = self.l2_book(&sub.coin);
                // an outcome market: Hyperliquid's l2Book shows both sides (bbo doesn't)
                let book = match render::other_side(&sub.coin) {
                    Some(other) => {
                        Some(render::merged(own.as_ref(), self.l2_book(&other).as_ref()))
                    }
                    None => own,
                };
                Some(render::l2_book(sub, book.as_ref(), t))
            }
            "bbo" => Some(render::bbo(&sub.coin, self.l2_book(&sub.coin).as_ref(), t)),
            "l4Book" => {
                let book = self.source.l4().and_then(|v| v.book(&sub.coin));
                Some(render::l4_snapshot(&sub.coin, book.as_ref(), t, h))
            }
            "untriggeredOrders" => {
                let book = self.source.l4().and_then(|v| v.book(&sub.coin));
                Some(render::untriggered(&sub.coin, book.as_ref(), t, h))
            }
            _ => None, // trades: nothing to show until a block trades
        }
    }

    // -- the programs

    fn request(self: &Arc<Self>, id: u64, raw: &str) {
        if lock(&self.state).clients.get(&id).is_none_or(|c| c.closing) {
            return; // it has gone, or is going: nothing to answer
        }
        let invalid = || {
            render::error(&format!(
                "Invalid message: {}",
                raw.chars().take(200).collect::<String>()
            ))
        };
        let Ok(msg) = serde_json::from_str::<Value>(raw) else {
            return self.send(id, &invalid());
        };
        match msg.get("method").and_then(Value::as_str) {
            Some("ping") => self.send(id, &render::pong()),
            Some("subscribe" | "unsubscribe") => self.subscription(id, &msg, raw),
            Some("post") => {
                let info = msg
                    .get("request")
                    .and_then(|r| r.get("type"))
                    .and_then(Value::as_str)
                    == Some("info");
                if info {
                    self.pass_on(id, raw);
                } else {
                    self.send(id, &render::error("trading doesn't go through the Datahose proxy: send it to Hyperliquid itself"));
                }
            }
            _ => self.send(id, &invalid()),
        }
    }

    fn send(&self, id: u64, msg: &Value) {
        if let Some(c) = lock(&self.state).clients.get(&id) {
            c.send(msg);
        }
    }

    fn subscription(self: &Arc<Self>, id: u64, msg: &Value, raw: &str) {
        let add = msg.get("method").and_then(Value::as_str) == Some("subscribe");
        let null = Value::Null;
        let subscription = msg.get("subscription").unwrap_or(&null);
        let sub = match render::parse_subscription(subscription, self.l4) {
            Err(e) => return self.send(id, &render::error(&e)),
            Ok(Parsed::Other) => return self.pass_on(id, raw), // a type Hyperliquid serves
            Ok(Parsed::PassOn(why)) => {
                // one of ours, but not as we know it: Hyperliquid's answer
                let kind = subscription["type"].as_str().unwrap_or_default();
                let method = if add { "subscription" } else { "unsubscribe" };
                let say = format!("{kind} {method} passed on to Hyperliquid: {why}");
                // outside the spec: an error
                if add {
                    let why = format!("{kind}: {why}");
                    self.passed_on("subscriptions", &why, &say, log::Level::Error);
                } else {
                    self.say(&say, log::Level::Error);
                }
                return self.pass_on(id, raw);
            }
            Ok(Parsed::Serve(sub)) => sub,
        };
        let markets = self.markets();
        if !markets.contains(&sub.coin) {
            let text = format!(
                "{} isn't served by this proxy; it serves {}",
                sub.coin,
                markets.join(", ")
            );
            return self.send(id, &render::error(&text));
        }
        // during a resync the books aren't those of any block: a subscription with a first message
        // is answered with it at the next snapshot
        let synced = self.synced();
        let first = if add && synced {
            self.current(&sub)
        } else {
            None
        };
        let mut state = lock(&self.state);
        let Some(c) = state.clients.get_mut(&id) else {
            return;
        };
        if add && !synced && sub.kind != "trades" && !c.subs.contains_key(&sub.key) {
            c.waiting
                .entry(sub.key.clone())
                .or_insert((sub, msg.clone()));
            return;
        }
        // its first message right after the answer, nothing between (spec/proxy.md section 3)
        c.send(&render::subscription_response(msg));
        if !add && c.waiting.shift_remove(&sub.key).is_some() {
            return;
        }
        if !add {
            c.subs.shift_remove(&sub.key);
            c.shown.remove(&sub.key);
            c.sent.remove(&sub.key);
        } else if !c.subs.contains_key(&sub.key) {
            c.subs.insert(sub.key.clone(), sub.clone());
            offer(c, &sub, first.as_ref(), false);
            *state.counts.entry("subscriptions".into()).or_default() += 1;
        }
    }

    /// Send `raw` to Hyperliquid over the program's own connection; its answers go back to the
    /// program unchanged.
    fn pass_on(self: &Arc<Self>, id: u64, raw: &str) {
        let mut state = lock(&self.state);
        let Some(c) = state.clients.get_mut(&id) else {
            return;
        };
        if let Some((_, up, _)) = &c.upstream {
            if up.send(raw.to_owned()).is_ok() {
                return;
            }
        }
        let (up, outgoing) = mpsc::unbounded_channel();
        let _ = up.send(raw.to_owned());
        let which = self.ids.fetch_add(1, Ordering::Relaxed);
        let proxy = self.clone();
        let task = tokio::spawn(async move {
            let opened = tokio::time::timeout(TIMEOUT, upstream(&proxy.hyperliquid_ws)).await;
            let why = match opened.unwrap_or_else(|_| Err("timed out".into())) {
                Err(e) => format!("Hyperliquid isn't reachable for what this proxy passes on: {e}"),
                Ok(ws) => {
                    proxy.relay(id, ws, outgoing).await;
                    "the connection to Hyperliquid closed; what was passed on there stopped".into()
                }
            };
            let mut state = lock(&proxy.state);
            if let Some(c) = state.clients.get_mut(&id) {
                if c.upstream.as_ref().is_some_and(|(w, _, _)| *w == which) {
                    c.upstream = None;
                }
                c.send(&render::error(&why));
            }
        });
        c.upstream = Some((which, up, task));
    }

    /// Pass messages between a program and its connection to Hyperliquid, keeping it alive.
    async fn relay(
        &self,
        id: u64,
        ws: WebSocket<Box<dyn Io>>,
        mut outgoing: mpsc::UnboundedReceiver<String>,
    ) {
        let (mut sink, mut incoming) = ws.split();
        let mut ping = tokio::time::interval(UPSTREAM_PING);
        ping.tick().await;
        loop {
            tokio::select! {
                out = outgoing.recv() => {
                    let Some(text) = out else { return };
                    if sink.send(Frame::text(text)).await.is_err() {
                        return;
                    }
                }
                _ = ping.tick() => {
                    if sink.send(Frame::text(r#"{"method":"ping"}"#)).await.is_err() {
                        return;
                    }
                }
                frame = incoming.next() => {
                    let Some(frame) = frame else { return };
                    match frame.opcode() {
                        OpCode::Text | OpCode::Binary => {
                            let text = String::from_utf8_lossy(frame.payload()).into_owned();
                            if text != r#"{"channel":"pong"}"# {
                                if let Some(c) = lock(&self.state).clients.get(&id) {
                                    c.queue(text);
                                }
                            }
                        }
                        OpCode::Close => return,
                        _ => {}
                    }
                }
            }
        }
    }

    /// A program is gone (or going): its subscriptions and its connection to Hyperliquid end.
    fn leave(&self, id: u64) {
        if let Some(c) = lock(&self.state).clients.remove(&id) {
            if let Some((_, _, task)) = c.upstream {
                task.abort();
            }
        }
    }

    async fn program(self: Arc<Self>, ws: WebSocket<yawc::HttpStream>) {
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let (tx, mut queue) = mpsc::channel(QUEUE);
        let (close, mut closed) = watch::channel(None);
        lock(&self.state).clients.insert(
            id,
            Client {
                subs: IndexMap::new(),
                waiting: IndexMap::new(),
                closing: false,
                shown: HashMap::new(),
                sent: HashMap::new(),
                tx,
                close,
                upstream: None,
            },
        );
        let (mut sink, mut incoming) = ws.split();
        let mut to_close = closed.clone();
        let mut writer = tokio::spawn(async move {
            loop {
                tokio::select! {
                    out = queue.recv() => {
                        let Some(text) = out else { return };
                        if sink.send(Frame::text(text)).await.is_err() {
                            return;
                        }
                    }
                    changed = to_close.changed() => {
                        let close = to_close.borrow().clone();
                        if let (Ok(()), Some((code, reason))) = (changed, close) {
                            let _ = sink.send(Frame::close(CloseCode::from(code), reason)).await;
                        }
                        return;
                    }
                }
            }
        });
        let mut closing: Option<tokio::time::Instant> = None;
        loop {
            let wait = closing.map_or(Duration::MAX, |at| {
                CLOSE_TIMEOUT.saturating_sub(at.elapsed())
            });
            tokio::select! {
                frame = incoming.next() => {
                    let Some(frame) = frame else { break };
                    match frame.opcode() {
                        OpCode::Close if closing.is_some() => break,
                        OpCode::Close => {
                            writer.abort(); // nothing goes out after the answer to its close
                            self.leave(id); // nothing of it is handled any more
                            closing = Some(tokio::time::Instant::now());
                        }
                        // handled by the reading loop between blocks, in the order they came: a first
                        // message and the updates after it fit, and answers keep their order
                        OpCode::Text | OpCode::Binary if closing.is_none() => {
                            let raw = String::from_utf8_lossy(frame.payload()).into_owned();
                            let _ = self.requests.0.send(Asked::Message(id, raw));
                        }
                        _ => {}
                    }
                }
                _ = closed.changed(), if closing.is_none() => {
                    // we close it: nothing of it is handled any more, what is queued still goes out
                    if let Some(c) = lock(&self.state).clients.get_mut(&id) {
                        c.closing = true;
                    }
                    closing = Some(tokio::time::Instant::now());
                }
                _ = tokio::time::sleep(wait), if closing.is_some() => break,
            }
        }
        self.leave(id);
        if closed.borrow().is_some() {
            let left = closing.map_or(CLOSE_TIMEOUT, |at| {
                CLOSE_TIMEOUT.saturating_sub(at.elapsed())
            });
            let _ = tokio::time::timeout(left, &mut writer).await;
        }
        writer.abort();
    }
}

/// What a block gives the subscriptions: the block, and its events as JSON (L4).
struct BlockView<'a> {
    block: &'a AnyBlock,
    diffs: &'a [Value],
    statuses: &'a [Value],
}

fn statuses_of(block: &L4Block) -> Vec<Value> {
    block
        .statuses
        .iter()
        .filter_map(|s| serde_json::to_value(s).ok())
        .collect()
}

/// Whether the block has an order status of one of the market's trigger orders: placed,
/// triggered or canceled (only those change the trigger orders).
fn triggers_changed(statuses: &[Value], coin: &str) -> bool {
    statuses.iter().any(|st| {
        st.get("order").is_some_and(|order| {
            order.get("coin").and_then(Value::as_str) == Some(coin)
                && (order.get("isTrigger") == Some(&Value::Bool(true))
                    || st.get("status").and_then(Value::as_str) == Some("triggered"))
        })
    })
}

/// A message without its time: what it shows.
fn shown(msg: &Value) -> String {
    let mut data = msg.get("data").cloned().unwrap_or(Value::Null);
    if let Value::Object(map) = &mut data {
        map.shift_remove("time");
        map.shift_remove("height");
    }
    data.to_string()
}

/// Send `msg` unless it shows what this subscription last showed; `again` (the source
/// resynced): send it anyway, as the subscription's first message again.
fn offer(c: &mut Client, sub: &Subscription, msg: Option<&Value>, again: bool) {
    let Some(msg) = msg else { return };
    if ["l2Book", "bbo", "untriggeredOrders"].contains(&sub.kind.as_str()) {
        let now = shown(msg);
        if c.shown.get(&sub.key) == Some(&now) && !again {
            return;
        }
        c.shown.insert(sub.key.clone(), now);
    }
    if REPEATED.contains(&sub.kind.as_str()) {
        if let Some(t) = msg["data"]["time"].as_i64() {
            c.sent.insert(sub.key.clone(), t);
        }
    }
    c.send(msg);
}

/// A connection, plain or encrypted.
pub trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Io for T {}

/// A WebSocket to Hyperliquid (or wherever `url` says, for tests).
async fn upstream(url: &str) -> Result<WebSocket<Box<dyn Io>>, String> {
    // as a stream's address, then parsed once: wss://, plain ws:// only on this machine (the rule
    // of every other address it asks)
    datahose_hyperliquid::check_ws_address(url).map_err(|e| e.to_string())?;
    let url = url::Url::parse(url).map_err(|e| e.to_string())?;
    let secure = match url.scheme() {
        "wss" => true,
        "ws" => false,
        other => {
            return Err(format!(
                "{}: a WebSocket address is ws:// or wss://, not {other}://",
                datahose_hyperliquid::address_shown(url.as_str())
            ))
        }
    };
    let mut as_http = url.clone();
    let _ = as_http.set_scheme(if secure { "https" } else { "http" });
    if !datahose_hyperliquid::allowed_outside(as_http.as_str()) {
        return Err(format!(
            "{} isn't wss:// without user or password (plain ws:// only on this machine)",
            datahose_hyperliquid::address_shown(url.as_str())
        ));
    }
    // the host as an address (an IPv6 one without its brackets) or a name
    let host = match url.host().ok_or("no host")? {
        url::Host::Domain(name) => name.to_owned(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => ip.to_string(),
    };
    let port = url
        .port_or_known_default()
        .unwrap_or(if secure { 443 } else { 80 });
    let tcp = tokio::time::timeout(TIMEOUT, TcpStream::connect((host.as_str(), port)))
        .await
        .map_err(|_| "timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    let io: Box<dyn Io> = if secure {
        let config = datahose_hyperliquid::client_config().map_err(|e| e.to_string())?;
        let name = rustls::pki_types::ServerName::try_from(host).map_err(|e| e.to_string())?;
        let tls = tokio_rustls::TlsConnector::from(config);
        Box::new(tls.connect(name, tcp).await.map_err(|e| e.to_string())?)
    } else {
        Box::new(tcp)
    };
    // answers of any size, as Hyperliquid sends them (Python: no limit either)
    let options = Options {
        max_payload_read: Some(NO_LIMIT),
        max_read_buffer: Some(NO_LIMIT),
        compression: None,
        ..Options::default()
    };
    let request = HttpRequestBuilder::new().header("User-Agent", datahose_hyperliquid::USER_AGENT);
    WebSocket::handshake_with_request(url, io, options, request)
        .await
        .map_err(|e| e.to_string())
}

type Reply = Response<Full<Bytes>>;

fn text(status: StatusCode, body: &str) -> Reply {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain")
        .body(Full::new(Bytes::from(format!("{body}\n"))))
        .expect("a valid response")
}

/// Accept programs on `listener` until the task is dropped; with `tls`, over `wss://`.
pub async fn serve(proxy: Arc<Proxy>, listener: TcpListener, tls: Option<TlsAcceptor>) {
    // the stream's rules: HTTPS (plain only on this machine), also on a redirect
    let http = datahose_hyperliquid::outside_client(TIMEOUT, TIMEOUT).expect("an HTTP client");
    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            continue;
        };
        let (proxy, tls, http) = (proxy.clone(), tls.clone(), http.clone());
        tokio::spawn(async move {
            let service = service_fn(move |req| {
                let (proxy, http) = (proxy.clone(), http.clone());
                async move { Ok::<_, Infallible>(handle(proxy, http, req).await) }
            });
            let result = match tls {
                Some(tls) => match crate::tls::accept(&tls, tcp).await {
                    Ok(stream) => {
                        crate::tls::http1_builder()
                            .serve_connection(TokioIo::new(stream), service)
                            .with_upgrades()
                            .await
                    }
                    Err(_) => return,
                },
                None => {
                    crate::tls::http1_builder()
                        .serve_connection(TokioIo::new(tcp), service)
                        .with_upgrades()
                        .await
                }
            };
            if let Err(e) = result {
                log::debug!(target: LOG, "connection ended: {e}");
            }
        });
    }
}

async fn handle(proxy: Arc<Proxy>, http: reqwest::Client, mut req: Request<Incoming>) -> Reply {
    let path = req.uri().path().to_owned();
    let upgrade = req
        .headers()
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if upgrade {
        if path != "/" && path != "/ws" {
            return text(StatusCode::NOT_FOUND, "not found: connect to /ws");
        }
        let options = Options::default()
            .without_compression()
            .with_max_payload_read(MAX_MESSAGE);
        let (response, upgraded) = match WebSocket::upgrade_with_options(&mut req, options) {
            Ok(u) => u,
            Err(e) => {
                return text(
                    StatusCode::BAD_REQUEST,
                    &format!("not a WebSocket request: {e}"),
                )
            }
        };
        tokio::spawn(async move {
            if let Ok(ws) = upgraded.await {
                proxy.program(ws).await;
            }
        });
        let (parts, _) = response.into_parts();
        return Response::from_parts(parts, Full::new(Bytes::new()));
    }
    let length = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    if length > MAX_BODY {
        return text(StatusCode::PAYLOAD_TOO_LARGE, "request too large");
    }
    if req.method() == Method::POST && path == "/info" {
        // within TIMEOUT, as the Python proxy: a client that stalls in its body holds nothing
        let body =
            match tokio::time::timeout(TIMEOUT, Limited::new(req.into_body(), MAX_BODY).collect())
                .await
            {
                Err(_) => {
                    let mut late =
                        text(StatusCode::REQUEST_TIMEOUT, "the body didn't come in time");
                    late.headers_mut().insert(
                        header::CONNECTION,
                        header::HeaderValue::from_static("close"),
                    );
                    return late;
                }
                Ok(Err(_)) => return text(StatusCode::PAYLOAD_TOO_LARGE, "request too large"),
                Ok(Ok(body)) => body,
            };
        let body = body.to_bytes();
        // answered between blocks, as a subscription's message is; a proxy that stopped reading
        // has no answer
        let (reply, answer) = oneshot::channel();
        let _ = proxy.requests.0.send(Asked::Info(body.clone(), reply));
        if let Ok(Some(answer)) = answer.await {
            return Response::builder()
                .header(header::CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(answer)))
                .expect("a valid response");
        }
        // at most FORWARDING_AT_ONCE at a time, as the Python proxy: more are turned away at once
        let Ok(_place) = proxy.forwarding.try_acquire() else {
            return text(
                StatusCode::SERVICE_UNAVAILABLE,
                "busy: too many /info requests waiting for Hyperliquid",
            );
        };
        return forward(&http, &proxy.hyperliquid_info, body).await;
    }
    if path == "/exchange" {
        return text(
            StatusCode::FORBIDDEN,
            "trading doesn't go through the Datahose proxy: send it to Hyperliquid itself",
        );
    }
    if req.method() == Method::GET && (path == "/" || path == "/ws") {
        return text(
            StatusCode::OK,
            "Datahose proxy: connect a WebSocket to /ws (spec/proxy.md)",
        );
    }
    text(StatusCode::NOT_FOUND, "not found")
}

/// An answer's body, at most [`MAX_ANSWER`] bytes, read as it comes (an error's too).
async fn limited(mut answer: reqwest::Response) -> Result<Bytes, String> {
    let mut body = Vec::new();
    while let Some(chunk) = answer
        .chunk()
        .await
        .map_err(datahose_hyperliquid::http_error)?
    {
        if body.len() + chunk.len() > MAX_ANSWER {
            return Err(format!("an answer larger than {MAX_ANSWER} bytes"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(body))
}

/// `POST /info` passed on to Hyperliquid; its answer comes back unchanged.
async fn forward(http: &reqwest::Client, url: &str, body: Bytes) -> Reply {
    if !datahose_hyperliquid::allowed_outside(url) {
        return text(
            StatusCode::BAD_GATEWAY,
            &format!(
                "not passed on: {} isn't HTTPS without user or password",
                datahose_hyperliquid::address_shown(url)
            ),
        );
    }
    let sent = http
        .post(url)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await;
    let answer = match sent {
        Ok(answer) => answer,
        Err(e) => {
            let e = datahose_hyperliquid::http_error(e); // without the address: it may hold a password
            log::warn!(target: LOG, "Hyperliquid's info API didn't answer: {e}");
            return text(
                StatusCode::BAD_GATEWAY,
                &format!("Hyperliquid's info API didn't answer: {e}"),
            );
        }
    };
    let status = StatusCode::from_u16(answer.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = answer
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_owned();
    let body = match limited(answer).await {
        Ok(body) => body,
        Err(e) => {
            log::warn!(target: LOG, "Hyperliquid's info API didn't answer: {e}");
            return text(
                StatusCode::BAD_GATEWAY,
                &format!("Hyperliquid's info API didn't answer: {e}"),
            );
        }
    };
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(Full::new(body))
        .expect("a valid response")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A refused address in a message: no user, password or query.
    #[test]
    fn addresses_in_messages() {
        assert_eq!(
            datahose_hyperliquid::address_shown("http://user:pw@gw.example/info?key=secret"),
            "http://gw.example/info"
        );
        assert_eq!(
            datahose_hyperliquid::address_shown("not an address"),
            "an address that can't be read"
        );
        // no scheme: "user" would be taken for one, the password for a path
        assert_eq!(
            datahose_hyperliquid::address_shown("user:password@stream.example/ws"),
            "an address that can't be shown"
        );
    }

    /// Hyperliquid's WebSocket address, parsed once: ws:// or wss://, an IPv6 host as an address.
    #[tokio::test]
    async fn upstream_addresses() {
        let refused =
            |url: &'static str| async move { upstream(url).await.err().unwrap_or_default() };
        assert!(refused("https://127.0.0.1:1/ws")
            .await
            .contains("ws:// or wss://"));
        assert!(refused("ws://api.example/ws")
            .await
            .contains("isn't wss://"));
        // loopback over IPv6: tried (nothing listens there), not a resolver error over its brackets
        let v6 = refused("ws://[::1]:1/ws").await;
        assert!(!v6.contains("invalid") && !v6.contains("lookup"), "{v6}");
    }
}
