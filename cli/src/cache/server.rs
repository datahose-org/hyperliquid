//! The cache process's server: the WebSocket programs connect to, and the documents its
//! references point to (spec/cache.md sections 2, 4 and 7).

use super::{
    relay::{close_reason, Doc, Out, Program, Relay, Session, CLOSE_TOO_SLOW},
    Cache,
};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use http_body_util::Full;
use hyper::{body::Incoming, header, service::service_fn, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::{
    collections::{BTreeSet, HashMap},
    convert::Infallible,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use yawc::{close::CloseCode, frame::OpCode, Frame, Options, WebSocket};

const LOG: &str = "datahose.hyperliquid.cache";

pub const HOST: &str = "127.0.0.1";
pub const PORT: u16 = 8766;
/// Programs older than this are told to update (close code 4010), as upstream does: the oldest
/// release that reads the stream. A program that doesn't name its version is let in.
const MIN_PROGRAM_VERSION: [u64; 3] = [1, 0, 0];
/// When a program is closed for its acks (spec/cache.md section 7).
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Blocks an ack may be behind the stream (spec/l2.md section 5, rule 9).
    pub max_behind: u64,
    /// Seconds from the first block message to the first ack.
    pub first_ack: f64,
    /// How often acks (and pongs) are checked.
    pub check_every: Duration,
    /// How often a program is pinged, and how soon its pong must come (as Python's server does).
    pub ping_every: Duration,
    pub pong_within: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_behind: 300,
            first_ack: 60.0,
            check_every: Duration::from_secs(1),
            ping_every: Duration::from_secs(20),
            pong_within: Duration::from_secs(20),
        }
    }
}
/// A program that doesn't answer our close is let go after this (stopping shouldn't hang).
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_COINS: usize = 1000;
const MAX_MESSAGE: usize = 1 << 16;
const POSMAP: &str = "posmap";
/// Streams whose connection can carry PositionMap too.
const COMBINED: [&str; 2] = ["l2", "l4"];
const CLOSE_TOO_OLD: u16 = 4010;

/// Why a program is closed for its acks at `now` (seconds), or none (spec/cache.md section 7,
/// spec/vectors/cache/acks.json). On a connection with two streams `newest` is the newest block
/// of either, `first_block` when the first block message of either was sent (spec/posmap.md
/// section 1).
pub fn overdue(
    newest: Option<u64>,
    first_block: Option<f64>,
    acked: Option<u64>,
    now: f64,
) -> Option<&'static str> {
    overdue_with(&Limits::default(), newest, first_block, acked, now)
}

fn overdue_with(
    limits: &Limits,
    newest: Option<u64>,
    first_block: Option<f64>,
    acked: Option<u64>,
    now: f64,
) -> Option<&'static str> {
    if let (Some(acked), Some(newest)) = (acked, newest) {
        if newest.saturating_sub(acked) > limits.max_behind {
            return Some("acks are too far behind the stream");
        }
    }
    if let (None, Some(first)) = (acked, first_block) {
        if now - first > limits.first_ack {
            return Some("no ack within 60 seconds of the first block");
        }
    }
    None
}

/// Accept programs on `listener` until the task is dropped; with `tls`, over `wss://`.
pub async fn serve(cache: Arc<Cache>, listener: TcpListener, tls: Option<TlsAcceptor>) {
    let ids = Arc::new(AtomicU64::new(0));
    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            continue;
        };
        let (cache, tls, ids) = (cache.clone(), tls.clone(), ids.clone());
        tokio::spawn(async move {
            let secure = tls.is_some();
            let service = service_fn(move |req| {
                let (cache, ids) = (cache.clone(), ids.clone());
                async move { Ok::<_, Infallible>(handle(cache, req, secure, ids)) }
            });
            let result = match tls {
                Some(tls) => match crate::tls::accept(&tls, tcp).await {
                    Ok(stream) => {
                        crate::tls::http1_builder()
                            .serve_connection(TokioIo::new(stream), service)
                            .with_upgrades()
                            .await
                    }
                    Err(e) => {
                        log::debug!(target: LOG, "TLS handshake failed: {e}");
                        return;
                    }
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

type Reply = Response<Full<Bytes>>;

fn text(status: StatusCode, body: impl Into<String>) -> Reply {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from(body.into() + "\n")))
        .expect("a valid response")
}

/// The query of a request, as Python's `parse_qs` keeps it: every value of each name, blank ones too.
fn query(req: &Request<Incoming>) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for (k, v) in url::form_urlencoded::parse(req.uri().query().unwrap_or("").as_bytes()) {
        out.entry(k.into_owned()).or_default().push(v.into_owned());
    }
    out
}

fn first<'a>(query: &'a HashMap<String, Vec<String>>, name: &str) -> Option<&'a str> {
    query.get(name).and_then(|v| v.first()).map(String::as_str)
}

fn handle(
    cache: Arc<Cache>,
    mut req: Request<Incoming>,
    secure: bool,
    ids: Arc<AtomicU64>,
) -> Reply {
    let path = req.uri().path().to_owned();
    if path == "/subscribe" {
        let query = query(&req);
        if let Err(why) = check_subscription(&cache, &query) {
            return text(StatusCode::BAD_REQUEST, why);
        }
        let options = Options::default()
            .without_compression()
            .with_max_payload_read(MAX_MESSAGE);
        let (response, upgrade) = match WebSocket::upgrade_with_options(&mut req, options) {
            Ok(upgraded) => upgraded,
            Err(e) => {
                return text(
                    StatusCode::BAD_REQUEST,
                    format!("not a WebSocket request: {e}"),
                )
            }
        };
        let header_of = |name| {
            req.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned()
        };
        let (host, agent) = (header_of(header::HOST), header_of(header::USER_AGENT));
        tokio::spawn(async move {
            match upgrade.await {
                Ok(ws) => program(cache, ws, query, host, agent, secure, ids).await,
                Err(e) => log::debug!(target: LOG, "WebSocket upgrade failed: {e}"),
            }
        });
        let (parts, _) = response.into_parts();
        return Response::from_parts(parts, Full::new(Bytes::new()));
    }
    if let Some(rest) = path.strip_prefix("/documents/") {
        let found = rest.split_once('/').and_then(|(stream, block)| {
            let block = block
                .parse::<u64>()
                .ok()
                .filter(|_| block.len() <= 15 && block.bytes().all(|b| b.is_ascii_digit()))?;
            let relay = cache.relay(stream)?;
            relay.document(block)
        });
        let Some(doc) = found else {
            return text(
                StatusCode::NOT_FOUND,
                "no such document: it may be older than the cache process keeps",
            );
        };
        let range = req
            .headers()
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok());
        return document(&doc, range);
    }
    if path == "/" || path == "/ws" {
        let streams: Vec<&str> = cache.relays.iter().map(|r| r.name).collect();
        return text(
            StatusCode::OK,
            format!(
                "Datahose cache: streams {}; connect a WebSocket to /subscribe (spec/cache.md)",
                streams.join(", ")
            ),
        );
    }
    text(StatusCode::NOT_FOUND, "not found")
}

/// The streams asked for (checked), the one that isn't PositionMap first.
fn streams(query: &HashMap<String, Vec<String>>) -> Vec<&str> {
    let mut names: Vec<&str> = first(query, "streams").unwrap_or("").split(',').collect();
    names.sort_by_key(|name| *name == POSMAP);
    names
}

fn coins(query: &HashMap<String, Vec<String>>) -> Vec<String> {
    let joined = query.get("coins").map(|v| v.join(",")).unwrap_or_default();
    joined
        .split(',')
        .filter(|c| !c.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Why a subscription can't be served (HTTP 400), checked before the WebSocket handshake.
fn check_subscription(cache: &Cache, query: &HashMap<String, Vec<String>>) -> Result<(), String> {
    if query.contains_key("channel") {
        return Err("channel was replaced by streams (e.g. streams=l2): update the program".into());
    }
    check_streams(cache, first(query, "streams").unwrap_or(""))?;
    let name = streams(query)[0];
    if let Some(from) = first(query, "from").or(query.contains_key("from").then_some("")) {
        if from.is_empty() || from.len() > 15 || !from.bytes().all(|b| b.is_ascii_digit()) {
            return Err("from must be a block number".into());
        }
    }
    let coins = coins(query);
    if coins.len() > MAX_COINS {
        return Err(format!(
            "at most {MAX_COINS} markets per subscription (coins); leave out coins to get all markets"
        ));
    }
    let relay = cache.relay(name).expect("checked");
    if name == "l4" && !coins.is_empty() {
        // L4 frames can't be cut per program, and a program must load every market its frames carry
        let asked: BTreeSet<&str> = coins.iter().map(String::as_str).collect();
        let served: BTreeSet<&str> = relay.coins.iter().flatten().map(String::as_str).collect();
        if asked != served {
            let what = if served.is_empty() {
                "all markets".to_owned()
            } else {
                served.into_iter().collect::<Vec<_>>().join(", ")
            };
            return Err(format!(
                "this cache process serves {what} of the l4 stream, as a whole: leave out coins"
            ));
        }
    }
    Ok(())
}

/// A program that names markets this cache process doesn't serve gets none of them and no error
/// (spec/cache.md section 2): say so in the log, as a misspelt name looks like an empty market.
fn warn_unserved(relay: &Relay, coins: &[String]) {
    let Some(served) = &relay.coins else { return };
    let unserved = unserved(served, coins);
    if !unserved.is_empty() {
        log::warn!(
            target: LOG,
            "a program asked for markets this cache process doesn't serve: {}; it serves {}",
            unserved.join(", "),
            served.join(", ")
        );
    }
}

/// The markets in `coins` that aren't in `served`.
fn unserved<'a>(served: &[String], coins: &'a [String]) -> Vec<&'a str> {
    coins
        .iter()
        .filter(|c| !served.contains(c))
        .map(String::as_str)
        .collect()
}

/// Why `streams` isn't one this cache process serves. One stream, or `l2` or `l4` with
/// `posmap`; any other value is refused, as upstream refuses it (spec/cache.md section 2).
fn check_streams(cache: &Cache, streams: &str) -> Result<(), String> {
    let served: Vec<&str> = cache.relays.iter().map(|r| r.name).collect();
    if served.is_empty() {
        return Err("this cache process serves no stream".into());
    }
    if streams.is_empty() {
        return Err(format!(
            "streams is missing: ask for one of {}, e.g. streams={}",
            served.join(", "),
            served[0]
        ));
    }
    let wanted: Vec<&str> = streams.split(',').collect();
    let distinct: BTreeSet<&str> = wanted.iter().copied().collect();
    let pair = wanted.len() == 2
        && distinct.len() == 2
        && distinct.contains(POSMAP)
        && distinct
            .iter()
            .all(|s| *s == POSMAP || COMBINED.contains(s));
    if wanted.len() > 1 && !pair {
        let both: Vec<String> = COMBINED.iter().map(|c| format!("{c},{POSMAP}")).collect();
        return Err(format!(
            "streams can be one stream, or {}: not {streams}",
            both.join(" or ")
        ));
    }
    if let Some(missing) = wanted.iter().find(|name| !served.contains(name)) {
        return Err(format!(
            "this cache process doesn't serve {missing}: it serves {}",
            served.join(", ")
        ));
    }
    Ok(())
}

/// The close reason for a program whose version is older than the cache process serves.
fn too_old(user_agent: &str) -> Option<String> {
    let (_, rest) = user_agent.split_once("datahose-hyperliquid/")?;
    let text: String = rest
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    let text = text.trim_end_matches('.');
    let version: Vec<u64> = text
        .split('.')
        .map(|p| p.parse().ok())
        .collect::<Option<_>>()?;
    if version.as_slice() >= MIN_PROGRAM_VERSION.as_slice() {
        return None;
    }
    let need: Vec<String> = MIN_PROGRAM_VERSION.iter().map(u64::to_string).collect();
    Some(format!(
        "update datahose-hyperliquid to {} or newer: {text} can't read this stream (this cache is {})",
        need.join("."),
        env!("CARGO_PKG_VERSION")
    ))
}

/// One program's connection: its sessions, its acks, its outgoing messages.
async fn program(
    cache: Arc<Cache>,
    ws: WebSocket<yawc::HttpStream>,
    query: HashMap<String, Vec<String>>,
    host: String,
    user_agent: String,
    secure: bool,
    ids: Arc<AtomicU64>,
) {
    let (mut sink, mut incoming) = ws.split();
    if let Some(why) = too_old(&user_agent) {
        let _ = sink
            .send(Frame::close(
                CloseCode::from(CLOSE_TOO_OLD),
                close_reason(&why),
            ))
            .await;
        return;
    }
    let names = streams(&query);
    let relays: Vec<Arc<Relay>> = names
        .iter()
        .map(|n| cache.relay(n).expect("checked").clone())
        .collect();
    let coins = coins(&query);
    warn_unserved(&relays[0], &coins);
    let asked = (!coins.is_empty()).then(|| Arc::new(coins.into_iter().collect::<BTreeSet<_>>()));
    let windows = relays.iter().map(|r| r.window()).sum();
    let (program, mut queue, mut closed) = Program::new(host, secure, windows);
    let id = ids.fetch_add(1, Ordering::Relaxed);
    let resume = first(&query, "from").and_then(|f| f.parse().ok());
    for (i, relay) in relays.iter().enumerate() {
        // an L4 frame holds every market the cache process serves
        let coins = if relay.name == "l4" {
            None
        } else {
            asked.clone()
        };
        relay.attach(id, Session::new(program.clone(), coins, i > 0), resume);
    }

    let mut to_close = closed.clone();
    let (limits, pinger) = (cache.limits, program.clone());
    let mut writer = tokio::spawn(async move {
        let mut ping = tokio::time::interval(limits.ping_every);
        ping.tick().await;
        loop {
            tokio::select! {
                _ = ping.tick() => {
                    pinger.pinged.lock().unwrap_or_else(|e| e.into_inner()).get_or_insert_with(Instant::now);
                    if sink.send(Frame::ping(Bytes::new())).await.is_err() {
                        return;
                    }
                }
                out = queue.recv() => {
                    let Some(Out { text, data }) = out else { return };
                    let frame = if text { Frame::text(data) } else { Frame::binary(data) };
                    if sink.send(frame).await.is_err() {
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
    let watcher = tokio::spawn(watch_acks(cache.limits, relays.clone(), program.clone()));

    // when a close began (ours or the program's): the program then has CLOSE_TIMEOUT to finish it
    let mut closing: Option<Instant> = None;
    loop {
        let wait = closing.map_or(Duration::MAX, |at| {
            CLOSE_TIMEOUT.saturating_sub(at.elapsed())
        });
        tokio::select! {
            frame = incoming.next() => {
                let Some(frame) = frame else { break };
                match frame.opcode() {
                    // the program's answer to our close; or its own, whose answer goes out as
                    // we read on (the connection then ends)
                    OpCode::Close if closing.is_some() => break,
                    OpCode::Close => {
                        // nothing goes out after the answer to its close
                        writer.abort();
                        closing = Some(Instant::now());
                    }
                    OpCode::Pong => *program.pinged.lock().unwrap_or_else(|e| e.into_inner()) = None,
                    OpCode::Ping => {}
                    _ if closing.is_some() => {}
                    OpCode::Text => match ack(frame.payload()) {
                        Some(block) => {
                            let mut acked = program.acked.lock().unwrap_or_else(|e| e.into_inner());
                            *acked = Some(acked.map_or(block, |a| a.max(block)));
                        }
                        None => program.close(1008, "only 'ack <block>' is understood"),
                    },
                    _ => program.close(1008, "only 'ack <block>' is understood"),
                }
            }
            _ = closed.changed(), if closing.is_none() => closing = Some(Instant::now()),
            _ = tokio::time::sleep(wait), if closing.is_some() => break,
        }
    }
    for relay in &relays {
        relay.detach(id);
    }
    watcher.abort();
    // our close goes out within the time left; a writer stuck on a program that stopped reading
    // doesn't outlive the connection
    if closed.borrow().is_some() {
        let left = closing.map_or(CLOSE_TIMEOUT, |at| {
            CLOSE_TIMEOUT.saturating_sub(at.elapsed())
        });
        let _ = tokio::time::timeout(left, &mut writer).await;
    }
    writer.abort();
}

/// `ack <block>` (up to 15 digits), else none.
fn ack(payload: &[u8]) -> Option<u64> {
    let digits = std::str::from_utf8(payload).ok()?.strip_prefix("ack ")?;
    if digits.is_empty() || digits.len() > 15 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Close a program whose acks fall too far behind the stream, or that never acks ([`overdue`]).
async fn watch_acks(limits: Limits, relays: Vec<Arc<Relay>>, program: Arc<Program>) {
    let start = Instant::now();
    let mut every = tokio::time::interval(limits.check_every);
    every.tick().await;
    loop {
        every.tick().await;
        let newest = relays.iter().filter_map(|r| r.newest()).max();
        let first = program
            .first_block
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|at| at.duration_since(start).as_secs_f64());
        let acked = *program.acked.lock().unwrap_or_else(|e| e.into_inner());
        let now = start.elapsed().as_secs_f64();
        if let Some(why) = overdue_with(&limits, newest, first, acked, now) {
            program.close(CLOSE_TOO_SLOW, why);
        }
        let pinged = *program.pinged.lock().unwrap_or_else(|e| e.into_inner());
        if pinged.is_some_and(|at| at.elapsed() > limits.pong_within) {
            program.close(1011, "keepalive ping timeout");
        }
    }
}

/// The document, or the bytes a `Range` asks for (spec/l4.md section 2: keyframes are fetched in
/// parts).
fn document(doc: &Doc, range: Option<&str>) -> Reply {
    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "no-store");
    let size = doc.body.len();
    let mut body = doc.body.clone();
    let mut status = StatusCode::OK;
    if let Some((a, b)) = range.and_then(parse_range) {
        let b = b.unwrap_or(usize::MAX).min(size.saturating_sub(1));
        if a >= size || a > b {
            return response
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{size}"))
                .body(Full::new(Bytes::new()))
                .expect("a valid response");
        }
        response = response.header(header::CONTENT_RANGE, format!("bytes {a}-{b}/{size}"));
        body = body.slice(a..=b);
        status = StatusCode::PARTIAL_CONTENT;
    }
    response
        .status(status)
        .header(header::CONTENT_LENGTH, body.len())
        .body(Full::new(body))
        .expect("a valid response")
}

/// `bytes=a-b` or `bytes=a-`: (a, b).
fn parse_range(header: &str) -> Option<(usize, Option<usize>)> {
    let (a, b) = header.strip_prefix("bytes=")?.split_once('-')?;
    let number = |t: &str| {
        (!t.is_empty() && t.bytes().all(|c| c.is_ascii_digit()))
            .then(|| t.parse().ok())
            .flatten()
    };
    let a = number(a)?;
    let b = if b.is_empty() { None } else { Some(number(b)?) };
    Some((a, b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acks() {
        assert_eq!(ack(b"ack 12"), Some(12));
        for bad in [
            &b"ack "[..],
            b"ack -1",
            b"ack 1234567890123456",
            b"ACK 1",
            b"ack 1 ",
        ] {
            assert_eq!(ack(bad), None);
        }
    }

    #[test]
    fn ranges() {
        assert_eq!(parse_range("bytes=0-99"), Some((0, Some(99))));
        assert_eq!(parse_range("bytes=5-"), Some((5, None)));
        assert_eq!(parse_range("bytes=-5"), None);
        assert_eq!(parse_range("items=0-1"), None);
    }

    #[test]
    fn versions() {
        assert_eq!(too_old("datahose-hyperliquid/1.0.0 (python)"), None);
        assert_eq!(
            too_old(concat!(
                "datahose-hyperliquid/",
                env!("CARGO_PKG_VERSION"),
                " (rust)"
            )),
            None
        );
        assert_eq!(too_old("my-own-client/1.0"), None);
        let why = too_old("datahose-hyperliquid/0.9.3 (python)").unwrap();
        assert!(
            why.starts_with("update datahose-hyperliquid to 1.0.0 or newer: 0.9.3"),
            "{why}"
        );
    }

    #[test]
    fn markets_not_served() {
        let names = |n: &[&str]| n.iter().map(|c| (*c).to_owned()).collect::<Vec<_>>();
        let served = names(&["BTC", "ETH"]);
        assert_eq!(
            unserved(&served, &names(&["ETH", "BTCC", "SOL"])),
            ["BTCC", "SOL"]
        );
        assert!(unserved(&served, &names(&["BTC"])).is_empty());
    }
}
