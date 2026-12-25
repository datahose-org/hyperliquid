//! The live source: a Datahose stream over a WebSocket, as books and blocks.
//!
//! It connects, fetches a snapshot (L4, PositionMap: the needed parts of a keyframe) when the
//! stream points to one, applies every block, acks, and reconnects with backoff after any
//! disconnect, resuming where it was (section 5 of spec/l2.md, l4.md and posmap.md). On
//! `wss://` addresses it first looks for the fastest way into Cloudflare's network. A token that
//! is an API key (`dh_...`) is traded for a ticket at the service's `/connect` before every
//! connection (spec/l2.md section 1).

use crate::{
    error::Error,
    fetch::{connect_client, http_client, Fetcher, LiveFetch, Proxying, USER_AGENT},
    kind::{lock, sealed, AnyBlock, DynLane, Kind, L2Kind, L4Kind, Lane, PMKind, Reading},
    routes::{self, Route, DNS},
    stream::{each_tap, now, steady_now, takes, Combine, Stream, Taps},
    tls,
};
use bytes::Bytes;
use datahose_hyperliquid_core::{
    envelope, Address, Book, L4Book, MarketPositions, Message as CoreMessage, Position,
    SnapshotRef, Stopped,
};
use futures::{stream::BoxStream, SinkExt, StreamExt, TryStreamExt};
use rustls::{pki_types::ServerName, ClientConfig};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    sync::mpsc,
    task::JoinHandle,
    time::{sleep, sleep_until, timeout},
};
use tokio_rustls::TlsConnector;
use yawc::{Frame, HttpRequestBuilder, OpCode, Options, WebSocket, WebSocketError};

const LOG: &str = "datahose.hyperliquid.live";
const BACKOFF_MAX_S: f64 = 30.0;
/// No message for this long: the connection is dead (spec/l2.md rule 11).
const SILENCE: Duration = Duration::from_secs(30);
const PING_TIMEOUT: Duration = Duration::from_secs(20);
const PING_EVERY: Duration = Duration::from_secs(20);
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// A process that was suspended (SIGSTOP, laptop sleep) finds its silence deadline past before it
/// has read what came meanwhile, a close included: when the deadline fires this late (not on
/// schedule), it reads for SILENCE_GRACE first.
const SUSPENDED: Duration = Duration::from_millis(500);
const SILENCE_GRACE: Duration = Duration::from_secs(1);
/// Markets per subscription; leave out coins for all of them (on a key for all markets).
pub(crate) const MAX_COINS: usize = 1000;
pub(crate) const TOKEN_ENV: &str = "DATAHOSE_TOKEN";
/// An API key: traded for a ticket at `/connect` (spec/l2.md section 1).
const KEY_PREFIX: &str = "dh_";
const MAX_SLOT: usize = 64;
/// Close codes that end a connection for good: its API key no longer gives it.
fn access_closed(code: u16) -> Option<&'static str> {
    match code {
        4011 => Some("superseded"),
        4012 => Some("revoked"),
        4013 => Some("subscription_expired"),
        _ => None,
    }
}
/// The stream address of a `/connect` address: `https://` becomes `wss://`.
fn stream_address(connect: &str) -> String {
    let address = connect.trim_end_matches('/').trim_end_matches("/connect");
    match address.split_once("://") {
        Some(("https", rest)) => format!("wss://{rest}"),
        Some(("http", rest)) => format!("ws://{rest}"),
        _ => address.to_owned(),
    }
}
/// Why a stream refused for its token (HTTP 401) can't be read: only a token set anew helps.
#[doc(hidden)]
pub fn token_refusal(had_token: bool) -> String {
    if had_token {
        format!("the server refused the token (HTTP 401): check {TOKEN_ENV}")
    } else {
        format!("this stream needs a token (HTTP 401): set {TOKEN_ENV}")
    }
}

/// What the user can do about a refusal of an API key (spec/l2.md section 1), added to
/// `AccessRefused`'s message.
fn access_advice(error: &str, key: Option<&str>) -> String {
    let copies = key.map_or(0, |key| key.matches(KEY_PREFIX).count());
    if error == "invalid_key" && copies > 1 {
        // pasted twice: easy at a hidden prompt
        return format!(
            ". What to do: the key holds {KEY_PREFIX} {copies} times, it was probably pasted more than once: keep one copy"
        );
    }
    let advice = match error {
        "invalid_key" => "check the key (in DATAHOSE_TOKEN, unless the program passes it): it starts with dh_",
        "revoked" => "this key no longer works: ask Datahose for a new one",
        "subscription_expired" => "the subscription behind this key has ended: renew it to continue",
        "not_yet_valid" => "the subscription behind this key hasn't started yet: try again once it has",
        "stream_not_entitled" => {
            "the key doesn't include this stream: ask only for the streams it covers \
             (a key gives L2 with PositionMap, L4 with PositionMap, or PositionMap alone)"
        }
        "too_many_coins" => "the key is for a number of markets: name at most that many in coins (--coins)",
        "wrong_endpoint" => "the key belongs to another Datahose address: connect to the one named",
        "superseded" => {
            "another program connected with the same key (or the same slot name) and took this connection's place; \
             to run more programs than the key allows connections, let them share one through a cache process (datahose cache)"
        }
        _ => return String::new(),
    };
    format!(". What to do: {advice}")
}
/// Client → server, every second: the last block received (spec/l2.md rule 9).
const ACK_EVERY: Duration = Duration::from_secs(1);
/// Close code: this client version can no longer read the stream.
const CLOSE_TOO_OLD: u16 = 4010;

/// Messages have no size limit (spec/l2.md section 1); yawc doubles its limit, so not `MAX`.
const NO_LIMIT: usize = usize::MAX / 4;
/// What the server answered to the upgrade request is kept up to this size.
const ANSWER_MAX: usize = 16_384;

trait Socket: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Socket for T {}
type Ws = WebSocket<Recorded>;

/// The connection, keeping what the server answered to the upgrade request: for a refused one,
/// yawc gives only the status, and the reason is in the body.
struct Recorded {
    io: Box<dyn Socket>,
    answer: Arc<Mutex<Vec<u8>>>,
    done: Arc<AtomicBool>,
}

impl AsyncRead for Recorded {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let from = buf.filled().len();
        let read = Pin::new(&mut self.io).poll_read(cx, buf);
        if !self.done.load(Ordering::Relaxed) {
            let mut answer = lock(&self.answer);
            let room = ANSWER_MAX.saturating_sub(answer.len());
            let got = &buf.filled()[from..];
            answer.extend_from_slice(&got[..got.len().min(room)]);
        }
        read
    }
}

impl AsyncWrite for Recorded {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// The body of an HTTP answer, as far as it came with its head.
fn body_of(answer: &[u8]) -> Vec<u8> {
    answer
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map_or_else(Vec::new, |end| answer[end + 4..].to_vec())
}

/// How a live stream is made (Python's keyword arguments).
#[derive(Clone, Debug)]
pub struct LiveOptions {
    /// The markets to keep; none or empty: all.
    pub coins: Option<Vec<String>>,
    /// Address of the stream; default: the stream's own service. A cache process's address works
    /// the same. A `ws://` address that isn't on this machine is refused unless
    /// `insecure_plain` is set; it then warns.
    pub url: Option<String>,
    /// Access token, sent in the `Authorization` header; none: the `DATAHOSE_TOKEN` environment
    /// variable, if set. An empty token sends none. An API key (`dh_...`) is traded for a
    /// ticket at the service's `/connect` before every connection.
    pub token: Option<String>,
    /// With an API key, the name of this connection among the key's (its `conn_id`, 1–64
    /// characters): a new connection of the same name takes the place of the old one at once.
    /// None: a random name, the same on every reconnect of this stream.
    pub slot: Option<String>,
    /// Without a pong for this long the connection counts as dead (none: never).
    pub ping_timeout: Option<Duration>,
    /// Without any message for this long the connection counts as dead too (none: never).
    pub silence_timeout: Option<Duration>,
    /// Look for a faster way into Cloudflare's network than the address DNS gives (a few
    /// seconds about once a day, cached).
    pub route_search: bool,
    /// Connect to this address first instead. DNS is always the fallback.
    pub connect_ip: Option<String>,
    /// Allow unencrypted `ws://` and `http://` off this machine.
    pub insecure_plain: bool,
    /// L4: false leaves the blocks' book diffs and order statuses out (spec/api.md section 5).
    pub events: bool,
}

impl Default for LiveOptions {
    fn default() -> Self {
        Self {
            coins: None,
            url: None,
            token: None,
            slot: None,
            ping_timeout: Some(PING_TIMEOUT),
            silence_timeout: Some(SILENCE),
            route_search: true,
            connect_ip: None,
            insecure_plain: false,
            events: true,
        }
    }
}

/// A reconnecting WebSocket client of one stream.
pub struct Live<K: Kind> {
    lane: Lane<K>,
    base: String,
    url: String,
    /// Without brackets around an IPv6 address: as TCP and TLS take it.
    host: String,
    port: u16,
    secure: bool,
    token: Option<String>,
    /// An API key, sent to `/connect` only.
    key: Option<String>,
    slot: String,
    streams: Vec<&'static str>,
    ping_timeout: Option<Duration>,
    silence_timeout: Option<Duration>,
    route_search: bool,
    connect_ip: Option<String>,
    insecure_plain: bool,
    http: reqwest::Client,
    /// `/connect`: no redirects
    connect_http: reqwest::Client,
    /// The reading of the proxy setting the stream's clients were made with.
    proxying: Proxying,
    /// `/connect` of the stream's service, from the parsed address
    connect_url: String,
    tls: Arc<ClientConfig>,
    io: Mutex<Io>,
    taps: Mutex<Taps>,
}

/// The live L2 stream.
pub type L2Stream = Live<L2Kind>;
/// The live L4 stream; its keyframes come with the subscribed markets' parts only.
pub type L4Stream = Live<L4Kind>;
/// The live PositionMap stream; its keyframes come with the subscribed markets' parts only.
pub type PMStream = Live<PMKind>;

#[derive(Default)]
struct Io {
    connected_at: f64,
    /// The last connection attempt got HTTP 401: the token is missing or wrong.
    refused: bool,
    /// A 401 ends `blocks` with `AccessRefused` (`Source::blocks_until_refused`) instead of a
    /// slow retry.
    stop_on_refused: bool,
    /// The way in of the current connection.
    route: Option<Route>,
    reconnects: u64,
    bytes_received: u64,
    routes: Vec<Route>,
    routes_at: Option<Instant>,
}

/// Percent-encoded as UTF-8, everything but letters, digits and `-._~`.
fn quote(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A `/connect` answer: a ticket or a refusal, never more.
const CONNECT_ANSWER_MAX: usize = 1 << 16;

/// An answer's body as it comes, refused once it is larger than `limit` (before anything parses it).
async fn bounded(mut answer: reqwest::Response, limit: usize) -> Result<Bytes, String> {
    let mut body = Vec::new();
    while let Some(chunk) = answer.chunk().await.map_err(crate::http_error)? {
        if body.len() + chunk.len() > limit {
            return Err(format!("an answer larger than {limit} bytes"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(body))
}

/// Subscriber URL of `streams` (one, or two on one connection); market names are
/// percent-encoded (outcome markets start with `#`).
pub(crate) fn subscribe_url(
    base: &str,
    streams: &[&str],
    coins: Option<&[String]>,
) -> Result<String, Error> {
    let names: Vec<String> = streams.iter().map(|s| quote(s)).collect();
    // an address may end in /
    let mut url = format!(
        "{}/subscribe?streams={}",
        base.trim_end_matches('/'),
        names.join(",")
    );
    if let Some(coins) = coins.filter(|c| !c.is_empty()) {
        let coins: BTreeSet<&String> = coins.iter().collect();
        if coins.len() > MAX_COINS {
            return Err(Error::ValueError(format!(
                "at most {MAX_COINS} markets per subscription; leave out coins to get all markets (on a key for all markets)"
            )));
        }
        let coins: Vec<String> = coins.into_iter().map(|c| quote(c)).collect();
        url += &format!("&coins={}", coins.join(","));
    }
    // as sent: the path and query, what the base's path holds beyond ASCII percent-encoded
    let target = url::Url::parse(&url).map_or(url.len(), |u| u[url::Position::BeforePath..].len());
    if target + RESUME_MAX.len() > MAX_URL {
        // long market names: more than the server takes (and over 64 KiB, the handshake would panic)
        return Err(Error::ValueError(format!(
            "the market names make the subscription longer than {MAX_URL} characters; leave out coins to get all markets (on a key for all markets)"
        )));
    }
    Ok(url)
}

/// The longest subscription request target, path and query as sent (as Python's): Cloudflare in front
/// of the server takes URLs up to 16 KB, the cache takes as much.
const MAX_URL: usize = 16_000;

/// What a reconnect adds to the subscription address (rule 10), at its longest.
const RESUME_MAX: &str = "&from=18446744073709551615";

/// An IPv6 address in brackets, as a URL holds it.
fn bracketed(ip: &str) -> String {
    if ip.contains(':') && !ip.starts_with('[') {
        format!("[{ip}]")
    } else {
        ip.to_owned()
    }
}

/// Server text made safe for a log: control characters become spaces, cut at 1000 characters.
pub(crate) fn printable(text: &str) -> String {
    let cut = text.chars().nth(1000).is_some();
    let mut out: String = text
        .chars()
        .take(if cut { 997 } else { 1000 })
        .map(|c| {
            if c.is_control() || (c.is_whitespace() && c != ' ') {
                ' '
            } else {
                c
            }
        })
        .collect();
    if cut {
        out.push_str("...");
    }
    out
}

/// A WebSocket address both clients read and send alike, else `Error::ValueError` that doesn't
/// repeat it: `ws://` or `wss://`; a host in ASCII: a name (a name beyond ASCII written as
/// punycode, `xn--`: the clients' IDNA rules differ), an IPv4 address in full (`127.1`: the URL
/// parser reads it, Python's doesn't) or an IPv6 one in brackets; a port from 1 to 65535; a path
/// of URL characters (no space, nothing beyond ASCII) without dot segments (the URL parser removes
/// them, `%2e` too). No user or password (they would go to `/connect` and a proxy; the access
/// token is the way in), no query or fragment (`/subscribe` and its query follow the path). As
/// Python's `check_ws_address`.
#[doc(hidden)]
pub fn check_ws_address(url: &str) -> Result<(), Error> {
    let refused = || {
        Error::ValueError(
            "not a WebSocket address both clients take: ws:// or wss://, a host in ASCII (punycode \
             for a name beyond ASCII, an IPv4 address in full), a port from 1 to 65535, a path \
             without spaces or dot segments; no user or password (give the access token \
             instead), query or fragment"
                .into(),
        )
    };
    let lower = url.get(..6).unwrap_or(url).to_ascii_lowercase();
    let rest = if lower.starts_with("wss://") {
        &url[6..]
    } else if lower.starts_with("ws://") {
        &url[5..]
    } else {
        return Err(refused());
    };
    let (authority, path) = rest.find('/').map_or((rest, ""), |i| rest.split_at(i));
    let (host_ok, port) = if let Some(inner) = authority.strip_prefix('[') {
        let (ip, after) = inner.split_once(']').ok_or_else(refused)?;
        (ip.parse::<std::net::Ipv6Addr>().is_ok(), after)
    } else {
        let i = authority.find(':').unwrap_or(authority.len());
        let (name, after) = authority.split_at(i);
        let chars_ok = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c));
        // a name ending in a number is an IPv4 address: in full
        let last = name
            .strip_suffix('.')
            .unwrap_or(name)
            .rsplit('.')
            .next()
            .unwrap_or("");
        let last = last.as_bytes(); // bytes: a name beyond ASCII is refused, not cut inside a character
        let numeric = (!last.is_empty() && last.iter().all(u8::is_ascii_digit))
            || (last.len() >= 2
                && last[..2].eq_ignore_ascii_case(b"0x")
                && last[2..].iter().all(u8::is_ascii_hexdigit));
        let in_full = || {
            name.parse::<std::net::Ipv4Addr>()
                .is_ok_and(|ip| ip.to_string() == name)
        };
        (chars_ok && (!numeric || in_full()), after)
    };
    let port_ok = port.is_empty()
        || port.strip_prefix(':').is_some_and(|p| {
            (1..=5).contains(&p.len())
                && p.bytes().all(|b| b.is_ascii_digit())
                && p.parse::<u16>().is_ok_and(|n| n != 0)
        });
    let path_ok = path
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || "._~!$&'()*+,;=:@/%-".contains(c))
        && path.split('/').all(|segment| {
            let segment = segment.replace("%2e", ".").replace("%2E", ".");
            segment != "." && segment != ".."
        });
    if !host_ok || !port_ok || !path_ok {
        return Err(refused());
    }
    Ok(())
}

impl<K: Kind> Live<K> {
    pub fn new(options: LiveOptions) -> Result<Self, Error> {
        let base = options.url.clone().unwrap_or_else(|| K::URL.to_owned());
        check_ws_address(&base)?; // first: a refusal below shows its host
        tls::check_url(&base, options.insecure_plain)?;
        let parsed = url::Url::parse(&base).map_err(|e| {
            Error::ValueError(format!(
                "not an address: {} ({e})",
                crate::address_shown(&base)
            ))
        })?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            // the access token is the way in, never a user and password in the address (they
            // would go along to /connect and through a proxy)
            return Err(Error::ValueError(
                "a stream address carries no user or password: give the access token instead"
                    .into(),
            ));
        }
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(Error::ValueError(format!(
                "not a WebSocket address (ws:// or wss://): {}",
                crate::address_shown(&base)
            )));
        }
        let host = match parsed.host() {
            Some(url::Host::Domain(d)) => d.to_owned(),
            Some(url::Host::Ipv4(ip)) => ip.to_string(),
            Some(url::Host::Ipv6(ip)) => ip.to_string(),
            None => {
                return Err(Error::ValueError(format!(
                    "an address without a host: {}",
                    crate::address_shown(&base)
                )))
            }
        };
        let secure = parsed.scheme() == "wss";
        // from the parsed address, not the text: `WSS://` and `ws:/host` are what the parser makes of them
        let mut connect = parsed.clone();
        connect
            .set_scheme(if secure { "https" } else { "http" })
            .map_err(|()| {
                Error::ValueError(format!("not an address: {}", crate::address_shown(&base)))
            })?;
        connect.set_query(None);
        connect.set_fragment(None);
        let path = format!("{}/connect", connect.path().trim_end_matches('/'));
        connect.set_path(&path);
        let connect_url = connect.to_string();
        let port = parsed.port_or_known_default().unwrap_or(443);
        let lane = Lane::<K>::new(options.coins, options.events);
        let url = subscribe_url(&base, &[K::STREAM], lane.coins().as_deref())?;
        let token = options
            .token
            .or_else(|| std::env::var(TOKEN_ENV).ok())
            .filter(|t| !t.is_empty()); // kept out of the URL, which ends up in logs
        if let Some(token) = &token {
            if reqwest::header::HeaderValue::from_str(&format!("Bearer {token}")).is_err() {
                return Err(Error::ValueError(format!(
                    "the access token holds characters an HTTP header can't (a line break?): check {TOKEN_ENV}"
                )));
            }
        }
        let (key, token) = match token {
            Some(t) if t.starts_with(KEY_PREFIX) => (Some(t), None),
            other => (None, other),
        };
        if options
            .slot
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.chars().count() > MAX_SLOT)
        {
            return Err(Error::ValueError(format!("slot: 1-{MAX_SLOT} characters")));
        }
        let slot = options
            .slot
            .unwrap_or_else(|| format!("rs-{:016x}", rand::random::<u64>()));
        // an IP address as dialled (no brackets, in full), else refused without repeating it (it
        // may be shown in a log); an IPv6 one may come in brackets, none with a scope (as Python)
        let connect_ip = match options.connect_ip.as_deref() {
            None => None,
            Some(ip) => {
                let inner = ip
                    .strip_prefix('[')
                    .and_then(|i| i.strip_suffix(']'))
                    .unwrap_or(ip);
                let parsed = inner
                    .parse::<std::net::IpAddr>()
                    .map_err(|_| Error::ValueError("connect_ip is an IP address".into()))?;
                Some(parsed.to_string())
            }
        };
        if let Some(ip) = connect_ip.as_deref().filter(|_| !secure) {
            // the address connected to, not the URL's, decides whether plain is allowed
            tls::check_url(&format!("ws://{}", bracketed(ip)), options.insecure_plain)?;
        }
        let proxying = Proxying::read(); // one reading for the stream's clients and their checks
        Ok(Self {
            lane,
            route_search: options.route_search && routes::search_possible(&base),
            base,
            url,
            host,
            port,
            secure,
            token,
            key,
            slot,
            streams: vec![K::STREAM],
            ping_timeout: options.ping_timeout,
            silence_timeout: options.silence_timeout,
            connect_ip,
            insecure_plain: options.insecure_plain,
            http: http_client(options.insecure_plain, &proxying)?,
            connect_http: connect_client(&proxying)?,
            proxying,
            connect_url,
            tls: tls::client_config()?,
            io: Mutex::new(Io::default()),
            taps: Mutex::new(Vec::new()),
        })
    }

    fn io(&self) -> MutexGuard<'_, Io> {
        lock(&self.io)
    }

    /// The last connection attempt was refused for its token (HTTP 401): it is missing or
    /// wrong. The stream keeps trying, slowly; a program that can't wait (a cache process) stops.
    #[doc(hidden)]
    pub fn refused(&self) -> bool {
        self.io().refused
    }

    /// From now on a refusal of the token (HTTP 401) ends `blocks` with `AccessRefused`
    /// instead of a slow retry.
    #[doc(hidden)]
    pub fn stop_on_refused(&self) {
        self.io().stop_on_refused = true;
    }

    /// A token was given (or found in the environment).
    #[doc(hidden)]
    pub fn has_token(&self) -> bool {
        self.token.is_some()
    }

    /// The stream's address, without its query.
    #[doc(hidden)]
    pub fn base(&self) -> &str {
        &self.base
    }

    /// The way in of the current connection: the address (none: the one DNS gives), the
    /// Cloudflare location it enters at (none if unknown) and how far it is in ms.
    #[doc(hidden)]
    pub fn way_in(&self) -> Option<(Option<String>, Option<String>, f64)> {
        self.io().route.as_ref().map(|r| {
            let ip = (r.ip != crate::routes::DNS).then(|| r.ip.clone());
            let colo = (!r.colo.is_empty()).then(|| r.colo.clone());
            (ip, colo, r.rtt_ms)
        })
    }

    fn live_fetch(&self, lane: &dyn DynLane) -> LiveFetch {
        LiveFetch {
            http: self.http.clone(),
            proxying: self.proxying.clone(),
            plain: self.insecure_plain,
            stream: lane.stream(),
            coins: lane.coins(),
        }
    }

    async fn route_list(&self) -> Vec<Route> {
        let (empty, stale) = {
            let io = self.io();
            let stale = io
                .routes_at
                .is_none_or(|at| at.elapsed() > routes::CACHE_TTL);
            (io.routes.is_empty(), stale)
        };
        if empty || (self.route_search && stale) {
            self.io().routes_at = Some(Instant::now());
            let found = if let Some(ip) = &self.connect_ip {
                vec![Route::plain(ip), Route::plain(DNS)]
            } else if self.route_search {
                log::info!(target: LOG, "looking for the fastest way to {} (a few seconds, about once a day)", self.host);
                routes::cached_routes(&self.host, &self.http).await
            } else {
                vec![Route::plain(DNS)]
            };
            self.io().routes = found;
        }
        self.io().routes.clone()
    }

    /// The WebSocket over `route`, with the stream's host name for TLS and the Host header;
    /// offers `permessage-deflate` (spec/l2.md section 1).
    async fn connect(&self, url: &str, route: &Route, bearer: Option<&str>) -> Result<Ws, Refused> {
        let failed = |e: &dyn std::fmt::Display| Refused::Failed(e.to_string());
        let tcp = if route.ip == DNS {
            TcpStream::connect((self.host.as_str(), self.port)).await
        } else {
            TcpStream::connect((route.ip.as_str(), self.port)).await
        }
        .map_err(|e| failed(&e))?;
        tcp.set_nodelay(true).map_err(|e| failed(&e))?;
        let io: Box<dyn Socket> = if self.secure {
            let name = ServerName::try_from(self.host.clone()).map_err(|e| failed(&e))?;
            let tls = TlsConnector::from(self.tls.clone());
            Box::new(tls.connect(name, tcp).await.map_err(|e| failed(&e))?)
        } else {
            Box::new(tcp)
        };
        let answer: Arc<Mutex<Vec<u8>>> = Arc::default();
        let done = Arc::new(AtomicBool::new(false));
        let io = Recorded {
            io,
            answer: answer.clone(),
            done: done.clone(),
        };
        let options = Options {
            max_payload_read: Some(NO_LIMIT),
            max_read_buffer: Some(NO_LIMIT),
            // frames are already compressed (spec/l2.md section 1)
            compression: None,
            ..Options::default()
        };
        let mut request = HttpRequestBuilder::new().header("User-Agent", USER_AGENT);
        if let Some(token) = bearer {
            request = request.header("Authorization", format!("Bearer {token}"));
        }
        let url = url::Url::parse(url).map_err(|e| failed(&e))?;
        let opened = WebSocket::handshake_with_request(url, io, options, request).await;
        done.store(true, Ordering::Relaxed);
        match opened {
            Ok(ws) => Ok(ws),
            Err(WebSocketError::InvalidStatusCode(status)) => {
                Err(Refused::Status(status, body_of(&lock(&answer))))
            }
            Err(e) => Err(failed(&e)),
        }
    }

    /// Trade the API key for a ticket (spec/l2.md section 1).
    async fn ticket(&self, key: &str) -> Result<String, Refused> {
        let mut body = serde_json::json!({"streams": self.streams, "conn_id": self.slot, "client": USER_AGENT});
        if let Some(coins) = self.lane.coins().filter(|c| !c.is_empty()) {
            body["coins"] = serde_json::json!(coins.iter().collect::<BTreeSet<_>>());
        }
        if let Some(stopped) = self.proxying.unusable(&self.connect_url) {
            return Err(Refused::Stopped(stopped));
        }
        let failed =
            |e: &dyn std::fmt::Display| Refused::Failed(format!("could not get a ticket: {e}"));
        let answer = self
            .connect_http
            .post(&self.connect_url)
            .header("Authorization", format!("Bearer {key}"))
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| failed(&crate::http_error(e)))?;
        let status = answer.status().as_u16();
        let text = match bounded(answer, CONNECT_ANSWER_MAX).await {
            Ok(text) => text,
            Err(e) if status == 200 => return Err(failed(&e)),
            Err(_) => Bytes::new(), // unreadable or too large: the status still counts
        };
        let json: serde_json::Value = serde_json::from_slice(&text).unwrap_or_default();
        let field = |name: &str| json.get(name).and_then(|v| v.as_str()).map(str::to_owned);
        if status != 200 {
            let mut message = field("message").unwrap_or_else(|| format!("HTTP {status}"));
            if let Some(endpoint) = field("endpoint") {
                // wrong_endpoint: the key's /connect, as the stream address it comes from
                message += &format!(
                    " (the key's address: {})",
                    crate::address_shown(&stream_address(&endpoint))
                );
            }
            return Err(Refused::Connect(
                status,
                field("error").unwrap_or_else(|| "unknown".into()),
                printable(&message),
            ));
        }
        let ticket =
            field("ticket").ok_or_else(|| failed(&"/connect answered without a ticket"))?;
        // the ticket goes into a header: one it can't carry is the server's error, never repeated
        if reqwest::header::HeaderValue::from_str(&format!("Bearer {ticket}")).is_err() {
            return Err(failed(
                &"/connect answered with a ticket an HTTP header can't carry",
            ));
        }
        Ok(ticket)
    }

    /// Connect over the first way in that works; DNS is always last, and its error is returned.
    /// An HTTP answer through an address of our own isn't taken for the server's: some Cloudflare
    /// addresses answer every request for a host they don't serve with a refusal of their own
    /// (403), so the next way is tried, and once one connects the addresses that refused are
    /// dropped. When DNS refuses too, its answer is the server's and the addresses stay.
    async fn open(&self, resume: Option<u64>) -> Result<(Ws, Route), Refused> {
        let url = match resume {
            None => self.url.clone(),
            Some(block) => format!("{}&from={block}", self.url),
        };
        // a ticket for this connection; the key itself never goes to /subscribe
        let ways = self.route_list().await; // first: a route search must not use up the ticket's minute
        let bearer = match &self.key {
            Some(key) => Some(self.ticket(key).await?),
            None => self.token.clone(),
        };
        let mut refused_by: Vec<(Route, u16)> = Vec::new();
        for route in ways {
            let result = timeout(OPEN_TIMEOUT, self.connect(&url, &route, bearer.as_deref()))
                .await
                .unwrap_or_else(|_| Err(Refused::Failed("timed out".into())));
            match result {
                Ok(ws) => {
                    for (bad, status) in &refused_by {
                        log::warn!(target: LOG, "{} answered HTTP {status} for {} without serving it: not used again", bad.ip, self.host);
                        self.drop_route(bad);
                    }
                    return Ok((ws, route));
                }
                Err(Refused::Status(status, _)) if route.ip != DNS => {
                    log::info!(target: LOG, "via {} the answer was HTTP {status}, trying the next way", route.ip);
                    refused_by.push((route, status));
                }
                // the server's own answer
                Err(
                    refused @ (Refused::Status(..) | Refused::Connect(..) | Refused::Stopped(_)),
                ) => return Err(refused),
                Err(refused) if route.ip == DNS => return Err(refused),
                Err(Refused::Failed(e)) => {
                    log::warn!(target: LOG, "could not connect via {} ({e}), trying the next way", route.ip);
                    self.drop_route(&route);
                }
            }
        }
        Err(Refused::Failed("no way to connect".into()))
    }

    /// Stop using a way in that didn't work; a searched one is looked for again next time.
    fn drop_route(&self, route: &Route) {
        self.io().routes.retain(|r| r != route);
        if self.route_search {
            routes::forget(&self.host);
        }
    }

    /// The blocks of `lanes` (this stream's first, then the one `Combined` adds), each lane's
    /// from its own state, in the order the connection delivers them.
    fn play<'a>(&'a self, lanes: Vec<&'a dyn DynLane>) -> BoxStream<'a, Result<AnyBlock, Error>> {
        let fetchers: Vec<LiveFetch> = lanes.iter().map(|lane| self.live_fetch(*lane)).collect();
        let names: Vec<&'static str> = lanes.iter().map(|lane| lane.stream()).collect();
        Box::pin(async_stream::try_stream! {
            let _reading = Reading::claim(&lanes)?;
            let mut backoff: f64 = 1.0;
            loop {
                // In sync: the last applied block, to ask for the blocks after it (rule 10).
                // Two streams: the older of those in sync (the other ignores the blocks it has).
                let resume = lanes.iter().filter(|l| l.synced()).filter_map(|l| l.block()).min();
                match self.open(resume).await {
                    Err(Refused::Status(400, body)) => {
                        let why = format!(
                            "the server refused the request (HTTP 400): {}",
                            printable(&String::from_utf8_lossy(&body))
                        );
                        log::error!(target: LOG, "{why}");
                        Err(Error::Stopped(Stopped::RequestRefused(why)))?;
                    }
                    Err(Refused::Stopped(stopped)) => {
                        log::error!(target: LOG, "{}", Error::Stopped(stopped.clone()));
                        Err(Error::Stopped(stopped))?;
                    }
                    Err(Refused::Connect(400, _, message)) => {
                        let why = format!("the server refused the request (/connect, HTTP 400): {message}");
                        log::error!(target: LOG, "{why}");
                        Err(Error::Stopped(Stopped::RequestRefused(why)))?;
                    }
                    Err(Refused::Connect(401 | 403, error, message)) => {
                        // retrying won't help: tell the user
                        let message = format!("the server refused the API key ({error}): {message}{}", access_advice(&error, self.key.as_deref()));
                        log::error!(target: LOG, "{message}");
                        Err(Error::Stopped(Stopped::AccessRefused { error, message }))?;
                    }
                    Err(Refused::Connect(status, error, message)) => {
                        // 409, 429, 503: retried with backoff
                        if status == 409 || status == 429 || status >= 500 {
                            log::warn!(target: LOG, "could not get a ticket: HTTP {status} {error}: {message}");
                        } else {
                            // outside the protocol (a redirect, 404): retried too, but someone should look
                            log::error!(target: LOG, "could not get a ticket, unexpected answer: HTTP {status} {error}: {message}");
                        }
                    }
                    Err(Refused::Status(401, _)) if self.key.is_some() => {
                        log::warn!(target: LOG, "the server refused the ticket (HTTP 401), getting a new one");
                    }
                    Err(Refused::Status(401, _)) => {
                        // retrying slowly: a new token may be set on the server's side
                        backoff = BACKOFF_MAX_S;
                        self.io().refused = true;
                        if self.token.is_some() {
                            log::error!(target: LOG, "the server refused the token (HTTP 401): check {TOKEN_ENV}");
                        } else {
                            log::error!(target: LOG, "this stream needs a token (HTTP 401): set the {TOKEN_ENV} environment variable");
                        }
                        if self.io().stop_on_refused {
                            let message = token_refusal(self.token.is_some());
                            Err(Error::Stopped(Stopped::AccessRefused { error: "unauthorized".into(), message }))?;
                        }
                    }
                    Err(Refused::Status(status, _)) => {
                        log::warn!(target: LOG, "disconnected: server rejected WebSocket connection: HTTP {status}");
                    }
                    Err(Refused::Failed(e)) => log::warn!(target: LOG, "disconnected: {e}"),
                    Ok((ws, route)) => {
                        let resuming = resume.map_or(String::new(), |b| format!(", resuming after block {b}"));
                        log::info!(target: LOG, "connected to {} via {}{resuming}", crate::address_shown(&self.url), route.describe());
                        let connected_at = now();
                        self.io().connected_at = connected_at;
                        self.io().route = Some(route.clone());
                        self.io().refused = false;
                        for lane in &lanes {
                            lane.connected(resume.is_some());
                        }
                        each_tap(&self.taps, |tap| tap.connected(connected_at));
                        // read the stream while a snapshot downloads: its messages are buffered
                        // meanwhile; a download per stream the connection carries
                        let mut session = Session::start(ws, self.ping_timeout, lanes.len());
                        loop {
                            match session.wait(self.silence_timeout).await {
                                Wake::Fetched(i, reference, content) => {
                                    let content = match content {
                                        Ok(content) => content,
                                        Err(e) => {
                                            session.stop();
                                            Err(e)?;
                                            unreachable!()
                                        }
                                    };
                                    // each buffered block applied once the one before is taken
                                    let loaded = lanes[i].load(&reference, content.as_deref(), now());
                                    // the taps get what the client got: none for what it couldn't use
                                    let tapped = match &loaded {
                                        Ok((_, false)) => None,
                                        _ => content.as_deref(),
                                    };
                                    each_tap(&self.taps, |tap| tap.fetched(&reference, tapped, now(), names[i]));
                                    if loaded.is_err() {
                                        session.stop();
                                    }
                                    for block in loaded?.0 {
                                        backoff = 1.0;
                                        yield block;
                                        session.heard = Instant::now(); // time the program spent with the block isn't silence
                                    }
                                    // a failure may take a reference that came meanwhile
                                    session.refetch(i, lanes[i], &fetchers[i]);
                                }
                                Wake::Message(message, received) => {
                                    session.heard = Instant::now(); // every message counts (rule 11)
                                    let env = if message.opcode() == OpCode::Text {
                                        match std::str::from_utf8(message.payload()) {
                                            Ok(text) => envelope(CoreMessage::Text(text)),
                                            Err(_) => {
                                                log::error!(target: LOG, "a text message that isn't UTF-8, ignored");
                                                continue;
                                            }
                                        }
                                    } else {
                                        envelope(CoreMessage::Binary(message.payload()))
                                    };
                                    self.io().bytes_received += env.raw().len() as u64;
                                    each_tap(&self.taps, |tap| tap.message(&env, received));
                                    let owner = env.owner(names[0]);
                                    let mut got = Vec::new();
                                    for (i, lane) in lanes.iter().enumerate() {
                                        // each stream takes its own messages, not the other's
                                        if takes(owner, names[i], &names) {
                                            // the connection's notices are logged once
                                            let fed = lane.feed(&env, received, owner.is_none() && i > 0);
                                            if fed.is_err() {
                                                session.stop();
                                            }
                                            got.push(fed?);
                                            session.refetch(i, *lane, &fetchers[i]);
                                        }
                                    }
                                    // the server closes clients whose acks fall behind; the last
                                    // block received, so a client waiting for a snapshot isn't
                                    // taken for a slow one
                                    let last = lanes.iter().filter_map(|l| l.received()).max();
                                    if let Some(last) = last.filter(|_| session.acked_at.elapsed() >= ACK_EVERY) {
                                        session.acked_at = Instant::now();
                                        session.ack(last);
                                    }
                                    for block in got.into_iter().flatten() {
                                        backoff = 1.0;
                                        yield block;
                                        session.heard = Instant::now();
                                    }
                                }
                                Wake::Silence(after) => {
                                    log::warn!(target: LOG, "disconnected: no message for {} s", after.as_secs_f64());
                                    break;
                                }
                                Wake::Closed(code, reason) if code == CLOSE_TOO_OLD => {
                                    // reconnecting won't help
                                    let mut why = format!(
                                        "datahose-hyperliquid {} can no longer read the stream; please update it",
                                        env!("CARGO_PKG_VERSION")
                                    );
                                    if !reason.is_empty() {
                                        why += &format!(" (server: {})", printable(&reason));
                                    }
                                    log::error!(target: LOG, "{why}");
                                    session.stop();
                                    Err(Error::Stopped(Stopped::ClientTooOld(why)))?;
                                }
                                Wake::Closed(code, reason) if access_closed(code).is_some() => {
                                    // the key no longer gives this connection
                                    let error = access_closed(code).unwrap_or_default().to_owned();
                                    let message = format!("the server closed the connection ({error}): {}{}", printable(&reason), access_advice(&error, None));
                                    log::error!(target: LOG, "{message}");
                                    session.stop();
                                    Err(Error::Stopped(Stopped::AccessRefused { error, message }))?;
                                }
                                Wake::Closed(code, reason) => {
                                    log::warn!(target: LOG, "disconnected: received {code} ({})", printable(&reason));
                                    break;
                                }
                                Wake::Failed(e) => {
                                    log::warn!(target: LOG, "disconnected: {e}");
                                    break;
                                }
                            }
                        }
                    }
                }
                self.io().reconnects += 1;
                sleep(Duration::from_secs_f64(backoff * (0.5 + rand::random::<f64>()))).await;
                backoff = (backoff * 2.0).min(BACKOFF_MAX_S);
            }
        })
    }
}

enum Refused {
    /// The server answered the handshake with this HTTP status and body.
    Status(u16, Vec<u8>),
    /// `/connect` refused the API key: HTTP status, the server's code and message.
    Connect(u16, String, String),
    Failed(String),
    /// Reconnecting won't change it (a proxy setting that can't be used).
    Stopped(Stopped),
}

enum Wake {
    Fetched(usize, SnapshotRef, Result<Option<Vec<u8>>, Error>),
    /// A message, with when the socket read it.
    Message(Frame, f64),
    Silence(Duration),
    Closed(u16, String),
    Failed(String),
}

enum Event {
    /// A text or binary message, decompressed, with when it was read.
    Message(Frame, f64),
    Closed(u16, String),
    Failed(String),
}

type FetchTask = JoinHandle<Result<Option<Vec<u8>>, Error>>;

/// One connection: its socket (read by a task of its own, which also answers and sends pings),
/// and the downloads of the streams it carries.
struct Session {
    events: mpsc::UnboundedReceiver<Event>,
    acks: mpsc::UnboundedSender<String>,
    io: JoinHandle<()>,
    fetch: Vec<Option<(SnapshotRef, FetchTask)>>,
    heard: Instant,
    acked_at: Instant,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Session {
    /// End the connection and its downloads.
    fn stop(&mut self) {
        self.io.abort();
        for (_, task) in self.fetch.iter().flatten() {
            task.abort();
        }
    }

    fn start(ws: Ws, ping_timeout: Option<Duration>, lanes: usize) -> Self {
        let (events_in, events) = mpsc::unbounded_channel();
        let (acks, acks_out) = mpsc::unbounded_channel();
        let io = tokio::spawn(socket(ws, ping_timeout, events_in, acks_out));
        Self {
            events,
            acks,
            io,
            fetch: (0..lanes).map(|_| None).collect(),
            heard: Instant::now(),
            acked_at: Instant::now(),
        }
    }

    fn ack(&self, block: u64) {
        let _ = self.acks.send(format!("ack {block}")); // a closed socket ends the session anyway
    }

    /// Download what the rules fetch now: cancel a download they dropped (a resync, or a gap
    /// made its snapshot useless), start the one they took.
    fn refetch(&mut self, i: usize, lane: &dyn DynLane, fetcher: &LiveFetch) {
        let want = lane.fetching();
        if want.as_ref() == self.fetch[i].as_ref().map(|(r, _)| r) {
            return;
        }
        if let Some((_, task)) = self.fetch[i].take() {
            task.abort();
        }
        self.fetch[i] = want.map(|reference| {
            let fetcher = fetcher.clone();
            let task_ref = reference.clone();
            let task = tokio::spawn(async move { fetcher.fetch(&task_ref).await });
            (reference, task)
        });
    }

    async fn wait(&mut self, silence: Option<Duration>) -> Wake {
        let deadline = silence.map(|s| tokio::time::Instant::from_std(self.heard + s));
        let fetch = &mut self.fetch;
        let fetched = std::future::poll_fn(|cx| {
            for (i, slot) in fetch.iter_mut().enumerate() {
                if let Some((_, task)) = slot {
                    if let Poll::Ready(result) = Pin::new(task).poll(cx) {
                        return Poll::Ready((i, result));
                    }
                }
            }
            Poll::Pending
        });
        let silent = async {
            match deadline {
                Some(deadline) => sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        enum Ready {
            Fetched(
                usize,
                Result<Result<Option<Vec<u8>>, Error>, tokio::task::JoinError>,
            ),
            Event(Option<Event>),
            Silent,
        }
        let ready = tokio::select! {
            biased;
            (i, result) = fetched => Ready::Fetched(i, result),
            event = self.events.recv() => Ready::Event(event),
            () = silent => Ready::Silent,
        };
        match ready {
            Ready::Fetched(i, result) => {
                let (reference, _) = self.fetch[i].take().expect("a finished download");
                let content = result.unwrap_or_else(|e| {
                    log::warn!(target: LOG, "fetch of {} ended: {e}", crate::address_shown(&reference.url));
                    Ok(None)
                });
                Wake::Fetched(i, reference, content)
            }
            Ready::Event(event) => woken(event),
            // fired late: this process was suspended; first what came meanwhile
            Ready::Silent
                if deadline.is_some_and(|d| tokio::time::Instant::now() > d + SUSPENDED) =>
            {
                match timeout(SILENCE_GRACE, self.events.recv()).await {
                    Ok(event) => woken(event),
                    Err(_) => Wake::Silence(silence.unwrap_or_default()),
                }
            }
            Ready::Silent => Wake::Silence(silence.unwrap_or_default()),
        }
    }
}

fn woken(event: Option<Event>) -> Wake {
    match event {
        Some(Event::Message(message, received)) => Wake::Message(message, received),
        Some(Event::Closed(code, reason)) => Wake::Closed(code, reason),
        Some(Event::Failed(e)) => Wake::Failed(e),
        None => Wake::Failed("the connection ended".into()),
    }
}

/// What a frame does to the socket loop.
enum Flow {
    Go,
    /// The session ended: stop without an event.
    Stop,
    End(Event),
}

async fn on_frame(
    ws: &mut Ws,
    frame: Frame,
    events: &mpsc::UnboundedSender<Event>,
    pong_due: &mut Option<tokio::time::Instant>,
) -> Flow {
    match frame.opcode() {
        OpCode::Text | OpCode::Binary => {
            if events.send(Event::Message(frame, now())).is_err() {
                return Flow::Stop;
            }
        }
        OpCode::Ping => {
            let _ = ws.flush().await; // the pong is queued
        }
        OpCode::Pong => *pong_due = None,
        OpCode::Close => {
            let code = frame.close_code().map_or(1005, u16::from);
            let reason = frame.close_reason().ok().flatten().unwrap_or("").to_owned();
            return Flow::End(Event::Closed(code, reason));
        }
        _ => {}
    }
    Flow::Go
}

/// Reads the socket into `events`, sends the acks, and pings: a connection that doesn't answer
/// a ping within `ping_timeout` is dead.
async fn socket(
    mut ws: Ws,
    ping_timeout: Option<Duration>,
    events: mpsc::UnboundedSender<Event>,
    mut acks: mpsc::UnboundedReceiver<String>,
) {
    let mut next_ping = tokio::time::Instant::now() + PING_EVERY;
    let mut pong_due: Option<tokio::time::Instant> = None;
    let end = 'socket: loop {
        let ping_at = pong_due.map_or(next_ping, |due| due.min(next_ping));
        tokio::select! {
            frame = ws.next_frame() => match frame {
                Ok(frame) => match on_frame(&mut ws, frame, &events, &mut pong_due).await {
                    Flow::Go => {}
                    Flow::Stop => return,
                    Flow::End(event) => break event,
                },
                Err(e) => break Event::Failed(e.to_string()),
            },
            ack = acks.recv() => match ack {
                Some(ack) => {
                    if let Err(e) = ws.send(Frame::text(ack)).await {
                        break Event::Failed(e.to_string());
                    }
                }
                None => return, // the session ended
            },
            () = sleep_until(ping_at) => {
                let now_t = tokio::time::Instant::now();
                if pong_due.is_some_and(|due| due <= now_t) {
                    // fired late (a suspend): the pong or a close may be waiting; read what has come,
                    // everything within SILENCE_GRACE, before judging the deadline. On time: no grace
                    if pong_due.is_some_and(|due| now_t > due + SUSPENDED) {
                        let until = now_t + SILENCE_GRACE;
                        while pong_due.is_some() && tokio::time::Instant::now() < until {
                            let frame = match tokio::time::timeout_at(until, ws.next_frame()).await {
                                Ok(Ok(frame)) => frame,
                                Ok(Err(e)) => break 'socket Event::Failed(e.to_string()),
                                Err(_) => break, // nothing more came
                            };
                            match tokio::time::timeout_at(until, on_frame(&mut ws, frame, &events, &mut pong_due)).await {
                                Ok(Flow::Go) => {}
                                Ok(Flow::Stop) => return,
                                Ok(Flow::End(event)) => break 'socket event,
                                Err(_) => break,
                            }
                        }
                    }
                    if pong_due.is_some() {
                        let limit = ping_timeout.unwrap_or_default().as_secs_f64();
                        break Event::Failed(format!("no pong for {limit} s: keepalive ping timeout"));
                    }
                }
                if tokio::time::Instant::now() >= next_ping {
                    next_ping = tokio::time::Instant::now() + PING_EVERY;
                    if let Err(e) = ws.send(Frame::ping(Bytes::new())).await {
                        break Event::Failed(e.to_string());
                    }
                    if pong_due.is_none() {
                        pong_due = ping_timeout.map(|t| tokio::time::Instant::now() + t);
                    }
                }
            }
        }
    };
    let _ = events.send(end);
}

impl<K: Kind> sealed::Sealed for Live<K> {}

impl<K: Kind> Stream for Live<K> {
    type Kind = K;
    const TRANSPORT: &'static str = "live";

    fn blocks(&self) -> BoxStream<'_, Result<K::Block, Error>> {
        self.play(vec![&self.lane]).map_ok(K::unwrap).boxed()
    }

    fn state(&self) -> MutexGuard<'_, K::State> {
        self.lane.state()
    }

    fn coins(&self) -> Option<Vec<String>> {
        self.lane.coins()
    }

    fn taps(&self) -> MutexGuard<'_, Taps> {
        lock(&self.taps)
    }

    fn fetcher(&self) -> Fetcher {
        Fetcher::live(self.live_fetch(&self.lane))
    }

    fn clock(&self) -> f64 {
        now()
    }

    fn steady(&self) -> f64 {
        steady_now()
    }

    fn connected_at(&self) -> f64 {
        self.io().connected_at
    }

    fn reconnects(&self) -> u64 {
        self.io().reconnects
    }

    fn bytes_received(&self) -> u64 {
        self.io().bytes_received
    }
}

macro_rules! combine_live {
    ($kind:ty, $combined:literal) => {
        impl Combine for Live<$kind> {
            type Pm = Live<PMKind>;
            const COMBINED: &'static str = $combined;

            /// One connection for both streams (spec/posmap.md section 1): this stream's,
            /// asking for both.
            fn combine(&mut self, pm: &mut Live<PMKind>) -> Result<(), Error> {
                let set = |coins: Option<Vec<String>>| coins.unwrap_or_default().into_iter().collect::<BTreeSet<_>>();
                if set(pm.coins()) != set(self.coins()) {
                    return Err(Error::ValueError(
                        "both streams of a connection have the same markets: give them the same coins".into(),
                    ));
                }
                // first: a refusal leaves the stream as it was (as Python's)
                let streams = vec![<$kind>::STREAM, PMKind::STREAM];
                self.url = subscribe_url(&self.base, &streams, self.coins().as_deref())?;
                self.streams = streams;
                Ok(())
            }

            fn play_both<'a>(&'a self, pm: &'a Live<PMKind>) -> BoxStream<'a, Result<AnyBlock, Error>> {
                self.play(vec![&self.lane, &pm.lane])
            }
        }
    };
}

combine_live!(L2Kind, "l2,posmap");
combine_live!(L4Kind, "l4,posmap");

impl Live<L2Kind> {
    /// One market's book, or none.
    pub fn book(&self, coin: &str) -> Option<Book> {
        self.lane.state().book(coin)
    }
}

impl Live<L4Kind> {
    /// One market's book, or none.
    pub fn book(&self, coin: &str) -> Option<L4Book> {
        self.lane.state().book(coin)
    }
}

impl Live<PMKind> {
    /// One market's positions, or none.
    pub fn market(&self, coin: &str) -> Option<MarketPositions> {
        self.lane.state().market(coin)
    }

    /// That account's positions, by market.
    pub fn account(&self, account: &Address) -> BTreeMap<String, Position> {
        self.lane.state().account(account)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn a_key_pasted_twice_is_named() {
        assert_eq!(
            access_advice("invalid_key", Some("dh_kdh_k")),
            ". What to do: the key holds dh_ 2 times, it was probably pasted more than once: keep one copy"
        );
        assert!(access_advice("invalid_key", Some("dh_k")).ends_with("it starts with dh_"));
        assert!(access_advice("revoked", Some("dh_kdh_k")).contains("no longer works"));
    }

    #[test]
    fn subscribe() {
        let coins = [
            "xyz:XYZ100".to_owned(),
            "#123".to_owned(),
            "BTC".to_owned(),
            "BTC".to_owned(),
        ];
        assert_eq!(
            subscribe_url("wss://example.test", &["l4", "posmap"], Some(&coins)).unwrap(),
            "wss://example.test/subscribe?streams=l4,posmap&coins=%23123,BTC,xyz%3AXYZ100"
        );
        assert_eq!(
            subscribe_url("wss://example.test", &["l2"], None).unwrap(),
            "wss://example.test/subscribe?streams=l2"
        );
        assert_eq!(
            subscribe_url("wss://example.test/", &["l2"], None).unwrap(),
            "wss://example.test/subscribe?streams=l2"
        );
        let many: Vec<String> = (0..=MAX_COINS).map(|i| format!("C{i}")).collect();
        assert!(matches!(
            subscribe_url("wss://example.test", &["l2"], Some(&many)),
            Err(Error::ValueError(_))
        ));
        // within the market count, but names too long for an HTTP request line
        let long: Vec<String> = (0..10)
            .map(|i| format!("{i}{}", "x".repeat(2_000)))
            .collect();
        assert!(matches!(
            subscribe_url("wss://example.test", &["l2"], Some(&long)),
            Err(Error::ValueError(_))
        ));
        // measured as sent: a base path beyond ASCII grows when percent-encoded
        // (6,000 bytes as written, 18,000 characters as sent)
        let wide = |n: usize| format!("wss://example.test/{}", "é".repeat(n));
        assert!(subscribe_url(&wide(2_000), &["l2"], None).is_ok());
        assert!(matches!(
            subscribe_url(&wide(3_000), &["l2"], None),
            Err(Error::ValueError(_))
        ));
        // room for what resuming adds (&from=<block>)
        let near = MAX_URL - "/subscribe?streams=l2".len() - RESUME_MAX.len();
        let path = |n: usize| format!("wss://example.test/{}", "x".repeat(n));
        assert!(subscribe_url(&path(near - 1), &["l2"], None).is_ok());
        assert!(subscribe_url(&path(near), &["l2"], None).is_err());
    }

    /// A vector of spec/vectors/addresses (Python runs the same).
    pub(crate) fn address_cases(name: &str) -> Vec<serde_json::Value> {
        let path = format!(
            "{}/../spec/vectors/addresses/{name}.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let doc: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        doc["cases"].as_array().unwrap().clone()
    }

    /// Only addresses both clients read and send alike; a refusal doesn't repeat it.
    #[test]
    fn stream_address_vectors() {
        for case in address_cases("stream") {
            let url = case["url"].as_str().unwrap();
            match check_ws_address(url) {
                Ok(()) => assert!(case["ok"].as_bool().unwrap(), "{url} taken"),
                Err(e) => {
                    assert!(!case["ok"].as_bool().unwrap(), "{url} refused");
                    assert!(!e.to_string().contains("secret"), "{e}");
                }
            }
        }
    }

    /// The address dialled, or a refusal that doesn't repeat it (it may be shown in a log).
    #[test]
    fn connect_ip_vectors() {
        for case in address_cases("connect_ip") {
            let value = case["value"].as_str().unwrap();
            let made = L2Stream::new(LiveOptions {
                connect_ip: Some(value.into()),
                token: Some(String::new()),
                ..LiveOptions::default()
            });
            match (made, case["ip"].as_str()) {
                (Ok(stream), Some(ip)) => assert_eq!(stream.connect_ip.as_deref(), Some(ip)),
                (Err(e), None) => {
                    let e = e.to_string();
                    assert!(
                        e.contains("connect_ip is an IP address") && !e.contains("secret"),
                        "{e}"
                    );
                }
                (made, ip) => panic!("{value}: {:?} against {ip:?}", made.err()),
            }
        }
    }

    #[test]
    fn printable_cuts_and_cleans() {
        assert_eq!(printable("a\nb\tc"), "a b c");
        let long = "x".repeat(1001);
        assert_eq!(printable(&long).len(), 1000);
        assert!(printable(&long).ends_with("..."));
    }
}
