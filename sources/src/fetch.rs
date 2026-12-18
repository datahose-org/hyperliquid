//! Fetching snapshot and keyframe documents: over HTTPS live (spec/l2.md section 2, l4.md
//! section 2), from the archive a replay plays (spec/archive.md section 4).

use crate::{
    error::Error,
    kind::{lock, L2Kind, L4Kind, PMKind},
    tls, Kind,
};
use datahose_hyperliquid_core::{self as core, keyframe_index, DecodeError, Stopped};
use reqwest::{header, redirect, StatusCode};
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;

const LOG: &str = "datahose.hyperliquid.live";
#[doc(hidden)]
pub const USER_AGENT: &str = concat!("datahose-hyperliquid/", env!("CARGO_PKG_VERSION"));
pub(crate) const FETCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Keyframe fetches: the header line is about 30 kB; ranges closer than `SPAN_GAP` are fetched
/// as one.
const HEAD_BYTES: usize = 1 << 16;
const SPAN_GAP: usize = 1 << 16;
/// More requests than this: fetch the whole document.
const MAX_SPANS: usize = 32;
const MAX_REDIRECTS: usize = 10;

/// Fetches the snapshot (L4, PositionMap: keyframe) a reference names, apart from the stream:
/// a tap can keep one and fetch while the stream plays.
#[derive(Clone)]
pub struct Fetcher(Source);

#[derive(Clone)]
enum Source {
    Live(LiveFetch),
    Replay(Arc<Wanted>),
}

impl Fetcher {
    pub(crate) fn live(fetch: LiveFetch) -> Self {
        Self(Source::Live(fetch))
    }

    pub(crate) fn replay(wanted: Arc<Wanted>) -> Self {
        Self(Source::Replay(wanted))
    }

    /// The content of the snapshot `reference` names (none if it can't be had), as `document`
    /// takes it. Live: downloaded, of the stream's markets only. A replay: the document the
    /// archive holds for it, once playback reaches it; none when playback isn't running. An L2
    /// snapshot comes as its bytes, its version checked only when a stream loads it. A keyframe
    /// is checked: live, one of a version this client can't read fails with
    /// `Stopped::UnknownVersion`; a replay gives none for one it can't read.
    ///
    /// A replay's fetch waits for its document from the call on, before the future is first
    /// polled: a tap can start it and let a task await it while playback goes on.
    pub fn fetch(
        &self,
        reference: &core::SnapshotRef,
    ) -> futures::future::BoxFuture<'static, Result<Option<Vec<u8>>, Error>> {
        match &self.0 {
            Source::Live(fetch) => {
                let (fetch, reference) = (fetch.clone(), reference.clone());
                Box::pin(async move { fetch.fetch(&reference).await })
            }
            Source::Replay(wanted) => {
                let waiting = wanted.wait(reference.block);
                Box::pin(async move { Ok(waiting.await) })
            }
        }
    }
}

/// Fetches waiting for the document of their reference while a replay plays.
#[derive(Default)]
pub(crate) struct Wanted(Mutex<WantedState>);

#[derive(Default)]
struct WantedState {
    playing: bool,
    waiting: HashMap<u64, Vec<oneshot::Sender<Option<Vec<u8>>>>>,
}

impl Wanted {
    /// Waits for the document of `block` from now on.
    fn wait(&self, block: u64) -> impl std::future::Future<Output = Option<Vec<u8>>> + 'static {
        let receiver = {
            let mut state = lock(&self.0);
            state.playing.then(|| {
                let (sender, receiver) = oneshot::channel();
                state.waiting.entry(block).or_default().push(sender);
                receiver
            })
        };
        async move { receiver?.await.ok().flatten() }
    }

    pub(crate) fn start(&self) {
        lock(&self.0).playing = true;
    }

    /// Playback ended: what it never reached can't be had.
    pub(crate) fn stop(&self) {
        let mut state = lock(&self.0);
        state.playing = false;
        for sender in state.waiting.drain().flat_map(|(_, s)| s) {
            let _ = sender.send(None);
        }
    }

    pub(crate) fn wants(&self, block: u64) -> bool {
        lock(&self.0).waiting.contains_key(&block)
    }

    pub(crate) fn deliver(&self, block: u64, content: Option<Vec<u8>>) {
        let senders = lock(&self.0).waiting.remove(&block).unwrap_or_default();
        for sender in senders {
            let _ = sender.send(content.clone());
        }
    }
}

/// HTTPS; plain `http://` only on this machine, or anywhere with `plain` (`insecure_plain`). No
/// user or password (as Python, whose urllib would send them to a proxy unencrypted).
pub(crate) fn allowed(url: &url::Url, plain: bool) -> bool {
    url.username().is_empty()
        && url.password().is_none()
        && (url.scheme() == "https"
            || (url.scheme() == "http"
                && (plain || tls::is_loopback(url.host_str().unwrap_or("")))))
}

/// The HTTP client of `/connect`: as [`http_client`], but it follows no redirect, the API key would go
/// along (spec/l2.md section 1).
pub(crate) fn connect_client(proxying: &Proxying) -> Result<reqwest::Client, Error> {
    https_proxy_only(reqwest::Client::builder(), proxying)?
        .use_preconfigured_tls((*tls::client_config()?).clone())
        .user_agent(USER_AGENT)
        .redirect(redirect::Policy::none())
        .timeout(FETCH_TIMEOUT)
        .build()
        .map_err(|e| Error::ValueError(format!("can't set up HTTP: {e}")))
}

/// A proxy setting from the environment.
pub(crate) enum Setting {
    Unset,
    Value(String),
    /// Set, but not text: never taken for unset (that would go around the proxy).
    Unreadable,
}

/// An environment variable as Python's urllib reads the proxy settings: the lowercase name
/// first, and set but empty it clears the uppercase one.
pub(crate) fn proxy_env(kind: &str) -> Setting {
    let read = |name: String| match std::env::var(name) {
        Ok(value) if value.is_empty() => Some(Setting::Unset),
        Ok(value) => Some(Setting::Value(value)),
        Err(std::env::VarError::NotUnicode(_)) => Some(Setting::Unreadable),
        Err(std::env::VarError::NotPresent) => None,
    };
    read(format!("{kind}_proxy"))
        .or_else(|| read(format!("{}_PROXY", kind.to_uppercase())))
        .unwrap_or(Setting::Unset)
}

/// `NO_PROXY` takes `host` (an IPv6 one in brackets, as in an address), as urllib's
/// `proxy_bypass_environment` reads it: `*` as the whole setting, or a name the host is or ends
/// in (a leading dot allowed), with or without the host's port.
pub(crate) fn bypassed(host: &str, port: Option<u16>, no_proxy: &str) -> bool {
    if no_proxy == "*" {
        return true;
    }
    let host = host.to_ascii_lowercase();
    let with_port = port.map(|p| format!("{host}:{p}"));
    no_proxy
        .split(',')
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .any(|entry| {
            let entry = entry.trim_start_matches('.').to_ascii_lowercase();
            [Some(&host), with_port.as_ref()]
                .into_iter()
                .flatten()
                .any(|h| *h == entry || h.ends_with(&format!(".{entry}")))
        })
}

/// A proxy setting as urllib's `_parse_proxy` takes it: `scheme://authority...`, or a bare
/// authority (an http:// proxy); `scheme:/...` without the second slash is refused, not read as
/// a bare address (`http:/proxy` would make `http` the host).
fn proxy_url(setting: &str) -> Option<url::Url> {
    // '?', '#' and '\\': urllib reads them as part of the user or password, the URL parser as
    // the end of the address or a path, with or without a scheme; ambiguous, so refused
    // and no setting longer than any proxy address: reqwest's own parser would refuse it and go
    // around the proxy
    if setting.len() > 2048
        || setting.contains(['?', '#', '\\'])
        || setting.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    if let Some((scheme, rest)) = setting.split_once(':') {
        let known = [
            "http", "https", "socks", "socks4", "socks4a", "socks5", "socks5h", "ftp", "file",
        ];
        if known.contains(&scheme.to_ascii_lowercase().as_str()) && !rest.starts_with("//") {
            return None; // "https:user:pw@host" is no bare address: refused, not used as plain HTTP
        }
        if !scheme.contains(['/', '\\']) && rest.starts_with(['/', '\\']) {
            // the scheme form: "//" right after the scheme, else refused (never repaired); no
            // path: urllib takes a later '@' as the end of the user ("proxy/path@evil" is evil)
            let authority = rest.strip_prefix("//")?;
            let path = authority.split_once('/').map_or("", |(_, p)| p);
            if !path.is_empty() {
                return None;
            }
            return authority_ok(authority)
                .then(|| url::Url::parse(setting).ok())
                .flatten();
        }
    }
    // a bare authority: no path, no backslash
    if setting.contains(['/', '\\']) || !authority_ok(setting) {
        return None;
    }
    url::Url::parse(&format!("http://{setting}")).ok()
}

/// A proxy's `[user[:password]@]host[:port]` both clients dial alike (Python's
/// `_proxy_address_ok`): a host without escapes (urllib would unescape "%3A0" into a port), a
/// user and password that are text once unescaped (not %FF), a user without ':' (Basic
/// authentication can't carry it), a password not empty (urllib would send none).
fn authority_ok(authority: &str) -> bool {
    let authority = authority.trim_end_matches('/');
    // a host both URL parsers read alike: a name or address, no escapes, quotes or else
    let plain_host = |host: &str| {
        let name = match host.rsplit_once(':') {
            // a written port: digits, not empty, not 0 (Python refuses both too)
            Some((name, port)) if !host.ends_with(']') => {
                if port.is_empty()
                    || !port.bytes().all(|b| b.is_ascii_digit())
                    || port.parse::<u16>().map_or(true, |p| p == 0)
                {
                    return false;
                }
                name
            }
            _ => host,
        };
        let ipv6 = name.starts_with('[') && name.ends_with(']');
        !name.is_empty()
            && name.chars().all(|c| {
                c.is_ascii_alphanumeric() || ".-_".contains(c) || (ipv6 && "[]:".contains(c))
            })
    };
    let Some((userinfo, host)) = authority.rsplit_once('@') else {
        return plain_host(authority);
    };
    // text once unescaped, without control characters (HTTP Basic can't carry them, RFC 7617)
    let text = |part: &str| {
        percent_encoding::percent_decode_str(part)
            .decode_utf8()
            .ok()
            .filter(|t| !t.chars().any(char::is_control))
            .map(|t| t.into_owned())
    };
    let (user, password) = match userinfo.split_once(':') {
        Some((user, password)) => (user, Some(password)),
        None => (userinfo, None),
    };
    // with a user, a password too, both not empty: urllib would send neither, websockets one
    plain_host(host)
        && password.is_some_and(|p| !p.is_empty() && text(p).is_some())
        && text(user).is_some_and(|u| !u.is_empty() && !u.contains(':'))
}

/// An environment proxy for HTTPS only (`https_proxy`/`HTTPS_PROXY`, else `all_proxy`/`ALL_PROXY`,
/// minus `no_proxy`/`NO_PROXY`, as Python reads them): plain `http://` goes straight to the
/// address, also after a redirect, as a proxy would see the API key and the data unencrypted,
/// off this machine. Decided per request: a setting that can't be used (not an http:// or
/// https:// proxy address) fails the requests that would go through it, never "no proxy" (that
/// would go around it), and leaves alone those it doesn't concern (plain HTTP, bypassed hosts).
/// Its message never repeats the setting (it may hold a password).
fn https_proxy_only(
    builder: reqwest::ClientBuilder,
    proxying: &Proxying,
) -> Result<reqwest::ClientBuilder, Error> {
    let Some((usable, no_proxy)) = proxying.0.as_ref().clone() else {
        return Ok(builder.no_proxy());
    };
    let warned = std::sync::atomic::AtomicBool::new(false);
    let decide = move |url: &url::Url| -> Option<url::Url> {
        // the port only when the address has one other than the default (url drops a written
        // :443): an entry with :443 then doesn't match, the proxy is used, never more bypass
        // than the user wrote
        let port = url.port();
        if url.scheme() != "https" || bypassed(url.host_str().unwrap_or(""), port, &no_proxy) {
            return None;
        }
        if let Some(proxy) = &usable {
            return Some(proxy.clone());
        }
        if !warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
            log::error!(target: LOG, "the proxy set in the environment (HTTPS_PROXY, ALL_PROXY) can't be used");
        }
        // this machine's port 0, which nothing serves: the request fails here, it doesn't go
        // around the proxy, and no name lookup can take it anywhere
        url::Url::parse("http://127.0.0.1:0").ok()
    };
    Ok(builder.no_proxy().proxy(reqwest::Proxy::custom(decide)))
}

/// The environment's proxy for HTTPS as both clients read it, read once for a stream's clients
/// (or another client's): its HTTP clients, the check before its requests and its redirects go
/// by the same reading. None when unset, else the proxy (none: set, but it can't be used) and
/// `no_proxy`.
#[derive(Clone)]
pub(crate) struct Proxying(Arc<Option<(Option<url::Url>, String)>>);

impl Proxying {
    pub(crate) fn read() -> Self {
        Self(Arc::new(read_https_proxy()))
    }

    /// A request to `url` would go through a proxy that can't be used ([`https_proxy_only`]
    /// fails it): a setting reconnecting won't change, so the stream stops, as Python's does,
    /// rather than retrying for ever.
    pub(crate) fn unusable(&self, url: &str) -> Option<Stopped> {
        let url = url::Url::parse(url).ok()?;
        let (None, no_proxy) = self.0.as_ref().as_ref()? else {
            return None;
        };
        (url.scheme() == "https" && !bypassed(url.host_str().unwrap_or(""), url.port(), no_proxy))
            .then(|| Stopped::Setting(UNUSABLE_PROXY.into()))
    }
}

fn read_https_proxy() -> Option<(Option<url::Url>, String)> {
    let setting = match proxy_env("https") {
        Setting::Unset => proxy_env("all"),
        other => other,
    };
    let usable = match &setting {
        Setting::Unset => return None,
        Setting::Value(v) => proxy_url(v),
        Setting::Unreadable => None,
    }
    .filter(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some());
    let no_proxy = match proxy_env("no") {
        Setting::Value(v) => v,
        _ => String::new(),
    };
    Some((usable, no_proxy))
}

const UNUSABLE_PROXY: &str =
    "the proxy set in the environment (HTTPS_PROXY, ALL_PROXY) can't be used";

/// A redirect refused because it would go through a proxy that can't be used ([`rules`]).
#[derive(Debug)]
struct UnusableProxy;

impl std::fmt::Display for UnusableProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(UNUSABLE_PROXY)
    }
}

impl std::error::Error for UnusableProxy {}

/// An address for a message: no user, password or query (a signed one, say).
#[doc(hidden)]
pub fn address_shown(url: &str) -> String {
    match url::Url::parse(url) {
        // "user:pw@host" parses as a scheme "user": nothing to show safely
        Ok(u)
            if !matches!(u.scheme(), "https" | "http" | "wss" | "ws") || u.host_str().is_none() =>
        {
            "an address that can't be shown".into()
        }
        Ok(mut u) => {
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.set_query(None);
            u.set_fragment(None);
            let mut shown = u.to_string();
            if u.path() == "/" && !url.ends_with('/') {
                shown.pop(); // the parser adds it: "wss://eu.example" stays that
            }
            shown
        }
        Err(_) => "an address that can't be read".into(),
    }
}

/// The HTTP client of a stream: our User-Agent, our TLS settings, and redirects followed only to
/// an address the same rule allows (a document can't be moved from HTTPS to plain HTTP).
/// Proxies: see [`https_proxy_only`].
pub(crate) fn http_client(plain: bool, proxying: &Proxying) -> Result<reqwest::Client, Error> {
    rules(plain, proxying)?
        .timeout(FETCH_TIMEOUT)
        .build()
        .map_err(|e| Error::ValueError(format!("can't set up HTTP: {e}")))
}

/// The HTTP client for addresses outside a stream (the sample, Hyperliquid's info API), by the
/// stream's rules: HTTPS, plain HTTP only on this machine, also on every redirect
/// ([`allowed_outside`] for the address itself); proxies for HTTPS only.
#[doc(hidden)]
pub fn outside_client(
    timeout: Duration,
    connect_timeout: Duration,
) -> Result<reqwest::Client, Error> {
    rules(false, &Proxying::read())?
        .timeout(timeout)
        .connect_timeout(connect_timeout)
        .build()
        .map_err(|e| Error::ValueError(format!("can't set up HTTP: {e}")))
}

/// An HTTP error for a message: without its address (it may hold a user and password or a
/// signed query), with its causes, so "error sending request" says why (a name not found, a
/// refused connection).
#[doc(hidden)]
pub fn http_error(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut cause = std::error::Error::source(&e);
    while let Some(c) = cause {
        let more = c.to_string();
        if !text.contains(&more) {
            text = format!("{text}: {more}");
        }
        cause = c.source();
    }
    text
}

/// An address outside a stream may be asked: HTTPS, plain HTTP only on this machine.
#[doc(hidden)]
pub fn allowed_outside(url: &str) -> bool {
    url::Url::parse(url).is_ok_and(|u| allowed(&u, false))
}

/// Our TLS settings and User-Agent, proxies ([`https_proxy_only`]), and redirects followed only
/// to an address [`allowed`] takes.
fn rules(plain: bool, proxying: &Proxying) -> Result<reqwest::ClientBuilder, Error> {
    let reading = proxying.clone();
    let policy = redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= MAX_REDIRECTS {
            attempt.error("too many redirects")
        } else if reading.unusable(attempt.url().as_str()).is_some() {
            attempt.error(UnusableProxy)
        } else if allowed(attempt.url(), plain) {
            attempt.follow()
        } else {
            let to = address_shown(attempt.url().as_str());
            attempt.error(format!(
                "redirected to {to}, which isn't HTTPS without user or password"
            ))
        }
    });
    Ok(https_proxy_only(reqwest::Client::builder(), proxying)?
        .use_preconfigured_tls((*tls::client_config()?).clone())
        .user_agent(USER_AGENT)
        .referer(false) // a signed address's query never goes to where it redirects
        .redirect(policy))
}

enum Failed {
    Status(u16),
    Other(String),
    Stopped(Stopped),
}

impl From<reqwest::Error> for Failed {
    fn from(e: reqwest::Error) -> Self {
        Self::Other(http_error(e)) // a reference may be signed in its query
    }
}

impl From<core::Error> for Failed {
    fn from(e: core::Error) -> Self {
        match e {
            core::Error::Stopped(s) => Self::Stopped(s),
            other => Self::Other(other.to_string()),
        }
    }
}

/// How a live stream fetches its documents.
#[derive(Clone)]
pub(crate) struct LiveFetch {
    pub http: reqwest::Client,
    /// The reading of the proxy setting `http` was made with.
    pub proxying: Proxying,
    pub plain: bool,
    pub stream: &'static str,
    pub coins: Option<Vec<String>>,
}

impl LiveFetch {
    /// The document, or none (logged) if it can't be had: the client then waits for the next
    /// reference. An unknown encoding version fails: retrying won't help.
    pub(crate) async fn fetch(
        &self,
        reference: &core::SnapshotRef,
    ) -> Result<Option<Vec<u8>>, Error> {
        let what = if self.stream == L2Kind::STREAM {
            "snapshot"
        } else {
            "keyframe"
        };
        let result = tokio::time::timeout(FETCH_TIMEOUT, self.keyframe(&reference.url))
            .await
            .unwrap_or_else(|_| Err(Failed::Other("timed out".into())));
        let url = address_shown(&reference.url); // logged: a reference may be signed in its query
        match result {
            Ok(document) => Ok(Some(document)),
            Err(Failed::Stopped(s)) => Err(Error::Stopped(s)),
            Err(Failed::Status(403)) => {
                log::error!(target: LOG,
                    "{what} download refused (403): {url}. The server may block this client's \
                     User-Agent; please report this.");
                Ok(None)
            }
            Err(Failed::Status(code)) => {
                log::warn!(target: LOG, "{what} fetch failed: {url}: HTTP {code}");
                Ok(None)
            }
            Err(Failed::Other(e)) => {
                log::warn!(target: LOG, "{what} fetch failed: {url}: {e}");
                Ok(None)
            }
        }
    }

    /// HTTP GET: status and body; `span` = bytes `[start, end)` as a range request.
    async fn get(&self, url: &str, span: Option<(usize, usize)>) -> Result<(u16, Vec<u8>), Failed> {
        if let Some(stopped) = self.proxying.unusable(url) {
            return Err(Failed::Stopped(stopped));
        }
        let parsed = url::Url::parse(url)
            .map_err(|e| Failed::Other(format!("{e}: {}", address_shown(url))))?;
        if !allowed(&parsed, self.plain) {
            return Err(Failed::Other(format!(
                "not an HTTPS URL without user or password: {}",
                address_shown(url)
            )));
        }
        let mut request = self.http.get(parsed);
        if let Some((a, b)) = span {
            request = request.header(header::RANGE, format!("bytes={a}-{}", b - 1));
        }
        let response = request.send().await.map_err(|e| {
            // a redirect to where the proxy that can't be used would go: it stops, as the address would
            let mut cause: Option<&dyn std::error::Error> = Some(&e);
            while let Some(c) = cause {
                if c.is::<UnusableProxy>() {
                    return Failed::Stopped(Stopped::Setting(UNUSABLE_PROXY.into()));
                }
                cause = c.source();
            }
            Failed::from(e)
        })?;
        let status = response.status();
        if !status.is_success() {
            return Err(Failed::Status(status.as_u16()));
        }
        if let (StatusCode::PARTIAL_CONTENT, Some((a, _))) = (status, span) {
            let range = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if !range.starts_with(&format!("bytes {a}-")) {
                return Err(Failed::Other(format!(
                    "range response for the wrong bytes: {range}"
                )));
            }
        }
        Ok((status.as_u16(), response.bytes().await?.to_vec()))
    }

    /// The parts of a keyframe document the client needs: with `coins`, only the global part and
    /// theirs, by range requests (spec/l4.md section 2); else the whole document.
    async fn keyframe(&self, url: &str) -> Result<Vec<u8>, Failed> {
        let stream = core_stream(self.stream);
        let want: Option<BTreeSet<&str>> = self
            .coins
            .as_ref()
            .map(|c| c.iter().map(String::as_str).collect());
        let whole = |doc: Vec<u8>| selected(stream, doc, want.as_ref());
        if want.is_none() {
            return whole(self.get(url, None).await?.1);
        }
        let (status, first) = self.get(url, Some((0, HEAD_BYTES))).await?;
        if status != 206 || !first.contains(&b'\n') {
            // no ranges served, or a longer header: the whole document
            let doc = if status == 200 {
                first
            } else {
                self.get(url, None).await?.1
            };
            return whole(doc);
        }
        let index = keyframe_index(stream, &first)?;
        let ranges = part_ranges(&index, want.as_ref())?;
        let spans = spans_of(ranges.iter().map(|&(_, a, b)| (a, b)).collect(), SPAN_GAP);
        if spans.len() > MAX_SPANS {
            return whole(self.get(url, None).await?.1);
        }
        let mut got: Vec<(usize, Vec<u8>)> = Vec::new();
        for (a, b) in spans {
            let data = if b <= first.len() {
                first[a..b].to_vec() // came with the header
            } else {
                let (status, data) = self.get(url, Some((a, b))).await?;
                if status == 200 {
                    return whole(data); // the server stopped serving ranges: the whole document
                }
                data
            };
            if data.len() != b - a {
                return Err(Failed::Other(format!(
                    "got {} bytes of keyframe for {}",
                    data.len(),
                    b - a
                )));
            }
            got.push((a, data));
        }
        let cut = |a: usize, b: usize| -> &[u8] {
            let (start, data) = got
                .iter()
                .find(|(start, data)| *start <= a && b <= start + data.len())
                .expect("spans_of covers every range");
            &data[a - start..b - start]
        };
        let parts = ranges
            .iter()
            .map(|&(name, a, b)| (name, cut(a, b)))
            .collect();
        Ok(assemble(stream, &index, parts))
    }
}

/// The wanted parts' byte ranges in the document; an offset past any document is unreadable.
fn part_ranges<'a>(
    index: &'a core::KeyframeIndex,
    want: Option<&BTreeSet<&str>>,
) -> Result<Vec<(&'a str, usize, usize)>, Failed> {
    let mut ranges = Vec::new();
    for (name, a, b) in index
        .ranges
        .iter()
        .filter(|(name, _, _)| wanted(name, want))
    {
        let (Some(a), Some(b)) = (index.body.checked_add(*a), index.body.checked_add(*b)) else {
            return Err(Failed::Other("keyframe index past any document".into()));
        };
        ranges.push((name.as_str(), a, b));
    }
    Ok(ranges)
}

fn wanted(name: &str, want: Option<&BTreeSet<&str>>) -> bool {
    name.is_empty() || want.is_none_or(|w| w.contains(name))
}

/// A whole keyframe document, checked; with `want`, as a document of those markets only.
fn selected(
    stream: core::StreamName,
    doc: Vec<u8>,
    want: Option<&BTreeSet<&str>>,
) -> Result<Vec<u8>, Failed> {
    let index = keyframe_index(stream, &doc)?;
    let mut parts = Vec::new();
    for (name, a, b) in &index.ranges {
        let part = doc
            .get(index.body.saturating_add(*a)..index.body.saturating_add(*b))
            .ok_or_else(|| Failed::Other("truncated keyframe document".into()))?;
        if wanted(name, want) {
            parts.push((name.as_str(), part));
        }
    }
    if want.is_none() {
        return Ok(doc);
    }
    Ok(assemble(stream, &index, parts))
}

/// A keyframe document holding just these parts (as an archive stores it, spec/archive.md
/// section 2): the global part (L4) first, then the markets', with their own ranges.
fn assemble(
    stream: core::StreamName,
    index: &core::KeyframeIndex,
    parts: Vec<(&str, &[u8])>,
) -> Vec<u8> {
    let global: &[u8] = parts
        .iter()
        .find(|(name, _)| name.is_empty())
        .map_or(&[], |(_, part)| part);
    let mut at = global.len();
    let mut idx = Vec::new();
    let mut body = global.to_vec();
    for (name, part) in parts.iter().filter(|(name, _)| !name.is_empty()) {
        idx.push(json!([name, at, at + part.len()]));
        at += part.len();
        body.extend_from_slice(part);
    }
    let mut head = serde_json::Map::new();
    let kind = match stream {
        core::StreamName::L2 => core::l2::SNAPSHOT_DOCUMENT,
        core::StreamName::L4 => "l4_keyframe",
        core::StreamName::PositionMap => "posmap_keyframe",
    };
    head.insert("type".into(), kind.into());
    head.insert("block".into(), index.block.into());
    head.insert("time".into(), index.time.clone().into());
    head.insert("v".into(), index.version.into());
    head.insert("enc".into(), "zstd".into());
    if stream == core::StreamName::L4 {
        head.insert("global".into(), json!([0, global.len()]));
    }
    head.insert("idx".into(), Value::Array(idx));
    let mut doc = serde_json::to_vec(&Value::Object(head)).expect("JSON");
    doc.push(b'\n');
    doc.extend_from_slice(&body);
    doc
}

/// Byte ranges merged into the spans to fetch: ranges less than `gap` apart become one.
pub(crate) fn spans_of(mut ranges: Vec<(usize, usize)>, gap: usize) -> Vec<(usize, usize)> {
    ranges.sort_unstable();
    let mut out: Vec<(usize, usize)> = Vec::new();
    for (a, b) in ranges {
        match out.last_mut() {
            Some(last) if a.saturating_sub(last.1) < gap => last.1 = last.1.max(b),
            _ => out.push((a, b)),
        }
    }
    out
}

pub(crate) fn core_stream(stream: &str) -> core::StreamName {
    match stream {
        "l2" => core::StreamName::L2,
        "l4" => core::StreamName::L4,
        _ => core::StreamName::PositionMap,
    }
}

/// A keyframe document's header checked, and every part inside the document.
pub(crate) fn check_keyframe(stream: &str, doc: &[u8]) -> Result<(), core::Error> {
    let index = keyframe_index(core_stream(stream), doc)?;
    if index.ranges.iter().any(|(_, _, end)| {
        index
            .body
            .checked_add(*end)
            .is_none_or(|end| end > doc.len())
    }) {
        return Err(core::Error::DecodeError(DecodeError(
            "truncated keyframe document".into(),
        )));
    }
    Ok(())
}

/// Fetched content as a document's bytes, as an archive holds it: the snapshot or keyframe
/// document, its header checked.
pub(crate) fn document(stream: &str, content: &[u8]) -> Result<Vec<u8>, Error> {
    debug_assert!(stream == L2Kind::STREAM || stream == L4Kind::STREAM || stream == PMKind::STREAM);
    check_keyframe(stream, content)?;
    Ok(content.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// NO_PROXY as urllib reads it.
    #[test]
    fn no_proxy_entries() {
        let list = "localhost, .example.org,10.0.0.1:8443,[::1]:8443";
        assert!(bypassed("localhost", None, list));
        assert!(bypassed("api.example.org", Some(443), list));
        assert!(bypassed("example.org", None, list));
        assert!(bypassed("10.0.0.1", Some(8443), list));
        assert!(!bypassed("10.0.0.1", Some(443), list));
        assert!(!bypassed("notexample.org", None, list));
        assert!(bypassed("[::1]", Some(8443), list));
        assert!(!bypassed("other.net", None, "example.org,*")); // * only as the whole setting
        assert!(bypassed("anything", None, "*"));
        assert_eq!(
            proxy_url("127.0.0.1:3128").unwrap().as_str(),
            "http://127.0.0.1:3128/"
        );
        assert_eq!(
            proxy_url("https://p.example:3128").unwrap().host_str(),
            Some("p.example")
        );
        assert!(proxy_url("http:/proxy.example:3128").is_none()); // not "http" as the host
        assert!(proxy_url("http:/proxy.example/path://suffix").is_none());
        assert!(proxy_url("proxyuser:3128?team@proxy.example:8080").is_none());
        assert!(proxy_url("http://proxyuser:3128?team@proxy.example:8080").is_none());
        assert!(proxy_url("http://proxy.example/path@evil.example").is_none());
        assert!(proxy_url("https:proxyuser:password@proxy.example:3128").is_none());
        assert!(proxy_url(" https:proxyuser:password@proxy.example:3128").is_none());
        assert!(proxy_url("http://user:pass@proxy.example%3A0").is_none());
        assert!(proxy_url("http://user%3Aalias:pass@proxy.example:3128").is_none());
        assert!(proxy_url("http://user:@proxy.example:3128").is_none());
        assert!(proxy_url("http://user:%FF@proxy.example:3128").is_none());
        assert!(proxy_url("http://user:p%40ss@proxy.example:3128").is_some());
        assert!(proxy_url("http://\"proxy.example\":3128").is_none());
        assert!(proxy_url("http://user@proxy.example:3128").is_none());
        assert!(proxy_url("http://:pass@proxy.example:3128").is_none());
        assert!(proxy_url("http://[::1]:3128").is_some());
        assert!(proxy_url("http://proxy.example:").is_none());
        assert!(proxy_url("http://user:pa%0Ass@proxy.example:3128").is_none());
        assert!(proxy_url("http://proxy.example:0").is_none());
        assert!(proxy_url(&format!("http://{}.example:3128", "a".repeat(70_000))).is_none());
        assert!(proxy_url("http://proxy.example:3128/").is_some());
        assert!(proxy_url("http://DOMAIN\\\\proxyuser:pass@proxy.example:8080").is_none());
        assert!(proxy_url("http:\\\\proxy.example").is_none());
        assert!(!bypassed("anything", None, " * ")); // exactly "*", as urllib compares it
        assert!(!bypassed("anything", None, ""));
    }

    /// The sample and Hyperliquid's info API: HTTPS, plain HTTP only on this machine.
    #[test]
    fn outside_addresses() {
        assert!(allowed_outside("https://api.hyperliquid.xyz/info"));
        assert!(allowed_outside("http://127.0.0.1:8080/info"));
        assert!(!allowed_outside("http://api.example/info"));
        assert!(!allowed_outside("file:///etc/passwd"));
        assert!(!allowed_outside("not an address"));
        assert!(!allowed_outside("https://user:pw@api.hyperliquid.xyz/info"));
        assert!(!allowed_outside("https://user@api.hyperliquid.xyz/info"));
    }

    #[test]
    fn an_index_past_any_document_is_unreadable() {
        // usize::MAX: read on any pointer width, and past any document once the header is added
        let doc = format!(
            r#"{{"type":"l2_snapshot","block":1,"time":"t","v":2,"enc":"zstd","idx":[["BTC",0,{}]]}}
x"#,
            usize::MAX
        );
        let doc = doc.as_bytes();
        assert!(check_keyframe("l2", doc).is_err());
        // the header alone, as a range request brings it: no offset arithmetic overflows
        let index = keyframe_index(core::StreamName::L2, doc).unwrap();
        let btc: BTreeSet<&str> = ["BTC"].into();
        assert!(matches!(
            part_ranges(&index, Some(&btc)),
            Err(Failed::Other(_))
        ));
    }

    #[test]
    fn a_snapshot_document_cut_inside_its_header_is_unreadable() {
        let cut =
            br#"{"type":"l2_snapshot","block":1,"time":"t","v":2,"enc":"zstd","idx":[["BTC",0,9]]"#;
        assert!(document("l2", cut).is_err());
    }

    #[test]
    fn spans() {
        let gap = 10;
        assert_eq!(
            spans_of(vec![(0, 5), (8, 20), (40, 50), (45, 60)], gap),
            [(0, 20), (40, 60)]
        );
        assert_eq!(spans_of(vec![(30, 40), (0, 5)], gap), [(0, 5), (30, 40)]);
    }

    #[tokio::test]
    async fn an_http_error_says_why_without_the_address() {
        // a name that never resolves (RFC 6761): the message says why, not only "error sending
        // request" (a DNS error, or a forward proxy's refusal where one is set)
        let http = outside_client(Duration::from_secs(10), Duration::from_secs(10)).unwrap();
        let e = http
            .get("https://user:secret@datahose-test.invalid/sample?sig=x")
            .send()
            .await
            .unwrap_err();
        let text = http_error(e);
        assert!(text.starts_with("error sending request: "), "{text}");
        assert!(
            !text.contains("secret") && !text.contains("sig=") && !text.contains(".invalid"),
            "{text}"
        );
    }
}
