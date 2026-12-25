//! Opening any source by name, the way the `--source` flag names it: `live`, `cache` or
//! `cache:HOST[:PORT]` (a cache process), `replay:FILE,...` (archive files; a folder stands
//! for its files of the stream), or `sample` (a short recording we publish, downloaded once).

use crate::{
    archive::{file_order, SUFFIX},
    error::{Error, SourceError},
    kind::{AnyBlock, Kind, L2Kind, L4Kind, PMKind},
    live::{L2Stream, L4Stream, LiveOptions, PMStream},
    replay::{open_replay, read_header, L2Replay, L4Replay, PMReplay, ReplayOptions},
    routes,
    stream::{Combine, Combined, CombinedBlock, Stream, Taps},
    tls,
    view::StreamView,
};
use datahose_hyperliquid_core::{Notice, StreamName};
use futures::{stream::BoxStream, StreamExt, TryStreamExt};
use indexmap::IndexMap;
use std::{
    path::{Path, PathBuf},
    sync::MutexGuard,
    time::Duration,
};

const LOG: &str = "datahose.hyperliquid.sources";
const LIVE: &str = "live";
const CACHE: &str = "cache";
const REPLAY: &str = "replay:";
const SAMPLE: &str = "sample";
const SAMPLE_URL: &str = "https://github.com/datahose-org/hyperliquid/releases/download/sample/";
const SAMPLE_MAX_BYTES: usize = 500_000_000;
/// Where a cache process listens by default (spec/cache.md section 2).
const CACHE_HOST: &str = "127.0.0.1";
const CACHE_PORT: u16 = 8766;
const STREAMS: [&str; 3] = [L2Kind::STREAM, L4Kind::STREAM, PMKind::STREAM];
/// Two streams of one source.
const COMBINED: [&str; 2] = ["l2,posmap", "l4,posmap"];

/// How `open_source` opens a source (Python's keyword arguments). `url` and the settings of
/// `LiveOptions` apply to a live stream, `speed` to a replay, `events` to L4 only.
#[derive(Clone, Debug)]
pub struct SourceOptions {
    /// `l2`, `l4` or `posmap`, or `l2,posmap` or `l4,posmap` for both (a `Combined`); none: `l2`
    /// live, what the files hold for a replay.
    pub streams: Option<String>,
    pub coins: Option<Vec<String>>,
    pub url: Option<String>,
    pub speed: f64,
    pub events: bool,
    pub token: Option<String>,
    pub slot: Option<String>,
    pub ping_timeout: Option<Duration>,
    pub silence_timeout: Option<Duration>,
    pub route_search: bool,
    pub connect_ip: Option<String>,
    pub insecure_plain: bool,
}

impl Default for SourceOptions {
    fn default() -> Self {
        let live = LiveOptions::default();
        Self {
            streams: None,
            coins: None,
            url: None,
            speed: 1.0,
            events: true,
            token: None,
            slot: None,
            ping_timeout: live.ping_timeout,
            silence_timeout: live.silence_timeout,
            route_search: live.route_search,
            connect_ip: None,
            insecure_plain: false,
        }
    }
}

impl SourceOptions {
    fn live(&self) -> LiveOptions {
        LiveOptions {
            coins: self.coins.clone(),
            url: self.url.clone(),
            token: self.token.clone(),
            slot: self.slot.clone(),
            ping_timeout: self.ping_timeout,
            silence_timeout: self.silence_timeout,
            route_search: self.route_search,
            connect_ip: self.connect_ip.clone(),
            insecure_plain: self.insecure_plain,
            events: self.events,
        }
    }

    fn replay(&self) -> ReplayOptions {
        ReplayOptions {
            coins: self.coins.clone(),
            speed: self.speed,
            events: self.events,
        }
    }
}

/// A source opened by name: one stream, live or replayed, or two of one transport
/// (`Combined`). Its methods read it whatever it is: a program needn't match it.
pub enum Source {
    L2Stream(L2Stream),
    L4Stream(L4Stream),
    PMStream(PMStream),
    L2Replay(L2Replay),
    L4Replay(L4Replay),
    PMReplay(PMReplay),
    L2Combined(Combined<L2Stream>),
    L4Combined(Combined<L4Stream>),
    L2CombinedReplay(Combined<L2Replay>),
    L4CombinedReplay(Combined<L4Replay>),
}

fn either<M: Combine>(block: CombinedBlock<<M::Kind as Kind>::Block>) -> AnyBlock {
    match block {
        CombinedBlock::Main(block) => <M::Kind as Kind>::wrap(block),
        CombinedBlock::Pm(block) => AnyBlock::Pm(block),
    }
}

macro_rules! each {
    ($source:expr, $s:ident => $one:expr, $c:ident => $two:expr) => {
        match $source {
            Source::L2Stream($s) => $one,
            Source::L4Stream($s) => $one,
            Source::PMStream($s) => $one,
            Source::L2Replay($s) => $one,
            Source::L4Replay($s) => $one,
            Source::PMReplay($s) => $one,
            Source::L2Combined($c) => $two,
            Source::L4Combined($c) => $two,
            Source::L2CombinedReplay($c) => $two,
            Source::L4CombinedReplay($c) => $two,
        }
    };
}

impl Source {
    /// Every block of the source, each stream's in order.
    pub fn blocks(&self) -> BoxStream<'_, Result<AnyBlock, Error>> {
        match self {
            Self::L2Stream(s) => s.blocks().map_ok(AnyBlock::L2).boxed(),
            Self::L4Stream(s) => s.blocks().map_ok(AnyBlock::L4).boxed(),
            Self::PMStream(s) => s.blocks().map_ok(AnyBlock::Pm).boxed(),
            Self::L2Replay(s) => s.blocks().map_ok(AnyBlock::L2).boxed(),
            Self::L4Replay(s) => s.blocks().map_ok(AnyBlock::L4).boxed(),
            Self::PMReplay(s) => s.blocks().map_ok(AnyBlock::Pm).boxed(),
            Self::L2Combined(c) => c.blocks().map_ok(either::<L2Stream>).boxed(),
            Self::L4Combined(c) => c.blocks().map_ok(either::<L4Stream>).boxed(),
            Self::L2CombinedReplay(c) => c.blocks().map_ok(either::<L2Replay>).boxed(),
            Self::L4CombinedReplay(c) => c.blocks().map_ok(either::<L4Replay>).boxed(),
        }
    }

    /// [`Source::blocks`], ending with `AccessRefused` when a live source is refused for its
    /// token (HTTP 401). The stream itself keeps trying, slowly, as a program may wait for a
    /// token set anew on the server's side; the commands and the proxy stop instead, as waiting
    /// can't help them. It stays so for the source's later reads.
    #[doc(hidden)]
    pub fn blocks_until_refused(&self) -> BoxStream<'_, Result<AnyBlock, Error>> {
        match self {
            Self::L2Stream(s) => s.stop_on_refused(),
            Self::L4Stream(s) => s.stop_on_refused(),
            Self::PMStream(s) => s.stop_on_refused(),
            Self::L2Combined(c) => c.main().stop_on_refused(),
            Self::L4Combined(c) => c.main().stop_on_refused(),
            _ => {}
        }
        self.blocks()
    }

    /// The stream, or both as `streams` names them (`l2,posmap`).
    pub fn stream(&self) -> &'static str {
        fn of<S: Stream>(_: &S) -> &'static str {
            S::STREAM
        }
        fn both<M: Combine>(_: &Combined<M>) -> &'static str {
            Combined::<M>::STREAM
        }
        each!(self, s => of(s), c => both(c))
    }

    /// `live` or `replay`.
    pub fn transport(&self) -> &'static str {
        fn of<S: Stream>(_: &S) -> &'static str {
            S::TRANSPORT
        }
        fn both<M: Combine>(_: &Combined<M>) -> &'static str {
            Combined::<M>::TRANSPORT
        }
        each!(self, s => of(s), c => both(c))
    }

    /// Notices from Datahose so far, by id, oldest first.
    pub fn notices(&self) -> IndexMap<String, Notice> {
        each!(self, s => s.notices(), c => c.notices())
    }

    /// A live source whose last connection attempt was refused for its token (HTTP 401), and
    /// whether it had one; none for a replay or while not refused.
    #[doc(hidden)]
    pub fn refused(&self) -> Option<bool> {
        let live = match self {
            Self::L2Stream(s) => (s.refused(), s.has_token()),
            Self::L4Stream(s) => (s.refused(), s.has_token()),
            Self::PMStream(s) => (s.refused(), s.has_token()),
            Self::L2Combined(c) => (c.main().refused(), c.main().has_token()),
            Self::L4Combined(c) => (c.main().refused(), c.main().has_token()),
            _ => return None,
        };
        live.0.then_some(live.1)
    }

    /// The markets the source keeps (none: all).
    #[doc(hidden)]
    pub fn coins(&self) -> Option<Vec<String>> {
        each!(self, s => s.coins(), c => c.main().coins())
    }

    /// Whether the program named the markets the source keeps: a live source's, or a replay's
    /// filter (a replay without one follows each file's header).
    #[doc(hidden)]
    pub fn coins_named(&self) -> bool {
        match self {
            Self::L2Replay(s) => s.coins_named(),
            Self::L4Replay(s) => s.coins_named(),
            Self::PMReplay(s) => s.coins_named(),
            Self::L2CombinedReplay(c) => c.main().coins_named(),
            Self::L4CombinedReplay(c) => c.main().coins_named(),
            _ => true,
        }
    }

    /// A live source's address, without its query; none for a replay.
    #[doc(hidden)]
    pub fn base(&self) -> Option<String> {
        match self {
            Self::L2Stream(s) => Some(s.base().to_owned()),
            Self::L4Stream(s) => Some(s.base().to_owned()),
            Self::PMStream(s) => Some(s.base().to_owned()),
            Self::L2Combined(c) => Some(c.main().base().to_owned()),
            Self::L4Combined(c) => Some(c.main().base().to_owned()),
            _ => None,
        }
    }

    /// A live source's way in (`Live::way_in`).
    #[doc(hidden)]
    pub fn way_in(&self) -> Option<(Option<String>, Option<String>, f64)> {
        match self {
            Self::L2Stream(s) => s.way_in(),
            Self::L4Stream(s) => s.way_in(),
            Self::PMStream(s) => s.way_in(),
            Self::L2Combined(c) => c.main().way_in(),
            Self::L4Combined(c) => c.main().way_in(),
            _ => None,
        }
    }

    /// A replay's archive files (both series of a combined one), and the damage it found, per
    /// stream (as `streams()` lists them).
    #[doc(hidden)]
    pub fn replayed(&self) -> Option<(usize, Vec<Vec<String>>)> {
        match self {
            Self::L2Replay(s) => Some((s.files(), vec![s.damaged()])),
            Self::L4Replay(s) => Some((s.files(), vec![s.damaged()])),
            Self::PMReplay(s) => Some((s.files(), vec![s.damaged()])),
            Self::L2CombinedReplay(c) => {
                let (m, p) = c.streams();
                Some((m.files() + p.files(), vec![m.damaged(), p.damaged()]))
            }
            Self::L4CombinedReplay(c) => {
                let (m, p) = c.streams();
                Some((m.files() + p.files(), vec![m.damaged(), p.damaged()]))
            }
            _ => None,
        }
    }

    /// The markets one of its streams keeps now (a replay's follow each file's header).
    #[doc(hidden)]
    pub fn coins_of(&self, stream: StreamName) -> Option<Vec<String>> {
        match (self, stream) {
            (Self::L2Combined(c), StreamName::PositionMap) => c.pm().coins(),
            (Self::L4Combined(c), StreamName::PositionMap) => c.pm().coins(),
            (Self::L2CombinedReplay(c), StreamName::PositionMap) => c.pm().coins(),
            (Self::L4CombinedReplay(c), StreamName::PositionMap) => c.pm().coins(),
            _ => self.coins(),
        }
    }

    /// Taps: they see what the source receives (both streams of a `Combined`).
    pub fn taps(&self) -> MutexGuard<'_, Taps> {
        each!(self, s => s.taps(), c => c.taps())
    }

    /// The streams it reads, the main stream first.
    pub fn streams(&self) -> Vec<StreamName> {
        let mut streams = Vec::new();
        if self.l2().is_some() {
            streams.push(StreamName::L2);
        }
        if self.l4().is_some() {
            streams.push(StreamName::L4);
        }
        if self.pm().is_some() {
            streams.push(StreamName::PositionMap);
        }
        streams
    }

    /// Its L2 stream, or none.
    pub fn l2(&self) -> Option<StreamView<'_, L2Kind>> {
        match self {
            Self::L2Stream(s) => Some(StreamView::of(s)),
            Self::L2Replay(s) => Some(StreamView::of(s)),
            Self::L2Combined(c) => Some(StreamView::of(c.main())),
            Self::L2CombinedReplay(c) => Some(StreamView::of(c.main())),
            _ => None,
        }
    }

    /// Its L4 stream, or none.
    pub fn l4(&self) -> Option<StreamView<'_, L4Kind>> {
        match self {
            Self::L4Stream(s) => Some(StreamView::of(s)),
            Self::L4Replay(s) => Some(StreamView::of(s)),
            Self::L4Combined(c) => Some(StreamView::of(c.main())),
            Self::L4CombinedReplay(c) => Some(StreamView::of(c.main())),
            _ => None,
        }
    }

    /// Its PositionMap stream, or none.
    pub fn pm(&self) -> Option<StreamView<'_, PMKind>> {
        match self {
            Self::PMStream(s) => Some(StreamView::of(s)),
            Self::PMReplay(s) => Some(StreamView::of(s)),
            Self::L2Combined(c) => Some(StreamView::of(c.pm())),
            Self::L4Combined(c) => Some(StreamView::of(c.pm())),
            Self::L2CombinedReplay(c) => Some(StreamView::of(c.pm())),
            Self::L4CombinedReplay(c) => Some(StreamView::of(c.pm())),
            _ => None,
        }
    }

    /// Now, in seconds since 1970-01-01 UTC as `received` counts it.
    pub fn clock(&self) -> f64 {
        each!(self, s => s.clock(), c => c.main().clock())
    }

    /// Now, on a clock that setting the machine's clock doesn't move ([`Stream::steady`]).
    pub fn steady(&self) -> f64 {
        each!(self, s => s.steady(), c => c.main().steady())
    }

    /// When the current connection started (a replay: its playback).
    pub fn connected_at(&self) -> f64 {
        each!(self, s => s.connected_at(), c => c.main().connected_at())
    }

    /// Reconnects so far.
    pub fn reconnects(&self) -> u64 {
        each!(self, s => s.reconnects(), c => c.main().reconnects())
    }

    /// Bytes received so far (both streams of a combined connection).
    pub fn bytes_received(&self) -> u64 {
        each!(self, s => s.bytes_received(), c => c.main().bytes_received())
    }
}

/// Any source by the name the `--source` flag uses. Fails with `Error::SourceError` with a
/// message for the user, or `Error::ArchiveError` for a file that isn't an archive this
/// version can read.
pub async fn open_source(source: &str, options: SourceOptions) -> Result<Source, Error> {
    if let Some(streams) = options.streams.as_deref().filter(|s| s.contains(',')) {
        return combined(source, streams, &options).await;
    }
    let mut options = options;
    let mut source = source;
    if source == CACHE || source.starts_with("cache:") {
        if options.url.is_some() {
            return Err(SourceError(
                "--url and --source cache... both say where the stream comes from: use one".into(),
            )
            .into());
        }
        let url = cache_url(source)?;
        if options.connect_ip.is_none() {
            // with an address of its own the stream connects there first: the host's DNS answer
            // may not even exist
            probe(&url).await?;
        }
        options.url = Some(url);
        source = LIVE;
        options.route_search = false; // a cache process is a plain address, not Cloudflare
        options.token = Some(String::new()); // the access token is Datahose's: a cache process never gets it
    }
    if source == LIVE {
        let name = options.streams.as_deref().unwrap_or(L2Kind::STREAM);
        let live = options.live();
        let opened = match name {
            "l2" => L2Stream::new(live).map(Source::L2Stream),
            "l4" => L4Stream::new(live).map(Source::L4Stream),
            "posmap" => PMStream::new(live).map(Source::PMStream),
            _ => {
                return Err(SourceError(format!(
                    "unknown stream {name:?}: use {}",
                    STREAMS.join(" or ")
                ))
                .into());
            }
        };
        return opened.map_err(|e| match e {
            Error::ValueError(why) => SourceError(why).into(), // e.g. too many markets
            other => other,
        });
    }
    if let Some(spec) = source
        .strip_prefix(REPLAY)
        .or((source == SAMPLE).then_some(""))
    {
        let streams = options.streams.as_deref();
        let paths = if source == SAMPLE {
            vec![sample_file(streams.unwrap_or(L2Kind::STREAM)).await?]
        } else {
            replay_files(spec, streams)?
        };
        let replay = open_replay(paths.clone(), options.replay())?;
        if let Some(streams) = streams.filter(|s| *s != replay.stream()) {
            return Err(SourceError(format!(
                "{} holds the {} stream, not {streams}",
                paths[0].display(),
                replay.stream()
            ))
            .into());
        }
        return Ok(replay);
    }
    Err(SourceError(format!(
        "unknown source {source:?}: use '{LIVE}', '{CACHE}', '{REPLAY}FILE' or '{SAMPLE}'"
    ))
    .into())
}

/// Both `streams` (`l2,posmap` or `l4,posmap`, either order) from `source`.
async fn combined(source: &str, streams: &str, options: &SourceOptions) -> Result<Source, Error> {
    let mut names: Vec<&str> = streams.split(',').collect();
    names.sort_unstable();
    let main = match names.as_slice() {
        ["l2", "posmap"] => L2Kind::STREAM,
        ["l4", "posmap"] => L4Kind::STREAM,
        _ => {
            return Err(SourceError(format!(
                "unknown streams {streams:?}: two come together only as {}",
                COMBINED.join(" or ")
            ))
            .into());
        }
    };
    let open = |stream: &'static str| {
        let options = SourceOptions {
            streams: Some(stream.to_owned()),
            ..options.clone()
        };
        async move {
            match source.strip_prefix(REPLAY) {
                Some(spec) => open_replay(
                    of_stream(replay_files(spec, Some(stream))?, stream)?,
                    options.replay(),
                ),
                // live, a cache process, or the sample (all its streams are recorded at the same time)
                None => Box::pin(open_source(source, options)).await,
            }
        }
    };
    let (main, pm) = (open(main).await?, open(PMKind::STREAM).await?);
    let made = match (main, pm) {
        (Source::L2Stream(m), Source::PMStream(p)) => Combined::new(m, p).map(Source::L2Combined),
        (Source::L4Stream(m), Source::PMStream(p)) => Combined::new(m, p).map(Source::L4Combined),
        (Source::L2Replay(m), Source::PMReplay(p)) => {
            Combined::new(m, p).map(Source::L2CombinedReplay)
        }
        (Source::L4Replay(m), Source::PMReplay(p)) => {
            Combined::new(m, p).map(Source::L4CombinedReplay)
        }
        (m, p) => {
            return Err(SourceError(format!(
                "{} and {} can't be read together",
                m.stream(),
                p.stream()
            ))
            .into());
        }
    };
    made.map_err(|e| match e {
        Error::ValueError(why) => SourceError(why).into(),
        other => other,
    })
}

/// The files of `paths` that hold `stream` (named files may hold either).
fn of_stream(paths: Vec<PathBuf>, stream: &str) -> Result<Vec<PathBuf>, Error> {
    let mut held = Vec::new();
    for path in paths {
        if stream_of(&path)? == stream {
            held.push(path);
        }
    }
    if held.is_empty() {
        return Err(SourceError(format!("no {stream} archive files among the files given")).into());
    }
    Ok(held)
}

/// The stream a file's header names; a file without a header (empty, cut off), the one its
/// name starts with: played back, it is skipped and reported.
fn stream_of(path: &Path) -> Result<String, Error> {
    match read_header(path) {
        Ok(head) => Ok(head.stream),
        Err(e) if e.is_no_header() => Ok(path
            .file_name()
            .map(|n| {
                n.to_string_lossy()
                    .split('-')
                    .next()
                    .unwrap_or("")
                    .to_owned()
            })
            .unwrap_or_default()),
        Err(e) => Err(e.into()),
    }
}

/// The stream address of `cache`, `cache:HOST` or `cache:HOST:PORT`: `ws://` on this machine,
/// `wss://` anywhere else.
pub(crate) fn cache_url(source: &str) -> Result<String, SourceError> {
    let place = source.strip_prefix(CACHE).unwrap_or(source);
    let place = place.strip_prefix(':').unwrap_or(place);
    let place = if place.is_empty() {
        format!("{CACHE_HOST}:{CACHE_PORT}")
    } else {
        place.to_owned()
    };
    // the source isn't repeated: it may hold a password
    let refused = || {
        SourceError(
            "that isn't a cache address: use cache, cache:HOST or cache:HOST:PORT (a port other than 0)"
                .into(),
        )
    };
    if !place.is_ascii()
        || place.contains(['/', '?', '#', '@', '\\', '%'])
        || place.chars().any(|c| c.is_whitespace() || c.is_control())
        || place.ends_with(':')
    {
        // HOST[:PORT] only, as in Python: ASCII, nothing the parser would drop, strip, unescape or
        // map (a full-width digit), no empty port
        return Err(refused());
    }
    // a scheme without a default port: a written :80 or :443 stays what it says
    let parsed = url::Url::parse(&format!("cache://{place}")).map_err(|_| refused())?;
    let host = match parsed.host() {
        // as a special scheme's parser makes it: lowercase, an IPv4 address in full ("LOCALHOST",
        // "127.1": this machine)
        Some(url::Host::Domain(d)) => url::Url::parse(&format!("ws://{d}/"))
            .ok()
            .and_then(|u| u.host_str().map(str::to_owned))
            .ok_or_else(refused)?,
        Some(url::Host::Ipv4(ip)) => ip.to_string(),
        Some(url::Host::Ipv6(ip)) => format!("[{ip}]"),
        None => return Err(refused()),
    };
    if host.is_empty()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.path(), "" | "/")
        || parsed.query().is_some()
        || parsed.port() == Some(0)
    {
        return Err(refused());
    }
    let port = parsed.port().unwrap_or(CACHE_PORT);
    let scheme = if tls::is_loopback(&host) { "ws" } else { "wss" };
    Ok(format!("{scheme}://{host}:{port}"))
}

/// Fail clearly when nothing listens where the cache process should be.
async fn probe(url: &str) -> Result<(), SourceError> {
    let parsed = url::Url::parse(url).map_err(|e| SourceError(e.to_string()))?;
    let host = parsed
        .host_str()
        .unwrap_or("")
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    // the address cache_url made always has its port; url drops a default one (:80, :443)
    let port = parsed.port_or_known_default().unwrap_or(CACHE_PORT);
    let connected = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::TcpStream::connect((host.as_str(), port)),
    )
    .await;
    match connected {
        Ok(Ok(_)) => Ok(()),
        _ => Err(SourceError(format!(
            "no cache process at {host}:{port}: start one with 'datahose cache'"
        ))),
    }
}

/// The files of `replay:FILE,...`; a folder stands for its archive files of `stream` (none:
/// the one stream it holds files of), oldest first.
pub(crate) fn replay_files(spec: &str, stream: Option<&str>) -> Result<Vec<PathBuf>, SourceError> {
    let mut out = Vec::new();
    for part in spec.split(',').filter(|p| !p.is_empty()) {
        let path = PathBuf::from(part);
        if path.is_dir() {
            out.extend(folder_files(&path, stream)?);
        } else if path.is_file() {
            out.push(path);
        } else {
            return Err(SourceError(format!(
                "no such file or folder: {}",
                path.display()
            )));
        }
    }
    if out.is_empty() {
        return Err(SourceError(
            "replay: needs a file or folder, e.g. replay:l4-2026-12-01T05.dharc.zst".into(),
        ));
    }
    Ok(out)
}

fn folder_files(folder: &Path, stream: Option<&str>) -> Result<Vec<PathBuf>, SourceError> {
    let names: Vec<String> = std::fs::read_dir(folder)
        .map_err(|e| SourceError(format!("can't read {}: {e}", folder.display())))?
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().is_file())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(SUFFIX) && !name.starts_with('.'))
        .collect();
    let streams: Vec<&str> = stream.map_or(STREAMS.to_vec(), |s| vec![s]);
    let mut held: Vec<(&str, Vec<&String>)> = Vec::new();
    for s in streams {
        let mut files: Vec<&String> = names.iter().filter(|n| n.starts_with(s)).collect();
        files.sort_by_key(|n| file_order(n));
        if !files.is_empty() {
            held.push((s, files));
        }
    }
    match held.as_slice() {
        [] => Err(SourceError(format!(
            "no {}archive files ({SUFFIX}) in {}",
            stream.map_or(String::new(), |s| format!("{s} ")),
            folder.display()
        ))),
        [(_, files)] => Ok(files.iter().map(|n| folder.join(n)).collect()),
        _ => {
            let kinds: Vec<&str> = held.iter().map(|(s, _)| *s).collect();
            Err(SourceError(format!(
                "{} holds {} archive files: choose one with --streams",
                folder.display(),
                kinds.join(" and ")
            )))
        }
    }
}

/// The sample recording of a stream: downloaded once from the project's GitHub release, then
/// kept in the cache folder (delete it there to get a newer one).
async fn sample_file(stream: &str) -> Result<PathBuf, SourceError> {
    let folder = routes::cache_file()
        .parent()
        .map(|p| p.join("sample"))
        .unwrap_or_default();
    let path = folder.join(format!("{stream}{SUFFIX}"));
    if path.exists() {
        return Ok(path);
    }
    let url = format!("{SAMPLE_URL}{stream}{SUFFIX}");
    log::info!(target: LOG, "downloading the {stream} sample (once) from {}", crate::address_shown(&url));
    // a download of its own: two programs fetching the sample at once don't share a file
    let part = folder.join(format!(
        "{stream}{SUFFIX}.part-{}-{}",
        std::process::id(),
        now_ns()
    ));
    let failed = |e: &dyn std::fmt::Display| {
        SourceError(format!(
            "can't download the {stream} sample ({e}): {}",
            crate::address_shown(&url)
        ))
    };
    std::fs::create_dir_all(&folder).map_err(|e| failed(&e))?;
    let mut file = std::fs::File::create_new(&part).map_err(|e| failed(&e))?;
    let part = PartFile(Some(part)); // ours only once created: another's file is never removed
    download(&url, &mut file, stream).await?;
    drop(file);
    std::fs::rename(part.path(), &path).map_err(|e| {
        SourceError(format!(
            "can't keep the {stream} sample ({e}): {}",
            path.display()
        ))
    })?;
    part.kept();
    Ok(path)
}

/// A download's file, removed unless it was kept: also when the download is cancelled.
struct PartFile(Option<PathBuf>);

impl PartFile {
    fn path(&self) -> &Path {
        self.0.as_deref().expect("not kept yet")
    }

    fn kept(mut self) {
        self.0 = None;
    }
}

impl Drop for PartFile {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn now_ns() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

async fn download(url: &str, file: &mut std::fs::File, stream: &str) -> Result<(), SourceError> {
    use std::io::Write;
    let failed = |e: &dyn std::fmt::Display| {
        SourceError(format!(
            "can't download the {stream} sample ({e}): {}",
            crate::address_shown(url)
        ))
    };
    if !crate::allowed_outside(url) {
        return Err(failed(&"not an HTTPS address without user or password"));
    }
    let http = crate::outside_client(Duration::from_secs(600), Duration::from_secs(60))
        .map_err(|e| failed(&e))?;
    let mut response = http
        .get(url)
        .send()
        .await
        .map_err(|e| failed(&crate::http_error(e)))?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Err(SourceError(format!(
            "there is no {stream} sample at {} yet; record your own with 'datahose record'",
            crate::address_shown(url)
        )));
    }
    if !response.status().is_success() {
        return Err(failed(&format!("HTTP {}", response.status().as_u16())));
    }
    let mut got = 0;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| failed(&crate::http_error(e)))?
    {
        got += chunk.len();
        if got > SAMPLE_MAX_BYTES {
            return Err(SourceError(format!(
                "the sample at {} is larger than expected; not using it",
                crate::address_shown(url)
            )));
        }
        file.write_all(&chunk).map_err(|e| failed(&e))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_addresses() {
        // spec/vectors/addresses/cache.json (Python runs the same)
        for case in crate::live::tests::address_cases("cache") {
            let source = case["source"].as_str().unwrap();
            match (cache_url(source), case["url"].as_str()) {
                (Ok(url), Some(want)) => assert_eq!(url, want, "{source}"),
                (Err(e), None) => assert!(!e.0.contains("secret"), "{}", e.0),
                (got, want) => panic!("{source}: {got:?} against {want:?}"),
            }
        }
    }
}
