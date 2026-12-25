//! Finding the fastest way into Cloudflare's network for the stream's host name.
//!
//! The stream runs on Cloudflare, which serves a host name on almost all of its addresses (the
//! TLS server name and the Host header pick the site; the few that answer a host with a refusal
//! of their own are left out, `served`), and some networks route the addresses DNS gives to a
//! far-away Cloudflare location. `discover` probes one or two addresses from every block of
//! Cloudflare's published ranges, plus the DNS answer, and ranks them by round-trip time.
//! Results are cached (`cached_routes`) in the same file the Python package uses; the DNS path
//! always stays the last fallback.

use crate::{stream::now, tls};
use ipnet::IpNet;
use rand::{seq::IndexedRandom, Rng};
use serde_json::{json, Map, Value};
use std::{
    net::IpAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Semaphore,
    time::timeout,
};

const LOG: &str = "datahose.hyperliquid.routes";
/// Cloudflare's published address ranges, one per line; no copy is built in, they change.
const RANGES_URLS: [&str; 2] = [
    "https://www.cloudflare.com/ips-v4",
    "https://www.cloudflare.com/ips-v6",
];
const RANGES_TIMEOUT: Duration = Duration::from_secs(3);
const RANGES_MAX_BYTES: usize = 65_536;
/// A cached copy is used this long when the fetch fails.
const RANGES_MAX_AGE_S: f64 = 30.0 * 86_400.0;
/// Probes per search, whatever the ranges look like.
const MAX_CANDIDATES: usize = 200;
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
pub(crate) const CACHE_TTL: Duration = Duration::from_secs(86_400);
/// Addresses tried before DNS.
const KEEP: usize = 3;
/// DNS is kept unless another address is faster by this much (and by this share of DNS's time).
const MIN_GAIN_MS: f64 = 5.0;
const MIN_GAIN_SHARE: f64 = 0.2;
pub(crate) const DNS: &str = "DNS";

/// One way in: `ip` (or `DNS` for the host's own answer), where it enters, how fast.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Route {
    pub ip: String,
    pub colo: String,
    pub rtt_ms: f64,
}

impl Route {
    pub(crate) fn plain(ip: &str) -> Self {
        Self {
            ip: ip.into(),
            colo: String::new(),
            rtt_ms: 0.0,
        }
    }

    pub(crate) fn describe(&self) -> String {
        if self.colo.is_empty() {
            self.ip.clone()
        } else {
            format!("{} ({}, {} ms)", self.ip, self.colo, self.rtt_ms)
        }
    }
}

/// The valid network ranges in `text`, one per line; anything else is skipped, and so are
/// ranges wider than /8 (IPv4) or /16 (IPv6): no real list has them.
pub(crate) fn parse_ranges(text: &str) -> Vec<IpNet> {
    let mut out: Vec<IpNet> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        let Ok(net) = line.trim().parse::<IpNet>().map(|n| n.trunc()) else {
            continue;
        };
        let (min, max) = match net {
            IpNet::V4(_) => (8, 30),
            IpNet::V6(_) => (16, 126),
        };
        if (min..=max).contains(&net.prefix_len()) && !out.contains(&net) {
            out.push(net);
        }
    }
    out
}

/// `per_block` addresses from every /16 (IPv4) or /32 (IPv6) inside `ranges`, at most `limit`
/// (a random pick from them).
fn candidates(ranges: &[IpNet], per_block: usize, limit: usize) -> Vec<IpAddr> {
    let mut rng = rand::rng();
    let mut out = Vec::new();
    'ranges: for net in ranges {
        let size = if matches!(net, IpNet::V4(_)) { 16 } else { 32 };
        let blocks: Vec<IpNet> = if net.prefix_len() < size {
            net.subnets(size).map(|s| s.collect()).unwrap_or_default()
        } else {
            vec![*net]
        };
        for block in blocks {
            let bits = match block {
                IpNet::V4(_) => 32,
                IpNet::V6(_) => 128,
            } - u32::from(block.prefix_len());
            let hosts = (1u128 << bits) - 2;
            let base = match block.network() {
                IpAddr::V4(ip) => u128::from(u32::from(ip)),
                IpAddr::V6(ip) => u128::from(ip),
            };
            for _ in 0..per_block {
                let n = base + 1 + rng.random_range(0..hosts);
                out.push(match block {
                    IpNet::V4(_) => IpAddr::from((n as u32).to_be_bytes()),
                    IpNet::V6(_) => IpAddr::from(n.to_be_bytes()),
                });
            }
            if out.len() > 50 * limit {
                break 'ranges; // don't walk a huge range to the end just to sample from it
            }
        }
    }
    if out.len() <= limit {
        out
    } else {
        out.choose_multiple(&mut rng, limit).copied().collect()
    }
}

/// Cloudflare's current ranges, none if they can't be had in time.
async fn fetch_ranges(http: &reqwest::Client) -> Vec<IpNet> {
    let one = |url: &'static str| async move {
        let result = timeout(RANGES_TIMEOUT, async {
            let response = http
                .get(url)
                .header(
                    reqwest::header::USER_AGENT,
                    "datahose-hyperliquid route search",
                )
                .send()
                .await?
                .error_for_status()?;
            // at most RANGES_MAX_BYTES, kept as it comes: a larger answer isn't buffered whole
            let mut response = response;
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                body.extend_from_slice(&chunk[..chunk.len().min(RANGES_MAX_BYTES - body.len())]);
                if body.len() == RANGES_MAX_BYTES {
                    break;
                }
            }
            Ok::<_, reqwest::Error>(body)
        })
        .await;
        match result {
            Ok(Ok(body)) => parse_ranges(&String::from_utf8_lossy(&body)),
            Ok(Err(e)) => {
                log::info!(target: LOG, "could not fetch {url}: {e}");
                Vec::new()
            }
            Err(_) => {
                log::info!(target: LOG, "could not fetch {url}: timed out");
                Vec::new()
            }
        }
    };
    let (v4, v6) = futures::join!(one(RANGES_URLS[0]), one(RANGES_URLS[1]));
    v4.into_iter().chain(v6).collect()
}

/// Fresh ranges (and cache them); else the cached ones, up to `RANGES_MAX_AGE_S` old; else
/// none (only DNS is left).
async fn current_ranges(http: &reqwest::Client) -> Vec<IpNet> {
    let at = now();
    let fresh = fetch_ranges(http).await;
    let mut data = load();
    if !fresh.is_empty() {
        let list: Vec<String> = fresh.iter().map(IpNet::to_string).collect();
        data.insert("ranges".into(), json!({"at": at, "list": list}));
        save(&data);
        return fresh;
    }
    let cached = data.get("ranges").and_then(|cached| {
        let age = at - cached.get("at")?.as_f64()?;
        let list = cached.get("list")?.as_array()?;
        let text: Vec<String> = list
            .iter()
            .map(|r| r.as_str().unwrap_or("").to_owned())
            .collect();
        (age <= RANGES_MAX_AGE_S).then(|| parse_ranges(&text.join("\n")))
    });
    if let Some(ranges) = cached.filter(|r| !r.is_empty()) {
        log::info!(target: LOG, "using the cached copy of Cloudflare's address ranges");
        return ranges;
    }
    log::warn!(target: LOG, "Cloudflare's address ranges are not available; connecting through the DNS address");
    Vec::new()
}

/// The start of the answer to `GET https://host<path>` at `ip` (none: the address DNS gives);
/// none without one.
async fn get(host: &str, ip: Option<IpAddr>, path: &str) -> Option<String> {
    let config = tls::client_config().ok()?;
    let name = rustls::pki_types::ServerName::try_from(host.to_owned()).ok()?;
    let body = timeout(PROBE_TIMEOUT, async {
        let tcp = match ip {
            Some(ip) => TcpStream::connect((ip, 443)).await,
            None => TcpStream::connect((host, 443)).await,
        }
        .ok()?;
        let mut tls = tokio_rustls::TlsConnector::from(config)
            .connect(name, tcp)
            .await
            .ok()?;
        let request = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        tls.write_all(request.as_bytes()).await.ok()?;
        let mut body = Vec::new();
        let mut chunk = [0; 4096];
        while body.len() < 4096 {
            match tls.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => body.extend_from_slice(&chunk[..n]),
            }
        }
        Some(body)
    })
    .await
    .ok()??;
    Some(body.iter().map(|&b| char::from(b)).collect())
}

/// The Cloudflare location that answers `https://host/cdn-cgi/trace` at `ip`; none if `ip`
/// doesn't answer it. Every Cloudflare address answers it, also for a host it doesn't serve
/// (`served`).
async fn colo_of(host: &str, ip: IpAddr) -> Option<String> {
    let body = get(host, Some(ip), "/cdn-cgi/trace").await?;
    if !body.starts_with("HTTP/1.1 200") {
        return None;
    }
    body.lines()
        .find_map(|line| line.strip_prefix("colo=").map(str::to_owned))
}

/// The HTTP status `GET https://host/` gets at `ip` (none: the address DNS gives); none without
/// an answer.
async fn status_of(host: &str, ip: Option<IpAddr>) -> Option<u16> {
    let head = get(host, ip, "/").await?;
    let mut words = head.split_whitespace();
    if !words.next()?.starts_with("HTTP/") {
        return None;
    }
    let status = words.next()?;
    status
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| status.parse().ok())
        .flatten()
}

/// `paths` (connect order, DNS last) without the addresses that don't serve `host`, at most
/// `keep` of them: some Cloudflare addresses answer every request for a host they don't serve
/// with a refusal of their own (403). An address is kept when `GET /` gets the status it gets at
/// the address DNS gives; without that answer only DNS is left.
async fn served(host: &str, paths: Vec<Route>, keep: usize) -> Vec<Route> {
    let ips: Vec<&Route> = paths.iter().filter(|p| p.ip != DNS).collect();
    if ips.is_empty() {
        return paths;
    }
    let (want, got) = tokio::join!(
        status_of(host, None),
        futures::future::join_all(ips.iter().map(|p| async move {
            match p.ip.parse() {
                Ok(ip) => status_of(host, Some(ip)).await,
                Err(_) => None,
            }
        }))
    );
    kept(&paths, want, &got, keep)
}

/// `served`'s choice: the addresses of `paths` whose status (`got`, in their order) is `want`,
/// at most `keep`, then DNS.
fn kept(paths: &[Route], want: Option<u16>, got: &[Option<u16>], keep: usize) -> Vec<Route> {
    let ips = paths.iter().filter(|p| p.ip != DNS);
    let mut out: Vec<Route> = ips
        .zip(got)
        .filter(|(_, status)| want.is_some() && **status == want)
        .map(|(p, _)| p.clone())
        .take(keep)
        .collect();
    out.extend(paths.iter().filter(|p| p.ip == DNS).cloned());
    out
}

/// Fastest of `tries` TCP connects to `ip`:443 (one round trip each).
async fn rtt_ms(ip: IpAddr, tries: usize) -> Option<f64> {
    let mut best: Option<f64> = None;
    for _ in 0..tries {
        let started = Instant::now();
        if let Ok(Ok(_)) = timeout(PROBE_TIMEOUT, TcpStream::connect((ip, 443))).await {
            let t = started.elapsed().as_secs_f64() * 1000.0;
            best = Some(best.map_or(t, |b: f64| b.min(t)));
        }
    }
    best.map(|t| (t * 10.0).round() / 10.0)
}

/// Where `ip` enters and how fast, if it serves `host`. All addresses are checked at once, but
/// timed a few at a time (`timing`): many TLS handshakes at once would skew the times.
async fn probe(host: &str, ip: IpAddr, timing: Arc<Semaphore>) -> Option<Route> {
    let colo = colo_of(host, ip).await?;
    let _permit = timing.acquire().await.ok()?;
    let rtt = rtt_ms(ip, 3).await?;
    Some(Route {
        ip: ip.to_string(),
        colo,
        rtt_ms: rtt,
    })
}

async fn resolve(host: &str) -> Vec<IpAddr> {
    let mut out = Vec::new();
    if let Ok(addresses) = tokio::net::lookup_host((host, 443)).await {
        for a in addresses {
            if !out.contains(&a.ip()) {
                out.push(a.ip());
            }
        }
    }
    out
}

/// Every address that serves `host`, fastest first; the DNS answer comes back as `DNS`.
async fn discover(host: &str, http: &reqwest::Client) -> Vec<Route> {
    let dns_ips = resolve(host).await;
    let ranges = current_ranges(http).await;
    let mut ips = dns_ips.clone();
    for ip in candidates(&ranges, 2, MAX_CANDIDATES) {
        if !ips.contains(&ip) {
            ips.push(ip);
        }
    }
    let timing = Arc::new(Semaphore::new(4));
    let found =
        futures::future::join_all(ips.into_iter().map(|ip| probe(host, ip, timing.clone()))).await;
    let paths: Vec<Route> = found.into_iter().flatten().collect();
    let is_dns = |r: &Route| dns_ips.iter().any(|ip| ip.to_string() == r.ip);
    let mut rest: Vec<Route> = paths.iter().filter(|r| !is_dns(r)).cloned().collect();
    if let Some(best) = paths
        .iter()
        .filter(|r| is_dns(r))
        .min_by(|a, b| a.rtt_ms.total_cmp(&b.rtt_ms))
    {
        rest.push(Route {
            ip: DNS.into(),
            colo: best.colo.clone(),
            rtt_ms: best.rtt_ms,
        });
    }
    rest.sort_by(|a, b| a.rtt_ms.total_cmp(&b.rtt_ms));
    rest
}

/// Connect order: up to `keep` addresses clearly faster than DNS, then DNS (always last).
fn choose(paths: &[Route], keep: usize) -> Vec<Route> {
    let Some(dns) = paths.iter().find(|p| p.ip == DNS) else {
        let mut out: Vec<Route> = paths
            .iter()
            .filter(|p| p.ip != DNS)
            .take(keep)
            .cloned()
            .collect();
        out.push(Route::plain(DNS));
        return out;
    };
    let gain = MIN_GAIN_MS.max(MIN_GAIN_SHARE * dns.rtt_ms);
    let mut out: Vec<Route> = paths
        .iter()
        .filter(|p| p.ip != DNS && dns.rtt_ms - p.rtt_ms >= gain)
        .take(keep)
        .cloned()
        .collect();
    out.push(dns.clone());
    out
}

/// The cache file, shared with the Python package: `XDG_CACHE_HOME` or `~/.cache`, then
/// `datahose/hyperliquid/routes.json`.
pub(crate) fn cache_file() -> PathBuf {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let home = std::env::var_os("HOME")
                .or_else(|| std::env::var_os("USERPROFILE"))
                .unwrap_or_default();
            PathBuf::from(home).join(".cache")
        });
    base.join("datahose")
        .join("hyperliquid")
        .join("routes.json")
}

fn load() -> Map<String, Value> {
    match std::fs::read(cache_file())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
    {
        Some(Value::Object(data)) => data,
        _ => Map::new(),
    }
}

fn save(data: &Map<String, Value>) {
    let file = cache_file();
    let tmp = file.with_extension("tmp");
    let written = file
        .parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| std::fs::write(&tmp, serde_json::to_vec(data).expect("JSON")))
        .and_then(|()| std::fs::rename(&tmp, &file));
    drop(written); // no cache: search again next time
}

fn read_cache(host: &str, at: f64) -> Option<Vec<Route>> {
    let entry = load().get("routes")?.get(host)?.clone();
    if at - entry.get("at")?.as_f64()? > CACHE_TTL.as_secs_f64() {
        return None;
    }
    entry
        .get("routes")?
        .as_array()?
        .iter()
        .map(|r| {
            Some(Route {
                ip: r.get("ip")?.as_str()?.into(),
                colo: r.get("colo")?.as_str()?.into(),
                rtt_ms: r.get("rtt_ms")?.as_f64()?,
            })
        })
        .collect()
}

fn write_cache(host: &str, paths: &[Route], at: f64) {
    let mut data = load();
    if !data.get("routes").is_some_and(Value::is_object) {
        data.insert("routes".into(), Value::Object(Map::new()));
    }
    let routes: Vec<Value> = paths
        .iter()
        .map(|p| json!({"ip": p.ip, "colo": p.colo, "rtt_ms": p.rtt_ms}))
        .collect();
    data["routes"][host] = json!({"at": at, "routes": routes});
    save(&data);
}

/// Drop the cached result, e.g. when a cached address stopped working.
pub(crate) fn forget(host: &str) {
    write_cache(host, &[], 0.0);
}

/// `choose` over `discover`, the addresses checked by `served`, cached for `CACHE_TTL` per host.
pub(crate) async fn cached_routes(host: &str, http: &reqwest::Client) -> Vec<Route> {
    let at = now();
    if let Some(paths) = read_cache(host, at).filter(|p| !p.is_empty()) {
        return paths;
    }
    let paths = served(host, choose(&discover(host, http).await, 2 * KEEP), KEEP).await;
    write_cache(host, &paths, at);
    paths
}

/// Only for `wss://` to a host name, and not through a proxy (the proxy picks the way in).
pub(crate) fn search_possible(url: &str) -> bool {
    let Ok(u) = url::Url::parse(url) else {
        return false;
    };
    let host = match u.host() {
        Some(url::Host::Domain(host)) => host.to_owned(),
        _ => return false,
    };
    // the probes reach port 443 only: another port is never searched
    u.scheme() == "wss" && u.port_or_known_default() == Some(443) && !proxied(&host)
}

/// Through a proxy: the HTTP client's own reading of the environment (crate::fetch), as Python's
/// urllib reads it.
fn proxied(host: &str) -> bool {
    use crate::fetch::{bypassed, proxy_env, Setting};
    let set = ["wss", "https", "all"]
        .iter()
        .any(|kind| !matches!(proxy_env(kind), Setting::Unset));
    let no_proxy = match proxy_env("no") {
        Setting::Value(v) => v,
        _ => String::new(),
    };
    // the port as the HTTP client matches it: none for the default one
    set && !bypassed(host, None, &no_proxy)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Route search: wss:// to a host name on port 443 only, whatever the proxy settings.
    #[test]
    fn route_search_only_where_the_probes_reach() {
        assert!(!search_possible("wss://stream.example:8443/x"));
        assert!(!search_possible("wss://stream.example:0/x"));
        assert!(!search_possible("ws://stream.example/x"));
        assert!(!search_possible("wss://127.0.0.1/x"));
        assert!(!search_possible("not an address"));
    }

    #[test]
    fn ranges_and_candidates() {
        let ranges = parse_ranges(
            "173.245.48.0/20\nnonsense\n10.0.0.0/4\n2400:cb00::/32\n173.245.48.0/20\n",
        );
        assert_eq!(ranges.len(), 2);
        let ips = candidates(&ranges, 2, 200);
        assert_eq!(ips.len(), 4);
        assert!(ips.iter().all(|ip| ranges.iter().any(|r| r.contains(ip))));
        let wide = parse_ranges("104.16.0.0/13");
        assert_eq!(candidates(&wide, 2, 200).len(), 16);
        assert_eq!(candidates(&wide, 2, 5).len(), 5);
    }

    #[test]
    fn dns_stays_last() {
        let route = |ip: &str, rtt_ms: f64| Route {
            ip: ip.into(),
            colo: "X".into(),
            rtt_ms,
        };
        let paths = [
            route("192.0.2.1", 5.0),
            route("192.0.2.2", 38.0),
            route(DNS, 40.0),
        ];
        assert_eq!(
            choose(&paths, 3),
            [route("192.0.2.1", 5.0), route(DNS, 40.0)]
        );
        assert_eq!(
            choose(&paths[..1], 3),
            [route("192.0.2.1", 5.0), Route::plain(DNS)]
        );
    }

    /// An address is kept when `GET /` gets DNS's status there: 198.51.100.2 plays a Cloudflare
    /// address that answers the host with its own 403 (seen 2026-12-21).
    #[test]
    fn served_keeps_the_addresses_that_answer_like_dns() {
        let mut paths: Vec<Route> = (1..=5)
            .map(|i| Route {
                ip: format!("198.51.100.{i}"),
                colo: "NRT".into(),
                rtt_ms: 0.4,
            })
            .collect();
        paths.push(Route::plain(DNS));
        let got = [Some(404), Some(403), None, Some(404), Some(404)];
        let ips = |r: Vec<Route>| r.into_iter().map(|r| r.ip).collect::<Vec<_>>();
        assert_eq!(
            ips(kept(&paths, Some(404), &got, 2)),
            ["198.51.100.1", "198.51.100.4", DNS]
        );
        // DNS's address didn't answer: nothing to compare with, DNS alone
        assert_eq!(ips(kept(&paths, None, &got, 3)), [DNS]);
    }
}
