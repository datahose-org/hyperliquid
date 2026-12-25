//! Flags and checks shared by the commands.

use clap::Args;
use std::time::Duration;

/// The longest name for `--slot`.
pub const MAX_SLOT: usize = 64;

/// Market names, as `--coins` takes them.
#[derive(Clone, Debug)]
pub struct Coins(pub Vec<String>);

pub fn coins_arg(text: &str) -> Result<Coins, String> {
    let coins: Vec<String> = text
        .split(',')
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .map(str::to_owned)
        .collect();
    if coins.is_empty() {
        return Err("no market names: give them comma-separated, e.g. BTC,ETH".into());
    }
    Ok(Coins(coins))
}

/// By the streams' own rule (`check_ws_address`), whose message doesn't repeat it.
pub fn url_arg(text: &str) -> Result<String, String> {
    let url = text.trim_end_matches('/');
    datahose_hyperliquid::check_ws_address(url).map_err(|e| e.to_string())?;
    Ok(url.to_owned())
}

pub fn slot_arg(text: &str) -> Result<String, String> {
    let n = text.chars().count();
    if n == 0 || n > MAX_SLOT {
        return Err(format!(
            "'{text}' is not a connection name: 1 to {MAX_SLOT} characters"
        ));
    }
    Ok(text.to_owned())
}

pub fn source_arg(text: &str) -> Result<String, String> {
    let known = ["live", "cache", "sample"].contains(&text)
        || text.starts_with("cache:")
        || (text.starts_with("replay:") && text != "replay:");
    if !known {
        return Err(format!(
            "unknown source '{text}': use 'live', 'cache', 'replay:FILE' or 'sample'"
        ));
    }
    Ok(text.to_owned())
}

/// A number as Python's `float()` reads it: spaces around it allowed.
fn float(text: &str) -> Result<f64, std::num::ParseFloatError> {
    text.trim().parse()
}

pub fn speed_arg(text: &str) -> Result<f64, String> {
    match float(text) {
        Ok(n) if (0.0..f64::INFINITY).contains(&n) => Ok(n),
        _ => Err(format!(
            "'{text}' is not a speed: 1 = as recorded, 10 = ten times faster, 0 = as fast as possible"
        )),
    }
}

pub fn minutes_arg(text: &str) -> Result<f64, String> {
    match float(text) {
        Ok(n) if n > 0.0 && n.is_finite() => Ok(n),
        _ => Err(format!("'{text}' is not a number of minutes above 0")),
    }
}

/// Seconds above 0, as a `Duration` holds them (a deadline beyond the clock's range is none).
pub fn seconds_arg(text: &str) -> Result<f64, String> {
    match float(text) {
        Ok(n) if n > 0.0 && Duration::try_from_secs_f64(n).is_ok() => Ok(n),
        _ => Err(format!("'{text}' is not a number of seconds above 0")),
    }
}

/// `now + seconds`, or None past the clock's range (no deadline).
pub fn deadline(seconds: f64) -> Option<tokio::time::Instant> {
    Duration::try_from_secs_f64(seconds)
        .ok()
        .and_then(|d| tokio::time::Instant::now().checked_add(d))
}

/// A number as Python's `{:g}` writes it: six significant digits, an exponent below 1e-4 or
/// from 1e6.
pub fn number(x: f64) -> String {
    if x == 0.0 || !x.is_finite() {
        return format!("{x}");
    }
    let exp = format!("{x:.5e}");
    let (mantissa, e) = exp.split_once('e').expect("an exponent");
    let e: i32 = e.parse().expect("an exponent");
    let trim = |t: &str| {
        if t.contains('.') {
            t.trim_end_matches('0').trim_end_matches('.').to_owned()
        } else {
            t.to_owned()
        }
    };
    if (-4..6).contains(&e) {
        trim(&format!("{x:.*}", (5 - e) as usize))
    } else {
        format!(
            "{}e{}{:02}",
            trim(mantissa),
            if e < 0 { '-' } else { '+' },
            e.abs()
        )
    }
}

const STREAMS: [&str; 5] = ["l2", "l4", "posmap", "l2,posmap", "l4,posmap"];

fn streams_help() -> String {
    let names: Vec<&str> = STREAMS.iter().map(|s| stream_help(s)).collect();
    let (last, rest) = names.split_last().expect("streams");
    format!(
        "which stream: {} or {last} (default: l2; for a replay, what the files hold)",
        rest.join(", ")
    )
}

/// The data source flags of a command that reads any source.
#[derive(Args, Clone)]
#[command(next_help_heading = "data source")]
pub struct SourceFlags {
    /// where the data comes from: 'live' (the Datahose stream), 'cache' or 'cache:HOST:PORT' (a
    /// cache process, see 'datahose cache'; on this machine unless you name a host),
    /// 'replay:FILE' (archive files from 'datahose record', comma-separated, or a folder of them)
    /// or 'sample' (a short recording we publish, downloaded once; no token needed) (default: live)
    #[arg(long, default_value = "live", hide_default_value = true, value_parser = source_arg)]
    pub source: String,
    /// which stream
    #[arg(long, value_name = "NAME", value_parser = STREAMS, long_help = streams_help())]
    pub streams: Option<String>,
    /// address of the live stream (default: wss://l2.datahose.org for l2, wss://l4.datahose.org for l4 and posmap)
    #[arg(long, value_parser = url_arg)]
    pub url: Option<String>,
    /// only these markets, comma-separated, e.g. BTC,ETH (names are case-sensitive; default: all markets)
    #[arg(long, value_name = "LIST", value_parser = coins_arg)]
    pub coins: Option<Coins>,
    /// don't look for a faster way into the network than the address DNS gives
    #[arg(long)]
    pub no_route_search: bool,
    /// connect to this address first (DNS stays the fallback)
    #[arg(long, value_name = "IP")]
    pub connect_ip: Option<String>,
    /// with an API key: a name for this program's connection (up to 64 characters). Started again
    /// with the same name, it takes its old connection's place at once; two programs running with
    /// the same name push each other out (default: a new random name at every start)
    #[arg(long, value_name = "NAME", value_parser = slot_arg)]
    pub slot: Option<String>,
    /// allow unencrypted ws:// and http:// to and from addresses that aren't this machine; anyone
    /// on the way can read and change the data
    #[arg(long)]
    pub insecure_plain: bool,
    /// replay speed: 1 = as recorded, 10 = ten times faster, 0 = as fast as possible (default: 1)
    #[arg(long, value_name = "N", default_value_t = 1.0, hide_default_value = true, value_parser = speed_arg)]
    pub speed: f64,
}

impl SourceFlags {
    /// The source these flags name; `events`: L4 events wanted (else only the books).
    pub async fn open(&self, events: bool) -> Result<datahose_hyperliquid::Source, String> {
        let options = datahose_hyperliquid::SourceOptions {
            streams: self.streams.clone(),
            coins: self.coins.clone().map(|c| c.0),
            url: self.url.clone(),
            speed: self.speed,
            events,
            slot: self.slot.clone(),
            route_search: !self.no_route_search,
            connect_ip: self.connect_ip.clone(),
            insecure_plain: self.insecure_plain,
            ..datahose_hyperliquid::SourceOptions::default()
        };
        datahose_hyperliquid::open_source(&self.source, options)
            .await
            .map_err(|e| match e {
                datahose_hyperliquid::Error::ArchiveError(e) => e.to_string(),
                other => other.to_string(),
            })
    }
}

/// `--tls-cert` and `--tls-key`: serving `wss://`.
#[derive(Args)]
pub struct TlsFlags {
    /// certificate (PEM) to serve wss:// with; needs --tls-key
    #[arg(long, value_name = "FILE")]
    pub tls_cert: Option<String>,
    /// private key (PEM) of the certificate
    #[arg(long, value_name = "FILE")]
    pub tls_key: Option<String>,
}

impl TlsFlags {
    /// What serves `wss://` from --tls-cert and --tls-key (none: neither given).
    pub fn acceptor(&self) -> Result<Option<tokio_rustls::TlsAcceptor>, String> {
        match (&self.tls_cert, &self.tls_key) {
            (None, None) => Ok(None),
            (Some(cert), Some(key)) => crate::tls::acceptor(cert, key).map(Some),
            _ => Err("--tls-cert and --tls-key go together: give both".into()),
        }
    }
}

/// The help text for a stream name.
pub fn stream_help(name: &str) -> &'static str {
    match name {
        "l2" => "l2 (every price level)",
        "l4" => "l4 (every order, with its owner)",
        "posmap" => "posmap (every account's open positions)",
        "l2,posmap" => "l2,posmap (both, on one connection)",
        _ => "l4,posmap (both, on one connection)",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags() {
        assert_eq!(coins_arg(" BTC, ,ETH").unwrap().0, ["BTC", "ETH"]);
        assert!(coins_arg(" , ").is_err());
        assert_eq!(url_arg("wss://x.example/").unwrap(), "wss://x.example");
        assert!(url_arg("https://x.example").is_err());
        assert_eq!(url_arg("WSS://x.example").unwrap(), "WSS://x.example");
        let refused = url_arg("https://user:secret@x.example").unwrap_err();
        assert!(!refused.contains("secret"), "{refused}");
        assert!(slot_arg("").is_err() && slot_arg(&"x".repeat(65)).is_err());
    }
}
