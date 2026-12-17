//! `datahose cache`: keep the stream ready and serve it again, so programs start at once.

use super::{
    common::{coins_arg, slot_arg, stream_help, url_arg, Coins, TlsFlags},
    stop_signal, CliError, General, EXIT_OK,
};
use crate::cache::{
    relay::{window_text, WINDOW},
    serve, Cache, HOST, PORT,
};
use clap::Args;
use datahose_hyperliquid::{open_source, SourceOptions};
use std::sync::Arc;

const LOG: &str = "datahose.hyperliquid.cache";

pub const DESCRIPTION: &str = "\
Keep the live stream ready on this machine (or any machine) and serve it again,
in the same format, to any number of programs: a program that connects has its
books after one fast download from here, instead of waiting for the next full
copy from Datahose (about 30 seconds). Point a program at it with --source
cache (or --url ws://127.0.0.1:8766); the access token stays here.

It serves the stream in --streams (l2, l4 or posmap; or l2,posmap or l4,posmap,
both on one connection to Datahose) for the markets in --coins (default: all of them); a program that asks for fewer gets
those (l4: all of them). Programs can only connect from this machine, unless
--listen says otherwise; to anyone else it serves wss://, so it needs
--tls-cert and --tls-key (or --insecure-plain, which leaves the data
unencrypted). TLS doesn't limit who connects: anyone who reaches the port gets
the data, so open it only behind a firewall or VPN.

Serving every L4 market (--streams l4 without --coins) is heavy: about 800 MB
of memory and half a processor core, before programs connect. Use --coins unless
you need every market.

examples:
  datahose cache --coins BTC,ETH
  datahose cache --streams l4,posmap --coins BTC --listen 0.0.0.0 --tls-cert c.pem --tls-key k.pem
  datahose proxy --source cache --coins BTC";

const STREAMS: [&str; 5] = ["l2", "l4", "posmap", "l2,posmap", "l4,posmap"];

#[derive(Args)]
pub struct CacheArgs {
    /// port to serve on (default: 8766)
    #[arg(long, default_value_t = PORT, hide_default_value = true)]
    pub port: u16,
    /// address to serve on; 0.0.0.0 opens it to the network (default: 127.0.0.1)
    #[arg(long, value_name = "ADDRESS", default_value = HOST, hide_default_value = true)]
    pub listen: String,
    #[command(flatten)]
    pub tls: TlsFlags,
    /// blocks kept for programs that rejoin after a disconnect
    #[arg(long, value_name = "BLOCKS", default_value_t = WINDOW, hide_default_value = true,
          long_help = window_help(), value_parser = blocks_arg)]
    pub window: usize,
    #[command(flatten)]
    pub source: CacheSource,
    #[command(flatten)]
    pub general: General,
}

fn blocks_arg(text: &str) -> Result<usize, String> {
    match text.parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(format!("'{text}' is not a number of blocks above 0")),
    }
}

fn window_help() -> String {
    format!(
        "blocks kept for programs that rejoin after a disconnect (default: {WINDOW}, {})",
        window_text(WINDOW)
    )
}

fn streams_help() -> String {
    let names: Vec<&str> = STREAMS.iter().map(|s| stream_help(s)).collect();
    format!("which stream to serve: {} (default: l2)", names.join(", "))
}

#[derive(Args)]
#[command(next_help_heading = "data source")]
pub struct CacheSource {
    /// which stream to serve
    #[arg(long, value_name = "NAME", default_value = "l2", hide_default_value = true,
          value_parser = STREAMS, long_help = streams_help())]
    pub streams: String,
    /// only these markets, comma-separated, e.g. BTC,ETH (names are case-sensitive; default: all markets)
    #[arg(long, value_name = "LIST", value_parser = coins_arg)]
    pub coins: Option<Coins>,
    /// address of the live stream (default: wss://l2.datahose.org for l2, wss://l4.datahose.org for l4 and posmap)
    #[arg(long, value_parser = url_arg)]
    pub url: Option<String>,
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
}

pub async fn run(args: &CacheArgs) -> Result<i32, CliError> {
    let tls = args.tls.acceptor()?;
    crate::tls::check_listen(&args.listen, tls.is_some(), args.source.insecure_plain)?;
    let s = &args.source;
    if s.streams.contains("l4") && s.coins.is_none() {
        log::warn!(target: LOG,
            "caching every L4 market is heavy: about 800 MB of memory and half a processor core, \
             before programs connect. Use --coins unless you need every market.");
    }
    let options = SourceOptions {
        streams: Some(s.streams.clone()),
        coins: s.coins.clone().map(|c| c.0),
        url: s.url.clone(),
        slot: s.slot.clone(),
        route_search: !s.no_route_search,
        connect_ip: s.connect_ip.clone(),
        insecure_plain: s.insecure_plain,
        events: false, // the cache passes frames on as they came: it needs the books, not the events
        ..SourceOptions::default()
    };
    let source = open_source("live", options)
        .await
        .map_err(|e| CliError(e.to_string()))?;
    let quiet = args.general.quiet;
    if !quiet {
        let names: Vec<&str> = s.streams.split(',').collect();
        eprintln!(
            "Connecting to the {} stream; Ctrl-C stops.",
            names.join(" and ")
        );
    }
    let cache = Arc::new(Cache::new(
        source,
        s.coins.clone().map(|c| c.0),
        args.window,
    ));
    let listener = tokio::net::TcpListener::bind((args.listen.as_str(), args.port))
        .await
        .map_err(|e| CliError(format!("can't serve on {}:{}: {e}", args.listen, args.port)))?;
    let port = listener.local_addr().map_or(args.port, |a| a.port());
    if !quiet {
        let names: Vec<&str> = cache.relays.iter().map(|r| r.name).collect();
        let scheme = if tls.is_some() { "wss" } else { "ws" };
        eprintln!(
            "Serving {} at {scheme}://{}:{port}; Ctrl-C stops.",
            names.join(", "),
            args.listen
        );
    }
    let server = tokio::spawn(serve(cache.clone(), listener, tls));
    let ended = tokio::select! {
        () = cache.run() => true,
        () = stop_signal() => false,
    };
    if ended {
        // the programs are being closed (1013, with the reason): let that reach them
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    server.abort();
    if ended {
        let why: Vec<String> = cache.relays.iter().filter_map(|r| r.stopped()).collect();
        let why = if why.is_empty() {
            "the stream ended".to_owned()
        } else {
            why.join("; ")
        };
        return Err(CliError(why));
    }
    Ok(EXIT_OK)
}
