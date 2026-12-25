//! `datahose proxy`: Hyperliquid's WebSocket protocol on this machine, fed by Datahose.

use super::{
    common::{seconds_arg, Coins, SourceFlags, TlsFlags},
    stop_signal, CliError, General, EXIT_OK,
};
use crate::proxy::{
    datahose_stream,
    history::{RECENT_TRADES, TRADE_HISTORY},
    render::with_other_sides,
    serve, Proxy, HOST, LOAD_WAIT_S, PORT,
};
use clap::Args;
use std::{sync::Arc, time::Duration};

pub const DESCRIPTION: &str = "\
Serve the stream on this machine in Hyperliquid's WebSocket format, so programs
written for Hyperliquid get Datahose data by changing one address: connect to
ws://127.0.0.1:8765/ws instead of wss://api.hyperliquid.xyz/ws.

It serves l2Book (100 levels by default instead of 20, or any number with
\"nLevels\"), bbo and trades; with --streams l4 also l4Book and
untriggeredOrders, every order with its owner. The markets are fixed when it
starts (--coins); it starts once the books are loaded, and not at all if a
market isn't in the stream. Outcome markets (#...) come from Datahose's live
stream only, as a cache, another --url or a recording doesn't say whether it
holds both sides: from those, an outcome market in --coins, or outcome markets
alone, stop it from starting; otherwise it leaves them out and says so. Only
this machine can connect, unless --listen says otherwise; to anyone else it
serves wss://, so it needs --tls-cert and --tls-key (or --insecure-plain, which
leaves the data unencrypted). TLS doesn't limit who connects: anyone who
reaches the port can use it, so open it only behind a firewall or VPN.

Programs that read the order book over HTTP (POST /info, \"l2Book\") get it from
the proxy too, 20 levels as from Hyperliquid unless --http-levels says more.
\"recentTrades\" over HTTP gets every trade the proxy has seen since it started,
up to --trade-history per market, instead of Hyperliquid's last 10; other
requests go to Hyperliquid. With --repeat, an l2Book or bbo that hasn't
changed goes out again, so a program that takes a quiet book for a stuck one
(Freqtrade) keeps using it.

examples:
  datahose proxy --coins BTC,ETH
  datahose proxy --streams l4 --coins BTC
  datahose proxy --source sample --streams l4 --loop
  datahose proxy --coins BTC,ETH --http-levels 100 --repeat 1";

#[derive(Args)]
pub struct ProxyArgs {
    /// port to serve on (default: 8765)
    #[arg(long, default_value_t = PORT, hide_default_value = true)]
    pub port: u16,
    /// address to serve on; 0.0.0.0 opens it to the network (default: 127.0.0.1)
    #[arg(long, value_name = "ADDRESS", default_value = HOST, hide_default_value = true)]
    pub listen: String,
    #[command(flatten)]
    pub tls: TlsFlags,
    /// play a replay again when it ends
    #[arg(long = "loop")]
    pub again: bool,
    /// give up if the books aren't loaded within N seconds (default: 90)
    #[arg(long, value_name = "N", default_value_t = LOAD_WAIT_S, hide_default_value = true,
          value_parser = seconds_arg)]
    pub wait: f64,
    /// levels per side of an HTTP l2Book answer when the program doesn't ask for a number (default: 20, as Hyperliquid's)
    #[arg(long, value_name = "N", value_parser = levels_arg)]
    pub http_levels: Option<usize>,
    /// send an l2Book or bbo again after S seconds without a change, while new blocks come (default: only on a change)
    #[arg(long, value_name = "S", value_parser = seconds_arg)]
    pub repeat: Option<f64>,
    /// trades kept per market for HTTP recentTrades, about 300 bytes each; 0: none, those requests go to Hyperliquid (default: 10000)
    #[arg(long, value_name = "N", default_value_t = TRADE_HISTORY, hide_default_value = true,
          value_parser = trade_history_arg)]
    pub trade_history: usize,
    #[command(flatten)]
    pub source: SourceFlags,
    #[command(flatten)]
    pub general: General,
}

fn levels_arg(text: &str) -> Result<usize, String> {
    match text.parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(format!("'{text}' is not a number of levels above 0")),
    }
}

fn trade_history_arg(text: &str) -> Result<usize, String> {
    match text.parse::<usize>() {
        Ok(n) if n == 0 || n >= RECENT_TRADES => Ok(n),
        _ => Err(format!(
            "'{text}' is not 0 or a number of trades of at least {RECENT_TRADES}"
        )),
    }
}

pub async fn run(args: &ProxyArgs) -> Result<i32, CliError> {
    let tls = args.tls.acceptor()?;
    let mut flags = args.source.clone();
    if flags.source == "live" && datahose_stream(flags.url.as_deref()) {
        // an outcome market's l2Book shows both its sides: the source carries both
        flags.coins = flags.coins.map(|c| Coins(with_other_sides(&c.0)));
    }
    let source = Arc::new(flags.open(true).await?);
    let mut proxy = Proxy::new(source.clone())?;
    proxy.http_levels = args.http_levels;
    proxy.repeat_s = args.repeat;
    proxy.trade_history = args.trade_history;
    let proxy = Arc::new(proxy);
    let quiet = args.general.quiet;
    if !quiet {
        eprintln!(
            "Loading the books ({}); a new full copy comes about every 30 seconds...",
            source.stream()
        );
    }
    crate::tls::check_listen(&args.listen, tls.is_some(), args.source.insecure_plain)?;
    let listener = tokio::net::TcpListener::bind((args.listen.as_str(), args.port))
        .await
        .map_err(|e| CliError(format!("can't serve on {}:{}: {e}", args.listen, args.port)))?;
    let port = listener.local_addr().map_or(args.port, |a| a.port());
    let scheme = if tls.is_some() { "wss" } else { "ws" };
    let mut server = None;
    let started = |proxy: &Proxy| {
        if !quiet {
            eprintln!(
                "Serving {} ({}) at {scheme}://{}:{port}/ws; Ctrl-C stops.",
                proxy.markets().join(", "),
                source.stream(),
                args.listen
            );
        }
        Ok::<(), String>(())
    };
    let run = async {
        let me = proxy.clone();
        let wait = Duration::from_secs_f64(args.wait);
        me.run(wait, args.again, |p| {
            started(p)?;
            server = Some(tokio::spawn(serve(proxy.clone(), listener, tls)));
            Ok(())
        })
        .await
    };
    let ended = tokio::select! {
        result = run => Some(result),
        () = stop_signal() => None,
    };
    if let (Some(Ok(())), Some(_)) = (&ended, &server) {
        // the replay ended: what its last block gave the programs still goes out
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    if let Some(server) = server {
        server.abort();
    }
    match ended {
        Some(Err(why)) => Err(CliError(why)),
        Some(Ok(())) => {
            if !quiet {
                eprintln!("The replay ended.");
            }
            Ok(EXIT_OK)
        }
        None => Ok(EXIT_OK),
    }
}
