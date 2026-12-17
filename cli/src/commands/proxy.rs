//! `datahose proxy`: Hyperliquid's WebSocket protocol on this machine, fed by Datahose.

use super::{
    common::{seconds_arg, SourceFlags, TlsFlags},
    stop_signal, CliError, General, EXIT_OK,
};
use crate::proxy::{serve, Proxy, HOST, LOAD_WAIT_S, PORT};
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
market isn't in the stream. Only this machine can connect, unless --listen
says otherwise; to anyone else it serves wss://, so it needs --tls-cert and
--tls-key (or --insecure-plain, which leaves the data unencrypted). TLS
doesn't limit who connects: anyone who reaches the port can use it, so open it
only behind a firewall or VPN.

Programs that read the order book over HTTP (POST /info, \"l2Book\") get it from
the proxy too, 20 levels as from Hyperliquid; other requests go to Hyperliquid.

examples:
  datahose proxy --coins BTC,ETH
  datahose proxy --streams l4 --coins BTC
  datahose proxy --source sample --streams l4 --loop";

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
    #[command(flatten)]
    pub source: SourceFlags,
    #[command(flatten)]
    pub general: General,
}

pub async fn run(args: &ProxyArgs) -> Result<i32, CliError> {
    let tls = args.tls.acceptor()?;
    let source = Arc::new(args.source.open(true).await?);
    let proxy = Arc::new(Proxy::new(source.clone())?);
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
