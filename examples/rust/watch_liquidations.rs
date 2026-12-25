//! Print Hyperliquid's liquidations as they happen, one JSON line per liquidation trade: the Rust
//! twin of `examples/python/l2/watch_liquidations.py`, with the same lines.
//!
//! How to build and run it, in a Cargo project of your own with the crates it needs:
//! https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md#rust
//! plus `cargo add serde_json`. `cargo run -- live` follows every market (needs DATAHOSE_TOKEN);
//! `cargo run -- live BTC ETH` some markets (a key for a number of markets has to name them).
//! `sample`, `cache` or `replay:FILE` in place of `live` read the other sources.
//!
//! Each line: `time` (trade time, UTC), `block`, `market`, `side` (the liquidated position,
//! `long` or `short`; null when the liquidated account is neither buyer nor seller), `px`, `sz`
//! (decimal strings), `user` (the liquidated account), `markPx`, `method`. One liquidation can
//! fill against several orders and then shows up as several lines in the same block: add them
//! up per block, user and market. The trades of the blocks up to the first full copy of the
//! books (within about 30 seconds of connecting, or of a gap) are not seen.
//!
//! What it costs, following every market: about 6 % of one CPU core, at most 57 MiB of memory
//! (resident) and 91 KB/s of incoming data. Measured 2026-12-23 20:22 to 2026-12-24 00:49 UTC
//! on a small cloud server: 2 virtual cores (Intel Haswell, 2.4 GHz), 4 GB of memory. Fewer
//! markets need less.

use datahose_hyperliquid::{open_source, AnyBlock, Block, Error, Event, SourceOptions, Trade};
use futures::StreamExt;
use serde_json::json;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    // the library's warnings (no access, missed blocks, a damaged recording) go to stderr
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    let mut args = std::env::args().skip(1);
    let name = args.next().unwrap_or_else(|| "live".into());
    let markets: Vec<String> = args.collect();
    let source = open_source(
        &name,
        SourceOptions {
            streams: Some("l2".into()),
            coins: (!markets.is_empty()).then_some(markets),
            ..SourceOptions::default()
        },
    )
    .await?;
    eprintln!("Following liquidations...");

    let mut blocks = source.blocks();
    while let Some(block) = blocks.next().await {
        if let AnyBlock::L2(block) = block? {
            print_liquidations(&block);
        }
    }
    eprintln!("End of the recording.");
    Ok(())
}

fn print_liquidations(block: &Block) {
    for (market, trades) in &block.trades {
        for event in trades {
            // a trade with `liq` always comes raw: typing every plain trade would be wasted work
            let Event::Raw(raw) = event else { continue };
            if raw.get("liq").is_none() {
                continue;
            }
            if let Some(trade) = event.trade() {
                println!("{}", line(market, block.block, &trade));
            }
        }
    }
}

fn line(market: &str, block: u64, trade: &Trade) -> serde_json::Value {
    let liq = trade.liq.as_ref();
    let user = liq.and_then(|l| l.user);
    let [buyer, seller] = trade.users;
    let side = match user {
        Some(u) if Some(u) == buyer => Some("short"),
        Some(u) if Some(u) == seller => Some("long"),
        _ => None,
    };
    json!({
        "time": utc_millis(trade.time),
        "block": block,
        "market": market,
        "side": side,
        "px": trade.px.to_string(),
        "sz": trade.sz.to_string(),
        "user": user.map(|u| u.to_string()),
        "markPx": liq.and_then(|l| l.mark_px.as_ref()).map(|p| p.to_string()),
        "method": liq.and_then(|l| l.method.clone()),
    })
}

/// Milliseconds since 1970-01-01 as `2026-11-13T18:00:07.070+00:00` (Python's `isoformat`).
fn utc_millis(ms: i64) -> String {
    let (days, ms_of_day) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    // days → civil date (Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (h, m, s, milli) = (
        ms_of_day / 3_600_000,
        ms_of_day / 60_000 % 60,
        ms_of_day / 1000 % 60,
        ms_of_day % 1000,
    );
    format!("{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}.{milli:03}+00:00")
}
