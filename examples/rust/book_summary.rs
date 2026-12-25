//! Print a summary of every order book by price band, once a minute: the Rust twin of
//! `examples/python/l2/book_summary.py`, with the same lines.
//!
//! How to build and run it, in a Cargo project of your own with the crates it needs:
//! https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md#rust
//! plus `cargo add serde_json bigdecimal`. `cargo run -- live` sums up every market (needs
//! DATAHOSE_TOKEN); `cargo run -- live BTC ETH --every 5` some markets every 5 minutes (a key
//! for a number of markets has to name them). `--band P` sets the band width and `--range P`
//! how far out the bands go, both in percent of the mid price (defaults 0.5 and 10). `sample`,
//! `cache` or `replay:FILE` in place of `live` read the other sources; with `cache` the books
//! come from the cache process, so this can run next to other programs on one connection.
//!
//! Each line is one market: `time` (the start of the minute it summarises, below, UTC), `block`
//! (the books are as they were after this block, normally the first one of that minute),
//! `market`, `mid` (halfway between the best bid and the best ask), `step` (the width of a band:
//! picked per market at its first line, `--band` percent of the mid price rounded down to 1, 2
//! or 5 times a power of ten, then kept while the program runs, so the bands stay put), `bids`
//! and `asks` (`[px, sz, n]` per band with orders, best first, within `--range` percent of the
//! mid price: `px` the band's lower edge, the band holding the prices from `px` up to
//! `px + step`; `sz` the size resting in it; `n` the number of orders), `bidsBeyond` and
//! `asksBeyond` (`[sz, n]` for the rest of that side). Prices and sizes are decimal strings
//! (exact). A market without a bid or without an ask has no mid price and is left out.
//!
//! Lines come at the start of each minute by block time, or with `--every 5` at :00, :05, :10
//! and so on. The books load within about 30 seconds of connecting, and the first lines come at
//! the next of those times after that. After a gap the books reload: a time that passed during
//! the gap gets its lines as soon as they are back (`block` says when), the latest such time
//! only.
//!
//! What it costs, following every market: about 6 % of one CPU core, at most 60 MiB of memory
//! (resident) and 95 KB/s of incoming data. Measured 2026-12-24 01:49 to 02:46 UTC on a small
//! cloud server: 2 virtual cores (Intel Haswell, 2.4 GHz), 4 GB of memory. Fewer markets need
//! less. The lines for every market come to about 0.7 MB a minute.

use bigdecimal::{BigDecimal, RoundingMode, Zero};
use datahose_hyperliquid::{open_source, AnyBlock, Book, Error, Level, Side, SourceOptions};
use futures::StreamExt;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::str::FromStr;

const MINUTE_NS: i64 = 60_000_000_000;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    // the library's warnings (no access, missed blocks, a damaged recording) go to stderr
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    let mut args = std::env::args().skip(1);
    let name = args.next().unwrap_or_else(|| "live".into());
    let (mut markets, mut every) = (Vec::new(), 1);
    let (mut band, mut range) = (BigDecimal::new(5.into(), 1), BigDecimal::from(10)); // 0.5 %, 10 %
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--every" => every = minutes(args.next())?,
            "--band" => band = percent(&arg, args.next())?,
            "--range" => range = percent(&arg, args.next())?,
            _ if arg.starts_with('-') => {
                let hint = "the options are --every N, --band P and --range P, each with its value after a space";
                return Err(Error::ValueError(format!("unknown option {arg:?}: {hint}")));
            }
            _ => markets.push(arg),
        }
    }
    let reach = range / BigDecimal::from(100);
    let source = open_source(
        &name,
        SourceOptions {
            streams: Some("l2".into()),
            coins: (!markets.is_empty()).then_some(markets),
            ..SourceOptions::default()
        },
    )
    .await?;
    let Some(l2) = source.l2() else {
        return Err(Error::ValueError("this example reads the L2 stream".into()));
    };
    eprintln!("Summing up the books every {every} min, from the next full copy (within about 30 seconds)...");

    let mut steps: HashMap<String, BigDecimal> = HashMap::new();
    let mut last = None;
    let mut blocks = source.blocks();
    while let Some(block) = blocks.next().await {
        let AnyBlock::L2(block) = block? else {
            continue;
        };
        let Some(nanos) = block.nanos() else { continue };
        let slot = nanos.div_euclid(MINUTE_NS) / every;
        if last.is_none_or(|last| last == slot) {
            last = Some(slot); // the first block seen may be in the middle of a minute: wait for the next
            continue;
        }
        last = Some(slot);
        let time = utc_minute(slot * every);
        for (market, book) in l2.books() {
            if let Some(Value::Object(summary)) = summary(&market, &book, &mut steps, &band, &reach)
            {
                // time and block first, as the Python twin prints them
                let mut line = json!({"time": time, "block": block.block});
                line.as_object_mut().unwrap().extend(summary);
                println!("{line}");
            }
        }
    }
    eprintln!("End of the recording.");
    Ok(())
}

/// `--every`: a whole number of minutes, 1 or more.
fn minutes(text: Option<String>) -> Result<i64, Error> {
    let text = text.unwrap_or_default();
    text.parse().ok().filter(|&n| n >= 1).ok_or_else(|| {
        Error::ValueError(format!("--every must be 1 or more minutes, not {text:?}"))
    })
}

/// `--band`, `--range`: a percentage above 0.
fn percent(flag: &str, text: Option<String>) -> Result<BigDecimal, Error> {
    let text = text.unwrap_or_default();
    BigDecimal::from_str(&text)
        .ok()
        .filter(|d| d > &BigDecimal::zero())
        .ok_or_else(|| Error::ValueError(format!("{flag} must be a number above 0, not {text:?}")))
}

/// One market's line without `time` and `block`; none for a book without a bid or an ask.
/// `reach`: `--range` as a fraction.
fn summary(
    market: &str,
    book: &Book,
    steps: &mut HashMap<String, BigDecimal>,
    band: &BigDecimal,
    reach: &BigDecimal,
) -> Option<Value> {
    let read = book.read(); // every level from the same block
    let mut bids = read.levels(Side::Bid).peekable();
    let mut asks = read.levels(Side::Ask).peekable();
    let (bid, ask) = (
        bids.peek()?.px.to_bigdecimal(),
        asks.peek()?.px.to_bigdecimal(),
    );
    let mid = (bid + ask) / BigDecimal::from(2);
    let step = steps
        .entry(market.to_owned())
        .or_insert_with(|| pick_step(&mid, band))
        .clone();
    let one = BigDecimal::from(1);
    let (low, high) = (&mid * (&one - reach), &mid * (&one + reach));
    let (bids, bids_beyond) = add_up(bids, &step, |px| px >= &low);
    let (asks, asks_beyond) = add_up(asks, &step, |px| px <= &high);
    Some(json!({
        "market": market,
        "mid": text(&mid),
        "step": text(&step),
        "bids": bids,
        "asks": asks,
        "bidsBeyond": bids_beyond,
        "asksBeyond": asks_beyond,
    }))
}

/// `band` percent of `mid`, rounded down to 1, 2 or 5 times a power of ten.
fn pick_step(mid: &BigDecimal, band: &BigDecimal) -> BigDecimal {
    let target = (mid * band / BigDecimal::from(100)).normalized();
    let (digits, scale) = target.as_bigint_and_exponent();
    let digits = digits.to_string();
    let power = digits.len() as i64 - 1 - scale; // 10^power: target's first digit
    let lead = match digits.as_bytes()[0] {
        b'5'..=b'9' => 5,
        b'2'..=b'4' => 2,
        _ => 1,
    };
    BigDecimal::new(lead.into(), -power)
}

/// Levels (best first) added up per band while `near`, the rest into one total.
fn add_up(
    levels: impl Iterator<Item = Level>,
    step: &BigDecimal,
    near: impl Fn(&BigDecimal) -> bool,
) -> (Vec<Value>, Value) {
    let mut bands: Vec<(BigDecimal, BigDecimal, u64)> = Vec::new();
    let (mut beyond, mut beyond_n) = (BigDecimal::zero(), 0);
    for level in levels {
        let (px, sz, n) = (
            level.px.to_bigdecimal(),
            level.sz.to_bigdecimal(),
            u64::from(level.n),
        );
        if !near(&px) {
            beyond += sz;
            beyond_n += n;
            continue;
        }
        let low = (&px / step).with_scale_round(0, RoundingMode::Floor) * step;
        match bands.last_mut() {
            // best first, so a band's levels come one after the other
            Some(band) if band.0 == low => {
                band.1 += sz;
                band.2 += n;
            }
            _ => bands.push((low, sz, n)),
        }
    }
    let bands = bands
        .iter()
        .map(|(low, sz, n)| json!([text(low), text(sz), n]))
        .collect();
    (bands, json!([text(&beyond), beyond_n]))
}

/// A decimal as plain digits, without trailing zeros: `1E+2` → `100`.
fn text(d: &BigDecimal) -> String {
    d.normalized().to_plain_string()
}

/// Minutes since 1970-01-01 as `2026-11-13T18:01:00+00:00` (Python's `isoformat`).
fn utc_minute(minutes: i64) -> String {
    let (days, minute_of_day) = (minutes.div_euclid(1440), minutes.rem_euclid(1440));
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
    let (h, m) = (minute_of_day / 60, minute_of_day % 60);
    format!("{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:00+00:00")
}
