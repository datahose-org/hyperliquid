//! `datahose check`: does the stream reach this machine, and do the books match the server's?

use super::{
    common::{deadline, number, seconds_arg, SourceFlags},
    print, stop_signal, CliError, General, EXIT_FAILED, EXIT_INTERRUPTED, EXIT_OK,
};
use crate::cache::relay::printable;
use clap::Args;
use datahose_hyperliquid::{AnyBlock, Counters, Source, StreamName};
use futures::StreamExt;
use std::{collections::BTreeMap, time::Duration};

const LIVE_SECONDS: f64 = 10.0;

pub const DESCRIPTION: &str = "\
Check that the Datahose Hyperliquid stream works on this machine.

Connects to the stream, loads the order books, then checks every block for a
few seconds: each book must match the server's checksum. Prints a report and
exits with 0 if the check passes, 1 if it fails, 130 if stopped early (Ctrl-C);
missing blocks and a damaged recording are warnings in the report and alone
don't make it fail.

The books start from a full copy, and a new one is published about every 30
seconds: the check waits for the next one, keeping the blocks that arrive
meanwhile, then applies them and follows live.

--streams l4 checks the L4 stream (every order, with its owner) instead,
--streams posmap the PositionMap stream (every account's open positions),
--streams l2,posmap (or l4,posmap) both streams on one connection.

The stream needs your access token in the DATAHOSE_TOKEN environment variable.

examples:
  datahose check
  datahose check --coins BTC,ETH --seconds 60
  datahose check --streams l4 --coins BTC
  datahose check --streams posmap --coins BTC,ETH
  datahose check --streams l2,posmap --coins BTC";

#[derive(Args)]
pub struct CheckArgs {
    /// how long to check blocks once the books are loaded (default: 10; a replay: to its end)
    #[arg(long, value_name = "N", value_parser = seconds_arg)]
    pub seconds: Option<f64>,
    /// give up if the books aren't loaded within N seconds (default: 90)
    #[arg(long, value_name = "N", default_value_t = 90.0, hide_default_value = true,
          value_parser = seconds_arg)]
    pub wait: f64,
    #[command(flatten)]
    pub source: SourceFlags,
    #[command(flatten)]
    pub general: General,
}

/// What the check saw of one stream.
#[derive(Default)]
struct Part {
    /// Seconds after the start when the first snapshot was applied.
    loaded: Option<f64>,
    /// Its block's receive time (recorded, for a replay).
    loaded_received: f64,
    snapshot_block: u64,
    /// Blocks applied after the first snapshot.
    blocks: u64,
    /// Seconds from our server to here, live blocks only.
    delays: Vec<f64>,
}

#[derive(Default)]
struct Checked {
    wait: f64,
    parts: BTreeMap<&'static str, Part>,
    interrupted: bool,
    /// The time ran out (--wait, or --seconds once loaded).
    timed_out: bool,
    /// Why the stream ended for good.
    stopped: String,
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// What a stream's state is called, and the unit a checksum covers.
fn books(stream: StreamName) -> (&'static str, &'static str) {
    if stream == StreamName::PositionMap {
        ("positions", "market")
    } else {
        ("books", "book")
    }
}

/// What a client loses at a missing block, beyond its books.
fn lost(stream: StreamName) -> &'static str {
    match stream {
        StreamName::L2 => "trades",
        StreamName::L4 => "order statuses and trades",
        StreamName::PositionMap => "single position changes",
    }
}

fn plural(n: u64, word: &str) -> String {
    if n == 1 {
        format!("{n} {word}")
    } else {
        format!("{n} {word}s")
    }
}

/// A stream's sync state, counts, block and markets.
fn view(source: &Source, stream: StreamName) -> (bool, Option<u64>, Counters, Vec<String>) {
    match stream {
        StreamName::L2 => source.l2().map(|v| {
            (
                v.synced(),
                v.block(),
                v.counters(),
                v.books().into_keys().collect(),
            )
        }),
        StreamName::L4 => source.l4().map(|v| {
            (
                v.synced(),
                v.block(),
                v.counters(),
                v.books().into_keys().collect(),
            )
        }),
        StreamName::PositionMap => source.pm().map(|v| {
            (
                v.synced(),
                v.block(),
                v.counters(),
                v.books().into_keys().collect(),
            )
        }),
    }
    .unwrap_or_default()
}

pub async fn run(args: &CheckArgs) -> Result<i32, CliError> {
    let source = args.source.open(false).await?;
    let live = source.base().is_some();
    let seconds = args
        .seconds
        .unwrap_or(if live { LIVE_SECONDS } else { f64::INFINITY });
    let quiet = args.general.quiet;
    let say = |text: &str| {
        if !quiet {
            eprintln!("{text}");
        }
    };
    let started = now();
    let r = check(&source, seconds, args.wait, &say).await;
    let coins = args.source.coins.clone().map(|c| c.0);
    let (text, code) = report(&r, &source, coins.as_deref(), started);
    match print(&[text])? {
        EXIT_OK => Ok(code),
        other => Ok(other),
    }
}

async fn check(source: &Source, seconds: f64, wait: f64, say: &dyn Fn(&str)) -> Checked {
    let streams = source.streams();
    let mut r = Checked {
        wait,
        ..Checked::default()
    };
    for s in &streams {
        r.parts.insert(s.name(), Part::default());
    }
    let what = if streams.len() == 1 {
        books(streams[0]).0.to_owned()
    } else {
        streams
            .iter()
            .map(|s| format!("{} {}", s.name(), books(*s).0))
            .collect::<Vec<_>>()
            .join(" and ")
    };
    let live = source.base().is_some();
    let connected = if live {
        format!("Connected. Waiting for the next full copy of the {what} (one comes about every 30 seconds)...")
    } else {
        format!("Opened. Waiting for the first full copy of the {what} in the recording...")
    };
    let started = now();
    // None: no deadline (past the clock's range)
    let mut until = deadline(wait);
    let mut blocks = source.blocks();
    // a replay opens at once: said before anything it plays; live, only while nothing loaded
    let mut said_connected = !live;
    if !live {
        say(&connected);
    }
    let mut ticker = tokio::time::interval(Duration::from_millis(100));
    let stop = stop_signal();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            () = async { match until {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            } } => {
                r.timed_out = true;
                break;
            }
            () = &mut stop => {
                r.interrupted = true;
                break;
            }
            _ = ticker.tick(), if !said_connected => {
                if source.connected_at() > 0.0 {
                    said_connected = true;
                    say(&connected);
                }
            }
            next = blocks.next() => {
                let Some(block) = next else { break };
                let block = match block {
                    Ok(block) => block,
                    Err(e) => {
                        r.stopped = e.to_string();
                        break;
                    }
                };
                let (stream, at, snapshot, received, sent) = match &block {
                    AnyBlock::L2(b) => (StreamName::L2, b.block, b.snapshot, b.received, b.sent),
                    AnyBlock::L4(b) => (StreamName::L4, b.block, b.snapshot, b.received, b.sent),
                    AnyBlock::Pm(b) => (StreamName::PositionMap, b.block, b.snapshot, b.received, b.sent),
                };
                let p = r.parts.entry(stream.name()).or_default();
                if p.loaded.is_none() {
                    // a stream's first block is always a snapshot
                    p.loaded = Some(now() - started);
                    p.snapshot_block = at;
                    p.loaded_received = received;
                    said_connected = true; // not "Connected" after "Books loaded", when both came quickly
                    let name = books(stream).0;
                    let label = if streams.len() == 1 {
                        let mut c = name.chars();
                        c.next().map(|f| f.to_uppercase().collect::<String>() + c.as_str()).unwrap_or_default()
                    } else {
                        format!("The {} {name}", stream.name())
                    };
                    if r.parts.values().all(|q| q.loaded.is_some()) {
                        until = deadline(seconds);
                        let how = if seconds.is_infinite() {
                            "every block to the end".to_owned()
                        } else {
                            format!("blocks for {} s", number(seconds))
                        };
                        say(&format!("{label} loaded at block {at}; following the stream and checking {how}..."));
                    } else {
                        say(&format!("{label} loaded at block {at}."));
                    }
                } else if !snapshot {
                    p.blocks += 1;
                    if received >= p.loaded_received {
                        // not one of the blocks kept while the snapshot loaded
                        p.delays.push(received - sent as f64 / 1000.0);
                    }
                }
            }
        }
    }
    r
}

fn missed(n: u64, last: Option<(u64, u64)>) -> String {
    match last {
        None => n.to_string(),
        Some((first, end)) if first == end => format!("{n} (the latest: block {first})"),
        Some((first, end)) => format!("{n} (the latest: blocks {first} to {end})"),
    }
}

/// None when there is nothing to tell: DNS, nothing measured (no search, or a cache).
fn way_in(ip: Option<String>, colo: Option<String>, rtt_ms: f64) -> Option<String> {
    if ip.is_none() && colo.is_none() {
        return None;
    }
    let via = ip.unwrap_or_else(|| "the address DNS gives".into());
    Some(match colo {
        Some(colo) => format!("{via} (Cloudflare {colo}, {} ms away)", number(rtt_ms)),
        None => via,
    })
}

/// The median and the 95th percentile (Python's `statistics.quantiles(n=20)[-1]`, exclusive).
fn delay_stats(delays: &[f64]) -> (f64, f64) {
    let mut d = delays.to_vec();
    d.sort_by(f64::total_cmp);
    let n = d.len();
    let median = if n % 2 == 1 {
        d[n / 2]
    } else {
        (d[n / 2 - 1] + d[n / 2]) / 2.0
    };
    // exclusive method: position (n + 1) * 19 / 20, 1-based
    let pos = (n as f64 + 1.0) * 19.0 / 20.0;
    let j = (pos.floor() as usize).clamp(1, n - 1);
    let delta = pos - j as f64;
    let q = d[j - 1] + (d[j] - d[j - 1]) * delta;
    (median, q)
}

/// The report for stdout and the exit code.
fn report(r: &Checked, source: &Source, coins: Option<&[String]>, started: f64) -> (String, i32) {
    let streams = source.streams();
    let two = streams.len() > 1;
    let live = source.base().is_some();
    let mut rows: Vec<(String, String)> = Vec::new();
    match (source.base(), source.replayed()) {
        (Some(base), _) => rows.push(("server".into(), base)),
        (None, Some((files, _))) => rows.push((
            "source".into(),
            format!("replay of {}", plural(files as u64, "archive file")),
        )),
        _ => {}
    }
    rows.push(("stream".into(), source.stream().into()));
    rows.push(("backend".into(), "rust".into()));
    let connected_at = source.connected_at();
    if connected_at > 0.0 {
        rows.push((
            "connected".into(),
            format!("after {:.1} s", (connected_at - started).max(0.0)),
        ));
        if let Some(way) = source
            .way_in()
            .and_then(|(ip, colo, rtt)| way_in(ip, colo, rtt))
        {
            rows.push(("way in".into(), way));
        }
    } else {
        rows.push(("connected".into(), "no".into()));
    }
    let mut problems: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut delays: Vec<(String, String)> = Vec::new();
    let damaged = source.replayed().map(|(_, d)| d).unwrap_or_default();
    for (i, &stream) in streams.iter().enumerate() {
        let p = &r.parts[stream.name()];
        let (name, unit) = books(stream);
        let label = if two {
            format!("{} ", stream.name())
        } else {
            String::new()
        };
        let say = |text: String| {
            if two {
                format!("{}: {text}", stream.name())
            } else {
                text
            }
        };
        let (synced, block, st, markets) = view(source, stream);
        if let Some(loaded) = p.loaded {
            let matched = if st.mismatches > 0 {
                format!("{} did not match", plural(st.mismatches, unit))
            } else {
                format!("all {unit}s matched")
            };
            rows.push((
                format!("{label}{name} loaded"),
                format!(
                    "after {loaded:.1} s: {}, block {}",
                    plural(markets.len() as u64, "market"),
                    p.snapshot_block
                ),
            ));
            rows.push((
                format!("{label}blocks checked"),
                format!("{}, {matched}", p.blocks),
            ));
            rows.push((
                format!("{label}missing blocks"),
                missed(st.missed, st.last_missed),
            ));
            if p.delays.len() >= 2 {
                let (median, q95) = delay_stats(&p.delays);
                delays.push((
                    format!("{label}delay"),
                    format!(
                        "typically {:.0} ms, 95% under {:.0} ms",
                        median * 1000.0,
                        q95 * 1000.0
                    ),
                ));
            }
        }
        if r.stopped.is_empty() && connected_at > 0.0 && p.loaded.is_none() && !r.interrupted {
            problems.push(say(if live {
                format!(
                    "connected, but the {name} did not load within {} s; try a longer --wait",
                    number(r.wait)
                )
            } else if r.timed_out {
                format!(
                    "the {name} did not load within {} s of playback; try a longer --wait",
                    number(r.wait)
                )
            } else {
                format!("the recording holds no full copy of the {name} to start from")
            }));
        }
        if st.mismatches > 0 {
            problems.push(say(format!(
                "{} did not match the server's checksum; please report this with the log above",
                plural(st.mismatches, unit)
            )));
        }
        if st.errors > 0 {
            problems.push(say(format!(
                "{} from the server; please report this with the log above",
                plural(st.errors, "unreadable message")
            )));
        }
        if p.loaded.is_some() && p.blocks == 0 && !r.interrupted {
            problems.push(say(format!(
                "no blocks arrived after the {name} were loaded"
            )));
        }
        if p.loaded.is_some() {
            let mut missing: Vec<&String> = coins
                .unwrap_or_default()
                .iter()
                .filter(|c| !markets.contains(c))
                .collect();
            missing.sort();
            missing.dedup(); // a market named twice (--coins, or a recording's header)
            if !missing.is_empty() {
                let what = if stream == StreamName::PositionMap {
                    "not in the stream, or no open positions"
                } else {
                    "not in the stream"
                };
                let names: Vec<&str> = missing.iter().map(|s| s.as_str()).collect();
                problems.push(say(format!(
                    "{what}: {} (market names are case-sensitive, e.g. kPEPE)",
                    names.join(", ")
                )));
            }
        }
        // a replay's damage, in its stream's files
        for damage in damaged.get(i).into_iter().flatten() {
            warnings.push(say(format!(
                "{damage}: only what came before it was checked"
            )));
        }
        if st.missed > 0 {
            warnings.push(say(format!(
                "{}: the {name} were reloaded, their {} are lost",
                plural(st.missed, "missing block"),
                lost(stream)
            )));
        }
        if p.loaded.is_some() && !synced {
            // after a gap, until the next snapshot
            warnings.push(say(format!(
                "blocks after {} are missing and the {name} were still reloading when the check ended, so the last blocks weren't checked",
                block.unwrap_or_default()
            )));
        }
        if st.failed_snapshots > 0 {
            warnings.push(say(format!(
                "{} could not be loaded",
                plural(st.failed_snapshots, "snapshot")
            )));
        }
    }
    if r.parts.values().any(|p| p.loaded.is_some()) {
        rows.push(("reconnects".into(), source.reconnects().to_string()));
        let any = !delays.is_empty();
        rows.extend(delays);
        if any {
            rows.push((
                String::new(),
                if live {
                    "(from our server to you, measured with this computer's clock)".into()
                } else {
                    "(as recorded)".into()
                },
            ));
        }
    }
    if connected_at > 0.0 {
        rows.push((
            "data received".into(),
            format!("{:.1} MB", source.bytes_received() as f64 / 1e6),
        ));
    }
    for notice in source.notices().values() {
        rows.push(("notice".into(), printable(&notice.text, 1000)));
    }

    if !r.stopped.is_empty() {
        problems.insert(0, r.stopped.clone());
    } else if connected_at == 0.0 && source.refused().is_some() {
        problems.insert(
            0,
            "the server refused the connection: token missing or invalid (environment variable DATAHOSE_TOKEN)".into(),
        );
    } else if connected_at == 0.0 && !r.interrupted {
        problems.insert(
            0,
            format!(
                "could not connect to the stream within {} s; check your internet connection and --url",
                number(r.wait)
            ),
        );
    }
    let reconnects = source.reconnects();
    if reconnects > 0 && connected_at > 0.0 {
        warnings.push(plural(reconnects, "reconnect"));
    }

    let width = rows
        .iter()
        .map(|(k, _)| k.chars().count())
        .max()
        .unwrap_or(0)
        + 2;
    let mut lines = vec!["Datahose Hyperliquid stream check".to_owned()];
    lines.extend(rows.iter().map(|(k, v)| format!("  {k:<width$}{v}")));
    lines.push(String::new());
    let code = if !problems.is_empty() {
        lines.push("FAILED:".into());
        lines.extend(problems.iter().map(|p| format!("  - {p}")));
        EXIT_FAILED
    } else if r.interrupted {
        lines.push("Stopped early.".into());
        EXIT_INTERRUPTED
    } else if !warnings.is_empty() {
        lines.push(format!("OK, with warnings: {}.", warnings.join("; ")));
        EXIT_OK
    } else {
        lines.push(if live {
            "OK: the stream works on this machine.".into()
        } else {
            "OK: the recording plays back correctly.".into()
        });
        EXIT_OK
    };
    (lines.join("\n"), code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantiles_as_python_has_them() {
        // statistics.median and statistics.quantiles(n=20)[-1] of 1..=10: 5.5 and 10.45
        let d: Vec<f64> = (1..=10).map(f64::from).collect();
        let (m, q) = delay_stats(&d);
        assert_eq!(m, 5.5);
        assert!((q - 10.45).abs() < 1e-9, "{q}");
        let (m, q) = delay_stats(&[1.0, 3.0]);
        assert_eq!(m, 2.0);
        assert!((q - 4.7).abs() < 1e-9, "{q}");
    }

    #[test]
    fn way_in_only_when_there_is_something_to_tell() {
        assert_eq!(way_in(None, None, 0.0), None); // DNS, nothing measured: no search, or a cache
        assert_eq!(
            way_in(None, Some("NRT".into()), 1.6).as_deref(),
            Some("the address DNS gives (Cloudflare NRT, 1.6 ms away)")
        );
        assert_eq!(
            way_in(Some("192.0.2.1".into()), None, 0.0).as_deref(),
            Some("192.0.2.1")
        );
    }

    #[test]
    fn numbers_as_python_writes_them() {
        assert_eq!(number(90.0), "90");
        assert_eq!(number(12.5), "12.5");
        assert_eq!(number(1.23456789), "1.23457");
        assert_eq!(number(0.0000001), "1e-07");
        assert_eq!(number(0.0001), "0.0001");
        assert_eq!(number(1234567.0), "1.23457e+06");
        assert_eq!(number(123456.0), "123456");
        assert_eq!(number(1e19), "1e+19");
        assert_eq!(number(18.7), "18.7");
    }
}
