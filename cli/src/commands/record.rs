//! `datahose record`: record a stream into archive files, to play back later.

use super::{common::SourceFlags, stop_signal, CliError, General};
use crate::record::Recorder;
use clap::Args;
use futures::StreamExt;
use std::{path::PathBuf, sync::Arc, time::Instant};

pub const DESCRIPTION: &str = "\
Record a stream into archive files, to play back later with --source
replay:FILE (in any command and the examples). Any source records: the live
stream, a cache process, or a recording played back (use --speed 0 for that).
The files hold the messages as they arrived; --coins on a recording played
back sets the markets its readers keep, but doesn't make the files smaller:
for that, record the live stream with --coins.

A file holds the stream exactly as this machine received it, and a new file
starts every hour (named like l4-2026-12-01T05.dharc.zst, the UTC hour). Each
file plays back on its own, from the first full copy of the books in it (one
comes about every 30 seconds). Recording runs until --minutes are over or
Ctrl-C. Two streams on one connection (--streams l2,posmap) give a series of
files for each; --source replay:FOLDER --streams l2,posmap plays them back
together.

examples:
  datahose record --streams l4 --coins BTC,ETH --out archive
  datahose record --coins BTC --minutes 15
  datahose record --streams posmap --out archive
  datahose record --streams l2,posmap --coins BTC --out archive
  datahose record --source replay:archive --speed 0 --out copy";

#[derive(Args)]
pub struct RecordArgs {
    /// folder for the files (default: the current one)
    #[arg(
        long,
        value_name = "DIR",
        default_value = ".",
        hide_default_value = true
    )]
    pub out: PathBuf,
    /// stop after N minutes (default: run until Ctrl-C)
    #[arg(long, value_name = "N", value_parser = super::common::minutes_arg)]
    pub minutes: Option<f64>,
    #[command(flatten)]
    pub source: SourceFlags,
    #[command(flatten)]
    pub general: General,
}

pub async fn run(args: &RecordArgs) -> Result<i32, CliError> {
    let source = Arc::new(args.source.open(true).await?);
    let what = match source.coins() {
        Some(coins) => format!("the {} stream of {}", source.stream(), coins.join(", ")),
        None => format!("the {} stream (all markets)", source.stream()),
    };
    let quiet = args.general.quiet;
    if !quiet {
        eprintln!(
            "Recording {what} into {}; Ctrl-C stops.",
            args.out.display()
        );
    }
    let started = Instant::now();
    let recorder = Recorder::new(&source, &args.out)
        .map_err(|e| CliError(format!("can't write into {}: {e}", args.out.display())))?;
    let mut blocks = 0u64;
    // more minutes than a Duration holds: no limit
    let limit = args
        .minutes
        .and_then(|m| std::time::Duration::try_from_secs_f64(m * 60.0).ok());
    let read = async {
        // a refused token can't come right by waiting
        let mut stream = source.blocks_until_refused();
        while let Some(block) = stream.next().await {
            let block = block.map_err(|e| CliError(e.to_string()))?;
            if let Some(why) = recorder.error() {
                return Err(CliError(why));
            }
            blocks += 1;
            if blocks == 1 && !quiet {
                let file = recorder.files().last().map(|f| f.display().to_string());
                eprintln!(
                    "In sync at block {}; recording into {}",
                    block.block(),
                    file.unwrap_or_default()
                );
            }
        }
        Ok::<(), CliError>(())
    };
    let ended = tokio::select! {
        result = read => result,
        () = stop_signal() => Ok(()),
        why = recorder.failed() => Err(CliError(why)),
        () = async { match limit {
            Some(limit) => tokio::time::sleep(limit).await,
            None => std::future::pending().await,
        } } => Ok(()),
    };
    let closed = recorder.close().await;
    ended?;
    closed.map_err(CliError)?;
    let files = recorder.files();
    let size: u64 = files
        .iter()
        .filter_map(|f| std::fs::metadata(f).ok())
        .map(|m| m.len())
        .sum();
    let mut lines = vec![format!(
        "Recorded {blocks} blocks in {:.0} s, {:.1} MB:",
        started.elapsed().as_secs_f64(),
        size as f64 / 1e6
    )];
    lines.extend(files.iter().map(|f| format!("  {}", f.display())));
    super::print(&lines)
}
