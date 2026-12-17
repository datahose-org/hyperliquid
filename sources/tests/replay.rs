//! Archive files played back (spec/archive.md section 4) against the spec's vectors.

mod common;

use common::*;
use datahose_hyperliquid::{
    open_replay, open_source, AnyBlock, Combined, CombinedBlock, Envelope, Error, L2Replay,
    L4Replay, PMReplay, ReplayOptions, SnapshotRef, Source, SourceOptions, Stopped, Stream,
    StreamName, Tap,
};
use futures::StreamExt;
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Instant,
};

fn fast() -> ReplayOptions {
    ReplayOptions {
        speed: 0.0,
        ..ReplayOptions::default()
    }
}

async fn collect<S: Stream>(
    stream: &S,
) -> Result<Vec<<S::Kind as datahose_hyperliquid::Kind>::Block>, Error> {
    let mut out = Vec::new();
    let mut blocks = stream.blocks();
    while let Some(block) = blocks.next().await {
        out.push(block?);
    }
    Ok(out)
}

fn l4_file() -> PathBuf {
    vectors().join("archive/l4.dharc.zst")
}

#[tokio::test]
async fn the_l4_archive_vector() {
    let vector = vector("archive/l4.json");
    let Source::L4Replay(stream) = open_replay([l4_file()], fast()).unwrap() else {
        panic!("an L4 replay");
    };
    let blocks = collect(&stream).await.unwrap();
    let numbers: Vec<Value> = blocks.iter().map(|b| b.block.into()).collect();
    assert_eq!(numbers, vector["blocks"].as_array().unwrap().clone());
    assert!(blocks[0].snapshot);
    let mut books: Vec<String> = stream.books().keys().cloned().collect();
    books.sort();
    assert_eq!(books, ["W", "xyz:PLATINUM"]);
    assert_eq!(stream.state().errors(), 0);
    // recorded times, not now
    let ns = vector["records"][1]["received"].as_u64().unwrap();
    assert_eq!(blocks[1].received, ns as f64 / 1e9);
    assert!(stream.bytes_received() > 0);
}

#[tokio::test]
async fn without_events_the_same_books() {
    let full = L4Replay::new([l4_file()], fast()).unwrap();
    let all = collect(&full).await.unwrap();
    let lean = L4Replay::new(
        [l4_file()],
        ReplayOptions {
            events: false,
            ..fast()
        },
    )
    .unwrap();
    let blocks = collect(&lean).await.unwrap();
    let shape = |b: &datahose_hyperliquid::L4Block| (b.block, b.changed.clone(), b.trades.len());
    assert_eq!(
        blocks.iter().map(shape).collect::<Vec<_>>(),
        all.iter().map(shape).collect::<Vec<_>>()
    );
    assert!(blocks
        .iter()
        .all(|b| b.diffs.is_empty() && b.statuses.is_empty()));
    assert!(all.iter().any(|b| !b.diffs.is_empty()));
    let sums = |s: &L4Replay| {
        s.books()
            .iter()
            .map(|(c, b)| (c.clone(), b.checksum()))
            .collect::<Vec<_>>()
    };
    assert_eq!(sums(&lean), sums(&full));
}

#[tokio::test]
async fn coins_and_speed() {
    let stream = L4Replay::new(
        [l4_file()],
        ReplayOptions {
            coins: Some(vec!["W".into()]),
            speed: 50.0,
            ..ReplayOptions::default()
        },
    )
    .unwrap();
    let started = Instant::now();
    let blocks = collect(&stream).await.unwrap();
    // from the snapshot on: the lead-in plays at once
    let span = blocks.last().unwrap().received - blocks[0].received;
    assert!(
        started.elapsed().as_secs_f64() >= span / 50.0 * 0.9,
        "paced"
    );
    assert_eq!(stream.books().keys().collect::<Vec<_>>(), ["W"]);
    assert!(blocks
        .iter()
        .flat_map(|b| &b.diffs)
        .all(|d| d.coin() == Some("W")));
    assert_eq!(stream.book("W").map(|b| !b.is_empty()), Some(true));
}

/// A file of spec/vectors/archive/playback.json.
fn write_case_file(path: PathBuf, file: &Value) -> PathBuf {
    if let Some(bytes) = file.get("bytes") {
        std::fs::write(&path, b64(bytes)).unwrap();
        return path;
    }
    let coins: Option<Vec<&str>> = file["coins"]
        .as_array()
        .map(|c| c.iter().map(|x| x.as_str().unwrap()).collect());
    let version = file.get("v").and_then(Value::as_u64).unwrap_or(3) as u8;
    let mut a = Archive::new("l2", coins.as_deref(), version);
    for (i, r) in file["records"].as_array().unwrap().iter().enumerate() {
        let at = 1.0 + i as f64 / 1000.0;
        if let Some(raw) = r.get("record") {
            a.record(raw["kind"].as_u64().unwrap() as u8, at, &b64(&raw["data"]));
        } else if let Some(partial) = r.get("partial") {
            a.raw(&b64(partial));
        } else if let Some(text) = r.get("message") {
            a.text(at, text.as_str().unwrap());
        } else if let Some(frame) = r.get("binary") {
            a.binary(at, &b64(frame));
        } else if r.get("connected").is_some() {
            a.connected(at);
        } else if let Some(d) = r.get("document") {
            a.document(
                K_DOCUMENT,
                at,
                d["reference"].as_u64().unwrap(),
                &b64(&d["binary"]),
            );
        } else if let Some(d) = r.get("file_document") {
            a.document(
                K_FILE_DOCUMENT,
                at,
                d["reference"].as_u64().unwrap(),
                &b64(&d["binary"]),
            );
        } else {
            a.failed(at, r["failed"].as_u64().unwrap());
        }
    }
    a.write(&path)
}

#[tokio::test]
async fn the_playback_vectors() {
    let cases = vector("archive/playback.json");
    for case in cases["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let scratch = Scratch::new(&format!(
            "playback-{}",
            name.replace([' ', '\'', ':', ','], "-")
        ));
        let paths: Vec<PathBuf> = case["files"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(i, f)| write_case_file(scratch.join(&format!("{i}.dharc.zst")), f))
            .collect();
        for play in case["play"].as_array().unwrap() {
            let files: Vec<PathBuf> = play["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| paths[i.as_u64().unwrap() as usize].clone())
                .collect();
            let replay = L2Replay::new(files, fast()).unwrap();
            let mut got = Vec::new();
            let mut stopped = false;
            let mut blocks = replay.blocks();
            while let Some(block) = blocks.next().await {
                match block {
                    Ok(block) => got.push(Value::from(block.block)),
                    Err(Error::Stopped(Stopped::UnknownVersion(_))) => {
                        stopped = true;
                        break;
                    }
                    Err(e) => panic!("{name}: {e}"),
                }
            }
            drop(blocks);
            assert_eq!(&got, play["blocks"].as_array().unwrap(), "{name}: {play}");
            assert_eq!(
                stopped,
                play.get("stop").and_then(Value::as_bool).unwrap_or(false),
                "{name}: {play}"
            );
            let damaged: Vec<String> = replay
                .damaged()
                .iter()
                .map(|d| d.split(':').next().unwrap().to_owned())
                .collect();
            let expected: Vec<String> = play
                .get("damaged")
                .and_then(Value::as_array)
                .map(|d| {
                    d.iter()
                        .map(|i| format!("{}.dharc.zst", i.as_u64().unwrap()))
                        .collect()
                })
                .unwrap_or_default();
            assert_eq!(damaged, expected, "{name}: {play}");
        }
    }
}

#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<String>>>);

impl Tap for Seen {
    fn connected(&mut self, _received: f64) {
        self.0.lock().unwrap().push("connected".into());
    }
    fn message(&mut self, env: &Envelope, _received: f64) {
        let what = env.block().map_or_else(
            || env.kind().unwrap_or("?").to_string(),
            |b| format!("block {b}"),
        );
        self.0.lock().unwrap().push(what);
    }
    fn fetched(
        &mut self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        _received: f64,
        stream: &str,
    ) {
        let what = if content.is_some() {
            "document"
        } else {
            "failed"
        };
        self.0
            .lock()
            .unwrap()
            .push(format!("{what} {} {stream}", reference.block));
    }
}

/// The taps of a replay see what a live connection gave the client, and a fetch of a reference
/// waits for its document while the program reads the blocks.
#[tokio::test]
async fn taps_and_fetch() {
    let stream = L4Replay::new([l4_file()], fast()).unwrap();
    let seen = Seen::default();
    stream.taps().push(Box::new(seen.clone()));
    let fetched: Arc<Mutex<Vec<Option<usize>>>> = Arc::default();
    struct Fetching(
        datahose_hyperliquid::Fetcher,
        Arc<Mutex<Vec<Option<usize>>>>,
    );
    impl Tap for Fetching {
        fn message(&mut self, env: &Envelope, _received: f64) {
            if let Some(reference) = env.reference() {
                let (fetcher, out) = (self.0.clone(), self.1.clone());
                tokio::spawn(async move {
                    let doc = fetcher.fetch(&reference).await.unwrap();
                    out.lock().unwrap().push(doc.map(|d| d.len()));
                });
            }
        }
    }
    stream
        .taps()
        .push(Box::new(Fetching(stream.fetcher(), fetched.clone())));
    // not playing: nothing to wait for
    assert_eq!(
        stream
            .fetcher()
            .fetch(&SnapshotRef {
                block: 1,
                time: String::new(),
                sent: 0,
                url: String::new()
            })
            .await,
        Ok(None)
    );
    let blocks = collect(&stream).await.unwrap();
    let seen = seen.0.lock().unwrap().clone();
    assert_eq!(seen[0], "connected");
    assert!(seen.contains(&format!("failed {} l4", blocks[0].block)));
    assert!(seen.contains(&format!("document {} l4", blocks[0].block)));
    tokio::task::yield_now().await;
    let fetched = fetched.lock().unwrap().clone();
    assert_eq!(fetched.len(), 2, "both references");
    assert!(
        fetched.iter().all(Option::is_some),
        "the document the archive holds: {fetched:?}"
    );
}

#[tokio::test]
async fn wrong_stream_and_no_files() {
    assert!(matches!(
        L2Replay::new([l4_file()], fast()),
        Err(Error::ArchiveError(_))
    ));
    assert!(matches!(
        L2Replay::new(Vec::<PathBuf>::new(), fast()),
        Err(Error::ValueError(_))
    ));
}

/// Two series, an L2 one and a PositionMap one, played together and each on its own.
#[tokio::test]
async fn two_series_played_together() {
    let pm = vector("posmap/stream.json");
    let keyframe = b64(&pm["keyframe"]);
    let frames: Vec<Vec<u8>> = pm["frames"]
        .as_array()
        .unwrap()
        .iter()
        .take(30)
        .map(b64)
        .collect();
    let k: u64 = 1_244_570_040;
    let scratch = Scratch::new("two-series");
    let mut l2 = Archive::new("l2", None, 3);
    let mut posmap = Archive::new("posmap", None, 3);
    l2.connected(10.0);
    posmap.connected(10.0);
    for (i, frame) in frames.iter().enumerate() {
        let at = 10.0 + i as f64 / 10.0;
        let block = k + 1 + i as u64;
        l2.binary(at, &l2_message(block));
        posmap.binary(at + 0.01, frame);
        if i == 2 {
            l2.text(
                at + 0.02,
                &reference("l2", k, "https://snapshots.example/l2"),
            );
            posmap.text(
                at + 0.02,
                &reference("posmap", k, "https://snapshots.example/posmap"),
            );
        }
        if i == 5 {
            l2.document(K_DOCUMENT, at + 0.03, k, &snapshot(k));
            posmap.document(K_DOCUMENT, at + 0.03, k, &keyframe);
        }
    }
    let l2_file = l2.write(&scratch.join("l2-2026-12-04T00.dharc.zst"));
    let pm_file = posmap.write(&scratch.join("posmap-2026-12-04T00.dharc.zst"));

    let both = Combined::new(
        L2Replay::new([&l2_file], fast()).unwrap(),
        PMReplay::new([&pm_file], fast()).unwrap(),
    )
    .unwrap();
    assert_eq!(Combined::<L2Replay>::STREAM, "l2,posmap");
    let seen = Seen::default();
    both.taps().push(Box::new(seen.clone()));
    let mut got = (Vec::new(), Vec::new());
    let mut blocks = both.blocks();
    while let Some(block) = blocks.next().await {
        match block.unwrap() {
            CombinedBlock::Main(b) => got.0.push(b.block),
            CombinedBlock::Pm(b) => got.1.push(b.block),
        }
    }
    drop(blocks);
    let expected: Vec<u64> = std::iter::once(k).chain((1..=30).map(|i| k + i)).collect();
    assert_eq!(got.0, expected);
    assert_eq!(got.1, expected);
    let seen = seen.0.lock().unwrap().clone();
    assert_eq!(
        seen.iter().filter(|s| *s == "connected").count(),
        1,
        "the connection's, once"
    );
    assert!(
        seen.contains(&format!("document {k} posmap"))
            && seen.contains(&format!("document {k} l2"))
    );
    assert_eq!(both.pm().books().len(), 5);

    let alone = PMReplay::new([&pm_file], fast()).unwrap();
    let blocks: Vec<u64> = collect(&alone)
        .await
        .unwrap()
        .iter()
        .map(|b| b.block)
        .collect();
    assert_eq!(blocks, got.1);

    let opened = open_source(
        &format!("replay:{}", scratch.0.display()),
        SourceOptions {
            streams: Some("posmap,l2".into()),
            speed: 0.0,
            ..SourceOptions::default()
        },
    )
    .await
    .unwrap();
    assert!(matches!(opened, Source::L2CombinedReplay(_)));
    assert_eq!(opened.stream(), "l2,posmap");
    let mut count = (0, 0);
    let mut blocks = opened.blocks();
    while let Some(block) = blocks.next().await {
        match block.unwrap() {
            AnyBlock::L2(_) => count.0 += 1,
            AnyBlock::Pm(_) => count.1 += 1,
            AnyBlock::L4(_) => unreachable!(),
        }
    }
    assert_eq!(count, (31, 31));
    drop(blocks);
    // its streams read without knowing what it is
    assert_eq!(opened.streams(), [StreamName::L2, StreamName::PositionMap]);
    assert!(opened.l4().is_none());
    let (l2, pm) = (opened.l2().unwrap(), opened.pm().unwrap());
    assert!(l2.synced() && pm.synced());
    assert_eq!(l2.block(), Some(k + 30));
    assert_eq!(pm.counters().snapshots, 1);
    let markets = pm.books();
    assert_eq!(markets.len(), 5);
    let (name, market) = markets.iter().next().unwrap();
    assert_eq!(pm.market(name).unwrap().checksum(), market.checksum());
    let first = market.read().iter().next().unwrap();
    assert_eq!(pm.account(&first.account)[name], first);

    // the same files published as the sample: its streams are recorded at the same time
    // (no other test of this file reads the cache folder)
    let cache = scratch.join("cache");
    let sample = cache.join("datahose/hyperliquid/sample");
    std::fs::create_dir_all(&sample).unwrap();
    std::fs::copy(&l2_file, sample.join("l2.dharc.zst")).unwrap();
    std::fs::copy(&pm_file, sample.join("posmap.dharc.zst")).unwrap();
    std::env::set_var("XDG_CACHE_HOME", &cache);
    let opened = open_source(
        "sample",
        SourceOptions {
            streams: Some("l2,posmap".into()),
            speed: 0.0,
            ..SourceOptions::default()
        },
    )
    .await
    .unwrap();
    assert!(matches!(opened, Source::L2CombinedReplay(_)));
    let mut count = (0, 0);
    let mut blocks = opened.blocks();
    while let Some(block) = blocks.next().await {
        match block.unwrap() {
            AnyBlock::L2(_) => count.0 += 1,
            AnyBlock::Pm(_) => count.1 += 1,
            AnyBlock::L4(_) => unreachable!(),
        }
    }
    assert_eq!(count, (31, 31));
}

fn slow() -> ReplayOptions {
    ReplayOptions {
        speed: 1.0,
        ..ReplayOptions::default()
    }
}

/// At speed 1, what comes before the first snapshot (here 2 s of it) plays at once; from the
/// snapshot on, the recorded pace, measured from it, pause included.
#[tokio::test]
async fn the_lead_in_plays_at_once() {
    let scratch = Scratch::new("lead-in");
    let mut l2 = Archive::new("l2", None, 3);
    l2.connected(1.0);
    l2.binary(1.1, &l2_message(11));
    l2.text(1.2, &reference("l2", 10, "https://snapshots.example/l2"));
    for (i, block) in (12..21).enumerate() {
        l2.binary(1.3 + i as f64 / 10.0, &l2_message(block));
    }
    l2.document(K_DOCUMENT, 3.0, 10, &snapshot(10));
    for (block, at) in [(21, 3.2), (22, 3.4), (23, 3.8)] {
        // a pause before the last
        l2.binary(at, &l2_message(block));
    }
    let file = l2.write(&scratch.join("l2.dharc.zst"));
    let stream = L2Replay::new([&file], slow()).unwrap();
    {
        // a program slow to take the snapshot doesn't push the pace back: block 21 is due 0.2 s
        // after it
        let started = Instant::now();
        let mut blocks = stream.blocks();
        while let Some(block) = blocks.next().await {
            match block.unwrap().block {
                10 => tokio::time::sleep(std::time::Duration::from_millis(300)).await,
                21 => {
                    assert!(started.elapsed().as_secs_f64() < 0.3 + 0.15);
                    break;
                }
                _ => {}
            }
        }
    }
    let started = Instant::now();
    let mut got = Vec::new();
    let mut blocks = stream.blocks();
    while let Some(block) = blocks.next().await {
        got.push((block.unwrap().block, started.elapsed().as_secs_f64()));
    }
    assert_eq!(
        got.iter().map(|g| g.0).collect::<Vec<_>>(),
        (10..24).collect::<Vec<_>>()
    );
    assert!(got[0].1 < 0.5, "not the 2 s the client waited live");
    let paced = got.last().unwrap().1 - got[0].1;
    // from the snapshot's record, not the first one
    assert!((0.8 * 0.9..0.8 + 0.5).contains(&paced), "{paced}");
}

/// At speed 1, playback doesn't wait until both streams are in sync (here the PositionMap one,
/// 1.5 s after the L2 one); from there, the recorded pace.
#[tokio::test]
async fn paced_once_both_streams_are_in_sync() {
    let pm = vector("posmap/stream.json");
    let keyframe = b64(&pm["keyframe"]);
    let k: u64 = 1_244_570_040;
    let scratch = Scratch::new("both-in-sync");
    let mut l2 = Archive::new("l2", None, 3);
    let mut posmap = Archive::new("posmap", None, 3);
    l2.connected(10.0);
    posmap.connected(10.0);
    for (i, frame) in pm["frames"].as_array().unwrap().iter().take(30).enumerate() {
        let at = 10.0 + i as f64 / 10.0;
        l2.binary(at, &l2_message(k + 1 + i as u64));
        posmap.binary(at + 0.01, &b64(frame));
        if i == 2 {
            l2.text(
                at + 0.02,
                &reference("l2", k, "https://snapshots.example/l2"),
            );
            posmap.text(
                at + 0.02,
                &reference("posmap", k, "https://snapshots.example/posmap"),
            );
        }
        if i == 5 {
            l2.document(K_DOCUMENT, at + 0.03, k, &snapshot(k));
        }
        if i == 20 {
            posmap.document(K_DOCUMENT, at + 0.03, k, &keyframe);
        }
    }
    let both = Combined::new(
        L2Replay::new([l2.write(&scratch.join("l2.dharc.zst"))], slow()).unwrap(),
        PMReplay::new([posmap.write(&scratch.join("posmap.dharc.zst"))], slow()).unwrap(),
    )
    .unwrap();
    let started = Instant::now();
    let mut got = (Vec::new(), Vec::new());
    let mut synced = None;
    let mut last = 0.0;
    let mut blocks = both.blocks();
    while let Some(block) = blocks.next().await {
        last = started.elapsed().as_secs_f64();
        match block.unwrap() {
            CombinedBlock::Main(b) => got.0.push(b.block),
            CombinedBlock::Pm(b) => {
                synced.get_or_insert(last);
                got.1.push(b.block);
            }
        }
    }
    let expected: Vec<u64> = (k..=k + 30).collect();
    assert_eq!((got.0, got.1), (expected.clone(), expected));
    let synced = synced.unwrap();
    assert!(synced < 0.5, "not the 2 s until the PositionMap keyframe");
    let span = 12.91 - 12.03; // from the keyframe's record to the last one
    let paced = last - synced;
    assert!((span * 0.9..span + 0.5).contains(&paced), "{paced}");
}

/// PositionMap frames 0.1 s apart from 10.0, joining at the keyframe after frame `keyframe_at`.
fn pm_file(path: PathBuf, keyframe_at: usize) -> PathBuf {
    let pm = vector("posmap/stream.json");
    let k: u64 = 1_244_570_040;
    let mut posmap = Archive::new("posmap", None, 3);
    posmap.connected(10.0);
    for (i, frame) in pm["frames"].as_array().unwrap().iter().take(15).enumerate() {
        let at = 10.0 + i as f64 / 10.0;
        posmap.binary(at + 0.01, &b64(frame));
        if i == 2 {
            posmap.text(
                at + 0.02,
                &reference("posmap", k, "https://snapshots.example/posmap"),
            );
        }
        if i == keyframe_at {
            posmap.document(K_DOCUMENT, at + 0.03, k, &b64(&pm["keyframe"]));
        }
    }
    posmap.write(&path)
}

/// The blocks of both streams, each with when it came (L2's as `Ok`, PositionMap's as `Err`).
async fn timed(both: &Combined<L2Replay>) -> Vec<(Result<u64, u64>, f64)> {
    let started = Instant::now();
    let mut got = Vec::new();
    let mut blocks = both.blocks();
    while let Some(block) = blocks.next().await {
        let block = match block.unwrap() {
            CombinedBlock::Main(b) => Ok(b.block),
            CombinedBlock::Pm(b) => Err(b.block),
        };
        got.push((block, started.elapsed().as_secs_f64()));
    }
    got
}

/// L2 joins, then has a gap; PositionMap joins while L2 waits for its next snapshot: pacing
/// starts only when L2 is in sync again.
#[tokio::test]
async fn in_sync_means_both_at_once() {
    let k: u64 = 1_244_570_040;
    let scratch = Scratch::new("both-at-once");
    let url = "https://snapshots.example/l2";
    let mut l2 = Archive::new("l2", Some(&["BTC"]), 3);
    l2.binary(10.0, &l2_message(k + 1))
        .text(10.02, &reference("l2", k, url))
        .document(K_DOCUMENT, 10.05, k, &snapshot(k))
        .binary(10.1, &l2_message(k + 2))
        .binary(10.2, &l2_message(k + 10))
        .text(10.25, &reference("l2", k + 10, url))
        .document(K_DOCUMENT, 11.0, k + 10, &snapshot(k + 10))
        .binary(11.1, &l2_message(k + 11));
    let both = Combined::new(
        L2Replay::new([l2.write(&scratch.join("l2.dharc.zst"))], slow()).unwrap(),
        PMReplay::new([pm_file(scratch.join("posmap.dharc.zst"), 5)], slow()).unwrap(), // joins at 10.53
    )
    .unwrap();
    let got = timed(&both).await;
    let again = got.iter().find(|g| g.0 == Ok(k + 10)).unwrap().1;
    assert!(again < 0.3, "not the 0.47 s from the PositionMap keyframe");
    let paced = got.last().unwrap().1 - again; // the last PositionMap frame, at 11.41
    assert!((0.4 * 0.9..0.4 + 0.5).contains(&paced), "{paced}");
}

/// L2's next file, of other markets, starts again only when its first record is played: the
/// PositionMap keyframe before it finds both streams in sync, and pacing starts there.
#[tokio::test]
async fn a_file_that_starts_again_does_so_when_played() {
    let k: u64 = 1_244_570_040;
    let scratch = Scratch::new("starts-again");
    let url = "https://snapshots.example/l2";
    let mut a = Archive::new("l2", Some(&["BTC"]), 3);
    a.binary(10.0, &l2_message(k + 1))
        .text(10.02, &reference("l2", k, url))
        .document(K_DOCUMENT, 10.05, k, &snapshot(k))
        .binary(10.1, &l2_message(k + 2));
    let part = zstd::bulk::compress(br#"{"b":[["100.0","1.0",1]],"a":[],"c":49022}"#, 3).unwrap();
    let mut eth =
        serde_json::json!({"type": "l2_snapshot", "block": k + 20, "time": "2026-11-13T18:00:10.1",
        "v": 2, "enc": "zstd", "idx": [["ETH", 0, part.len()]]})
        .to_string()
        .into_bytes();
    eth.push(b'\n');
    eth.extend_from_slice(&part);
    let mut b = Archive::new("l2", Some(&["ETH"]), 3);
    b.binary(11.0, &l2_message(k + 21))
        .text(11.01, &reference("l2", k + 20, url))
        .document(K_DOCUMENT, 11.02, k + 20, &eth);
    let both = Combined::new(
        L2Replay::new(
            [
                a.write(&scratch.join("l2-a.dharc.zst")),
                b.write(&scratch.join("l2-b.dharc.zst")),
            ],
            slow(),
        )
        .unwrap(),
        PMReplay::new([pm_file(scratch.join("posmap.dharc.zst"), 5)], slow()).unwrap(), // joins at 10.53
    )
    .unwrap();
    let got = timed(&both).await;
    let l2: Vec<u64> = got.iter().filter_map(|g| g.0.ok()).collect();
    assert_eq!(l2, [k, k + 1, k + 2, k + 20, k + 21]);
    let synced = got.iter().find(|g| g.0.is_err()).unwrap().1;
    let span = 11.41 - 10.53; // from the keyframe's record to the last one
    let paced = got.last().unwrap().1 - synced;
    assert!((span * 0.9..span + 0.5).contains(&paced), "{paced}");
}

fn l2_message(block: u64) -> Vec<u8> {
    l2(block, serde_json::json!({}))
}

/// One `blocks()` at a time: a second one fails until the first is dropped.
#[tokio::test]
async fn one_reader_at_a_time() {
    let stream = L4Replay::new([l4_file()], fast()).unwrap();
    let mut first = stream.blocks();
    assert!(first.next().await.unwrap().is_ok());
    let mut second = stream.blocks();
    assert!(matches!(
        second.next().await,
        Some(Err(Error::ValueError(_)))
    ));
    drop((first, second));
    assert!(stream.blocks().next().await.unwrap().is_ok());
}

/// A record that claims more bytes than the file holds is damage, whatever the length says:
/// what came before stays, and the file is reported.
#[tokio::test]
async fn a_huge_record_length_is_damage() {
    let scratch = Scratch::new("huge-length");
    let mut a = Archive::new("l2", None, 3);
    a.binary(1.0, &l2_message(11));
    a.text(1.1, &reference("l2", 10, "https://snapshots.example/l2/10"));
    a.document(K_DOCUMENT, 1.2, 10, &snapshot(10));
    a.binary(1.3, &l2_message(12));
    let mut huge = vec![K_TEXT];
    huge.extend_from_slice(&1_400_000_000u64.to_le_bytes());
    huge.extend_from_slice(&0xFFFF_FFF0u32.to_le_bytes());
    huge.extend_from_slice(b"{\"type\"");
    a.raw(&huge);
    let path = a.write(&scratch.join("0.dharc.zst"));
    let replay = L2Replay::new([path], fast()).unwrap();
    let blocks: Vec<u64> = collect(&replay)
        .await
        .unwrap()
        .iter()
        .map(|b| b.block)
        .collect();
    assert_eq!(blocks, [10, 11, 12]);
    assert_eq!(
        replay.damaged(),
        ["0.dharc.zst: the file ends inside a record"]
    );
}

/// A reader turned away doesn't end the playback of the one reading: its fetches still get
/// their documents.
#[tokio::test]
async fn a_reader_turned_away_stops_nothing() {
    let scratch = Scratch::new("turned-away");
    let mut a = Archive::new("l2", None, 3);
    a.binary(1.0, &l2_message(11));
    a.text(1.1, &reference("l2", 10, "https://snapshots.example/l2/10"));
    a.document(K_DOCUMENT, 1.2, 10, &snapshot(10));
    a.binary(1.3, &l2_message(12));
    a.binary(1.4, &l2_message(13));
    a.document(K_FILE_DOCUMENT, 1.5, 13, &snapshot(13));
    a.binary(1.6, &l2_message(14));
    let replay = L2Replay::new([a.write(&scratch.join("0.dharc.zst"))], fast()).unwrap();
    let mut first = replay.blocks();
    assert_eq!(first.next().await.unwrap().unwrap().block, 10);
    assert!(matches!(
        replay.blocks().next().await,
        Some(Err(Error::ValueError(_)))
    ));
    let fetcher = replay.fetcher();
    let reference = SnapshotRef {
        block: 13,
        time: String::new(),
        sent: 0,
        url: String::new(),
    };
    let fetch = tokio::spawn(async move { fetcher.fetch(&reference).await });
    tokio::task::yield_now().await;
    while first.next().await.is_some() {}
    assert_eq!(fetch.await.unwrap(), Ok(Some(snapshot(13))));
}

/// A snapshot document cut inside its header is unreadable: a fetch waiting for it gets none (a
/// failed fetch), not the bytes.
#[tokio::test]
async fn a_snapshot_cut_inside_its_header_is_no_document() {
    let scratch = Scratch::new("cut-header");
    let doc = snapshot(13);
    let cut = &doc[..doc.iter().position(|&b| b == b'\n').unwrap()];
    let mut a = Archive::new("l2", None, 3);
    a.binary(1.0, &l2_message(11));
    a.text(1.1, &reference("l2", 10, "https://snapshots.example/l2/10"));
    a.document(K_DOCUMENT, 1.2, 10, &snapshot(10));
    a.binary(1.3, &l2_message(12));
    a.binary(1.4, &l2_message(13));
    a.document(K_FILE_DOCUMENT, 1.5, 13, cut);
    a.binary(1.6, &l2_message(14));
    let replay = L2Replay::new([a.write(&scratch.join("0.dharc.zst"))], fast()).unwrap();
    let mut blocks = replay.blocks();
    assert_eq!(blocks.next().await.unwrap().unwrap().block, 10);
    let fetcher = replay.fetcher();
    let reference = SnapshotRef {
        block: 13,
        time: String::new(),
        sent: 0,
        url: String::new(),
    };
    let fetch = tokio::spawn(async move { fetcher.fetch(&reference).await });
    tokio::task::yield_now().await;
    while blocks.next().await.is_some() {}
    assert_eq!(fetch.await.unwrap(), Ok(None));
}

/// A tap is told what the client got: a document the client can't use (its header fine, a part
/// that doesn't decompress) is a failed fetch for the tap too, so a recording holds one.
#[tokio::test]
async fn a_tap_sees_a_document_the_client_cant_use_as_a_failed_fetch() {
    for bad in [undecodable(10), wrong_checksum(10)] {
        tap_sees_failed(bad).await;
    }
}

/// A snapshot whose part doesn't decompress.
fn undecodable(block: u64) -> Vec<u8> {
    let mut bad = snapshot(block);
    let nl = bad.iter().position(|&b| b == b'\n').unwrap();
    bad[nl + 1] ^= 0xff; // the part's zstd magic
    bad
}

/// A snapshot that reads fine, its checksum disagreeing with its levels (the client resyncs).
fn wrong_checksum(block: u64) -> Vec<u8> {
    let part = zstd::bulk::compress(br#"{"b":[["100.0","1.0",1]],"a":[],"c":1}"#, 3).unwrap();
    let mut out = serde_json::json!({"type": "l2_snapshot", "block": block, "time": "2026-11-13T18:00:10.1", "v": 2,
                         "enc": "zstd", "idx": [["BTC", 0, part.len()]]})
    .to_string()
    .into_bytes();
    out.push(b'\n');
    out.extend_from_slice(&part);
    out
}

async fn tap_sees_failed(bad: Vec<u8>) {
    let scratch = Scratch::new("tap-unusable");
    let mut a = Archive::new("l2", None, 3);
    a.binary(1.0, &l2_message(11));
    a.text(1.1, &reference("l2", 10, "https://snapshots.example/l2/10"));
    a.document(K_DOCUMENT, 1.2, 10, &bad);
    a.binary(1.3, &l2_message(12));
    a.text(1.4, &reference("l2", 11, "https://snapshots.example/l2/11"));
    a.document(K_DOCUMENT, 1.5, 11, &snapshot(11));
    a.binary(1.6, &l2_message(13));
    let replay = L2Replay::new([a.write(&scratch.join("0.dharc.zst"))], fast()).unwrap();
    let seen = Seen::default();
    replay.taps().push(Box::new(seen.clone()));
    collect(&replay).await.unwrap();
    let seen = seen.0.lock().unwrap().clone();
    assert!(seen.contains(&"failed 10 l2".to_string()), "{seen:?}");
    assert!(seen.contains(&"document 11 l2".to_string()), "{seen:?}");
}

/// A notice that only the PositionMap series still holds (the L2 file ends before it) is among the
/// Combined's notices (as Python's).
#[tokio::test]
async fn replayed_notices_are_the_connections() {
    let k: u64 = 1_244_570_040;
    let scratch = Scratch::new("replayed-notices");
    let note = r#"{"type":"notice","id":"n1","level":"info","text":"hello","sent":1}"#;
    let late = r#"{"type":"notice","id":"n2","level":"info","text":"later","sent":2}"#;
    let mut l2 = Archive::new("l2", Some(&["BTC"]), 3);
    l2.binary(10.0, &l2_message(k + 1)).text(10.01, note);
    let pm = vector("posmap/stream.json");
    let mut posmap = Archive::new("posmap", None, 3);
    posmap.connected(10.0);
    for (i, frame) in pm["frames"].as_array().unwrap().iter().take(5).enumerate() {
        posmap.binary(10.0 + i as f64 / 10.0 + 0.01, &b64(frame));
    }
    posmap.text(10.02, note).text(10.6, late);
    let both = Combined::new(
        L2Replay::new([l2.write(&scratch.join("l2.dharc.zst"))], fast()).unwrap(),
        PMReplay::new([posmap.write(&scratch.join("posmap.dharc.zst"))], fast()).unwrap(),
    )
    .unwrap();
    let mut blocks = both.blocks();
    while let Some(block) = blocks.next().await {
        block.unwrap();
    }
    drop(blocks);
    let ids: Vec<String> = both.notices().into_keys().collect();
    assert_eq!(ids, ["n1", "n2"]);
}
