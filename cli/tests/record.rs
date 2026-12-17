//! The recorder: archive files as spec/archive.md has them, played back as recorded.

#[path = "../../sources/tests/common/mod.rs"]
mod common;

use common::{l2, reference, snapshot, vector, vectors, Archive, Scratch};
use datahose_hyperliquid::{open_source, Source, SourceOptions};
use datahose_hyperliquid_cli::record::{file_name, Recorder};
use futures::StreamExt;
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

async fn open(files: &[PathBuf], coins: Option<&[&str]>) -> Source {
    let names: Vec<String> = files.iter().map(|f| f.display().to_string()).collect();
    let options = SourceOptions {
        coins: coins.map(|c| c.iter().map(|c| (*c).to_owned()).collect()),
        speed: 0.0,
        ..SourceOptions::default()
    };
    open_source(&format!("replay:{}", names.join(",")), options)
        .await
        .unwrap()
}

/// Every block a source gives.
async fn blocks_of(source: &Source) -> Vec<u64> {
    let mut out = Vec::new();
    let mut blocks = source.blocks();
    while let Some(block) = blocks.next().await {
        out.push(block.unwrap().block());
    }
    out
}

/// Record `source` (played back) into `out`: the files.
async fn record(source: Source, out: &Path) -> (Vec<PathBuf>, Vec<u64>) {
    let source = Arc::new(source);
    let recorder = Recorder::new(&source, out).unwrap();
    let played = blocks_of(&source).await;
    tokio::task::yield_now().await;
    recorder.close().await.unwrap();
    (recorder.files(), played)
}

/// The archive vector recorded again from its playback plays back the same blocks.
#[tokio::test]
async fn the_archive_vector_recorded_again() {
    let scratch = Scratch::new("record-vector");
    let file = vectors().join("archive/l4.dharc.zst");
    let want: Vec<u64> = vector("archive/l4.json")["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b.as_u64().unwrap())
        .collect();
    let (files, played) = record(open(&[file], None).await, &scratch.join("again")).await;
    assert_eq!(played, want);
    assert_eq!(files.len(), 1);
    assert_eq!(blocks_of(&open(&files, None).await).await, want);
}

/// A recording across a full hour: a new file at the first reference of the new hour, which
/// plays back on its own (its document fetched by the recorder), markets cut down by `--coins`
/// in the header only.
#[tokio::test]
async fn a_new_file_every_hour_plays_back_on_its_own() {
    let scratch = Scratch::new("record-hours");
    let hour = (1_800_000_000 / 3600 * 3600) as f64;
    let entry = json!({"b": [], "a": []});
    let mut a = Archive::new("l2", None, 3);
    a.connected(hour - 20.0);
    for b in 11..25u64 {
        a.binary(
            hour - 20.0 + b as f64,
            &l2(b, json!({"BTC": entry, "ETH": entry})),
        );
        if b == 11 {
            a.text(
                hour - 8.5,
                &reference("l2", 10, "https://upstream.example/10"),
            );
            a.document(3, hour - 8.4, 10, &snapshot(10));
        }
        if b == 22 {
            a.text(
                hour + 2.5,
                &reference("l2", 20, "https://upstream.example/20"),
            );
            a.document(3, hour + 2.6, 20, &snapshot(20));
        }
    }
    let source_file = a.write(&scratch.join("source.dharc.zst"));
    let (files, played) = record(
        open(&[source_file], Some(&["BTC"])).await,
        &scratch.join("btc"),
    )
    .await;
    assert_eq!(played, (10..25).collect::<Vec<_>>());
    let names: Vec<String> = files
        .iter()
        .map(|f| f.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, [file_name("l2", hour - 20.0), file_name("l2", hour)]);
    assert_eq!(
        blocks_of(&open(&files[1..], None).await).await,
        [20, 21, 22, 23, 24]
    );
    assert_eq!(
        blocks_of(&open(&files, None).await).await,
        (10..25).collect::<Vec<_>>()
    );
    let again = open(&files, None).await;
    let _ = blocks_of(&again).await;
    let books = again.l2().unwrap().books();
    assert_eq!(
        books.keys().collect::<Vec<_>>(),
        ["BTC"],
        "the header's markets are the readers'"
    );
}

/// A file is never overwritten: a second recording within the hour gets the start second.
#[tokio::test]
async fn files_never_overwritten() {
    let scratch = Scratch::new("record-twice");
    let file = vectors().join("archive/l4.dharc.zst");
    let out = scratch.join("out");
    let (first, _) = record(open(std::slice::from_ref(&file), None).await, &out).await;
    let (second, _) = record(open(&[file], None).await, &out).await;
    assert_ne!(first, second);
    let name = second[0]
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert!(
        name.starts_with(
            first[0]
                .file_name()
                .unwrap()
                .to_string_lossy()
                .trim_end_matches(".dharc.zst")
        ),
        "{name}"
    );
}

/// A recording that can't write its files fails (exit 1, saying why), as does one past what a
/// duration holds; a recording's summary to a closed pipe ends with 141.
#[test]
fn the_record_command_fails_plainly() {
    let scratch = Scratch::new("record-command");
    let file = vectors().join("archive/l4.dharc.zst");
    let source = format!("replay:{}", file.display());
    let run = |args: &[&str]| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
            .args(args)
            .output()
            .unwrap();
        (
            out.status.code().unwrap(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let blocked = scratch.join("a-file");
    std::fs::write(&blocked, b"").unwrap();
    let (code, err) = run(&[
        "record",
        "--source",
        &source,
        "--speed",
        "0",
        "--out",
        &format!("{}/sub", blocked.display()),
    ]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("datahose: error: can't write"), "{err}");
    let out = scratch.join("long");
    let (code, err) = run(&[
        "record",
        "--source",
        &source,
        "--speed",
        "0",
        "--minutes",
        "1e20",
        "--out",
        &out.display().to_string(),
    ]);
    assert_eq!(code, 0, "{err}");
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
        .args([
            "record",
            "--source",
            &source,
            "--speed",
            "0",
            "-q",
            "--out",
            &scratch.join("piped").display().to_string(),
        ])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take()); // the reader is gone before the summary
    assert_eq!(child.wait().unwrap().code(), Some(141));
}

/// A replay's fetch waits for its document from the call on: at full speed, the document a new
/// file needs is never passed before the recorder asks for it.
#[tokio::test]
async fn a_replay_fetch_is_registered_at_the_call() {
    let scratch = Scratch::new("record-fetch");
    let hour = (1_800_000_000 / 3600 * 3600) as f64;
    let mut a = Archive::new("l2", None, 3);
    a.connected(hour - 20.0);
    a.binary(hour - 9.0, &l2(11, json!({})));
    a.text(
        hour - 8.5,
        &reference("l2", 10, "https://upstream.example/10"),
    );
    a.document(3, hour - 8.4, 10, &snapshot(10));
    a.binary(hour + 1.0, &l2(12, json!({})));
    a.text(
        hour + 2.5,
        &reference("l2", 12, "https://upstream.example/12"),
    );
    a.document(3, hour + 2.6, 12, &snapshot(12)); // the last record
    let source_file = a.write(&scratch.join("source.dharc.zst"));
    let (files, _) = record(open(&[source_file], None).await, &scratch.join("out")).await;
    assert_eq!(files.len(), 2);
    assert_eq!(blocks_of(&open(&files[1..], None).await).await, [12]);
}

/// The markets in a file's header (its first record).
fn header_coins(path: &Path) -> serde_json::Value {
    let raw = zstd::decode_all(std::fs::File::open(path).unwrap()).unwrap();
    let len = u32::from_le_bytes(raw[9..13].try_into().unwrap()) as usize;
    let head: serde_json::Value = serde_json::from_slice(&raw[13..13 + len]).unwrap();
    head["coins"].clone()
}

/// A replay's markets follow each file's header, and so do the files recorded from it.
#[tokio::test]
async fn each_file_records_the_markets_of_its_hour() {
    let scratch = Scratch::new("record-markets");
    let hour = (1_800_000_000 / 3600 * 3600) as f64;
    let mut first = Archive::new("l2", Some(&["BTC"]), 3);
    first.connected(hour - 20.0);
    first.binary(hour - 9.0, &l2(11, json!({})));
    first.text(
        hour - 8.5,
        &reference("l2", 10, "https://upstream.example/10"),
    );
    first.document(3, hour - 8.4, 10, &snapshot(10));
    let mut second = Archive::new("l2", Some(&["ETH"]), 3);
    second.binary(hour + 1.0, &l2(12, json!({})));
    second.text(
        hour + 2.5,
        &reference("l2", 12, "https://upstream.example/12"),
    );
    second.document(3, hour + 2.6, 12, &snapshot(12));
    second.binary(hour + 3.0, &l2(13, json!({})));
    let files = [
        first.write(&scratch.join("l2-a.dharc.zst")),
        second.write(&scratch.join("l2-b.dharc.zst")),
    ];
    let (recorded, _) = record(open(&files, None).await, &scratch.join("out")).await;
    assert_eq!(recorded.len(), 2);
    assert_eq!(header_coins(&recorded[0]), json!(["BTC"]));
    assert_eq!(header_coins(&recorded[1]), json!(["ETH"]));
}

/// Also within one hour: a file of other markets starts a file of its own, else its records
/// would play back under the markets of the file before.
#[tokio::test]
async fn a_file_of_other_markets_in_the_same_hour_records_its_own_file() {
    let scratch = Scratch::new("record-markets-same-hour");
    let hour = (1_800_000_000 / 3600 * 3600) as f64;
    let mut first = Archive::new("l2", Some(&["BTC"]), 3);
    first.connected(hour + 1.0);
    first.binary(hour + 2.0, &l2(11, json!({})));
    first.text(
        hour + 2.5,
        &reference("l2", 10, "https://upstream.example/10"),
    );
    first.document(3, hour + 2.6, 10, &snapshot(10));
    first.binary(hour + 3.0, &l2(12, json!({})));
    // the same blocks, from its reference on, with no new-connection record: a file of other
    // markets may overlap the one before
    let mut second = Archive::new("l2", Some(&["ETH"]), 3);
    second.binary(hour + 10.0, &l2(11, json!({})));
    second.text(
        hour + 10.5,
        &reference("l2", 10, "https://upstream.example/10"),
    );
    second.document(3, hour + 10.6, 10, &snapshot(10));
    second.binary(hour + 11.0, &l2(12, json!({})));
    let files = [
        first.write(&scratch.join("l2-a.dharc.zst")),
        second.write(&scratch.join("l2-b.dharc.zst")),
    ];
    let (recorded, played) = record(open(&files, None).await, &scratch.join("out")).await;
    assert_eq!(recorded.len(), 2);
    assert_eq!(header_coins(&recorded[0]), json!(["BTC"]));
    assert_eq!(header_coins(&recorded[1]), json!(["ETH"]));
    assert_eq!(played, [10, 11, 12, 10, 11, 12]);
    assert_eq!(blocks_of(&open(&recorded, None).await).await, played);
}

/// Three hours played at full speed: every hour's file plays back on its own.
#[tokio::test]
async fn every_hour_of_a_fast_replay_plays_back_on_its_own() {
    let scratch = Scratch::new("record-three-hours");
    let hour = (1_800_000_000 / 3600 * 3600) as f64;
    let mut a = Archive::new("l2", None, 3);
    a.connected(hour - 20.0);
    for (i, block) in [10u64, 20, 30].into_iter().enumerate() {
        let at = hour + 3600.0 * i as f64 - 10.0 * f64::from(u8::from(i == 0));
        a.binary(at, &l2(block + 1, json!({})));
        a.text(
            at + 0.5,
            &reference("l2", block, &format!("https://upstream.example/{block}")),
        );
        a.document(3, at + 0.6, block, &snapshot(block));
        for b in block + 2..block + 10 {
            a.binary(at + 1.0, &l2(b, json!({})));
        }
    }
    let source_file = a.write(&scratch.join("source.dharc.zst"));
    let (files, _) = record(open(&[source_file], None).await, &scratch.join("out")).await;
    assert_eq!(files.len(), 3);
    for (file, block) in files.iter().zip([10u64, 20, 30]) {
        let played = blocks_of(&open(std::slice::from_ref(file), None).await).await;
        assert_eq!(played.first(), Some(&block), "{}", file.display());
    }
}

/// A folder it can't write into stops the recording before any block came (where the
/// permissions hold: not as root).
#[cfg(unix)]
#[test]
fn an_unwritable_folder_stops_the_recording_at_once() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = Scratch::new("record-unwritable");
    let out = scratch.join("locked");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(out.join("probe"), b"").is_ok() {
        std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o755)).unwrap();
        return; // root writes anyway: nothing to test here
    }
    let file = vectors().join("archive/l4.dharc.zst");
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
        .args([
            "record",
            "--source",
            &format!("replay:{}", file.display()),
            "--speed",
            "1e-300",
        ])
        .args(["--out", &out.display().to_string()])
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let code = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status.code();
        }
        if std::time::Instant::now() > deadline {
            child.kill().unwrap();
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut err = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut err).unwrap();
    assert_eq!(code, Some(1), "{err}");
    assert!(err.contains("can't write"), "{err}");
}

/// Contiguous blocks over three hours, played at full speed on several threads: every file after
/// the first has the document fetched for it (record kind 6).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_new_file_gets_its_document() {
    let scratch = Scratch::new("record-documents");
    let hour = (1_800_000_000 / 3600 * 3600) as f64;
    let mut a = Archive::new("l2", None, 3);
    a.connected(hour - 20.0);
    a.binary(hour - 19.0, &l2(1, json!({})));
    a.text(
        hour - 18.5,
        &reference("l2", 1, "https://upstream.example/1"),
    );
    a.document(3, hour - 18.4, 1, &snapshot(1));
    let mut block = 2;
    for h in 0..3 {
        for k in 0..20 {
            let at = hour + 3600.0 * f64::from(h) + f64::from(k);
            a.binary(at, &l2(block, json!({})));
            if k == 5 {
                a.text(
                    at + 0.1,
                    &reference("l2", block, &format!("https://upstream.example/{block}")),
                );
                a.document(3, at + 0.2, block, &snapshot(block));
            }
            block += 1;
        }
    }
    let source_file = a.write(&scratch.join("source.dharc.zst"));
    let (files, _) = record(open(&[source_file], None).await, &scratch.join("out")).await;
    assert_eq!(files.len(), 4);
    for file in &files[1..] {
        let raw = zstd::decode_all(std::fs::File::open(file).unwrap()).unwrap();
        let (mut at, mut kinds) = (0, Vec::new());
        while at < raw.len() {
            kinds.push(raw[at]);
            at += 13 + u32::from_le_bytes(raw[at + 9..at + 13].try_into().unwrap()) as usize;
        }
        assert!(kinds.contains(&6), "{}: {kinds:?}", file.display());
        let played = blocks_of(&open(std::slice::from_ref(file), None).await).await;
        assert!(
            !played.is_empty(),
            "{} plays back on its own",
            file.display()
        );
    }
}
