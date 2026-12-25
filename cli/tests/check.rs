//! `datahose check`: its report and exit code, as the Python command gives them.

#[path = "../../sources/tests/common/mod.rs"]
mod common;

use common::{b64, l2, reference, snapshot, vector, vectors, Archive, Scratch, Server, K_DOCUMENT};
use serde_json::json;

fn check(args: &[&str]) -> (i32, String, String) {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
        .arg("check")
        .args(args)
        .output()
        .unwrap();
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    (
        out.status.code().unwrap(),
        text(&out.stdout),
        text(&out.stderr),
    )
}

/// The archive vector plays back: the report Python's check gives, but for the backend.
#[test]
fn a_recording_that_plays_back() {
    let file = vectors().join("archive/l4.dharc.zst");
    let (code, out, err) = check(&[
        "--source",
        &format!("replay:{}", file.display()),
        "--speed",
        "0",
    ]);
    assert_eq!(code, 0, "{out}");
    // the progress lines, in order, though the replay opens and loads at once
    let progress: Vec<&str> = err.lines().collect();
    assert_eq!(
        progress[..2],
        [
            "Opened. Waiting for the first full copy of the books in the recording...",
            "Books loaded at block 1220034960; following the stream and checking every block to the end...",
        ],
        "{err}"
    );
    // the times depend on this machine's speed
    let out: Vec<String> = out
        .lines()
        .map(|l| match l.split_once(" after ") {
            Some((head, rest)) => {
                let tail = rest.split_once(" s").map_or("", |(_, t)| t);
                format!("{head} after T s{tail}")
            }
            None => l.to_owned(),
        })
        .collect();
    let out = out.join("\n") + "\n";
    let want = "\
Datahose Hyperliquid stream check
  source          replay of 1 archive file
  stream          l4
  backend         rust
  connected       after T s
  books loaded    after T s: 2 markets, block 1220034960
  blocks checked  40, all books matched
  missing blocks  0
  reconnects      0
  delay           typically 61 ms, 95% under 61 ms
                  (as recorded)
  data received   0.0 MB

OK, with warnings: 1 snapshot could not be loaded.
";
    assert_eq!(out, want);
}

/// A recording without a full copy of the books fails, saying so; a market that isn't there too.
#[test]
fn a_recording_without_books_fails() {
    let scratch = Scratch::new("check-no-books");
    let mut a = Archive::new("l2", None, 3);
    a.connected(10.0);
    for block in 1..5 {
        a.binary(10.0 + block as f64, &l2(block, json!({})));
    }
    let file = a.write(&scratch.join("l2.dharc.zst"));
    let (code, out, _) = check(&[
        "--source",
        &format!("replay:{}", file.display()),
        "--speed",
        "0",
        "-q",
    ]);
    assert_eq!(code, 1, "{out}");
    assert!(
        out.ends_with("FAILED:\n  - the recording holds no full copy of the books to start from\n"),
        "{out}"
    );
}

/// Numbers as Python reads them (spaces around), the last of a repeated option, and times past
/// the clock's range (no limit).
#[test]
fn options_as_python_takes_them() {
    let file = vectors().join("archive/l4.dharc.zst");
    let source = format!("replay:{}", file.display());
    for extra in [
        &["--wait", " 1e19 ", "--seconds", "1e19"][..],
        &["--seconds", "1", "--seconds", "1e19"],
    ] {
        let mut args = vec!["--source", &source, "--speed", "0"];
        args.extend_from_slice(extra);
        let (code, out, err) = check(&args);
        assert_eq!(code, 0, "{extra:?}: {out}{err}");
        assert!(out.contains("blocks checked  40,"), "{extra:?}: {out}");
        assert!(
            err.contains("checking blocks for 1e+19 s..."),
            "{extra:?}: {err}"
        );
    }
}

/// The lead-in up to a replay's snapshot plays at once, however slow the playback.
#[test]
fn a_slow_replay_loads_at_once() {
    let file = vectors().join("archive/l4.dharc.zst");
    let source = format!("replay:{}", file.display());
    let args = [
        "--source",
        &source,
        "--speed",
        "0.001",
        "--wait",
        "0.5",
        "--seconds",
        "0.5",
        "-q",
    ];
    let (code, out, _) = check(&args);
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("2 markets, block 1220034960"), "{out}"); // loaded within the 0.5 s --wait
}

/// A replay's damage is reported under the stream whose files it is in: here the PositionMap's.
#[test]
fn damage_is_reported_under_its_stream() {
    let pm = vector("posmap/stream.json");
    let keyframe = b64(&pm["keyframe"]);
    let k: u64 = 1_244_570_040;
    let scratch = Scratch::new("check-damage");
    let mut l2s = Archive::new("l2", None, 3);
    let mut posmap = Archive::new("posmap", None, 3);
    l2s.connected(10.0);
    posmap.connected(10.0);
    for (i, frame) in pm["frames"].as_array().unwrap().iter().take(10).enumerate() {
        let at = 10.0 + i as f64 / 10.0;
        l2s.binary(at, &l2(k + 1 + i as u64, json!({})));
        posmap.binary(at + 0.01, &b64(frame));
        if i == 2 {
            l2s.text(
                at + 0.02,
                &reference("l2", k, "https://snapshots.example/l2"),
            );
            posmap.text(
                at + 0.02,
                &reference("posmap", k, "https://snapshots.example/posmap"),
            );
        }
        if i == 5 {
            l2s.document(K_DOCUMENT, at + 0.03, k, &snapshot(k));
            posmap.document(K_DOCUMENT, at + 0.03, k, &keyframe);
        }
    }
    posmap.raw(&[2, 0, 0]); // the recorder stopped inside a record
    let l2_file = l2s.write(&scratch.join("l2.dharc.zst"));
    let pm_file = posmap.write(&scratch.join("pm.dharc.zst"));
    let source = format!("replay:{},{}", l2_file.display(), pm_file.display());
    let args = [
        "--source",
        &source,
        "--streams",
        "l2,posmap",
        "--speed",
        "0",
        "-q",
    ];
    let (code, out, _) = check(&args);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains("posmap: pm.dharc.zst: the file ends inside a record: only what came before it was checked"),
        "{out}"
    );
}

/// A market named twice and not in the stream is reported once.
#[test]
fn a_missing_market_named_twice() {
    let file = vectors().join("archive/l4.dharc.zst");
    let source = format!("replay:{}", file.display());
    let args = [
        "--source",
        &source,
        "--speed",
        "0",
        "-q",
        "--coins",
        "NOPE,NOPE",
    ];
    let (code, out, _) = check(&args);
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("not in the stream: NOPE (market"), "{out}");
}

/// An argument that isn't UTF-8 (a file name, say) is a usage error, not a crash.
#[cfg(unix)]
#[test]
fn an_argument_that_is_not_utf8() {
    use std::os::unix::ffi::OsStrExt;
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
        .arg("check")
        .arg("--source")
        .arg(std::ffi::OsStr::from_bytes(b"replay:x\xff"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
}

/// Long options abbreviated as Python allows, only `--version` (no `-V`), a log file under `~`.
#[test]
fn flags_as_python_has_them() {
    let file = vectors().join("archive/l4.dharc.zst");
    let source = format!("replay:{}", file.display());
    let (code, out, err) = check(&["--sour", &source, "--spe", "0", "-q"]);
    assert_eq!(code, 0, "{out}{err}");
    let version = |arg: &str| {
        std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
            .arg(arg)
            .output()
            .unwrap()
    };
    let out = version("--vers");
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out.stdout).contains("(Rust)"));
    assert_eq!(version("-V").status.code(), Some(2));
    let home = Scratch::new("check-home");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
        .args([
            "check",
            "--source",
            &source,
            "--speed",
            "0",
            "-q",
            "--log-file",
            "~/x.log",
        ])
        .env("HOME", &home.0)
        .env("USERPROFILE", &home.0)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(home.join("x.log").is_file());
}

/// A refused `--url` isn't repeated (a password or a signed query), as Python's argparse shows it.
#[test]
fn a_refused_url_isnt_repeated() {
    let (code, _, err) = check(&["--url", "wss://stream.example/feed?token=secret"]);
    assert_eq!(code, 2);
    assert!(
        err.contains("not a WebSocket address") && !err.contains("secret"),
        "{err}"
    );
}

/// A stream refused for its token (HTTP 401) stops check, record and proxy at once, exit 1:
/// waiting can't help (the cache does the same).
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_token_stops_the_command() {
    let upstream = Server::start(Some((401, "token missing or invalid")), |_, _| async {}).await;
    let scratch = Scratch::new("refused-token");
    let out = scratch.0.display().to_string();
    for command in [
        &["check"][..],
        &["record", "--minutes", "1", "--out", &out],
        &["proxy", "--port", "0"],
    ] {
        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
            .args(command)
            .args(["--url", &upstream.url, "-q"])
            .env_remove("DATAHOSE_TOKEN")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut waited = 0;
        while child.try_wait().unwrap().is_none() {
            if waited == 200 {
                child.kill().unwrap();
                panic!("{command:?} didn't stop");
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            waited += 1;
        }
        let done = child.wait_with_output().unwrap();
        let said = String::from_utf8_lossy(&done.stdout).into_owned()
            + &String::from_utf8_lossy(&done.stderr);
        assert_eq!(done.status.code(), Some(1), "{command:?}: {said}");
        assert!(
            said.contains("this stream needs a token (HTTP 401): set DATAHOSE_TOKEN"),
            "{command:?}: {said}"
        );
    }
    assert_eq!(std::fs::read_dir(&scratch.0).unwrap().count(), 0); // record: no file
}
