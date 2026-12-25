//! The live streams against local servers that play the Datahose side (spec/l2.md, l4.md and
//! posmap.md, sections 1 and 5).

mod common;

use common::*;
use datahose_hyperliquid::{
    open_source, Combined, CombinedBlock, Error, L2Stream, L4Stream, LiveOptions, PMStream, Side,
    SourceOptions, StatusState, Stopped, Stream, Tap,
};
use futures::StreamExt;
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::timeout;

fn options(url: &str) -> LiveOptions {
    LiveOptions {
        url: Some(url.into()),
        token: Some(String::new()),
        ..LiveOptions::default()
    }
}

/// The first `n` blocks of a stream, or the error that ended it.
async fn first<S: Stream>(
    stream: &S,
    n: usize,
) -> Result<Vec<<S::Kind as datahose_hyperliquid::Kind>::Block>, Error> {
    let mut out = Vec::new();
    let mut blocks = stream.blocks();
    while out.len() < n {
        match timeout(Duration::from_secs(20), blocks.next())
            .await
            .expect("a block in time")
        {
            Some(block) => out.push(block?),
            None => break,
        }
    }
    Ok(out)
}

#[tokio::test]
async fn snapshot_blocks_acks_and_headers() {
    let docs = Documents::start().await;
    let url = docs.add("/l2/v2/100.bin", snapshot(100));
    let acks: Arc<Mutex<Vec<String>>> = Arc::default();
    let server_acks = acks.clone();
    let server = Server::start(None, move |_, mut ws| {
        let (url, acks) = (url.clone(), server_acks.clone());
        async move {
            send_binary(&mut ws, &l2(101, json!({}))).await;
            send_text(
                &mut ws,
                &json!({"type": "notice", "id": "n1", "level": "info", "text": "hello", "sent": 1})
                    .to_string(),
            )
            .await;
            send_text(&mut ws, &reference("l2", 100, &url)).await;
            for block in 102..=108 {
                pause(300).await;
                let coins = json!({"BTC": {"b": [["101.0", "2.0", 1]], "a": [], "c": 64339}});
                send_binary(
                    &mut ws,
                    &l2(block, if block == 103 { coins } else { json!({}) }),
                )
                .await;
            }
            read_acks(&mut ws, &acks).await;
        }
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        coins: Some(vec!["BTC".into()]),
        token: Some("secret".into()),
        ..options(&server.url)
    })
    .unwrap();
    let blocks = first(&stream, 9).await.unwrap();
    assert_eq!(
        blocks.iter().map(|b| b.block).collect::<Vec<_>>(),
        (100..=108).collect::<Vec<_>>()
    );
    assert!(blocks[0].snapshot && !blocks[1].snapshot);
    let book = stream.books()["BTC"].clone();
    assert_eq!(book.top(Side::Bid, 0).len(), 2);
    assert_eq!(stream.notices().keys().collect::<Vec<_>>(), ["n1"]);
    assert_eq!(stream.state().snapshots(), 1);
    let handshake = &server.handshakes()[0];
    assert_eq!(handshake.uri, "/subscribe?streams=l2&coins=BTC");
    assert_eq!(
        handshake.user_agent.as_deref(),
        Some(concat!("datahose-hyperliquid/", env!("CARGO_PKG_VERSION")))
    );
    assert_eq!(handshake.authorization.as_deref(), Some("Bearer secret"));
    // frames are already compressed: no permessage-deflate (spec/l2.md section 1)
    assert!(handshake.extensions.is_none(), "{handshake:?}");
    let got = docs.got();
    assert_eq!(got[0].user_agent, handshake.user_agent);
    pause(300).await;
    let acks = acks.lock().unwrap().clone();
    assert!(
        !acks.is_empty() && acks.iter().all(|a| a.starts_with("ack 10")),
        "{acks:?}"
    );
}

#[tokio::test]
async fn resumes_after_a_reconnect() {
    let docs = Documents::start().await;
    let url = docs.add("/l2/10", snapshot(10));
    let server = Server::start(None, move |n, mut ws| {
        let url = url.clone();
        async move {
            if n == 0 {
                send_binary(&mut ws, &l2(11, json!({}))).await;
                send_text(&mut ws, &reference("l2", 10, &url)).await;
                pause(200).await;
                send_binary(&mut ws, &l2(12, json!({}))).await;
                pause(100).await;
                let _ = ws.close(None).await;
            } else {
                send_binary(&mut ws, &l2(13, json!({}))).await;
                send_binary(&mut ws, &l2(14, json!({}))).await;
                pause(5000).await;
            }
        }
    })
    .await;
    let stream = L2Stream::new(options(&server.url)).unwrap();
    let blocks = first(&stream, 5).await.unwrap();
    assert_eq!(
        blocks.iter().map(|b| b.block).collect::<Vec<_>>(),
        [10, 11, 12, 13, 14]
    );
    assert_eq!(stream.reconnects(), 1);
    assert!(
        server.handshakes()[1].uri.ends_with("&from=12")
            || server.handshakes()[1].uri.ends_with("?streams=l2&from=12")
    );
    assert_eq!(
        stream.state().snapshots(),
        1,
        "in sync across the reconnect"
    );
}

#[tokio::test]
async fn too_old_stops() {
    let server = Server::start(None, |_, mut ws| async move {
        use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};
        let frame = CloseFrame {
            code: CloseCode::from(4010),
            reason: "update to 9.9".into(),
        };
        let _ = ws.close(Some(frame)).await;
    })
    .await;
    let stream = L2Stream::new(options(&server.url)).unwrap();
    match first(&stream, 1).await {
        Err(Error::Stopped(Stopped::ClientTooOld(why))) => {
            assert!(why.contains("update to 9.9"), "{why}")
        }
        other => panic!("{:?}", other.map(|b| b.len())),
    }
}

#[tokio::test]
async fn a_bad_request_stops() {
    let server = Server::start(Some((400, "unknown streams")), |_, _| async {}).await;
    let stream = L2Stream::new(options(&server.url)).unwrap();
    match first(&stream, 1).await {
        Err(Error::Stopped(Stopped::RequestRefused(why))) => {
            assert!(why.contains("unknown streams"), "{why}")
        }
        other => panic!("{:?}", other.map(|b| b.len())),
    }
}

#[tokio::test]
async fn an_unknown_version_stops() {
    let server = Server::start(None, |_, mut ws| async move {
        send_binary(
            &mut ws,
            b"{\"type\":\"l2\",\"v\":99,\"block\":1,\"time\":\"t\",\"sent\":1}\n",
        )
        .await;
        pause(2000).await;
    })
    .await;
    let stream = L2Stream::new(options(&server.url)).unwrap();
    assert!(matches!(
        first(&stream, 1).await,
        Err(Error::Stopped(Stopped::UnknownVersion(_)))
    ));
}

#[tokio::test]
async fn silence_counts_as_dead() {
    let server = Server::start(None, |n, mut ws| async move {
        send_binary(&mut ws, &l2(10 + n as u64, json!({}))).await;
        pause(5000).await; // silent, but the connection stays up
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        silence_timeout: Some(Duration::from_millis(300)),
        ..options(&server.url)
    })
    .unwrap();
    let mut blocks = stream.blocks();
    let _ = timeout(Duration::from_secs(3), blocks.next()).await;
    drop(blocks);
    assert!(stream.reconnects() >= 1);
    assert!(server.handshakes().len() >= 2);
}

#[tokio::test]
async fn plain_off_this_machine_and_too_many_markets_refused() {
    let refused = L2Stream::new(LiveOptions {
        url: Some("ws://192.0.2.7:8766".into()),
        token: Some(String::new()),
        ..LiveOptions::default()
    });
    assert!(matches!(refused, Err(Error::ValueError(why)) if why.contains("insecure_plain")));
    let many = (0..=1000).map(|i| format!("C{i}")).collect();
    assert!(matches!(
        L2Stream::new(LiveOptions {
            coins: Some(many),
            token: Some(String::new()),
            ..LiveOptions::default()
        }),
        Err(Error::ValueError(_))
    ));
}

/// L4 with some markets: the keyframe's header first, then only the global part and those
/// markets' parts, by range requests (spec/l4.md section 2).
#[tokio::test]
async fn l4_keyframe_parts_by_range() {
    let vector = vector("l4/stream.json");
    let keyframe = b64(&vector["keyframe"]);
    let frames: Vec<Vec<u8>> = vector["frames"]
        .as_array()
        .unwrap()
        .iter()
        .take(8)
        .map(b64)
        .collect();
    let docs = Documents::start().await;
    let url = docs.add("/l4/kf.bin", keyframe);
    let server = Server::start(None, move |_, mut ws| {
        let (url, frames) = (url.clone(), frames.clone());
        async move {
            send_binary(&mut ws, &frames[0]).await;
            send_text(&mut ws, &reference("l4", 1_220_034_960, &url)).await;
            for frame in &frames[1..] {
                pause(50).await;
                send_binary(&mut ws, frame).await;
            }
            pause(5000).await;
        }
    })
    .await;
    let stream = L4Stream::new(LiveOptions {
        coins: Some(vec!["W".into()]),
        ..options(&server.url)
    })
    .unwrap();
    struct Fetched(Arc<Mutex<Vec<Vec<u8>>>>);
    impl Tap for Fetched {
        fn fetched(
            &mut self,
            _: &datahose_hyperliquid::SnapshotRef,
            content: Option<&[u8]>,
            _: f64,
            stream: &str,
        ) {
            assert_eq!(stream, "l4");
            self.0.lock().unwrap().push(content.unwrap().to_vec());
        }
    }
    let fetched: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
    stream.taps().push(Box::new(Fetched(fetched.clone())));
    let blocks = first(&stream, 9).await.unwrap();
    assert_eq!(blocks[0].block, 1_220_034_960);
    assert!(blocks[0].snapshot);
    assert_eq!(blocks.last().unwrap().block, 1_220_034_968);
    assert_eq!(stream.books().keys().collect::<Vec<_>>(), ["W"]);
    assert!(stream.book("W").is_some_and(|b| !b.is_empty()));
    let got = docs.got();
    assert!(got.iter().all(|g| g.range.is_some()), "{got:?}");
    // the document as an archive holds it: the global part and W's, with their own ranges
    let doc = stream.document(&fetched.lock().unwrap()[0]).unwrap();
    let head: serde_json::Value =
        serde_json::from_slice(&doc[..doc.iter().position(|&b| b == b'\n').unwrap()]).unwrap();
    assert_eq!(head["idx"].as_array().unwrap().len(), 1);
    assert_eq!(head["idx"][0][0], "W");
}

/// L2 and PositionMap on one connection (spec/posmap.md section 1).
#[tokio::test]
async fn two_streams_on_one_connection() {
    let pm = vector("posmap/stream.json");
    let keyframe = b64(&pm["keyframe"]);
    let frames: Vec<Vec<u8>> = pm["frames"]
        .as_array()
        .unwrap()
        .iter()
        .take(6)
        .map(b64)
        .collect();
    let k: u64 = 1_244_570_040;
    let docs = Documents::start().await;
    let l2_url = docs.add("/l2", snapshot(k));
    let pm_url = docs.add("/posmap", keyframe);
    let server = Server::start(None, move |_, mut ws| {
        let (l2_url, pm_url, frames) = (l2_url.clone(), pm_url.clone(), frames.clone());
        async move {
            send_text(
                &mut ws,
                &json!({"type": "notice", "id": "once", "level": "info", "text": "hi", "sent": 1})
                    .to_string(),
            )
            .await;
            for (i, frame) in frames.iter().enumerate() {
                send_binary(&mut ws, &l2(k + 1 + i as u64, json!({}))).await;
                send_binary(&mut ws, frame).await;
                if i == 0 {
                    send_text(&mut ws, &reference("posmap", k, &pm_url)).await;
                    send_text(&mut ws, &reference("l2", k, &l2_url)).await;
                }
                pause(50).await;
            }
            pause(5000).await;
        }
    })
    .await;
    let coins = Some(vec!["io:GPRO".to_owned()]);
    let both = Combined::new(
        L2Stream::new(LiveOptions {
            coins: coins.clone(),
            ..options(&server.url)
        })
        .unwrap(),
        PMStream::new(LiveOptions {
            coins,
            ..options(&server.url)
        })
        .unwrap(),
    )
    .unwrap();
    let mut got = (Vec::new(), Vec::new());
    let mut blocks = both.blocks();
    while got.0.len() < 7 || got.1.len() < 7 {
        match timeout(Duration::from_secs(20), blocks.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            CombinedBlock::Main(b) => got.0.push(b.block),
            CombinedBlock::Pm(b) => got.1.push(b.block),
        }
    }
    drop(blocks);
    let expected: Vec<u64> = (0..7).map(|i| k + i).collect();
    assert_eq!((got.0, got.1), (expected.clone(), expected));
    assert_eq!(
        server.handshakes()[0].uri,
        "/subscribe?streams=l2,posmap&coins=io%3AGPRO"
    );
    assert_eq!(both.notices().keys().collect::<Vec<_>>(), ["once"]);
    assert_eq!(both.pm().books().keys().collect::<Vec<_>>(), ["io:GPRO"]);

    let other = Combined::new(
        L2Stream::new(LiveOptions {
            coins: Some(vec!["BTC".into()]),
            ..options(&server.url)
        })
        .unwrap(),
        PMStream::new(options(&server.url)).unwrap(),
    );
    assert!(matches!(other, Err(Error::ValueError(_))));
}

#[tokio::test]
async fn open_source_by_name() {
    let opened = open_source(
        "live",
        SourceOptions {
            streams: Some("posmap,l4".into()),
            coins: Some(vec!["BTC".into()]),
            url: Some("wss://example.test".into()),
            route_search: false,
            token: Some(String::new()),
            ..SourceOptions::default()
        },
    )
    .await
    .unwrap();
    assert_eq!((opened.stream(), opened.transport()), ("l4,posmap", "live"));
    let unknown = open_source(
        "live",
        SourceOptions {
            streams: Some("l2,l4".into()),
            token: Some(String::new()),
            ..SourceOptions::default()
        },
    )
    .await;
    assert!(
        matches!(unknown, Err(Error::SourceError(e)) if e.0.contains("two come together only as l2,posmap or l4,posmap"))
    );
    let nowhere = open_source("cache:127.0.0.1:1", SourceOptions::default()).await;
    assert!(matches!(nowhere, Err(Error::SourceError(e)) if e.0.contains("no cache process")));
    let both = open_source(
        "cache",
        SourceOptions {
            url: Some("ws://127.0.0.1:1".into()),
            ..SourceOptions::default()
        },
    )
    .await;
    assert!(matches!(both, Err(Error::SourceError(e)) if e.0.contains("use one")));
    assert!(matches!(
        open_source("nonsense", SourceOptions::default()).await,
        Err(Error::SourceError(_))
    ));
    let missing = open_source("replay:/no/such/file.dharc.zst", SourceOptions::default()).await;
    assert!(matches!(missing, Err(Error::SourceError(e)) if e.0.contains("no such file")));
}

/// A cache process is a live source without the access token and without the route search.
#[tokio::test]
async fn a_cache_process() {
    let server = Server::start(None, |_, mut ws| async move {
        send_binary(&mut ws, &l2(1, json!({}))).await;
        pause(2000).await;
    })
    .await;
    let port = server.url.rsplit(':').next().unwrap();
    std::env::set_var("DATAHOSE_TOKEN", "never-sent");
    let opened = open_source(&format!("cache:127.0.0.1:{port}"), SourceOptions::default())
        .await
        .unwrap();
    let mut blocks = opened.blocks();
    let _ = timeout(Duration::from_millis(500), blocks.next()).await;
    drop(blocks);
    assert_eq!(server.handshakes()[0].authorization, None);
}

/// Time the program spends with a block isn't silence: a slow reader keeps its connection.
#[tokio::test]
async fn a_slow_program_is_not_silence() {
    let docs = Documents::start().await;
    let url = docs.add("/l2/10", snapshot(10));
    let server = Server::start(None, move |_, mut ws| {
        let url = url.clone();
        async move {
            send_binary(&mut ws, &l2(11, json!({}))).await;
            send_text(&mut ws, &reference("l2", 10, &url)).await;
            for block in 12..20 {
                send_binary(&mut ws, &l2(block, json!({}))).await;
            }
            pause(5000).await;
        }
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        silence_timeout: Some(Duration::from_millis(400)),
        ..options(&server.url)
    })
    .unwrap();
    let mut blocks = stream.blocks();
    for expected in 10..15 {
        let block = timeout(Duration::from_secs(5), blocks.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(block.block, expected);
        pause(300).await; // slow, but the next block is already there
    }
    drop(blocks);
    assert_eq!(stream.reconnects(), 0);
}

/// Every message counts as life, not only blocks: a stream that sends only `delayed` statuses
/// keeps its connection (spec/l2.md rule 11).
#[tokio::test]
async fn statuses_alone_are_not_silence() {
    let server = Server::start(None, |_, mut ws| async move {
        for _ in 0..12 {
            let status = json!({"type": "stream_status", "stream": "l2", "state": "delayed", "sent": 1, "delayedS": 6});
            send_text(&mut ws, &status.to_string()).await;
            pause(100).await;
        }
        pause(5000).await;
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        silence_timeout: Some(Duration::from_millis(400)),
        ..options(&server.url)
    })
    .unwrap();
    let mut blocks = stream.blocks();
    let _ = timeout(Duration::from_millis(1100), blocks.next()).await;
    drop(blocks);
    assert_eq!(stream.reconnects(), 0);
    assert_eq!(stream.status().map(|s| s.state), Some(StatusState::Delayed));
}

/// ::1 plays a Cloudflare address that answers the host with its own 403 (seen 2026-12-21): the
/// client goes on to DNS with the same ticket, and after connecting there drops the address for
/// the reconnects, which get a ticket each.
#[tokio::test]
async fn a_way_in_that_refuses_is_passed_over() {
    let docs = Documents::start().await;
    let url = docs.add("/l2/10", snapshot(10));
    let server = Server::with_connect(None, vec![ticket(1), ticket(2)], move |n, mut ws| {
        let url = url.clone();
        async move {
            if n == 0 {
                send_binary(&mut ws, &l2(11, json!({}))).await;
                send_text(&mut ws, &reference("l2", 10, &url)).await;
                pause(300).await;
                let _ = ws.close(None).await;
            } else {
                send_binary(&mut ws, &l2(12, json!({}))).await;
                pause(5000).await;
            }
        }
    })
    .await;
    let Some(refused) = cloudflare_refusal("::1", port_of(&server.url)).await else {
        eprintln!("skipped: no IPv6 loopback (::1) on this machine");
        return;
    };
    let stream = L2Stream::new(LiveOptions {
        connect_ip: Some("::1".into()),
        ..keyed(&server.url)
    })
    .unwrap();
    let blocks = first(&stream, 3).await.unwrap();
    assert_eq!(
        blocks.iter().map(|b| b.block).collect::<Vec<_>>(),
        [10, 11, 12]
    );
    assert_eq!(server.connects.lock().unwrap().len(), 2);
    assert_eq!(
        *refused.lock().unwrap(),
        [Some("Bearer dht1.t1".to_owned())]
    );
    let served: Vec<Option<String>> = server
        .handshakes()
        .into_iter()
        .map(|h| h.authorization)
        .collect();
    assert_eq!(
        served,
        [Some("Bearer dht1.t1".into()), Some("Bearer dht1.t2".into())]
    );
    assert_eq!(stream.way_in().map(|w| w.0), Some(None), "via DNS");
}

#[tokio::test]
async fn when_every_way_refuses_dnss_answer_counts() {
    let server = Server::start(Some((400, "unknown streams")), |_, _| async {}).await;
    let Some(refused) = cloudflare_refusal("::1", port_of(&server.url)).await else {
        eprintln!("skipped: no IPv6 loopback (::1) on this machine");
        return;
    };
    let stream = L2Stream::new(LiveOptions {
        connect_ip: Some("::1".into()),
        ..options(&server.url)
    })
    .unwrap();
    match first(&stream, 1).await {
        Err(Error::Stopped(Stopped::RequestRefused(why))) => {
            assert!(why.contains("unknown streams"), "{why}")
        }
        other => panic!("{:?}", other.map(|b| b.len())),
    }
    assert_eq!(refused.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn connect_ip_and_token_checked() {
    let plain = |ip: &str| LiveOptions {
        url: Some("ws://localhost:1".into()),
        connect_ip: Some(ip.into()),
        ..options("ws://localhost:1")
    };
    // the address connected to decides whether plain is allowed, not the URL's
    assert!(
        matches!(L2Stream::new(plain("192.0.2.7")), Err(Error::ValueError(why)) if why.contains("insecure_plain"))
    );
    assert!(L2Stream::new(LiveOptions {
        insecure_plain: true,
        ..plain("192.0.2.7")
    })
    .is_ok());
    assert!(L2Stream::new(plain("127.0.0.1")).is_ok());
    assert!(L2Stream::new(plain("::1")).is_ok());
    let token = LiveOptions {
        token: Some("secret\n".into()),
        ..options("ws://localhost:1")
    };
    assert!(matches!(L2Stream::new(token), Err(Error::ValueError(why)) if why.contains("token")));
}

// API keys (spec/l2.md section 1): a ticket from /connect before every connection

fn keyed(url: &str) -> LiveOptions {
    LiveOptions {
        token: Some("dh_secret".into()),
        route_search: false,
        ..options(url)
    }
}

#[tokio::test]
async fn an_api_key_gets_a_ticket_per_connection() {
    let docs = Documents::start().await;
    let url = docs.add("/l2/10", snapshot(10));
    let server = Server::with_connect(None, vec![ticket(1), ticket(2)], move |n, mut ws| {
        let url = url.clone();
        async move {
            if n == 0 {
                send_binary(&mut ws, &l2(11, json!({}))).await;
                send_text(&mut ws, &reference("l2", 10, &url)).await;
                pause(300).await;
                use tokio_tungstenite::tungstenite::protocol::{
                    frame::coding::CloseCode, CloseFrame,
                };
                let frame = CloseFrame {
                    code: CloseCode::from(4015),
                    reason: "lease lost".into(),
                };
                let _ = ws.close(Some(frame)).await; // a new ticket, and on
            } else {
                send_binary(&mut ws, &l2(12, json!({}))).await;
                pause(5000).await;
            }
        }
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        coins: Some(vec!["ETH".into(), "BTC".into()]),
        ..keyed(&server.url)
    })
    .unwrap();
    let blocks = first(&stream, 3).await.unwrap();
    assert_eq!(
        blocks.iter().map(|b| b.block).collect::<Vec<_>>(),
        [10, 11, 12]
    );
    assert_eq!(stream.reconnects(), 1);
    let auth: Vec<_> = server
        .handshakes()
        .into_iter()
        .map(|h| h.authorization)
        .collect();
    assert_eq!(
        auth,
        [
            Some("Bearer dht1.t1".to_owned()),
            Some("Bearer dht1.t2".to_owned())
        ]
    );
    let connects = server.connects.lock().unwrap().clone();
    assert_eq!(connects.len(), 2);
    for (authorization, body) in &connects {
        assert_eq!(authorization.as_deref(), Some("Bearer dh_secret"));
        assert_eq!(body["streams"], json!(["l2"]));
        assert_eq!(body["coins"], json!(["BTC", "ETH"]));
        assert!(body["client"]
            .as_str()
            .unwrap()
            .starts_with("datahose-hyperliquid/"));
    }
    // one name for the stream, on every reconnect
    assert!(connects[0].1["conn_id"]
        .as_str()
        .unwrap()
        .starts_with("rs-"));
    assert_eq!(connects[0].1["conn_id"], connects[1].1["conn_id"]);
}

#[tokio::test]
async fn an_api_key_closed_for_good() {
    for (code, error) in [
        (4011, "superseded"),
        (4012, "revoked"),
        (4013, "subscription_expired"),
    ] {
        let server = Server::with_connect(None, vec![ticket(1)], move |_, mut ws| async move {
            use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};
            let frame = CloseFrame {
                code: CloseCode::from(code),
                reason: "this API key connected elsewhere".into(),
            };
            let _ = ws.close(Some(frame)).await;
        })
        .await;
        let stream = L2Stream::new(LiveOptions {
            slot: Some("desk".into()),
            ..keyed(&server.url)
        })
        .unwrap();
        match first(&stream, 1).await {
            Err(Error::Stopped(Stopped::AccessRefused { error: e, message })) => {
                assert_eq!(e, error);
                assert!(
                    message.contains("connected elsewhere. What to do: "),
                    "{message}"
                );
            }
            other => panic!("{:?}", other.map(|b| b.len())),
        }
        assert_eq!(stream.reconnects(), 0);
        assert_eq!(
            server.connects.lock().unwrap()[0].1["conn_id"],
            json!("desk")
        );
    }
}

#[tokio::test]
async fn an_api_key_refused_at_connect() {
    // 409 is retried, 401 ends the stream
    let server = Server::with_connect(
        None,
        vec![
            (409, json!({"error": "connection_limit", "message": "all 2 connections of this key are live"})),
            (401, json!({"error": "revoked", "message": "API key revoked"})),
        ],
        |_, _| async {},
    )
    .await;
    // an upper-case scheme is the same address: /connect over http, not ws
    let stream = L2Stream::new(keyed(&server.url.replace("ws://", "WS://"))).unwrap();
    match first(&stream, 1).await {
        Err(Error::Stopped(Stopped::AccessRefused { error, message })) => {
            assert_eq!(error, "revoked");
            assert!(message.ends_with("API key revoked. What to do: this key no longer works: ask Datahose for a new one"), "{message}");
        }
        other => panic!("{:?}", other.map(|b| b.len())),
    }
    assert_eq!(stream.reconnects(), 1);
    assert!(server.handshakes().is_empty(), "no ticket, no connection");
}

#[tokio::test]
async fn a_key_for_some_markets_must_name_them() {
    let server = Server::with_connect(
        None,
        vec![(403, json!({"error": "too_many_coins", "message": "this key is for 3 markets: name at most 3 in coins"}))],
        |_, _| async {},
    )
    .await;
    let stream = L2Stream::new(keyed(&server.url)).unwrap();
    match first(&stream, 1).await {
        Err(Error::Stopped(Stopped::AccessRefused { error, message })) => {
            assert_eq!(error, "too_many_coins");
            assert!(
                message.ends_with(
                    "name at most 3 in coins. What to do: the key is for a number of markets: name at most that many in coins (--coins)"
                ),
                "{message}"
            );
        }
        other => panic!("{:?}", other.map(|b| b.len())),
    }
    assert_eq!(stream.reconnects(), 0);
    assert!(
        server.connects.lock().unwrap()[0].1.get("coins").is_none(),
        "none named: every market"
    );
}

#[tokio::test]
async fn a_wrong_endpoint_names_the_keys_address() {
    let server = Server::with_connect(
        None,
        vec![(
            403,
            json!({"error": "wrong_endpoint", "message": "this key belongs elsewhere", "endpoint": "https://eu.example/connect"}),
        )],
        |_, _| async {},
    )
    .await;
    let stream = L2Stream::new(keyed(&server.url)).unwrap();
    match first(&stream, 1).await {
        Err(Error::Stopped(Stopped::AccessRefused { error, message })) => {
            assert_eq!(error, "wrong_endpoint");
            assert!(
                message.contains("this key belongs elsewhere (the key's address: wss://eu.example). What to do: "),
                "{message}"
            );
        }
        other => panic!("{:?}", other.map(|b| b.len())),
    }
}

#[tokio::test]
async fn a_slot_is_checked() {
    for slot in ["", &"x".repeat(65)] {
        let options = LiveOptions {
            slot: Some(slot.to_owned()),
            ..keyed("ws://localhost:1")
        };
        assert!(
            matches!(L2Stream::new(options), Err(Error::ValueError(why)) if why.contains("slot"))
        );
    }
}

#[tokio::test]
async fn access_close_codes_stop_any_token() {
    // a ticket passed as the token: 4012 ends the stream too
    let server = Server::start(None, |_, mut ws| async move {
        use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};
        let frame = CloseFrame {
            code: CloseCode::from(4012),
            reason: "API key revoked".into(),
        };
        let _ = ws.close(Some(frame)).await;
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        token: Some("dht1.x".into()),
        ..options(&server.url)
    })
    .unwrap();
    assert!(
        matches!(first(&stream, 1).await, Err(Error::Stopped(Stopped::AccessRefused { error, .. })) if error == "revoked")
    );
    assert_eq!(stream.reconnects(), 0);
}

#[tokio::test]
async fn connect_follows_no_redirect() {
    // a 307 back to /connect would repeat the POST with the key: it is a failed attempt instead
    let revoked = (
        401,
        json!({"error": "revoked", "message": "API key revoked"}),
    );
    let server = Server::with_connect(None, vec![(307, json!({})), revoked], |_, _| async {}).await;
    let stream = L2Stream::new(keyed(&server.url)).unwrap();
    assert!(
        matches!(first(&stream, 1).await, Err(Error::Stopped(Stopped::AccessRefused { error, .. })) if error == "revoked")
    );
    assert_eq!(
        stream.reconnects(),
        1,
        "the 307 counted as a failed attempt"
    );
    assert_eq!(server.connects.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_suspended_process_reads_before_judging_silence() {
    // blocked past its silence timeout while a close arrived: the close counts (4012 stops the
    // stream), not the overdue silence deadline
    let server = Server::with_connect(None, vec![ticket(1)], |_, mut ws| async move {
        send_binary(&mut ws, &l2(11, json!({}))).await;
        pause(200).await;
        use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};
        let frame = CloseFrame {
            code: CloseCode::from(4012),
            reason: "API key revoked".into(),
        };
        let _ = ws.close(Some(frame)).await;
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        silence_timeout: Some(Duration::from_millis(500)),
        ..keyed(&server.url)
    })
    .unwrap();
    struct Freeze(bool);
    impl Tap for Freeze {
        fn message(&mut self, _: &datahose_hyperliquid::Envelope, _: f64) {
            if !self.0 {
                self.0 = true;
                std::thread::sleep(Duration::from_millis(2000)); // the runtime as if suspended
            }
        }
    }
    stream.taps().push(Box::new(Freeze(false)));
    assert!(
        matches!(first(&stream, 1).await, Err(Error::Stopped(Stopped::AccessRefused { error, .. })) if error == "revoked")
    );
    assert_eq!(stream.reconnects(), 0);
}

#[tokio::test]
async fn silence_on_schedule_gets_no_grace() {
    // the grace is for a suspended process only: a deadline that fires on time ends a quiet
    // connection at silence_timeout, even if a message would come during a grace
    let server = Server::start(None, |_, mut ws| async move {
        for _ in 0..20 {
            send_binary(&mut ws, &l2(11, json!({}))).await;
            pause(800).await;
        }
    })
    .await;
    let stream = L2Stream::new(LiveOptions {
        silence_timeout: Some(Duration::from_millis(500)),
        ..options(&server.url)
    })
    .unwrap();
    let _ = timeout(Duration::from_secs(3), first(&stream, 1)).await;
    assert!(
        server.handshakes().len() >= 2,
        "reconnected after the silence"
    );
}

/// A stream address carries no user or password: they would go along to /connect and a proxy.
#[test]
fn a_stream_address_with_a_user_is_refused() {
    let refused = L2Stream::new(options("wss://user:secret@stream.example"))
        .err()
        .expect("refused")
        .to_string();
    assert!(
        refused.contains("no user or password") && !refused.contains("secret"),
        "{refused}"
    );
}
