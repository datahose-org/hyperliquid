//! The cache process: spec/vectors/cache/ and a cache between a Datahose server and a program.

#[path = "../../sources/tests/common/mod.rs"]
mod common;

use common::{l2, pause, reference, send_binary, send_text, snapshot, vector, Documents, Server};
use datahose_hyperliquid::{
    core::{envelope, l2::frame_parts, Message},
    open_source, L2Stream, LiveOptions, SnapshotRef, SourceOptions, Stream,
};
use datahose_hyperliquid_cli::cache::{
    overdue,
    relay::{Out, Program, Relay, Session, WINDOW},
    serve, Cache, Limits,
};
use futures::StreamExt;
use serde_json::{json, Value};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[test]
fn the_acks_vector() {
    for case in vector("cache/acks.json")["cases"].as_array().unwrap() {
        let (mut newest, mut first, mut acked) = (None::<u64>, None::<f64>, None::<u64>);
        for step in case["steps"].as_array().unwrap() {
            let at = step["at"].as_f64().unwrap();
            if let Some(block) = step["block"].as_u64() {
                newest = Some(newest.map_or(block, |n| n.max(block)));
                first.get_or_insert(at);
            } else if let Some(ack) = step["ack"].as_u64() {
                acked = Some(acked.map_or(ack, |a| a.max(ack)));
            } else if let Some(expect) = step["expect"].as_str() {
                let got = match overdue(newest, first, acked, at) {
                    None => "open",
                    Some(why) if why.contains("behind") => "behind",
                    Some(_) => "no ack",
                };
                assert_eq!(got, expect, "{}: {step}", case["name"]);
            }
        }
    }
}

/// A relay of no real upstream: its fetches go nowhere.
fn relay() -> Arc<Relay> {
    let upstream = L2Stream::new(LiveOptions {
        url: Some("ws://127.0.0.1:1".into()),
        route_search: false,
        token: Some(String::new()),
        ..LiveOptions::default()
    })
    .unwrap();
    Relay::new("l2", None, WINDOW, upstream.fetcher())
}

/// A message as the vector writes it.
fn decoded(out: &Out) -> Value {
    let env = envelope(if out.text {
        Message::Text(std::str::from_utf8(&out.data).unwrap())
    } else {
        Message::Binary(&out.data)
    });
    let head = env.head().unwrap().clone();
    match head["type"].as_str().unwrap() {
        "l2" => {
            let names: Vec<&str> = frame_parts(env.body())
                .unwrap()
                .into_iter()
                .map(|(n, _)| n)
                .collect();
            json!(["l2", head["block"], names])
        }
        "snapshot_ref" => json!(["snapshot_ref", head["block"], head["url"]]),
        "notice" => json!(["notice", head["id"]]),
        _ => json!(["stream_status", head["state"]]),
    }
}

#[tokio::test]
async fn the_join_vector() {
    let entry = json!({"b": [["1", "1", 1]], "a": []});
    for case in vector("cache/join.json")["cases"].as_array().unwrap() {
        let relay = relay();
        let mut programs = Vec::new();
        for step in case["steps"].as_array().unwrap() {
            if let Some(block) = step["block"].as_u64() {
                let frame = l2(block, json!({"BTC": entry, "ETH": entry}));
                relay.message(&envelope(Message::Binary(&frame)), "l2");
            } else if let Some(block) = step["document"].as_u64() {
                let r = SnapshotRef {
                    block,
                    time: "1970-01-01T00:00:01.5".into(),
                    sent: 1000,
                    url: "https://upstream.example/x".into(),
                };
                relay.add_document(r, b"{}".to_vec());
            } else if let Some(id) = step["notice"].as_str() {
                let notice = json!({"type": "notice", "id": id, "level": "info", "text": "hello", "sent": 1});
                relay.message(&envelope(Message::Text(&notice.to_string())), "l2");
            } else if let Some(state) = step["status"].as_str() {
                let status = json!({"type": "stream_status", "stream": "l2", "state": state, "delayedS": 6, "sent": 1});
                relay.message(&envelope(Message::Text(&status.to_string())), "l2");
            } else if step.get("upstream").is_some() {
                relay.connected();
            } else {
                let (program, queue, _closed) = Program::new(
                    step["host"].as_str().unwrap().into(),
                    step["secure"].as_bool().unwrap(),
                    0,
                );
                let coins = step["coins"].as_array().map(|c| {
                    Arc::new(
                        c.iter()
                            .map(|c| c.as_str().unwrap().to_owned())
                            .collect::<BTreeSet<_>>(),
                    )
                });
                let name = step["attach"].as_str().unwrap().to_owned();
                relay.attach(
                    programs.len() as u64,
                    Session::new(program, coins, false),
                    step["from"].as_u64(),
                );
                programs.push((name, queue));
            }
        }
        let mut got = serde_json::Map::new();
        for (name, mut queue) in programs {
            let mut messages = Vec::new();
            while let Ok(out) = queue.try_recv() {
                messages.push(decoded(&out));
            }
            got.insert(name, Value::Array(messages));
        }
        assert_eq!(Value::Object(got), case["expect"], "{}", case["name"]);
    }
}

/// An HTTP request to the cache process: its status and body.
async fn get(port: u16, path: &str, range: Option<&str>) -> (u16, Vec<u8>) {
    let mut tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let range = range.map_or(String::new(), |r| format!("Range: {r}\r\n"));
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{range}Connection: close\r\n\r\n"
    );
    tcp.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tcp.read_to_end(&mut response).await.unwrap();
    let end = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status = std::str::from_utf8(&response[9..12])
        .unwrap()
        .parse()
        .unwrap();
    (status, response[end + 4..].to_vec())
}

/// A program connects to a cache process in front of a Datahose server: in sync from the cache
/// process's own document, then every block; the documents by range; bad requests refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_program_follows_the_stream_through_the_cache() {
    let docs = Documents::start().await;
    let url = docs.add("/l2/10", snapshot(10));
    let upstream = Server::start(None, move |_, mut ws| {
        let url = url.clone();
        async move {
            send_binary(&mut ws, &l2(10, json!({}))).await;
            send_binary(&mut ws, &l2(11, json!({}))).await;
            send_text(&mut ws, &reference("l2", 10, &url)).await;
            for block in 12..400 {
                send_binary(&mut ws, &l2(block, json!({}))).await;
                pause(20).await;
            }
            pause(5000).await;
        }
    })
    .await;
    let source = open_source(
        "live",
        SourceOptions {
            url: Some(upstream.url.clone()),
            route_search: false,
            token: Some(String::new()),
            ..SourceOptions::default()
        },
    )
    .await
    .unwrap();
    let cache = Arc::new(Cache::new(source, None, WINDOW));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(serve(cache.clone(), listener, None));
    let reader = cache.clone();
    tokio::spawn(async move { reader.run().await });

    // the cache process fetches the document itself, and serves it once its block is in the window
    let mut doc = (0, Vec::new());
    for _ in 0..100 {
        doc = get(port, "/documents/l2/10", None).await;
        if doc.0 == 200 {
            break;
        }
        pause(50).await;
    }
    assert_eq!(doc, (200, snapshot(10)));
    assert_eq!(
        get(port, "/documents/l2/10", Some("bytes=0-9")).await,
        (206, snapshot(10)[..10].to_vec())
    );
    assert_eq!(
        get(port, "/documents/l2/10", Some("bytes=999999-")).await.0,
        416
    );
    assert_eq!(get(port, "/documents/l2/9", None).await.0, 404);
    let (status, body) = get(port, "/subscribe?streams=l3", None).await;
    assert_eq!(status, 400);
    assert!(String::from_utf8(body)
        .unwrap()
        .contains("doesn't serve l3"));
    assert_eq!(get(port, "/subscribe?streams=l2&from=x", None).await.0, 400);

    let program = open_source(&format!("cache:127.0.0.1:{port}"), SourceOptions::default())
        .await
        .unwrap();
    let mut blocks = program.blocks();
    let first = timeout(Duration::from_secs(5), blocks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(first.snapshot() && first.block() == 10, "{first:?}");
    let mut last = first.block();
    for _ in 0..20 {
        let block = timeout(Duration::from_secs(5), blocks.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(block.block(), last + 1);
        last = block.block();
    }
    drop(blocks);
    let view = program.l2().unwrap();
    assert!(view.synced());
    assert_eq!(
        view.book("BTC")
            .unwrap()
            .best(datahose_hyperliquid::Side::Bid)
            .unwrap()
            .px
            .to_string(),
        "100.0"
    );
}

type Client = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>;
use tokio_tungstenite::tungstenite::Message as WsMessage;

/// A cache process of `streams` (and `coins`) in front of `upstream`, serving on a free port.
async fn cache_of(
    upstream: &str,
    streams: &str,
    coins: Option<&[&str]>,
    limits: Option<Limits>,
) -> (u16, Arc<Cache>) {
    cache_with_token(upstream, streams, coins, limits, "").await
}

/// A cache process with this token ("": none).
async fn cache_with_token(
    upstream: &str,
    streams: &str,
    coins: Option<&[&str]>,
    limits: Option<Limits>,
    token: &str,
) -> (u16, Arc<Cache>) {
    let coins: Option<Vec<String>> = coins.map(|c| c.iter().map(|c| (*c).to_owned()).collect());
    let source = open_source(
        "live",
        SourceOptions {
            streams: Some(streams.into()),
            coins: coins.clone(),
            url: Some(upstream.into()),
            route_search: false,
            token: Some(token.into()), // never DATAHOSE_TOKEN: a key's ticket exchange gets no answer from the test servers
            ..SourceOptions::default()
        },
    )
    .await
    .unwrap();
    let mut cache = Cache::new(source, coins, WINDOW);
    if let Some(limits) = limits {
        cache.limits = limits;
    }
    let cache = Arc::new(cache);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(serve(cache.clone(), listener, None));
    let reader = cache.clone();
    tokio::spawn(async move { reader.run().await });
    (port, cache)
}

/// An upstream sending blocks 1.. of BTC and ETH, every 20 ms.
async fn markets_upstream() -> Server {
    let entry = json!({"b": [["1", "1", 1]], "a": []});
    Server::start(None, move |_, mut ws| {
        let entry = entry.clone();
        async move {
            for block in 1..1000 {
                send_binary(&mut ws, &l2(block, json!({"BTC": entry, "ETH": entry}))).await;
                pause(20).await;
            }
        }
    })
    .await
}

async fn connect(port: u16, query: &str) -> Client {
    let url = format!("ws://127.0.0.1:{port}/subscribe?{query}");
    tokio_tungstenite::connect_async(url).await.unwrap().0
}

/// The close code the program gets within a few seconds, reading everything before it.
async fn closed_with(program: &mut Client) -> Option<u16> {
    let read = async {
        while let Some(message) = program.next().await {
            match message {
                Ok(WsMessage::Close(frame)) => return frame.map(|f| u16::from(f.code)),
                Ok(_) => {}
                Err(_) => return None,
            }
        }
        None
    };
    timeout(Duration::from_secs(5), read).await.unwrap()
}

/// The next block message's block and markets.
async fn next_block(program: &mut Client) -> (u64, Vec<String>) {
    loop {
        let message = timeout(Duration::from_secs(5), program.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let WsMessage::Binary(data) = message {
            let env = envelope(Message::Binary(&data));
            let names = frame_parts(env.body())
                .unwrap()
                .into_iter()
                .map(|(n, _)| n.to_owned())
                .collect();
            return (env.block().unwrap(), names);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_program_gets_only_its_markets() {
    let upstream = markets_upstream().await;
    let (port, _cache) = cache_of(&upstream.url, "l2", None, None).await;
    let mut eth = connect(port, "streams=l2&coins=ETH,SOL").await;
    let mut all = connect(port, "streams=l2").await;
    for _ in 0..5 {
        assert_eq!(next_block(&mut eth).await.1, ["ETH"]);
        assert_eq!(next_block(&mut all).await.1, ["BTC", "ETH"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cache_of_some_markets_serves_only_those() {
    let upstream = markets_upstream().await;
    let (port, _cache) = cache_of(&upstream.url, "l2", Some(&["BTC"]), None).await;
    let mut program = connect(port, "streams=l2").await;
    assert_eq!(next_block(&mut program).await.1, ["BTC"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn resume_with_from_continues_after_that_block() {
    let upstream = markets_upstream().await;
    let (port, cache) = cache_of(&upstream.url, "l2", None, None).await;
    let filled = async {
        while cache.relay("l2").unwrap().newest().is_none_or(|b| b < 5) {
            pause(20).await;
        }
    };
    timeout(Duration::from_secs(5), filled).await.unwrap();
    let mut program = connect(port, "streams=l2&from=2").await;
    assert_eq!(next_block(&mut program).await.0, 3);
    assert_eq!(next_block(&mut program).await.0, 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_acks_are_understood() {
    let upstream = markets_upstream().await;
    let (port, _cache) = cache_of(&upstream.url, "l2", None, None).await;
    let mut program = connect(port, "streams=l2").await;
    use futures::SinkExt;
    program.send(WsMessage::Text("hello".into())).await.unwrap();
    assert_eq!(closed_with(&mut program).await, Some(1008));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_never_acks_or_falls_behind_is_closed() {
    use futures::SinkExt;
    let upstream = markets_upstream().await;
    let limits = Limits {
        max_behind: 5,
        first_ack: 0.3,
        check_every: Duration::from_millis(50),
        ..Limits::default()
    };
    let (port, _cache) = cache_of(&upstream.url, "l2", None, Some(limits)).await;
    let mut silent = connect(port, "streams=l2").await;
    let mut behind = connect(port, "streams=l2").await;
    behind.send(WsMessage::Text("ack 1".into())).await.unwrap(); // acked once, then never again
    assert_eq!(closed_with(&mut silent).await, Some(4008));
    assert_eq!(closed_with(&mut behind).await, Some(4008));
}

#[tokio::test(flavor = "multi_thread")]
async fn upstream_refusing_the_token_stops_the_stream() {
    for (token, says) in [("", "needs a token"), ("secret", "refused the token")] {
        let upstream = Server::start(Some((401, "no")), |_, _| async {}).await;
        let (port, cache) = cache_with_token(&upstream.url, "l2", None, None, token).await;
        for _ in 0..100 {
            if cache.relay("l2").unwrap().stopped().is_some() {
                break;
            }
            pause(50).await;
        }
        let why = cache.relay("l2").unwrap().stopped().unwrap();
        assert!(
            why.contains("HTTP 401") && why.contains(says),
            "{token}: {why}"
        );
        let mut program = connect(port, "streams=l2").await;
        assert_eq!(closed_with(&mut program).await, Some(1013));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_a_cache_process_refuses() {
    // nothing upstream: the checks come before any of it is needed
    let (port, _cache) = cache_of("ws://127.0.0.1:1", "l4,posmap", Some(&["BTC"]), None).await;
    for (query, why) in [
        (
            "streams=l4&coins=ETH",
            "serves BTC of the l4 stream, as a whole",
        ),
        ("streams=l2", "doesn't serve l2"),
        ("streams=l4,l2", "streams can be one stream"),
        ("streams=posmap,posmap", "streams can be one stream"),
        ("", "streams is missing"),
        ("channel=l4", "channel was replaced by streams"),
        ("streams=l4&from=12x", "from must be a block number"),
    ] {
        let (status, body) = get(port, &format!("/subscribe?{query}"), None).await;
        let body = String::from_utf8(body).unwrap();
        assert_eq!(status, 400, "{query}");
        assert!(body.contains(why), "{query}: {body}");
    }
    let many: Vec<String> = (0..1001).map(|i| format!("M{i}")).collect();
    let (status, _) = get(
        port,
        &format!("/subscribe?streams=posmap&coins={}", many.join(",")),
        None,
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(get(port, "/elsewhere", None).await.0, 404);
    assert_eq!(get(port, "/", None).await.0, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_closes_gets_the_close_answered() {
    use futures::SinkExt;
    let upstream = markets_upstream().await;
    let (port, _cache) = cache_of(&upstream.url, "l2", None, None).await;
    let mut program = connect(port, "streams=l2").await;
    next_block(&mut program).await;
    program.send(WsMessage::Close(None)).await.unwrap();
    let answer = async {
        while let Some(message) = program.next().await {
            match message {
                Ok(WsMessage::Close(_)) => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
        }
        false
    };
    assert!(
        timeout(Duration::from_secs(5), answer).await.unwrap(),
        "no close frame back"
    );
}

#[test]
#[should_panic(expected = "at least one block")]
fn a_relay_of_no_blocks_is_refused() {
    let upstream = L2Stream::new(LiveOptions {
        url: Some("ws://127.0.0.1:1".into()),
        route_search: false,
        token: Some(String::new()),
        ..LiveOptions::default()
    })
    .unwrap();
    let _ = Relay::new("l2", None, 0, upstream.fetcher());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_doesnt_answer_pings_is_closed() {
    let upstream = markets_upstream().await;
    let limits = Limits {
        ping_every: Duration::from_millis(50),
        pong_within: Duration::from_millis(100),
        check_every: Duration::from_millis(20),
        ..Limits::default()
    };
    let (port, _cache) = cache_of(&upstream.url, "l2", None, Some(limits)).await;
    let mut answering = connect(port, "streams=l2").await;
    let mut silent = connect(port, "streams=l2").await;
    let reading = async {
        for _ in 0..20 {
            next_block(&mut answering).await; // reading answers the pings
        }
    };
    timeout(Duration::from_secs(5), reading).await.unwrap();
    assert_eq!(closed_with(&mut silent).await, Some(1011));
}

/// The command refuses what can't work, with the Python command's exit codes.
#[test]
fn cache_command_refusals() {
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
    for streams in ["l2,l4", "l3", "l2,l2", "posmap,l2"] {
        assert_eq!(run(&["cache", "--streams", streams]).0, 2, "{streams}");
    }
    let (code, err) = run(&[
        "cache",
        "--listen",
        "0.0.0.0",
        "--port",
        "0",
        "--url",
        "ws://127.0.0.1:1",
    ]);
    assert_eq!(code, 1);
    assert!(err.contains("can't serve unencrypted on 0.0.0.0"), "{err}");
    let (code, err) = run(&["cache", "--tls-cert", "c.pem"]);
    assert_eq!(code, 1);
    assert!(
        err.contains("--tls-cert and --tls-key go together"),
        "{err}"
    );
    let (code, err) = run(&["cache", "--url", "ws://stream.example"]);
    assert_eq!(code, 1);
    assert!(
        err.contains("not encrypted and not on this machine"),
        "{err}"
    );
    let (code, err) = run(&["cache", "--window", "0"]);
    assert_eq!(code, 2);
    assert!(err.contains("not a number of blocks above 0"), "{err}");
    assert_eq!(run(&["--version"]).0, 0);
}

#[tokio::test]
#[should_panic(expected = "at least one block")]
async fn a_cache_of_no_blocks_is_refused() {
    let source = open_source(
        "live",
        SourceOptions {
            url: Some("ws://127.0.0.1:1".into()),
            route_search: false,
            token: Some(String::new()),
            ..SourceOptions::default()
        },
    )
    .await
    .unwrap();
    let _ = Cache::new(source, None, 0);
}

/// The `recovered` a cache makes: its own clock, the last `delayedS` plus the time since (as Python's).
#[test]
fn a_recovered_the_cache_makes() {
    let delayed =
        r#"{"type":"stream_status","stream":"l2","state":"delayed","sent":10000,"delayedS":5}"#;
    let made = datahose_hyperliquid_cli::cache::relay::recovered_status("l2", delayed, 10.4, 20.0)
        .unwrap();
    assert_eq!(
        made,
        r#"{"type":"stream_status","stream":"l2","state":"recovered","sent":20000,"delayedS":15}"#
    );
}
