//! The proxy: spec/vectors/proxy/messages.json, and a proxy between a replay and programs.

#[path = "../../sources/tests/common/mod.rs"]
mod common;

use common::{b64, vector, vectors};
use datahose_hyperliquid::{
    core::{envelope, l2, Feed, L4StreamState, Message},
    open_source, Level, SourceOptions,
};
use datahose_hyperliquid_cli::proxy::{levels::diffs_of, render, serve, Proxy};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::tungstenite::Message as WsMessage;

fn book_message(case: &Value, sub: &Value) -> Value {
    let s = render::parse_subscription(sub, false).unwrap().unwrap();
    let levels = |v: &Value| serde_json::from_value::<Vec<Level>>(v.clone()).unwrap();
    let book = l2::Book::new(levels(&case["bids"]), levels(&case["asks"]));
    let t = render::block_ms(case["time"].as_str().unwrap());
    if s.kind == "bbo" {
        render::bbo(&s.coin, Some(&book), t)
    } else {
        render::l2_book(&s, Some(&book), t)
    }
}

/// The L4 client after the keyframe of vectors/l4/stream.json (none) or after its frame
/// `after`, and the last block.
fn l4_message(after: Option<usize>, sub: &Value) -> Value {
    let stream = vector("l4/stream.json");
    let frames: Vec<Vec<u8>> = stream["frames"]
        .as_array()
        .unwrap()
        .iter()
        .map(b64)
        .collect();
    let document = b64(&stream["keyframe"]);
    let head = envelope(Message::Binary(&document)).head().unwrap().clone();
    let mut state = L4StreamState::default();
    state.connected(false);
    state.feed(Message::Binary(&frames[0]), 0.0).unwrap();
    let reference = json!({"type": "snapshot_ref", "stream": "l4", "block": head["block"], "time": head["time"], "sent": 1, "url": "x"});
    let Some(Feed::SnapshotRef(r)) = state
        .feed(Message::Text(&reference.to_string()), 0.0)
        .unwrap()
    else {
        panic!("a fetch");
    };
    let blocks = state.keyframe(&r, Some(&document), 0.0).unwrap();
    let mut last = blocks[0].clone();
    if let Some(after) = after {
        last = blocks[1].clone();
        for frame in &frames[1..=after] {
            let Some(Feed::Block(b)) = state.feed(Message::Binary(frame), 0.0).unwrap() else {
                panic!("a block");
            };
            last = b;
        }
    }
    let coin = sub["coin"].as_str().unwrap();
    let (t, h) = (render::block_ms(&last.time), last.block);
    let book = state.book(coin);
    if sub["type"] == "untriggeredOrders" {
        return render::untriggered(coin, book.as_ref(), t, h);
    }
    if after.is_none() {
        return render::l4_snapshot(coin, book.as_ref(), t, h);
    }
    let of = |v: &Value| v.get("coin").and_then(Value::as_str) == Some(coin);
    let statuses: Vec<Value> = last
        .statuses
        .iter()
        .map(|s| serde_json::to_value(s).unwrap())
        .filter(|s| s.get("order").is_some_and(of))
        .collect();
    let diffs: Vec<Value> = diffs_of(&last).into_iter().filter(of).collect();
    render::l4_updates(statuses, diffs, t, h)
}

#[test]
fn the_messages_vector() {
    for case in vector("proxy/messages.json")["cases"].as_array().unwrap() {
        if let Some(request) = case.get("info") {
            let s = render::info_subscription(request).unwrap();
            let book = &case["book"];
            let levels = |v: &Value| serde_json::from_value::<Vec<Level>>(v.clone()).unwrap();
            let l2 = l2::Book::new(levels(&book["bids"]), levels(&book["asks"]));
            let t = render::block_ms(book["time"].as_str().unwrap());
            let got = render::l2_book(&s, Some(&l2), t);
            assert_eq!(got["data"], case["answer"], "{request}");
            continue;
        }
        let sub = &case["subscription"];
        let got = if let Some(book) = case.get("book") {
            book_message(book, sub)
        } else if let Some(trades) = case.get("trades") {
            let entry = json!({"c": 0, "t": trades}).to_string();
            let part = zstd::bulk::compress(entry.as_bytes(), 3).unwrap();
            render::trades("BTC", &l2::load_part("BTC", &part).unwrap().trades)
        } else {
            l4_message(case["l4"]["after"].as_u64().map(|a| a as usize), sub)
        };
        assert_eq!(got, case["message"], "{sub}");
    }
}

type Client =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn next_json(program: &mut Client) -> Value {
    loop {
        let message = timeout(Duration::from_secs(10), program.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let WsMessage::Text(text) = message {
            return serde_json::from_str(&text).unwrap();
        }
    }
}

/// A proxy of the L4 archive vector played again and again: subscriptions answered, their
/// messages as blocks come, errors for what it doesn't serve, trading refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_program_subscribes_through_the_proxy() {
    let file = vectors().join("archive/l4.dharc.zst");
    let options = SourceOptions {
        speed: 20.0,
        ..SourceOptions::default()
    };
    let source = Arc::new(
        open_source(&format!("replay:{}", file.display()), options)
            .await
            .unwrap(),
    );
    let proxy = Arc::new(Proxy::new(source).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let runner = proxy.clone();
    let (started_tx, started) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = runner
            .run(Duration::from_secs(10), true, move |p| {
                let _ = started_tx.send(p.markets());
                Ok(())
            })
            .await;
    });
    let markets = timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(markets, ["W", "xyz:PLATINUM"]);
    tokio::spawn(serve(proxy.clone(), listener, None));
    let (mut program, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/ws"))
        .await
        .unwrap();

    let send = |m: Value| WsMessage::Text(m.to_string().into());
    program.send(send(json!({"method": "ping"}))).await.unwrap();
    assert_eq!(next_json(&mut program).await, json!({"channel": "pong"}));
    let sub = json!({"method": "subscribe", "subscription": {"type": "l2Book", "coin": "W", "nLevels": 3}});
    program.send(send(sub.clone())).await.unwrap();
    assert_eq!(
        next_json(&mut program).await,
        json!({"channel": "subscriptionResponse", "data": sub})
    );
    let first = next_json(&mut program).await;
    assert_eq!(first["channel"], "l2Book");
    assert_eq!(first["data"]["levels"][0].as_array().unwrap().len(), 3);
    let l4 =
        json!({"method": "subscribe", "subscription": {"type": "l4Book", "coin": "xyz:PLATINUM"}});
    program.send(send(l4.clone())).await.unwrap();
    program.send(send(json!({"method": "ping"}))).await.unwrap();
    // its first message comes right after its answer, nothing between (while the replay starts
    // again and has no books, both come with the next keyframe; the pong may come first then)
    let snapshot = loop {
        let m = next_json(&mut program).await;
        if m["channel"] == "subscriptionResponse" && m["data"] == l4 {
            break next_json(&mut program).await;
        }
    };
    assert!(snapshot["data"].get("Snapshot").is_some(), "{snapshot}");
    let mut channels = std::collections::BTreeSet::new();
    let (mut updates, mut height) = (
        false,
        snapshot["data"]["Snapshot"]["height"].as_u64().unwrap(),
    );
    for _ in 0..40 {
        let m = next_json(&mut program).await;
        channels.insert(m["channel"].as_str().unwrap().to_owned());
        // the first message, then updates of later blocks only: none lost, none twice
        if let Some(snapshot) = m["data"].get("Snapshot") {
            height = snapshot["height"].as_u64().unwrap();
        } else if let Some(u) = m["data"].get("Updates") {
            assert!(u["height"].as_u64().unwrap() > height, "{u}");
            height = u["height"].as_u64().unwrap();
            updates = true;
        }
        if updates && channels.contains("l2Book") {
            break;
        }
    }
    assert!(updates && channels.contains("l2Book"), "{channels:?}");

    program
        .send(send(
            json!({"method": "subscribe", "subscription": {"type": "l2Book", "coin": "BTC"}}),
        ))
        .await
        .unwrap();
    program
        .send(send(
            json!({"method": "post", "id": 1, "request": {"type": "action"}}),
        ))
        .await
        .unwrap();
    program
        .send(WsMessage::Text("not json".into()))
        .await
        .unwrap();
    let mut errors = Vec::new();
    while errors.len() < 3 {
        let m = next_json(&mut program).await;
        if m["channel"] == "error" {
            errors.push(m["data"].as_str().unwrap().to_owned());
        }
    }
    assert!(
        errors[0].contains("BTC isn't served by this proxy; it serves W, xyz:PLATINUM"),
        "{errors:?}"
    );
    assert!(
        errors[1].contains("trading doesn't go through"),
        "{errors:?}"
    );
    assert!(
        errors[2].starts_with("Invalid message: not json"),
        "{errors:?}"
    );
}

/// What the proxy passes on: an unserved subscription goes to Hyperliquid's WebSocket over the
/// program's own connection, `POST /info` to its HTTP API; trading over HTTP is refused.
#[tokio::test(flavor = "multi_thread")]
async fn what_the_proxy_passes_on() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // a stand-in for Hyperliquid: its WebSocket answers each message, its HTTP API says hello
    let hl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hl_port = hl.local_addr().unwrap().port();
    let (gone, mut upstream_gone) = tokio::sync::mpsc::unbounded_channel::<()>();
    tokio::spawn(async move {
        loop {
            let Ok((mut tcp, _)) = hl.accept().await else {
                return;
            };
            let gone = gone.clone();
            tokio::spawn(async move {
                let mut head = [0u8; 4];
                let _ = tcp.peek(&mut head).await;
                if &head == b"POST" {
                    let mut buf = vec![0; 4096];
                    let _ = tcp.read(&mut buf).await;
                    let body = r#"{"hello":"info"}"#;
                    let answer = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    let _ = tcp.write_all(answer.as_bytes()).await;
                    return;
                }
                let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
                while let Some(Ok(WsMessage::Text(text))) = ws.next().await {
                    let answer = json!({"channel": "fromHyperliquid", "data": serde_json::from_str::<Value>(&text).unwrap()});
                    // a big answer goes through whole (more than yawc reads by default)
                    let big = json!({"channel": "big", "data": "x".repeat(3 << 20)});
                    ws.send(WsMessage::Text(answer.to_string().into()))
                        .await
                        .unwrap();
                    ws.send(WsMessage::Text(big.to_string().into()))
                        .await
                        .unwrap();
                }
                let _ = gone.send(()); // the proxy's connection for this program ended
            });
        }
    });
    let file = vectors().join("archive/l4.dharc.zst");
    let options = SourceOptions {
        speed: 0.0,
        ..SourceOptions::default()
    };
    let source = Arc::new(
        open_source(&format!("replay:{}", file.display()), options)
            .await
            .unwrap(),
    );
    let mut proxy = Proxy::new(source).unwrap();
    proxy.hyperliquid_ws = format!("ws://127.0.0.1:{hl_port}/ws");
    proxy.hyperliquid_info = format!("http://127.0.0.1:{hl_port}/info");
    let proxy = Arc::new(proxy);
    let runner = proxy.clone();
    tokio::spawn(async move { runner.run(Duration::from_secs(10), true, |_| Ok(())).await });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let served = proxy.clone();
    tokio::spawn(serve(proxy, listener, None));

    let (mut program, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/ws"))
        .await
        .unwrap();
    let mids = json!({"method": "subscribe", "subscription": {"type": "allMids"}});
    program
        .send(WsMessage::Text(mids.to_string().into()))
        .await
        .unwrap();
    assert_eq!(
        next_json(&mut program).await,
        json!({"channel": "fromHyperliquid", "data": mids})
    );
    let big = next_json(&mut program).await;
    assert_eq!(big["data"].as_str().unwrap().len(), 3 << 20);

    let http = |request: String| async move {
        let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        tcp.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        tcp.read_to_string(&mut answer).await.unwrap();
        answer
    };
    let body = r#"{"type":"meta"}"#;
    let info = http(format!("POST /info HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())).await;
    assert!(
        info.starts_with("HTTP/1.1 200") && info.ends_with(r#"{"hello":"info"}"#),
        "{info}"
    );
    // the book of a market it serves: its own answer, with Hyperliquid's 20 levels at most;
    // Hyperliquid's while the looping replay starts again (its books aren't those of a block)
    let coin = served.markets()[0].clone();
    let body = json!({"type": "l2Book", "coin": coin}).to_string();
    let mut own = String::new();
    for _ in 0..50 {
        own = http(format!("POST /info HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())).await;
        if !own.ends_with(r#"{"hello":"info"}"#) {
            break;
        }
    }
    assert!(own.starts_with("HTTP/1.1 200"), "{own}");
    let own: Value = serde_json::from_str(own.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(own["coin"], coin.as_str());
    assert!(own["levels"]
        .as_array()
        .unwrap()
        .iter()
        .all(|side| side.as_array().unwrap().len() <= 20));
    // a market it doesn't serve, an option out of range: Hyperliquid answers
    for body in [
        r#"{"type":"l2Book","coin":"NOPE"}"#,
        &format!(r#"{{"type":"l2Book","coin":"{coin}","nSigFigs":7}}"#),
    ] {
        let info = http(format!("POST /info HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())).await;
        assert!(info.ends_with(r#"{"hello":"info"}"#), "{info}");
    }
    let trade = http(
        "POST /exchange HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .into(),
    )
    .await;
    assert!(trade.starts_with("HTTP/1.1 403"), "{trade}");
    let elsewhere =
        http("GET /elsewhere HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()).await;
    assert!(elsewhere.starts_with("HTTP/1.1 404"), "{elsewhere}");
    program.close(None).await.unwrap();
    // its connection to Hyperliquid ends with it
    timeout(Duration::from_secs(5), upstream_gone.recv())
        .await
        .unwrap();
}

/// `/info` requests passed on to Hyperliquid: four at a time, a fifth turned away at once (503),
/// the places free again once the answers have come, as in the Python proxy.
#[tokio::test(flavor = "multi_thread")]
async fn info_requests_beyond_four_are_turned_away() {
    use datahose_hyperliquid_cli::proxy::FORWARDING_AT_ONCE;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let hl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hl_port = hl.local_addr().unwrap().port();
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let (arrived, mut arrivals) = tokio::sync::mpsc::unbounded_channel::<()>();
    let held = release.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut tcp, _)) = hl.accept().await else {
                return;
            };
            let (held, arrived) = (held.clone(), arrived.clone());
            tokio::spawn(async move {
                let mut buf = vec![0; 4096];
                let _ = tcp.read(&mut buf).await;
                let _ = arrived.send(());
                let _ = held.acquire().await.unwrap(); // Hyperliquid answers only when told to
                let body = "{}";
                let answer = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = tcp.write_all(answer.as_bytes()).await;
            });
        }
    });
    let file = vectors().join("archive/l4.dharc.zst");
    let options = SourceOptions {
        speed: 0.0,
        ..SourceOptions::default()
    };
    let source = Arc::new(
        open_source(&format!("replay:{}", file.display()), options)
            .await
            .unwrap(),
    );
    let mut proxy = Proxy::new(source).unwrap();
    proxy.hyperliquid_info = format!("http://127.0.0.1:{hl_port}/info");
    let proxy = Arc::new(proxy);
    let runner = proxy.clone(); // its reading loop answers what it can and passes the rest on
    tokio::spawn(async move { runner.run(Duration::from_secs(10), true, |_| Ok(())).await });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(serve(proxy, listener, None));
    let ask = move || async move {
        let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let body = r#"{"type":"meta"}"#; // not answered from the books: passed on
        let request = format!("POST /info HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        tcp.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        tcp.read_to_string(&mut answer).await.unwrap();
        answer
    };
    let waiting: Vec<_> = (0..FORWARDING_AT_ONCE)
        .map(|_| tokio::spawn(ask()))
        .collect();
    for _ in 0..FORWARDING_AT_ONCE {
        // all four are with Hyperliquid
        timeout(Duration::from_secs(10), arrivals.recv())
            .await
            .unwrap()
            .unwrap();
    }
    let turned_away = tokio::time::timeout(Duration::from_secs(5), ask())
        .await
        .unwrap();
    assert!(turned_away.starts_with("HTTP/1.1 503"), "{turned_away}");
    release.add_permits(FORWARDING_AT_ONCE);
    for w in waiting {
        assert!(w.await.unwrap().starts_with("HTTP/1.1 200"));
    }
    let again = tokio::spawn(ask());
    timeout(Duration::from_secs(10), arrivals.recv())
        .await
        .unwrap()
        .unwrap();
    release.add_permits(1);
    assert!(again.await.unwrap().starts_with("HTTP/1.1 200")); // the places are free again
}

/// The L2 books kept from the L4 stream are the L4 books' levels after every block of the
/// stream vector, across its canonical reset.
#[test]
fn level_books_follow_the_l4_books() {
    follow_l4_books("l4/stream.json");
}

/// Also when an order leaves its level through a new order of its oid at another price, with
/// no book diff at the old one.
#[test]
fn level_books_follow_an_order_replaced_elsewhere() {
    let moved = follow_l4_books("l4/moved.json");
    let want = vector("l4/moved.json")["moved"].clone();
    assert_eq!(serde_json::to_value(&moved).unwrap(), json!([want]));
}

/// Plays a vector of `keyframe` and `frames` (the first buffered before the keyframe) through the
/// L4 state and the kept L2 books; each block's `moved`.
fn follow_l4_books(path: &str) -> Vec<Vec<(String, u8, String)>> {
    use datahose_hyperliquid::Side;
    use datahose_hyperliquid_cli::proxy::levels::LevelBooks;
    let stream = vector(path);
    let frames: Vec<Vec<u8>> = stream["frames"]
        .as_array()
        .unwrap()
        .iter()
        .map(b64)
        .collect();
    let document = b64(&stream["keyframe"]);
    let head = envelope(Message::Binary(&document)).head().unwrap().clone();
    let mut state = L4StreamState::default();
    state.connected(false);
    state.feed(Message::Binary(&frames[0]), 0.0).unwrap();
    let reference = json!({"type": "snapshot_ref", "stream": "l4", "block": head["block"], "time": head["time"], "sent": 1, "url": "x"});
    let Some(Feed::SnapshotRef(r)) = state
        .feed(Message::Text(&reference.to_string()), 0.0)
        .unwrap()
    else {
        panic!("a fetch");
    };
    state.keyframe(&r, Some(&document), 0.0).unwrap();
    let mut levels = LevelBooks::default();
    levels.load(&state.books());
    let mut moved = Vec::new();
    for frame in &frames[1..] {
        let Some(Feed::Block(b)) = state.feed(Message::Binary(frame), 0.0).unwrap() else {
            panic!("a block");
        };
        let books = state.books();
        levels.update(&diffs_of(&b), &b.moved, &books);
        moved.push(
            b.moved
                .iter()
                .map(|(coin, side, px)| (coin.clone(), *side as u8, px.to_string()))
                .collect(),
        );
        for (coin, book) in &books {
            for side in [Side::Bid, Side::Ask] {
                let kept = levels
                    .books
                    .get(coin)
                    .map(|l| l.top(side, 0))
                    .unwrap_or_default();
                assert_eq!(kept, book.top(side, 0), "{coin} block {}", b.block);
            }
        }
    }
    moved
}

/// A market named twice and not in the stream is reported once.
#[test]
fn a_missing_market_named_twice() {
    let file = vectors().join("archive/l4.dharc.zst");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
        .args(["proxy", "--source", &format!("replay:{}", file.display())])
        .args(["--speed", "0", "--port", "0", "-q", "--coins", "NOPE,NOPE"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("not in the stream: NOPE ("), "{err}");
}

#[test]
fn the_url_help_names_only_the_proxys_streams() {
    use clap::CommandFactory;
    let mut cli = datahose_hyperliquid_cli::commands::Cli::command();
    let help = cli
        .find_subcommand_mut("proxy")
        .unwrap()
        .render_help()
        .to_string();
    assert!(help.contains("wss://l4.datahose.org for l4)"), "{help}");
    assert!(!help.contains("posmap)"), "{help}");
}
