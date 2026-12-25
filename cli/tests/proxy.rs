//! The proxy: spec/vectors/proxy/messages.json, and a proxy between a replay and programs.

#[path = "../../sources/tests/common/mod.rs"]
mod common;

use common::{b64, vector, vectors};
use datahose_hyperliquid::{
    core::{envelope, l2, Feed, L4StreamState, Message},
    open_source, Level, SourceOptions,
};
use datahose_hyperliquid_cli::proxy::{
    datahose_stream,
    history::{TradeHistory, RECENT_TRADES},
    levels::diffs_of,
    render, serve, Proxy,
};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::tungstenite::Message as WsMessage;

fn book_of(case: &Value) -> l2::Book {
    let levels = |v: &Value| serde_json::from_value::<Vec<Level>>(v.clone()).unwrap();
    l2::Book::new(levels(&case["bids"]), levels(&case["asks"]))
}

/// What `l2Book` shows of `case`'s book: with `other` (an outcome market's other side) both, merged.
fn l2_levels(case: &Value, other: Option<&Value>) -> l2::Book {
    match other {
        Some(other) => render::merged(Some(&book_of(case)), Some(&book_of(other))),
        None => book_of(case),
    }
}

fn book_message(case: &Value, sub: &Value, other: Option<&Value>) -> Value {
    let Ok(render::Parsed::Serve(s)) = render::parse_subscription(sub, false) else {
        panic!("{sub}: not served");
    };
    let t = render::block_ms(case["time"].as_str().unwrap());
    if s.kind == "bbo" {
        render::bbo(&s.coin, Some(&book_of(case)), t)
    } else {
        render::l2_book(&s, Some(&l2_levels(case, other)), t)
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
            let levels = case["levels"]
                .as_u64()
                .map_or(render::INFO_LEVELS, |n| n as usize);
            let render::Parsed::Serve(s) = render::info_subscription(request, levels) else {
                panic!("{request}: not served");
            };
            let book = &case["book"];
            let l2 = l2_levels(book, case.get("other"));
            let t = render::block_ms(book["time"].as_str().unwrap());
            let got = render::l2_book(&s, Some(&l2), t);
            assert_eq!(got["data"], case["answer"], "{request}");
            continue;
        }
        let sub = &case["subscription"];
        let got = if let Some(book) = case.get("book") {
            book_message(book, sub, case.get("other"))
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

#[test]
fn the_recognized_vector() {
    for case in vector("proxy/recognized.json")["cases"].as_array().unwrap() {
        let result = if let Some(request) = case.get("info") {
            match render::info_subscription(request, render::INFO_LEVELS) {
                render::Parsed::Serve(_) => "served",
                _ => "passed on",
            }
        } else {
            let l4 = case["l4"].as_bool().unwrap();
            match render::parse_subscription(&case["subscription"], l4) {
                Ok(render::Parsed::Serve(_)) => "served",
                Ok(_) => "passed on",
                Err(_) => "error",
            }
        };
        assert_eq!(result, case["result"], "{case}");
    }
}

/// A block's trades by market as the stream has them (l2.md), from their JSON.
fn stream_trades(
    by_market: &Value,
) -> indexmap::IndexMap<String, Vec<datahose_hyperliquid::Event<datahose_hyperliquid::Trade>>> {
    by_market
        .as_object()
        .unwrap()
        .iter()
        .map(|(coin, trades)| {
            let entry = json!({"c": 0, "t": trades}).to_string();
            let part = zstd::bulk::compress(entry.as_bytes(), 3).unwrap();
            (coin.clone(), l2::load_part(coin, &part).unwrap().trades)
        })
        .collect()
}

#[test]
fn the_history_vector() {
    let v = vector("proxy/history.json");
    assert_eq!(v["recent_trades"].as_u64(), Some(RECENT_TRADES as u64));
    for case in v["cases"].as_array().unwrap() {
        let mut history = TradeHistory::new(case["cap"].as_u64().unwrap() as usize);
        if let Some(markets) = case.get("markets") {
            let markets: Vec<String> = serde_json::from_value(markets.clone()).unwrap();
            history.serve(&markets);
        }
        for step in case["steps"].as_array().unwrap() {
            if let Some(block) = step.get("block") {
                let snapshot = block["snapshot"].as_bool().unwrap();
                history.block(&stream_trades(&block["trades"]), snapshot);
            } else {
                let answer = history
                    .answer(step["ask"].as_str().unwrap())
                    .map_or(Value::Null, |a| serde_json::from_str(&a).unwrap());
                assert_eq!(answer, step["answer"], "{}: {step}", case["name"]);
            }
        }
    }
}

#[test]
fn the_repeat_vector() {
    for case in vector("proxy/repeat.json")["cases"].as_array().unwrap() {
        let due = render::repeat_due(
            case["last_ms"].as_i64(),
            case["time_ms"].as_i64().unwrap(),
            case["repeat_s"].as_f64(),
            case["stalled"].as_bool().unwrap(),
        );
        assert_eq!(Some(due), case["due"].as_bool(), "{case}");
    }
}

#[test]
fn the_stalled_vector() {
    let v = vector("proxy/stalled.json");
    assert_eq!(v["stall_s"].as_f64(), Some(render::STALL_S));
    for case in v["cases"].as_array().unwrap() {
        let mut stall = render::Stall::default();
        for b in case["blocks"].as_array().unwrap() {
            stall.block(
                render::block_ms(b[0].as_str().unwrap()),
                b[1].as_f64().unwrap(),
            );
        }
        let got = stall.at(case["clock"].as_f64().unwrap());
        assert_eq!(got, case["stalled"].as_bool().unwrap(), "{}", case["name"]);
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

/// With repeats on, an l2Book whose view hasn't changed goes out again with a later block's
/// time (without, a subscription gets a message only when its view changes).
#[tokio::test(flavor = "multi_thread")]
async fn an_unchanged_book_repeated() {
    let file = vectors().join("archive/l4.dharc.zst");
    // slow enough that a busy machine subscribes before the replay ends
    let options = SourceOptions {
        speed: 1.0,
        ..SourceOptions::default()
    };
    let source = Arc::new(
        open_source(&format!("replay:{}", file.display()), options)
            .await
            .unwrap(),
    );
    let mut proxy = Proxy::new(source).unwrap();
    proxy.repeat_s = Some(0.001);
    let proxy = Arc::new(proxy);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let runner = proxy.clone();
    let (started_tx, started) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = runner
            .run(Duration::from_secs(10), false, move |_| {
                let _ = started_tx.send(());
                Ok(())
            })
            .await;
    });
    timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap();
    tokio::spawn(serve(proxy.clone(), listener, None));
    let (mut program, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/ws"))
        .await
        .unwrap();
    let sub = json!({"method": "subscribe", "subscription": {"type": "l2Book", "coin": "W", "nLevels": 1}});
    program
        .send(WsMessage::Text(sub.to_string().into()))
        .await
        .unwrap();
    assert_eq!(
        next_json(&mut program).await["channel"],
        "subscriptionResponse"
    );
    let mut last = next_json(&mut program).await["data"].clone();
    for _ in 0..200 {
        let m = next_json(&mut program).await["data"].clone();
        if m["levels"] == last["levels"] {
            assert!(m["time"].as_i64() > last["time"].as_i64(), "{m}");
            return;
        }
        last = m;
    }
    panic!("no repeat");
}

/// `http_levels`: the depth of an HTTP `l2Book` answer without `nLevels`; the request's own
/// number still wins (the archive's W has 62 bids and 154 asks).
#[tokio::test(flavor = "multi_thread")]
async fn http_levels_set_the_depth() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    proxy.http_levels = Some(24);
    proxy.hyperliquid_info = "http://127.0.0.1:1/info".into(); // never Hyperliquid itself
    let proxy = Arc::new(proxy);
    let runner = proxy.clone();
    tokio::spawn(async move { runner.run(Duration::from_secs(10), true, |_| Ok(())).await });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(serve(proxy, listener, None));
    let depth = |body: String| async move {
        // the proxy's own answer; none while the looping replay starts again
        for _ in 0..50 {
            let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap();
            let request = format!("POST /info HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            tcp.write_all(request.as_bytes()).await.unwrap();
            let mut answer = String::new();
            tcp.read_to_string(&mut answer).await.unwrap();
            if let Ok(own) =
                serde_json::from_str::<Value>(answer.split("\r\n\r\n").nth(1).unwrap_or(""))
            {
                if let Some(levels) = own["levels"].as_array() {
                    return levels
                        .iter()
                        .map(|side| side.as_array().unwrap().len())
                        .collect::<Vec<_>>();
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no answer of its own");
    };
    assert_eq!(
        depth(json!({"type": "l2Book", "coin": "W"}).to_string()).await,
        [24, 24]
    );
    assert_eq!(
        depth(json!({"type": "l2Book", "coin": "W", "nLevels": 3}).to_string()).await,
        [3, 3]
    );
}

/// HTTP `recentTrades`: every trade since the snapshot, newest first, once it holds 10 (a replay
/// of BTC with 4 trades in one block and 7 in the next, played again and again: before the
/// second block the request goes to Hyperliquid).
#[tokio::test(flavor = "multi_thread")]
async fn recent_trades_over_http() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let scratch = common::Scratch::new("proxy-trades");
    let trade = |i: u64| {
        json!({"side": if i.is_multiple_of(2) { "B" } else { "A" }, "px": "100.0", "sz": "0.1",
               "time": 1_794_592_807_000_u64 + i, "hash": null, "tid": 900 + i,
               "users": ["0x1111111111111111111111111111111111111111", "0x2222222222222222222222222222222222222222"]})
    };
    let trades = |range: std::ops::Range<u64>| json!(range.map(trade).collect::<Vec<_>>());
    let mut a = common::Archive::new("l2", None, 3);
    a.connected(1.0)
        .binary(1.1, &common::l2(11, json!({})))
        .text(
            1.2,
            &common::reference("l2", 10, "https://snapshots.example/l2"),
        )
        .document(common::K_DOCUMENT, 1.3, 10, &common::snapshot(10))
        // the book stays as the snapshot has it (checksum 49022), only trades
        .binary(
            1.4,
            &common::l2(12, json!({"BTC": {"c": 49022, "t": trades(0..4)}})),
        )
        .binary(
            1.5,
            &common::l2(13, json!({"BTC": {"c": 49022, "t": trades(4..11)}})),
        );
    let file = a.write(&scratch.join("l2-2026-11-13T18.dharc.zst"));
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
    proxy.hyperliquid_info = "http://127.0.0.1:1/info".into(); // never Hyperliquid itself
    let proxy = Arc::new(proxy);
    let runner = proxy.clone();
    tokio::spawn(async move { runner.run(Duration::from_secs(10), true, |_| Ok(())).await });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(serve(proxy.clone(), listener, None));
    let body = json!({"type": "recentTrades", "coin": "BTC"}).to_string();
    let (mut own, mut passed) = (None, false);
    for _ in 0..200 {
        let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let request = format!("POST /info HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        tcp.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        tcp.read_to_string(&mut answer).await.unwrap();
        if answer.starts_with("HTTP/1.1 200") {
            own = serde_json::from_str::<Value>(answer.split("\r\n\r\n").nth(1).unwrap()).ok();
        } else {
            passed = true; // to Hyperliquid (nobody there): too few yet, or between plays
        }
        if own.is_some() && passed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let own = own.expect("no answer of its own");
    let tids: Vec<u64> = own
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["tid"].as_u64().unwrap())
        .collect();
    assert_eq!(tids, (900..911).rev().collect::<Vec<_>>());
    assert_eq!(own[0], {
        let mut t = trade(10);
        t.as_object_mut()
            .unwrap()
            .shift_insert(0, "coin".into(), "BTC".into());
        t
    });
    assert!(passed, "never passed on");
    let report = proxy.report();
    assert!(report.contains("HTTP recentTrades here "), "{report}");
}

/// A recording of an outcome market, #14920 and #14921: a snapshot at block 10, then block 12, 2 s
/// later, changes #14921 only (a bid at 0.42, an ask at 0.58 on #14920). `both` false: #14920 has
/// no orders, so the snapshot has #14921 only.
fn outcome_archive(scratch: &common::Scratch, both: bool) -> std::path::PathBuf {
    outcome_archive_of(scratch, both, None, false, "l2-2026-11-13T18.dharc.zst")
}

/// [`outcome_archive`], recorded for `coins` (none: every market), with a BTC book in the
/// snapshot too if `btc`, as file `name`.
fn outcome_archive_of(
    scratch: &common::Scratch,
    both: bool,
    coins: Option<&[&str]>,
    btc: bool,
    name: &str,
) -> std::path::PathBuf {
    let lv = |px: &str, sz: &str, n: u32| Level {
        px: px.parse().unwrap(),
        sz: sz.parse().unwrap(),
        n,
    };
    let (yes, no) = (
        (vec![lv("0.4", "10.0", 1)], vec![lv("0.6", "5.0", 1)]),
        (vec![lv("0.45", "3.0", 2)], vec![lv("0.6", "2.0", 1)]),
    );
    let entry = |(b, a): &(Vec<Level>, Vec<Level>)| {
        json!({"b": b, "a": a, "c": l2::book_checksum(b, a)}).to_string()
    };
    let mut parts = vec![("#14920", entry(&yes)), ("#14921", entry(&no))];
    if !both {
        parts.remove(0);
    }
    if btc {
        parts.push(("BTC", entry(&yes)));
    }
    let parts: Vec<_> = parts
        .into_iter()
        .map(|(c, e)| (c, zstd::bulk::compress(e.as_bytes(), 3).unwrap()))
        .collect();
    let (mut idx, mut at) = (Vec::new(), 0);
    for (c, p) in &parts {
        idx.push(json!([c, at, at + p.len()]));
        at += p.len();
    }
    let mut doc =
        json!({"type": "l2_snapshot", "block": 10, "time": "2026-11-13T18:00:10.1", "v": 2,
                         "enc": "zstd", "idx": idx})
        .to_string()
        .into_bytes();
    doc.push(b'\n');
    for (_, p) in &parts {
        doc.extend_from_slice(p);
    }
    let bids_after = vec![lv("0.45", "3.0", 2), lv("0.42", "1.0", 1)];
    let after = l2::book_checksum(&bids_after, &no.1);
    let mut a = common::Archive::new("l2", coins, 3);
    a.connected(1.0)
        .binary(1.1, &common::l2(11, json!({})))
        .text(
            1.2,
            &common::reference("l2", 10, "https://snapshots.example/l2"),
        )
        .document(common::K_DOCUMENT, 1.3, 10, &doc)
        .binary(
            3.3,
            &common::l2(
                12,
                json!({"#14921": {"b": [["0.42", "1.0", 1]], "a": [], "c": after}}),
            ),
        );
    a.write(&scratch.join(name))
}

/// The markets a proxy of `file` serves once its books are loaded (`coins`: the replay's filter).
async fn served(file: &std::path::Path, coins: Option<&[&str]>) -> Vec<String> {
    served_as(file, coins, true).await
}

/// The markets a proxy of `file` serves once its books are loaded (`coins`: the replay's filter;
/// `outcome_markets`: whether it serves outcome markets).
async fn served_as(
    file: &std::path::Path,
    coins: Option<&[&str]>,
    outcome_markets: bool,
) -> Vec<String> {
    let options = SourceOptions {
        coins: coins.map(|c| c.iter().map(|&c| c.to_owned()).collect()),
        speed: 0.0,
        ..SourceOptions::default()
    };
    let source = Arc::new(
        open_source(&format!("replay:{}", file.display()), options)
            .await
            .unwrap(),
    );
    let proxy = Arc::new(Proxy::with_outcome_markets(source, outcome_markets).unwrap());
    let (started_tx, started) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = proxy
            .run(Duration::from_secs(10), false, move |p| {
                let _ = started_tx.send(p.markets());
                Ok(())
            })
            .await;
    });
    timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap()
}

/// Every market, #14921 only in the first snapshot: #14920 is served too (its l2Book is #14921's,
/// mirrored); named, either side in the snapshot will do.
#[tokio::test(flavor = "multi_thread")]
async fn an_outcome_side_without_orders_is_served() {
    let scratch = common::Scratch::new("proxy-outcome-one");
    let file = outcome_archive(&scratch, false);
    assert_eq!(served(&file, None).await, ["#14920", "#14921"]);
    assert_eq!(
        served(&file, Some(&["#14920", "#14921"])).await,
        ["#14920", "#14921"]
    );
}

/// Markets the program names (live, or a replay's filter) need both sides of an outcome market;
/// a recording without a filter shows the markets it holds.
#[tokio::test]
async fn named_markets_need_both_sides_of_an_outcome_market() {
    let scratch = common::Scratch::new("proxy-outcome-named");
    let file = outcome_archive(&scratch, true);
    let path = format!("replay:{}", file.display());
    let open = |coins: Option<Vec<String>>| {
        let options = SourceOptions {
            coins,
            ..SourceOptions::default()
        };
        open_source(&path, options)
    };
    let one = vec!["BTC".to_owned(), "#14920".into(), "#6".into()];
    let source = Arc::new(open(Some(one)).await.unwrap());
    let Err(e) = Proxy::with_outcome_markets(source, true) else {
        panic!("one side named, accepted");
    };
    assert!(e.contains("add #14921, #7 to the stream's coins"), "{e}");
    let both = vec!["#14921".to_owned(), "#14920".into()];
    let source = Arc::new(open(Some(both)).await.unwrap());
    assert!(Proxy::with_outcome_markets(source, true).is_ok());
    assert!(Proxy::new(Arc::new(open(None).await.unwrap())).is_ok());
}

/// A cache process, another address or a recording doesn't say it holds both sides of an outcome
/// market: named, the proxy doesn't start, and says so before asking for the other side.
#[test]
fn outcome_markets_from_datahose_live_only() {
    for a in [
        None,
        Some("wss://l2.datahose.org"),
        Some("wss://l4.datahose.org:443/x"),
    ] {
        assert!(datahose_stream(a), "{a:?}");
    }
    for a in [
        "ws://127.0.0.1:8766",
        "wss://cache.example",
        "ws://l2.datahose.org",
        "wss://l2.datahose.org.example",
    ] {
        assert!(!datahose_stream(Some(a)), "{a}");
    }
}

/// Named on a recording: refused before the other side is asked for; without a filter, a
/// recording's outcome markets are left out, and one with no orders (in its header, not in the
/// snapshot) doesn't stop the rest; nothing else: no start.
#[tokio::test(flavor = "multi_thread")]
async fn a_recording_serves_no_outcome_market() {
    let scratch = common::Scratch::new("proxy-outcome-recorded");
    let all = outcome_archive_of(&scratch, true, None, true, "l2-2026-11-13T18.dharc.zst");
    let options = SourceOptions {
        coins: Some(vec!["BTC".into(), "#14920".into()]),
        ..SourceOptions::default()
    };
    let source = open_source(&format!("replay:{}", all.display()), options)
        .await
        .unwrap();
    let Err(e) = Proxy::new(Arc::new(source)) else {
        panic!("an outcome market from a recording, accepted");
    };
    let refusal = "an outcome market's l2Book shows both its sides, so the proxy serves outcome \
                   markets from Datahose's live stream only";
    assert!(e.starts_with(&format!("#14920: {refusal}")), "{e}");
    assert_eq!(served_as(&all, None, false).await, ["BTC"]);
    let some = outcome_archive_of(
        &scratch,
        true,
        Some(&["BTC", "#14921", "#14930"]),
        true,
        "l2-2026-11-13T17.dharc.zst",
    );
    assert_eq!(served_as(&some, None, false).await, ["BTC"]);
    let only = outcome_archive_of(&scratch, true, None, false, "l2-2026-11-13T16.dharc.zst");
    let options = SourceOptions {
        speed: 0.0,
        ..SourceOptions::default()
    };
    let source = open_source(&format!("replay:{}", only.display()), options)
        .await
        .unwrap();
    let proxy = Arc::new(Proxy::new(Arc::new(source)).unwrap());
    let ran = proxy.run(Duration::from_secs(10), false, |_| Ok(())).await;
    let Err(e) = ran else {
        panic!("nothing to serve, started");
    };
    assert!(e.starts_with(&format!("#14920, #14921: {refusal}")), "{e}");
}

/// Both sides of an outcome market, #14920 and #14921, in a replay: #14920's l2Book shows
/// #14921's levels mirrored, its bbo only its own; a block that changes #14921 only sends
/// #14920's l2Book, not its bbo.
#[tokio::test(flavor = "multi_thread")]
async fn an_outcome_markets_l2book_shows_both_sides() {
    let scratch = common::Scratch::new("proxy-outcome");
    let file = outcome_archive(&scratch, true);
    let options = SourceOptions {
        speed: 1.0,
        ..SourceOptions::default()
    };
    let source = Arc::new(
        open_source(&format!("replay:{}", file.display()), options)
            .await
            .unwrap(),
    );
    let proxy = Arc::new(Proxy::with_outcome_markets(source, true).unwrap());
    let (started_tx, started) = tokio::sync::oneshot::channel();
    let runner = proxy.clone();
    tokio::spawn(async move {
        let _ = runner
            .run(Duration::from_secs(10), false, move |p| {
                let _ = started_tx.send(p.markets());
                Ok(())
            })
            .await;
    });
    let markets = timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(markets, ["#14920", "#14921"]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(serve(proxy.clone(), listener, None));
    let (mut program, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/ws"))
        .await
        .unwrap();
    let send = |m: Value| WsMessage::Text(m.to_string().into());
    let level = |px: &str, sz: &str, n: u32| json!({"px": px, "sz": sz, "n": n});
    for kind in ["l2Book", "bbo"] {
        let sub = json!({"method": "subscribe", "subscription": {"type": kind, "coin": "#14920"}});
        program.send(send(sub)).await.unwrap();
        assert_eq!(
            next_json(&mut program).await["channel"],
            "subscriptionResponse"
        );
        let first = next_json(&mut program).await;
        if kind == "l2Book" {
            // #14921's ask at 0.6 is a bid at 0.4, its bid at 0.45 an ask at 0.55
            assert_eq!(
                first["data"]["levels"],
                json!([
                    [level("0.4", "12.0", 2)],
                    [level("0.55", "3.0", 2), level("0.6", "5.0", 1)]
                ])
            );
        } else {
            assert_eq!(
                first["data"]["bbo"],
                json!([level("0.4", "10.0", 1), level("0.6", "5.0", 1)])
            );
        }
    }
    // block 12, 2 s later, changes #14921: #14920's l2Book, not its bbo
    let got = next_json(&mut program).await;
    assert_eq!(got["channel"], "l2Book");
    assert_eq!(
        got["data"]["levels"][1],
        json!([
            level("0.55", "3.0", 2),
            level("0.58", "1.0", 1),
            level("0.6", "5.0", 1)
        ])
    );
    assert!(timeout(Duration::from_millis(300), program.next())
        .await
        .is_err());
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
    // a book it serves, but not as asked: Hyperliquid's too
    let coin = served.markets()[0].clone();
    let strange = json!({"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin, "nlevels": 5}});
    program
        .send(WsMessage::Text(strange.to_string().into()))
        .await
        .unwrap();
    assert_eq!(
        next_json(&mut program).await,
        json!({"channel": "fromHyperliquid", "data": strange})
    );
    next_json(&mut program).await; // the big one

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
    // a market it doesn't serve, an option out of range, a field it doesn't know: Hyperliquid answers
    for body in [
        r#"{"type":"l2Book","coin":"NOPE"}"#,
        &format!(r#"{{"type":"l2Book","coin":"{coin}","nSigFigs":7}}"#),
        &format!(r#"{{"type":"l2Book","coin":"{coin}","nlevels":7}}"#),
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
    let report = served.report();
    assert!(
        report.contains(r#"l2Book: unknown field "nlevels" 1"#)
            && report.contains("NOPE isn't served by this proxy 1")
            && report.contains(r#"unknown field "nlevels" 1"#),
        "{report}"
    );
    assert_eq!(served.report(), "", "counted again from now");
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

/// One side of an outcome market named on a recording: refused as such, not with "add the other
/// side" (a recording doesn't say it holds both).
#[test]
fn an_outcome_market_named_by_one_side() {
    let file = vectors().join("archive/l4.dharc.zst");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_datahose"))
        .args(["proxy", "--source", &format!("replay:{}", file.display())])
        .args(["--speed", "0", "--port", "0", "-q", "--coins", "#14920"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(
        err.contains(
            "#14920: an outcome market's l2Book shows both its sides, so the proxy serves outcome \
             markets from Datahose's live stream only"
        ),
        "{err}"
    );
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
