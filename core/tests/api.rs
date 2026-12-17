//! The Rust interface of spec/api.md section 10: typed values, single reads and read guards.

use base64::{engine::general_purpose::STANDARD, Engine};
use datahose_hyperliquid_core::{
    envelope, l2, Address, Decimal, Event, Feed, L4StreamState, Level, Message, NodeTime,
    PMStreamState, Side, Trade,
};
use serde_json::{json, Value};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

fn vector(path: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../spec/vectors")
        .join(path);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn bytes(v: &Value) -> Vec<u8> {
    STANDARD.decode(v.as_str().unwrap()).unwrap()
}

fn decimal(text: &str) -> Decimal {
    text.parse().unwrap()
}

fn hash(value: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

#[test]
fn decimals_keep_their_text_and_compare_by_value() {
    for text in [
        "0",
        "100000.0",
        "0.0044",
        "1.",
        ".5",
        "007",
        "123456789012345678901234567890.5",
    ] {
        assert_eq!(decimal(text).to_string(), text);
    }
    assert_eq!(decimal("1.5"), decimal("1.50"));
    assert_eq!(hash(&decimal("1.5")), hash(&decimal("1.50")));
    assert_eq!(decimal(".5"), decimal("0.5"));
    assert_eq!(decimal("007"), decimal("7"));
    assert_eq!(hash(&decimal("007")), hash(&decimal("7")));
    assert_eq!(decimal("0"), decimal("0.000"));
    assert_eq!(decimal("100"), decimal("0100"));
    assert_eq!(hash(&decimal("100")), hash(&decimal("0100")));
    assert_eq!(hash(&decimal("0")), hash(&decimal("00.0")));
    assert!(decimal("2") > decimal("1.99"));
    assert!(decimal("123456789012345678901234567890.5") > decimal("1152921504606846975"));
    assert_eq!(decimal("0.1").to_f64(), 0.1);
    assert_eq!(decimal("100000.0").to_f64(), 100000.0);
    assert_eq!(
        decimal("123456789012345678901234567890.5").to_f64(),
        1.2345678901234568e29
    );
    for bad in ["", ".", "1.2.3", "-1", "1e5", " 1"] {
        assert!(bad.parse::<Decimal>().is_err(), "{bad:?}");
    }
}

#[test]
fn node_times_read_their_text() {
    let time = NodeTime::parse("2026-11-13T18:00:51.475405351").unwrap();
    assert_eq!(time.nanos(), 1_794_592_851_475_405_351);
    assert_eq!(time.to_string(), "2026-11-13T18:00:51.475405351");
    assert_eq!(
        NodeTime::parse("2026-11-13T18:00:51.1").unwrap().nanos(),
        1_794_592_851_100_000_000
    );
    assert!(NodeTime::parse("2028-02-29T00:00:00").is_some());
    for bad in [
        "2026-02-29T00:00:00",
        "2026-04-31T00:00:00",
        "2500-01-01T00:00:00",
        "",
        "t",
        "2026-13-13T18:00:51",
        "2026-11-13 18:00:51",
        "2026-11-13T18:00:51.1234567890",
    ] {
        assert!(NodeTime::parse(bad).is_none(), "{bad:?}");
    }
}

#[test]
fn trades_typed_or_raw() {
    let plain = json!({"side": "B", "px": "100010.0", "sz": "0.75", "time": 1794592807070_i64,
        "hash": format!("0x{}", "ab".repeat(32)), "tid": 900001,
        "users": ["0x1111111111111111111111111111111111111111", null]});
    // what doesn't serialize back exactly stays raw: upper-case hex, a liquidation
    let mut upper = plain.clone();
    upper["users"][0] = json!("0x1111111111111111111111111111111111111ABC");
    let mut liquidation = plain.clone();
    liquidation["liq"] = json!({"liquidatedUser": "0x2222222222222222222222222222222222222222",
        "markPx": "100000.5", "method": "market"});
    let entry = json!({"c": 0, "t": [plain, upper, liquidation]});
    let part = zstd::bulk::compress(entry.to_string().as_bytes(), 3).unwrap();
    let parsed = l2::load_part("BTC", &part).unwrap();
    let trades = &parsed.trades;
    assert!(matches!(&trades[0], Event::Fields(t) if t.side == Side::Bid));
    assert!(matches!(trades[1], Event::Raw(_)) && matches!(trades[2], Event::Raw(_)));
    assert_eq!(json!(trades), entry["t"]);
    let typed = trades[2].trade().unwrap();
    let liq = typed.liq.unwrap();
    assert_eq!(
        liq.user,
        Some(
            "0x2222222222222222222222222222222222222222"
                .parse()
                .unwrap()
        )
    );
    assert_eq!(liq.mark_px, Some(decimal("100000.5")));
    assert_eq!(typed.px, decimal("100010.0"));
    assert_eq!(
        trades[1].trade().unwrap().users[0],
        Some(
            "0x1111111111111111111111111111111111111abc"
                .parse()
                .unwrap()
        )
    );
    assert!(Event::<Trade>::Raw(json!({"side": "B"})).trade().is_none());
}

#[test]
fn l2_books_by_value() {
    let level = |px: &str, sz: &str, n| Level {
        px: decimal(px),
        sz: decimal(sz),
        n,
    };
    let book = l2::Book::new(
        vec![level("99.5", "1.0", 1), level("100", "2.0", 2)],
        vec![level("101", "3.0", 1)],
    );
    assert_eq!(book.best(Side::Bid), Some(level("100", "2.0", 2)));
    assert_eq!(
        book.level(Side::Bid, &decimal("99.50"))
            .unwrap()
            .px
            .to_string(),
        "99.5"
    );
    let read = book.read();
    assert!(read.synced());
    let bids: Vec<_> = read.levels(Side::Bid).map(|l| l.px.to_string()).collect();
    assert_eq!(bids, ["100", "99.5"]);
    drop(read);
    // an update keeps its own spelling of the price, and its checksum
    book.apply(Side::Bid, vec![level("100.0", "2.5", 3)])
        .unwrap();
    assert_eq!(book.best(Side::Bid).unwrap().px.to_string(), "100.0");
    assert_eq!(
        book.checksum(),
        l2::book_checksum(
            &[level("99.5", "1.0", 1), level("100.0", "2.5", 3)],
            &[level("101", "3.0", 1)]
        )
    );
    book.apply(Side::Bid, vec![level("100", "0", 0)]).unwrap();
    assert_eq!(book.top(Side::Bid, 0), [level("99.5", "1.0", 1)]);
    assert_eq!(
        book.checksum(),
        l2::book_checksum(&[level("99.5", "1.0", 1)], &[level("101", "3.0", 1)])
    );
}

/// The L4 stream vector, joined at its keyframe and played to the end.
fn l4_state() -> L4StreamState {
    let v = vector("l4/stream.json");
    let document = bytes(&v["keyframe"]);
    let block = envelope(Message::Binary(&document)).head().unwrap()["block"]
        .as_u64()
        .unwrap();
    let reference = json!({"type": "snapshot_ref", "stream": "l4", "block": block,
        "time": "", "sent": 0, "url": "https://example.com"})
    .to_string();
    let frames: Vec<_> = v["frames"].as_array().unwrap().iter().map(bytes).collect();
    let mut state = L4StreamState::default();
    state.feed(Message::Binary(&frames[0]), 0.0).unwrap();
    let Some(Feed::SnapshotRef(r)) = state.feed(Message::Text(&reference), 0.0).unwrap() else {
        panic!("expected a fetch");
    };
    state.keyframe(&r, Some(&document), 0.0).unwrap();
    for frame in &frames[1..] {
        state.feed(Message::Binary(frame), 0.0).unwrap();
    }
    state
}

#[test]
fn l4_reads_and_guards_agree() {
    let state = l4_state();
    let book = state.book("W").unwrap();
    let read = book.read();
    assert!(read.synced());
    assert_eq!(read.block(), state.block());
    for side in Side::BOTH {
        let levels: Vec<Level> = read.levels(side).collect();
        let orders: Vec<_> = read.orders(side).collect();
        assert_eq!(
            levels.len(),
            orders
                .iter()
                .map(|o| &o.px)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        );
        for level in &levels {
            let queue: Vec<_> = read.queue(side, &level.px).collect();
            assert_eq!(queue.len() as u32, level.n);
            let total: bigdecimal::BigDecimal = queue.iter().map(|o| o.sz.to_bigdecimal()).sum();
            assert_eq!(total, level.sz.to_bigdecimal());
            assert!(queue.iter().all(|o| o.side == side && o.px == level.px));
        }
        for order in &orders {
            let details = read.details(order.oid).unwrap();
            assert_eq!(details.user, order.user);
            assert_eq!(details.order.timestamp, order.timestamp);
            assert_eq!(details.order.sz, order.sz);
        }
        drop(levels);
        assert!(!orders.is_empty());
    }
    let triggers: Vec<_> = read.triggers().collect();
    drop(read);
    assert_eq!(
        book.top(Side::Ask, 0),
        book.read().levels(Side::Ask).collect::<Vec<_>>()
    );
    let placed = book.trigger_snapshot();
    assert_eq!(triggers.len(), placed.len());
    for (trigger, (user, order)) in triggers.iter().zip(&placed) {
        assert_eq!((trigger.user, trigger.timestamp), (*user, order.timestamp));
    }
    // a resting order's details serialize as the l4Book object, user first
    let [bids, _] = book.snapshot();
    let first = serde_json::to_value(&bids[0]).unwrap();
    assert_eq!(first.as_object().unwrap().keys().next().unwrap(), "user");
    assert_eq!(first["oid"], json!(bids[0].order.oid));
}

#[test]
fn positions_are_plain_values() {
    let v = vector("posmap/stream.json");
    let document = bytes(&v["keyframe"]);
    let block = envelope(Message::Binary(&document)).head().unwrap()["block"]
        .as_u64()
        .unwrap();
    let reference = json!({"type": "snapshot_ref", "stream": "posmap", "block": block,
        "time": "", "sent": 0, "url": "https://example.com"})
    .to_string();
    let frames: Vec<_> = v["frames"].as_array().unwrap().iter().map(bytes).collect();
    let mut state = PMStreamState::default();
    state.feed(Message::Binary(&frames[0]), 0.0).unwrap();
    let Some(Feed::SnapshotRef(r)) = state.feed(Message::Text(&reference), 0.0).unwrap() else {
        panic!("expected a fetch");
    };
    state.keyframe(&r, Some(&document), 0.0).unwrap();
    let (name, market) = state.books().into_iter().next().unwrap();
    let read = market.read();
    let positions: Vec<_> = read.iter().collect();
    assert_eq!(positions.len(), market.len());
    let first = positions[0];
    assert_eq!(read.get(&first.account), Some(first));
    drop(read);
    assert_eq!(market.get(&first.account), Some(first));
    assert_eq!(state.account(&first.account)[&name], first);
    let unknown: Address = "0x0000000000000000000000000000000000000001"
        .parse()
        .unwrap();
    assert!(market.get(&unknown).is_none() || unknown == first.account);
    for p in &positions {
        assert_eq!(p.size_f64(), p.s8 as f64 / 1e8);
        if let Some(entry) = p.entry_px_f64() {
            let exact: f64 = p.entry_px().unwrap().to_string().parse().unwrap();
            assert!((entry - exact).abs() <= exact * 1e-12);
        }
    }
}

/// A reference may be signed in its query: logs show it without (as Python).
#[test]
fn a_reference_is_logged_without_its_query() {
    use datahose_hyperliquid_core::shown_reference;
    assert_eq!(
        shown_reference("https://s.example/kf.bin?sig=secret#x"),
        "https://s.example/kf.bin"
    );
    assert_eq!(
        shown_reference("https://s.example/kf.bin"),
        "https://s.example/kf.bin"
    );
}
