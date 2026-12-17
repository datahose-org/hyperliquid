use base64::{engine::general_purpose::STANDARD, Engine};
use datahose_hyperliquid_core::{
    backend, envelope, l2, l4, posmap, Envelope, Error, Feed, L4StreamState, Level, Message,
    PMStreamState, Side, SnapshotRef, StateOptions, StreamName, StreamState,
};
use serde_json::{json, Value};

fn vector(path: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../spec/vectors")
        .join(path);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn bytes(v: &Value) -> Vec<u8> {
    STANDARD.decode(v.as_str().unwrap()).unwrap()
}
fn list(v: &Value) -> &[Value] {
    v.as_array().unwrap()
}

#[test]
fn checksums() {
    let l2 = vector("l2/checksum.json");
    for row in list(&l2["levels"]) {
        let side = if row[0] == "b" { 0 } else { 1 };
        assert_eq!(
            json!(l2::level_hash(
                side,
                row[1].as_str().unwrap(),
                row[2].as_str().unwrap(),
                row[3].as_i64().unwrap()
            )),
            row[4]
        );
    }
    for book in list(&l2["books"]) {
        let bids: Vec<Level> = serde_json::from_value(book["b"].clone()).unwrap();
        let asks: Vec<Level> = serde_json::from_value(book["a"].clone()).unwrap();
        assert_eq!(json!(l2::book_checksum(&bids, &asks)), book["c"]);
    }
    let pm = vector("posmap/checksum.json");
    for item in list(&pm["items"]) {
        let address =
            hex::decode(item["address"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        assert_eq!(
            json!(posmap::position_hash(
                &address.try_into().unwrap(),
                item["s8"].as_i64().unwrap(),
                item["e"].as_u64().unwrap()
            )),
            item["h32"]
        );
    }
}

#[test]
fn l4_streams() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for name in ["diffs.zdict", "statuses.zdict"] {
        let spec = std::fs::read(root.join("../spec/l4dict").join(name)).unwrap();
        assert_eq!(std::fs::read(root.join("dict").join(name)).unwrap(), spec);
    }
    for path in ["l4/stream.json", "l4/exact.json"] {
        let v = vector(path);
        let (mut decoder, _) = l4::Decoder::from_keyframe(&bytes(&v["keyframe"])).unwrap();
        for (frame, block) in list(&v["frames"]).iter().zip(list(&v["blocks"])) {
            let decoded = decoder
                .decode_message(&bytes(frame))
                .unwrap_or_else(|e| panic!("{path}, block {}: {e}", block["block"]));
            assert_eq!(json!(decoded.block), block["block"]);
            assert_eq!(json!(decoded.time), block["time"]);
            assert_eq!(json!(decoded.diffs), block["diffs"], "{}", block["block"]);
            assert_eq!(
                json!(decoded.statuses),
                block["statuses"],
                "{}",
                block["block"]
            );
            assert_eq!(json!(decoded.trades), block["trades"], "{}", block["block"]);
        }
    }
}

#[test]
fn l4_frames_at_the_edges() {
    let stream = vector("l4/stream.json");
    let v = vector("l4/frames.json");
    for case in list(&v["cases"]) {
        let (mut decoder, _) = l4::Decoder::from_keyframe(&bytes(&stream["keyframe"])).unwrap();
        let got = decoder.decode_message(&bytes(&case["frame"]));
        let name = &case["name"];
        match (&case["decoded"], got) {
            (Value::Null, got) => assert!(got.is_err(), "{name}: decoded"),
            (want, Err(e)) => panic!("{name}: {e}, wanted {want}"),
            (want, Ok(d)) => assert_eq!(
                json!({"block": d.block, "time": d.time, "diffs": d.diffs,
                    "statuses": d.statuses, "trades": d.trades}),
                *want,
                "{name}"
            ),
        }
    }
    for case in list(&v["keyframes"]) {
        let got = l4::Decoder::from_keyframe(&bytes(&case["document"]));
        assert!(got.is_err(), "{}: decoded", case["name"]);
    }
}

#[test]
fn positionmap_stream() {
    let v = vector("posmap/stream.json");
    let document = bytes(&v["keyframe"]);
    let head = datahose_hyperliquid_core::envelope(Message::Binary(&document));
    let block = head.head().unwrap()["block"].as_u64().unwrap();
    let reference = json!({"type": "snapshot_ref", "stream": "posmap", "block": block, "time": "", "sent": 0, "url": "https://example.com"});
    let frames: Vec<_> = list(&v["frames"]).iter().map(bytes).collect();
    let mut state = PMStreamState::default();
    state.feed(Message::Binary(&frames[0]), 0.0).unwrap();
    let Some(Feed::SnapshotRef(reference)) = state
        .feed(Message::Text(&reference.to_string()), 0.0)
        .unwrap()
    else {
        panic!("expected a fetch");
    };
    let loaded = state.keyframe(&reference, Some(&document), 0.0).unwrap();
    assert_eq!(loaded.len(), 2);
    compare_positions(&state, &loaded[1], &v["blocks"][0]);
    for (frame, block) in frames[1..].iter().zip(&list(&v["blocks"])[1..]) {
        let Some(Feed::Block(got)) = state.feed(Message::Binary(frame), 0.0).unwrap() else {
            panic!("PositionMap block {} was not applied", block["block"]);
        };
        compare_positions(&state, &got, block);
    }
}

fn compare_positions(
    state: &PMStreamState,
    got: &datahose_hyperliquid_core::PMBlock,
    block: &Value,
) {
    assert_eq!(json!(got.block), block["block"]);
    assert_eq!(json!(got.time), block["time"]);
    let positions: serde_json::Map<_, _> = got
        .changes
        .keys()
        .map(|market| {
            let held = state
                .market(market)
                .into_iter()
                .flat_map(|m| backend::positions(&m));
            (
                market.clone(),
                json!(held.map(|p| (p.account, p.s8, p.e)).collect::<Vec<_>>()),
            )
        })
        .collect();
    assert_eq!(json!(positions), block["positions"], "{}", block["block"]);
    for (market, checksum) in block["checksums"].as_object().unwrap() {
        assert_eq!(
            json!(state.market(market).map_or(0, |m| m.checksum())),
            *checksum
        );
    }
}

trait ClientFixture: Default {
    fn connected(&mut self, resume: bool);
    fn feed(&mut self, message: &Envelope) -> Result<Option<Feed<()>>, Error>;
    fn load(&mut self, reference: &SnapshotRef, content: Option<&[u8]>) -> Result<Vec<u64>, Error>;
    fn block(&self) -> Option<u64>;
    fn counters(&self) -> datahose_hyperliquid_core::Counters;
    fn fetch(&self) -> (u64, Option<SnapshotRef>);
    fn status(&self) -> (u64, Value);
    fn buffered(&self) -> Vec<u64>;
    fn books(&self) -> Value;
}

macro_rules! client_fixture {
    ($state:ident, $join:ident, $book:expr) => {
        impl ClientFixture for $state {
            fn connected(&mut self, resume: bool) {
                self.connected(resume);
            }
            fn feed(&mut self, message: &Envelope) -> Result<Option<Feed<()>>, Error> {
                Ok(self
                    .feed_envelope(message, 0.0)?
                    .map(|result| match result {
                        Feed::Block(_) => Feed::Block(()),
                        Feed::SnapshotRef(reference) => Feed::SnapshotRef(reference),
                        Feed::Notice(notice) => Feed::Notice(notice),
                    }))
            }
            fn load(
                &mut self,
                reference: &SnapshotRef,
                content: Option<&[u8]>,
            ) -> Result<Vec<u64>, Error> {
                Ok(self
                    .$join(reference, content, 0.0)?
                    .into_iter()
                    .map(|block| block.block)
                    .collect())
            }
            fn block(&self) -> Option<u64> {
                self.synced().then(|| self.block()).flatten()
            }
            fn counters(&self) -> datahose_hyperliquid_core::Counters {
                self.counters()
            }
            fn fetch(&self) -> (u64, Option<SnapshotRef>) {
                (self.fetch_revision(), self.fetching())
            }
            fn status(&self) -> (u64, Value) {
                (
                    self.status_revision(),
                    json!(self.status().map(|status| status.state)),
                )
            }
            fn buffered(&self) -> Vec<u64> {
                self.buffered()
            }
            fn books(&self) -> Value {
                Value::Object(
                    self.books()
                        .into_iter()
                        .filter_map(|(market, book)| ($book)(book).map(|value| (market, value)))
                        .collect(),
                )
            }
        }
    };
}

client_fixture!(StreamState, snapshot, |book: l2::Book| {
    (!book.is_empty()).then(
        || json!({"b": book.top(Side::Bid, 0), "a": book.top(Side::Ask, 0), "c": book.checksum()}),
    )
});
client_fixture!(L4StreamState, keyframe, |book: l4::L4Book| {
    Some(json!({"orders": book.len(), "c": book.checksum()}))
});
client_fixture!(PMStreamState, keyframe, |book: posmap::MarketPositions| {
    Some(json!({"positions": book.len(), "c": book.checksum()}))
});

#[test]
fn l2_client_rules() {
    for path in ["l2/stream.json", "l2/startup.json"] {
        let v = vector(path);
        run_client_cases::<StreamState>(&v, &Value::Null, "snapshot", "books");
    }
}

#[test]
fn binary_client_rules() {
    run_client_cases::<L4StreamState>(
        &vector("l4/client.json"),
        &vector("l4/stream.json"),
        "keyframe",
        "books",
    );
    run_client_cases::<PMStreamState>(
        &vector("posmap/client.json"),
        &vector("posmap/stream.json"),
        "keyframe",
        "markets",
    );
}

#[derive(Clone, Copy)]
enum ClientInput<'a> {
    Connected(bool),
    Fetched(Option<&'a [u8]>),
    Message(&'a Envelope),
}

struct Lane<S> {
    client: S,
    reference: Option<SnapshotRef>,
    snapshot: &'static str,
    books: Option<&'static str>,
}

impl<S: ClientFixture> Lane<S> {
    fn new(client: S, snapshot: &'static str, books: Option<&'static str>) -> Self {
        let mut lane = Self {
            client,
            reference: None,
            snapshot,
            books,
        };
        lane.client.connected(false);
        lane
    }

    fn step(&mut self, input: ClientInput<'_>) -> Value {
        let client = &mut self.client;
        let before = client.counters();
        let previous_fetch = client.fetch().0;
        let previous_status = client.status().0;
        let previous_buffer = client.buffered();
        let mut outcome = serde_json::Map::new();
        let action = match input {
            ClientInput::Connected(resume) => {
                client.connected(resume);
                if client.block().is_some() {
                    "keep"
                } else {
                    "resync"
                }
            }
            ClientInput::Fetched(content) => {
                let reference = self.reference.as_ref().expect("reference was offered");
                let blocks = match client.load(reference, content) {
                    Err(Error::Stopped(_)) => {
                        return json!({"action": "stop"});
                    }
                    other => other.unwrap(),
                };
                if blocks.is_empty() {
                    if resynced(before, client.counters()) {
                        "resync"
                    } else {
                        "ignore"
                    }
                } else {
                    outcome.insert("applied".to_owned(), json!(&blocks[1..]));
                    let counters = client.counters();
                    if counters.missed != before.missed {
                        outcome.insert("missed".to_owned(), json!(counters.last_missed));
                    }
                    self.snapshot
                }
            }
            ClientInput::Message(message) => match client.feed(message) {
                Err(Error::Stopped(_)) => return json!({"action": "stop"}),
                Err(error) => panic!("{error}"),
                Ok(Some(Feed::Notice(_))) => "notice",
                Ok(Some(Feed::Block(()))) => "apply",
                Ok(Some(Feed::SnapshotRef(_))) => "fetch",
                Ok(None) if client.status().0 != previous_status => "status",
                Ok(None) if resynced(before, client.counters()) => "resync",
                Ok(None) if client.buffered() != previous_buffer => "buffer",
                Ok(None) => "ignore",
            },
        };
        let (revision, next_ref) = client.fetch();
        let action = if revision != previous_fetch && next_ref.is_some() {
            self.reference = next_ref;
            "fetch"
        } else {
            action
        };
        outcome.insert("action".into(), json!(action));
        if let Some(block) = client.block() {
            outcome.insert("block".into(), json!(block));
            if let Some(books) = self.books {
                outcome.insert(books.into(), client.books());
            }
        } else {
            outcome.insert("buffer".into(), json!(client.buffered()));
        }
        let status = client.status().1;
        if !status.is_null() {
            outcome.insert("status".into(), status);
        }
        Value::Object(outcome)
    }
}

fn step_message(step: &Value, stream: &Value) -> Envelope {
    if let Some(text) = step["message"].as_str() {
        envelope(Message::Text(text))
    } else {
        let wire = step["frame"].as_u64().map_or_else(
            || bytes(&step["binary"]),
            |i| bytes(&stream["frames"][i as usize]),
        );
        envelope(Message::Binary(&wire))
    }
}

fn run_client_cases<S: ClientFixture>(
    v: &Value,
    stream: &Value,
    snapshot: &'static str,
    books: &'static str,
) {
    for case in list(&v["cases"]) {
        let mut lane = Lane::new(S::default(), snapshot, Some(books));
        for (index, step) in list(&case["steps"]).iter().enumerate() {
            let outcome = if let Some(how) = step["connected"].as_str() {
                lane.step(ClientInput::Connected(how == "resume"))
            } else if let Some(fetched) = step.get("fetched") {
                let content = fetched.as_str().map(|fetched| match fetched {
                    "keyframe" => bytes(&stream["keyframe"]),
                    "bad_keyframe" => bytes(&v["bad_keyframe"]),
                    document => STANDARD.decode(document).unwrap(), // an L2 snapshot document
                });
                lane.step(ClientInput::Fetched(content.as_deref()))
            } else {
                lane.step(ClientInput::Message(&step_message(step, stream)))
            };
            let mut expected = step.as_object().unwrap().clone();
            // "decoded" (what a frame or document holds) and "raw" are for people reading the file
            for input in [
                "frame",
                "binary",
                "message",
                "fetched",
                "connected",
                "decoded",
                "raw",
            ] {
                expected.shift_remove(input);
            }
            assert_eq!(
                outcome,
                Value::Object(expected),
                "case {}, step {index}",
                case["name"]
            );
        }
    }
}

#[test]
fn combined_l2_and_positionmap() {
    let stream = vector("posmap/stream.json");
    let combined = vector("posmap/combined.json");
    let mut l2 = Lane::new(StreamState::default(), "snapshot", None);
    let mut pm = Lane::new(PMStreamState::default(), "keyframe", None);
    for (index, step) in list(&combined["steps"]).iter().enumerate() {
        match step["fetched"].as_str() {
            Some("l2") => {
                let content = bytes(&step["document"]);
                assert_eq!(
                    l2.step(ClientInput::Fetched(Some(&content))),
                    step["l2"],
                    "step {index}"
                );
            }
            Some("posmap") => {
                let content = bytes(&stream["keyframe"]);
                assert_eq!(
                    pm.step(ClientInput::Fetched(Some(&content))),
                    step["posmap"],
                    "step {index}"
                );
            }
            None => {
                let message;
                let input = if let Some(how) = step["connected"].as_str() {
                    ClientInput::Connected(how == "resume")
                } else {
                    message = step_message(step, &stream);
                    ClientInput::Message(&message)
                };
                assert_eq!(l2.step(input), step["l2"], "L2 at step {index}");
                assert_eq!(
                    pm.step(input),
                    step["posmap"],
                    "PositionMap at step {index}"
                );
            }
            Some(other) => panic!("unknown stream {other}"),
        }
        assert_eq!(
            json!(l2.client.received().max(pm.client.received())),
            step["ack"],
            "step {index}"
        );
    }
}

/// An L2 frame (spec/l2.md section 2): the header line, then each market's entry compressed with
/// the format's dictionary, without the zstd magic.
fn l2_frame(block: u64, coins: &Value) -> Vec<u8> {
    let dictionary = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../spec/l2dict/l2.zdict"
    ))
    .unwrap();
    let mut z = zstd::bulk::Compressor::with_dictionary(3, &dictionary).unwrap();
    z.set_parameter(zstd::stream::raw::CParameter::DictIdFlag(false))
        .unwrap();
    z.set_parameter(zstd::stream::raw::CParameter::ChecksumFlag(false))
        .unwrap();
    let mut out = json!({"type": "l2", "v": 2, "block": block, "time": "", "sent": 0})
        .to_string()
        .into_bytes();
    out.push(b'\n');
    for (name, entry) in coins.as_object().unwrap() {
        let part = z.compress(entry.to_string().as_bytes()).unwrap();
        out.push(name.len() as u8);
        out.extend_from_slice(name.as_bytes());
        let mut n = part.len() - 4;
        while n >= 0x80 {
            out.push((n & 0x7f) as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
        out.extend_from_slice(&part[4..]);
    }
    out
}

/// An L2 snapshot document (spec/l2.md section 2) after `block` with these markets' entries.
fn l2_snapshot(block: u64, coins: &Value) -> Vec<u8> {
    let (mut idx, mut body) = (Vec::new(), Vec::new());
    for (name, entry) in coins.as_object().unwrap() {
        let part = zstd::bulk::compress(entry.to_string().as_bytes(), 3).unwrap();
        idx.push(json!([name, body.len(), body.len() + part.len()]));
        body.extend_from_slice(&part);
    }
    let mut out = json!({"type": "l2_snapshot", "block": block, "time": "", "v": 2, "enc": "zstd", "idx": idx})
        .to_string()
        .into_bytes();
    out.push(b'\n');
    out.extend_from_slice(&body);
    out
}

fn resynced(
    before: datahose_hyperliquid_core::Counters,
    after: datahose_hyperliquid_core::Counters,
) -> bool {
    (after.gaps, after.errors, after.mismatches) != (before.gaps, before.errors, before.mismatches)
}

#[test]
fn joining_advances_live_views_one_block_at_a_time() {
    let mut state = StreamState::default();
    let level = |px: &str, sz: &str, n| Level {
        px: px.parse().unwrap(),
        sz: sz.parse().unwrap(),
        n,
    };
    let entry = |size: &str| {
        let levels = vec![level("100", size, 1)];
        json!({"b": levels, "c": l2::book_checksum(&levels, &[])})
    };
    let diff = |block, size: &str| l2_frame(block, &json!({"BTC": entry(size)}));
    let reference = |block| {
        json!({"type": "snapshot_ref", "stream": "l2", "block": block, "time": "", "sent": 0, "url": "https://example.com"}).to_string()
    };
    let snapshot = |block, size: &str| l2_snapshot(block, &json!({"BTC": entry(size)}));
    state.feed(Message::Binary(&diff(11, "2")), 2.0).unwrap();
    let Some(Feed::SnapshotRef(r)) = state.feed(Message::Text(&reference(10)), 1.0).unwrap() else {
        panic!("expected fetch")
    };
    let mut joined = state.join(&r, Some(&snapshot(10, "1")), 1.5).unwrap();
    let mut seen = Vec::new();
    for block in &mut joined {
        let book = &state.books()["BTC"];
        seen.push((block.block, book.best(Side::Bid).unwrap().sz.to_string()));
    }
    assert_eq!(seen, [(10, "1".to_owned()), (11, "2".to_owned())]);

    let view = state.books().swap_remove("BTC").unwrap();
    assert!(view.apply(Side::Bid, vec![level("100", "0", 0)]).is_err());
    assert_eq!(view.best(Side::Bid).unwrap().sz.to_string(), "2");
    let owned = l2::Book::new(view.top(Side::Bid, 0), Vec::new());
    owned.apply(Side::Bid, vec![level("100", "0", 0)]).unwrap();
    assert!(owned.is_empty());
    state.connected(false);
    state.feed(Message::Binary(&diff(13, "4")), 3.0).unwrap();
    let Some(Feed::SnapshotRef(r)) = state.feed(Message::Text(&reference(12)), 3.0).unwrap() else {
        panic!("expected fetch")
    };
    state.snapshot(&r, Some(&snapshot(12, "3")), 3.0).unwrap();
    assert_eq!(view.best(Side::Bid).unwrap().sz.to_string(), "4");
}

#[test]
fn l4_without_events() {
    let v = vector("l4/stream.json");
    let document = bytes(&v["keyframe"]);
    let block = envelope(Message::Binary(&document)).head().unwrap()["block"]
        .as_u64()
        .unwrap();
    let reference = json!({"type": "snapshot_ref", "stream": "l4", "block": block, "time": "", "sent": 0, "url": "https://example.com"}).to_string();
    let frames: Vec<_> = list(&v["frames"]).iter().map(bytes).collect();
    let play = |events| {
        let mut state = L4StreamState::new(StateOptions {
            events,
            ..StateOptions::default()
        });
        state.feed(Message::Binary(&frames[0]), 0.0).unwrap();
        let Some(Feed::SnapshotRef(r)) = state.feed(Message::Text(&reference), 0.0).unwrap() else {
            panic!("expected a fetch");
        };
        let mut blocks = state.keyframe(&r, Some(&document), 0.0).unwrap();
        for frame in &frames[1..] {
            if let Some(Feed::Block(b)) = state.feed(Message::Binary(frame), 0.0).unwrap() {
                blocks.push(b);
            }
        }
        let sums: Vec<_> = state
            .books()
            .iter()
            .map(|(coin, book)| (coin.clone(), book.checksum()))
            .collect();
        (blocks, sums)
    };
    let (full, full_sums) = play(true);
    let (bare, bare_sums) = play(false);
    let outline = |blocks: &[datahose_hyperliquid_core::L4Block]| {
        blocks
            .iter()
            .map(|b| (b.block, b.changed.clone(), json!(b.trades)))
            .collect::<Vec<_>>()
    };
    assert_eq!(outline(&bare), outline(&full));
    assert_eq!(bare_sums, full_sums);
    assert!(full.iter().any(|b| !b.diffs.is_empty()));
    assert!(bare
        .iter()
        .all(|b| b.diffs.is_empty() && b.statuses.is_empty()));
}

/// A market entry as its JSON: what the vectors give.
fn entry(c: &l2::CoinChange) -> Value {
    let levels = |ls: &[Level]| json!(ls);
    let mut e = json!({"b": levels(&c.bids), "a": levels(&c.asks)});
    if let Some(sum) = c.checksum {
        e["c"] = json!(sum);
    }
    if !c.trades.is_empty() {
        e["t"] = json!(c.trades);
    }
    e
}

#[test]
fn l2_frames() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    assert_eq!(
        std::fs::read(root.join("dict/l2.zdict")).unwrap(),
        std::fs::read(root.join("../spec/l2dict/l2.zdict")).unwrap()
    );
    let v = vector("l2/frames.json");
    for case in list(&v["frames"]) {
        let raw = bytes(&case["binary"]);
        let want: Value = serde_json::from_str(case["message"].as_str().unwrap()).unwrap();
        let m = l2::parse_frame(&envelope(Message::Binary(&raw)), |_| true)
            .unwrap_or_else(|e| panic!("{}: {e}", case["note"]));
        assert_eq!(
            (json!(m.block), json!(m.time), json!(m.sent)),
            (
                want["block"].clone(),
                want["time"].clone(),
                want["sent"].clone()
            )
        );
        let names: Vec<&String> = m.coins.keys().collect();
        let want_names: Vec<&String> = want["coins"].as_object().unwrap().keys().collect();
        assert_eq!(names, want_names, "{}", case["note"]);
        for (name, c) in &m.coins {
            assert_eq!(entry(c), want["coins"][name], "{}: {name}", case["note"]);
        }
    }
    for case in list(&v["bad"]) {
        let raw = bytes(&case["binary"]);
        match l2::parse_frame(&envelope(Message::Binary(&raw)), |_| true) {
            Err(Error::Stopped(_)) => assert!(case["stop"].as_bool().unwrap(), "{}", case["why"]),
            Err(_) => assert!(!case["stop"].as_bool().unwrap(), "{}", case["why"]),
            Ok(_) => panic!("read: {}", case["why"]),
        }
    }
}

/// Every market's entry of a snapshot document, in document order.
fn snapshot_entries(doc: &[u8]) -> Result<Vec<(String, Value)>, Error> {
    let index = datahose_hyperliquid_core::keyframe_index(StreamName::L2, doc)?;
    let mut out = Vec::new();
    for (name, a, b) in &index.ranges {
        let part = doc.get(index.body + a..index.body + b).ok_or_else(|| {
            Error::DecodeError(datahose_hyperliquid_core::DecodeError("cut short".into()))
        })?;
        out.push((name.clone(), entry(&l2::load_part(name, part)?)));
    }
    Ok(out)
}

#[test]
fn l2_snapshots() {
    let v = vector("l2/snapshot.json");
    for case in list(&v["documents"]) {
        let doc = bytes(&case["binary"]);
        let index = datahose_hyperliquid_core::keyframe_index(StreamName::L2, &doc).unwrap();
        assert_eq!(json!(index.block), case["block"]);
        let got = snapshot_entries(&doc).unwrap();
        let want: Vec<(String, Value)> = case["books"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(n, e)| (n.clone(), e.clone()))
            .collect();
        assert_eq!(got, want, "{}", case["note"]);
    }
    let doc = bytes(&v["documents"][0]["binary"]);
    let index = datahose_hyperliquid_core::keyframe_index(StreamName::L2, &doc).unwrap();
    let want: Vec<&str> = list(&v["subset"]["coins"])
        .iter()
        .map(|c| c.as_str().unwrap())
        .collect();
    let ranges: Vec<Value> = index
        .ranges
        .iter()
        .filter(|(n, _, _)| want.contains(&n.as_str()))
        .map(|(n, a, b)| json!([n, a, b]))
        .collect();
    assert_eq!(Value::Array(ranges), v["subset"]["ranges"]);
    for case in list(&v["bad"]) {
        match snapshot_entries(&bytes(&case["binary"])) {
            Err(Error::Stopped(_)) => assert!(case["stop"].as_bool().unwrap(), "{}", case["why"]),
            Err(_) => assert!(!case["stop"].as_bool().unwrap(), "{}", case["why"]),
            Ok(_) => panic!("read: {}", case["why"]),
        }
    }
}

/// Every document index (L4 and PositionMap keyframes, as L2 snapshots in their vectors): a
/// market named twice makes the document unusable.
#[test]
fn a_keyframe_naming_a_market_twice_is_unreadable() {
    use datahose_hyperliquid_core::keyframe_index;
    for (stream, path) in [
        (StreamName::L4, "l4/stream.json"),
        (StreamName::PositionMap, "posmap/stream.json"),
    ] {
        let doc = bytes(&vector(path)["keyframe"]);
        let nl = doc.iter().position(|&b| b == b'\n').unwrap();
        assert!(keyframe_index(stream, &doc).is_ok());
        let mut head: Value = serde_json::from_slice(&doc[..nl]).unwrap();
        let first = head["idx"][0].clone();
        head["idx"].as_array_mut().unwrap().push(first);
        let mut twice = serde_json::to_vec(&head).unwrap();
        twice.extend_from_slice(&doc[nl..]);
        assert!(keyframe_index(stream, &twice).is_err(), "{path}");
    }
}

/// Frames cut to some markets (spec/cache.md section 5): the header line and the kept parts byte
/// for byte, read as the whole frame read for those markets; nothing to cut gives the frame itself.
#[test]
fn cut_frames() {
    let v = vector("l2/frames.json");
    let mut cut = 0;
    for case in list(&v["frames"]) {
        let raw = bytes(&case["binary"]);
        let whole = l2::parse_frame(&envelope(Message::Binary(&raw)), |_| true).unwrap();
        let Some(first) = whole.coins.keys().next().cloned() else {
            continue;
        };
        let kept = l2::cut_frame(&raw, |name| name == first).unwrap();
        let part = l2::parse_frame(&envelope(Message::Binary(&kept)), |_| true).unwrap();
        assert_eq!(part.coins.keys().collect::<Vec<_>>(), [&first]);
        assert_eq!(entry(&part.coins[&first]), entry(&whole.coins[&first]));
        let nl = raw.iter().position(|&b| b == b'\n').unwrap();
        assert_eq!(kept[..=nl], raw[..=nl]);
        cut += usize::from(whole.coins.len() > 1);
        assert!(matches!(
            l2::cut_frame(&raw, |_| true).unwrap(),
            std::borrow::Cow::Borrowed(_)
        ));
    }
    assert!(cut > 0, "a frame with two markets");
    let v = vector("posmap/stream.json");
    let mut cut = 0;
    for frame in list(&v["frames"]).iter().map(bytes) {
        let nl = frame.iter().position(|&b| b == b'\n').unwrap();
        let sections = posmap::read_sections(&frame[nl + 1..]).unwrap();
        let Some(first) = sections.first().map(|s| s.market.clone()) else {
            continue;
        };
        let kept = posmap::cut_frame(&frame, |name| name == first).unwrap();
        assert_eq!(kept[..=nl], frame[..=nl]);
        let left = posmap::read_sections(&kept[nl + 1..]).unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(
            (&left[0].market, &left[0].entries, left[0].checksum),
            (
                &sections[0].market,
                &sections[0].entries,
                sections[0].checksum
            )
        );
        cut += usize::from(sections.len() > 1);
        assert!(matches!(
            posmap::cut_frame(&frame, |_| true).unwrap(),
            std::borrow::Cow::Borrowed(_)
        ));
    }
    assert!(cut > 0, "a frame with two markets");
}
