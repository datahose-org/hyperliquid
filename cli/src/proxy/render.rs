//! Hyperliquid's WebSocket messages from our books and blocks (spec/proxy.md), without I/O.
//!
//! [`parse_subscription`] reads what a program subscribes to; the other functions render one
//! message each, as the JSON value to send.

use bigdecimal::{BigDecimal, RoundingMode};
use datahose_hyperliquid::{core::l2::Book, Event, L4Book, Level, NodeTime, Side, Trade};
use serde_json::{json, Map, Value};

pub const L2_TYPES: [&str; 3] = ["l2Book", "bbo", "trades"];
pub const L4_TYPES: [&str; 2] = ["l4Book", "untriggeredOrders"];
pub const DEFAULT_LEVELS: usize = 100;
/// l2Book over HTTP: as many as Hyperliquid's own.
pub const INFO_LEVELS: usize = 20;
/// "every level"
pub const MAX_LEVELS: usize = 1 << 31;

/// What the proxy recognises of each type it serves on both streams (`recentTrades`: HTTP only).
fn fields(kind: &str) -> Option<&'static [&'static str]> {
    match kind {
        "l2Book" => Some(&["type", "coin", "nSigFigs", "mantissa", "nLevels"]),
        "bbo" | "trades" | "recentTrades" => Some(&["type", "coin"]),
        _ => None,
    }
}

/// A subscription the proxy serves.
#[derive(Clone, Debug, PartialEq)]
pub struct Subscription {
    pub kind: String,
    pub coin: String,
    pub n_sig: Option<u32>,
    pub mantissa: Option<u32>,
    pub n_levels: usize,
    /// The subscription object as canonical JSON: what identifies it.
    pub key: String,
}

/// What the proxy does with a subscription or an HTTP request.
#[derive(Clone, Debug, PartialEq)]
pub enum Parsed {
    /// It serves it.
    Serve(Subscription),
    /// A type it passes on to Hyperliquid.
    Other,
    /// One of the types Hyperliquid serves too that it doesn't recognise exactly (no coin, a
    /// field it doesn't know, an option out of range): passed on, Hyperliquid answers it. Why,
    /// for the log.
    PassOn(String),
}

/// What the proxy does with a subscription. `l4`: the proxy reads the L4 stream. The error is
/// for the program's user.
pub fn parse_subscription(sub: &Value, l4: bool) -> Result<Parsed, String> {
    let Some(kind) = sub
        .get("type")
        .and_then(Value::as_str)
        .filter(|_| sub.is_object())
    else {
        return Err(format!("Invalid subscription {}", python_json(sub)));
    };
    if !L2_TYPES.contains(&kind) && !L4_TYPES.contains(&kind) {
        return Ok(Parsed::Other);
    }
    match parse(sub, kind, l4) {
        Ok(s) => Ok(Parsed::Serve(s)),
        Err(e) if L4_TYPES.contains(&kind) => Err(e), // Hyperliquid has none of these
        Err(e) => Ok(Parsed::PassOn(e)),
    }
}

fn parse(sub: &Value, kind: &str, l4: bool) -> Result<Subscription, String> {
    let invalid = || format!("Invalid subscription {}", python_json(sub));
    if L4_TYPES.contains(&kind) && !l4 {
        return Err(format!(
            "{kind} needs the proxy started on the l4 stream (--streams l4)"
        ));
    }
    let Some(coin) = sub
        .get("coin")
        .and_then(Value::as_str)
        .filter(|c| !c.is_empty())
    else {
        // passed on: a reason that doesn't echo the request, so the log says it once
        if L4_TYPES.contains(&kind) {
            return Err(format!("{}: no coin", invalid()));
        }
        return Err("no coin".into());
    };
    if let (Some(known), Value::Object(map)) = (fields(kind), sub) {
        let mut unknown: Vec<&String> = map
            .keys()
            .filter(|k| !known.contains(&k.as_str()))
            .collect();
        unknown.sort();
        if let Some(name) = unknown.first() {
            return Err(format!("unknown field {}", Value::String((*name).clone())));
        }
    }
    let (mut n_sig, mut mantissa, mut n_levels) = (None, None, DEFAULT_LEVELS);
    if kind == "l2Book" {
        let null = Value::Null;
        let sig = sub.get("nSigFigs").unwrap_or(&null);
        n_sig = match sig.as_u64() {
            _ if sig.is_null() => None,
            Some(n @ 2..=5) if is_int(sig) => Some(n as u32),
            _ => {
                return Err(format!(
                    "nSigFigs must be null or 2 to 5, not {}",
                    python_json(sig)
                ))
            }
        };
        let m = sub.get("mantissa").unwrap_or(&null);
        mantissa = match m.as_u64() {
            _ if m.is_null() => None,
            Some(n @ (1 | 2 | 5)) if is_int(m) && n_sig == Some(5) => Some(n as u32),
            _ => {
                return Err(format!(
                    "mantissa must be null, or 1, 2 or 5 with nSigFigs 5, not {}",
                    python_json(m)
                ))
            }
        };
        if let Some(levels) = sub.get("nLevels") {
            let n = levels
                .as_f64()
                .filter(|n| *n >= 1.0 && n.fract() == 0.0)
                .ok_or_else(|| {
                    format!(
                        "nLevels must be a whole number of levels, at least 1, not {}",
                        python_json(levels)
                    )
                })?;
            n_levels = if n >= MAX_LEVELS as f64 {
                MAX_LEVELS
            } else {
                n as usize
            };
        }
    }
    Ok(Subscription {
        kind: kind.to_owned(),
        coin: coin.to_owned(),
        n_sig,
        mantissa,
        n_levels,
        key: canonical(sub),
    })
}

/// What an HTTP `POST /info` request asks for, as a subscription: an `l2Book` with `levels`
/// (default [`INFO_LEVELS`]) unless it says `nLevels`, or `recentTrades`; [`Parsed::Other`] for
/// any other request, [`Parsed::PassOn`] for one of these it doesn't recognise exactly
/// (Hyperliquid answers those).
pub fn info_subscription(request: &Value, levels: usize) -> Parsed {
    let Value::Object(map) = request else {
        return Parsed::Other;
    };
    match map.get("type").and_then(Value::as_str) {
        Some("l2Book") => {}
        Some("recentTrades") => {
            return match parse(request, "recentTrades", false) {
                Ok(s) => Parsed::Serve(s),
                Err(e) => Parsed::PassOn(e),
            }
        }
        _ => return Parsed::Other,
    }
    let mut map = map.clone();
    map.entry("nLevels").or_insert(levels.into());
    parse_subscription(&Value::Object(map), false).unwrap_or(Parsed::Other)
}

fn is_int(v: &Value) -> bool {
    v.is_u64() || v.is_i64()
}

/// JSON with its object keys sorted, without spaces: one text per value.
fn canonical(v: &Value) -> String {
    match v {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let fields: Vec<String> = keys
                .into_iter()
                .map(|k| format!("{}:{}", Value::String(k.clone()), canonical(&map[k])))
                .collect();
            format!("{{{}}}", fields.join(","))
        }
        Value::Array(items) => {
            format!(
                "[{}]",
                items.iter().map(canonical).collect::<Vec<_>>().join(",")
            )
        }
        other => other.to_string(),
    }
}

/// JSON as Python's `json.dumps` writes it into an error text (`, ` and `: ` between items).
fn python_json(v: &Value) -> String {
    match v {
        Value::Object(map) => {
            let fields: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("{}: {}", Value::String(k.clone()), python_json(v)))
                .collect();
            format!("{{{}}}", fields.join(", "))
        }
        Value::Array(items) => {
            format!(
                "[{}]",
                items.iter().map(python_json).collect::<Vec<_>>().join(", ")
            )
        }
        other => other.to_string(),
    }
}

/// A block time (`YYYY-MM-DDTHH:MM:SS` and up to 9 fraction digits, UTC) in milliseconds.
pub fn block_ms(time: &str) -> i64 {
    NodeTime::parse(time).map_or(0, |t| t.nanos().div_euclid(1_000_000))
}

/// Whether an unchanged `l2Book` or `bbo` goes out again at a block of `time_ms` (spec/proxy.md
/// section 3): repeats on (`repeat_s`), the stream not stalled, and at least `repeat_s` seconds
/// of block time since the subscription's last message (`last_ms`).
pub fn repeat_due(
    last_ms: Option<i64>,
    time_ms: i64,
    repeat_s: Option<f64>,
    stalled: bool,
) -> bool {
    match (repeat_s, last_ms) {
        // in seconds: (time_ms - last) / 1000 is the nearest number to the seconds passed, as `s`
        // is to what the user typed; s * 1000 can come out above a whole number of milliseconds
        (Some(s), Some(last)) => !stalled && (time_ms - last) as f64 / 1000.0 >= s,
        _ => false,
    }
}

/// Seconds the stream may be later than usual before HTTP `l2Book` goes to Hyperliquid.
pub const STALL_S: f64 = 2.0;

/// Whether the stream has stalled (spec/proxy.md section 4): the last block's time and the
/// smallest delay (received minus block time) of any block so far.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stall {
    last_s: f64,
    usual: Option<f64>,
}

impl Stall {
    /// A block passed on: its block time in milliseconds, and when it was received (the source's
    /// steady clock).
    pub fn block(&mut self, time_ms: i64, received: f64) {
        self.last_s = time_ms as f64 / 1000.0;
        let delay = received - self.last_s;
        self.usual = Some(self.usual.map_or(delay, |u| u.min(delay)));
    }

    /// Whether the stream has stalled at `clock` (the source's steady clock); with no block yet, it has.
    pub fn at(&self, clock: f64) -> bool {
        self.usual
            .is_none_or(|usual| clock - self.last_s - usual > STALL_S)
    }
}

// ---- L2

fn level(lv: &Level) -> Value {
    json!({"px": lv.px.to_string(), "sz": lv.sz.to_string(), "n": lv.n})
}

/// Price levels grouped to `n_sig` significant figures (spec/proxy.md section 3): one step for
/// the book, from the price `reference` (the best bid, else the best ask); bids rounded down, asks
/// up, a bid below the step into the lowest group; sizes and order counts summed. `levels` best
/// first; reads only as many as the first `limit` groups need. Each group: (price, size, orders),
/// as text.
pub fn grouped(
    levels: impl Iterator<Item = Level>,
    side: Side,
    n_sig: u32,
    mantissa: Option<u32>,
    reference: &BigDecimal,
    limit: usize,
) -> Vec<(String, String, u64)> {
    let unit = step(reference, n_sig, mantissa);
    let mode = if side == Side::Bid {
        RoundingMode::Floor
    } else {
        RoundingMode::Ceiling
    };
    let mut out: Vec<(BigDecimal, BigDecimal, u64)> = Vec::new();
    let zero = BigDecimal::from(0);
    for lv in levels {
        let p = lv.px.to_bigdecimal();
        if p <= zero {
            continue;
        }
        let mut q = (&p / &unit).with_scale_round(0, mode) * &unit;
        if q == zero {
            q = unit.clone(); // a bid below the step: the lowest group
        }
        let sz = level_size(&lv.sz.to_bigdecimal(), lv.n);
        if let Some(last) = out.last_mut().filter(|last| last.0 == q) {
            last.1 += sz;
            last.2 += u64::from(lv.n);
        } else if out.len() == limit {
            break; // a group beyond the limit: the others are complete
        } else {
            out.push((q, sz, u64::from(lv.n)));
        }
    }
    out.into_iter()
        .map(|(q, s, n)| (number(&q), size(&s), n))
        .collect()
}

/// The size of a group: `n_sig` significant figures of `reference`, times `mantissa`.
fn step(reference: &BigDecimal, n_sig: u32, mantissa: Option<u32>) -> BigDecimal {
    let (digits, scale) = reference.as_bigint_and_exponent();
    let adjusted = digits.to_string().trim_start_matches('-').len() as i64 - 1 - scale;
    let exponent = adjusted + 1 - i64::from(n_sig);
    BigDecimal::new(1.into(), -exponent) * BigDecimal::from(mantissa.unwrap_or(1))
}

/// The nearest binary64 to `d`.
fn to_f64(d: &BigDecimal) -> f64 {
    d.to_plain_string()
        .parse()
        .expect("a decimal parses as f64")
}

/// The size a level's text stands for. The text is Hyperliquid's print of its binary64 sum of the
/// level's `n` orders, which can be a few ulps off ("1963074.5999999999" for 1963074.6): the
/// decimal with the fewest decimals (0 to 10) whose binary64 is within `n` ulps of that value.
fn level_size(d: &BigDecimal, n: u32) -> BigDecimal {
    let x = to_f64(d);
    let tolerance = f64::from(n.max(1)) * (x.next_up() - x);
    (0..=10)
        .map(|places| d.with_scale_round(places, RoundingMode::HalfEven))
        .find(|c| (to_f64(c) - x).abs() <= tolerance)
        .unwrap_or_else(|| d.clone())
}

/// A size as Hyperliquid writes a group's: the nearest binary64, 10 decimals, no trailing zeros,
/// `.0` when whole.
fn size(d: &BigDecimal) -> String {
    let text = format!("{:.10}", to_f64(d));
    let text = text.trim_end_matches('0');
    if text.ends_with('.') {
        format!("{text}0")
    } else {
        text.to_owned()
    }
}

/// No exponent, no trailing zeros after the point, `.0` when whole.
fn number(d: &BigDecimal) -> String {
    let mut text = d.normalized().to_plain_string();
    if text.contains('.') {
        text = text.trim_end_matches('0').trim_end_matches('.').to_owned();
    }
    if text.contains('.') {
        text
    } else {
        text + ".0"
    }
}

/// The other side of an outcome market (spec/proxy.md section 3): `#E` gives `#E xor 1`
/// (E = 10 × outcome + side, so the last digit's lowest bit); none for any other market.
pub fn other_side(coin: &str) -> Option<String> {
    let digits = coin.strip_prefix('#')?;
    let last = *digits.as_bytes().last()?;
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(format!("{}{}", &coin[..coin.len() - 1], (last - b'0') ^ 1))
}

/// `coins` with the other side of each outcome market added after it, if not there already.
pub fn with_other_sides(coins: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for c in coins {
        for name in std::iter::once(c.clone()).chain(other_side(c)) {
            if !out.contains(&name) {
                out.push(name);
            }
        }
    }
    out
}

/// An outcome market's book as Hyperliquid's `l2Book` shows it (spec/proxy.md section 3): its
/// own levels and the other side's, mirrored: the other side's asks at 1 − price among the bids,
/// its bids among the asks.
pub fn merged(own: Option<&Book>, other: Option<&Book>) -> Book {
    let levels = |book: Option<&Book>, side: Side| book.map_or_else(Vec::new, |b| b.top(side, 0));
    let side = |s: Side, o: Side| merged_side(levels(own, s), levels(other, o), s);
    Book::new(side(Side::Bid, Side::Ask), side(Side::Ask, Side::Bid))
}

/// One side of [`merged`], best first: a price in both books is one level, sizes summed as a
/// group's, order counts added; a level of one book keeps its texts.
fn merged_side(own: Vec<Level>, other: Vec<Level>, side: Side) -> Vec<Level> {
    let mut by_price: std::collections::BTreeMap<BigDecimal, Level> = own
        .into_iter()
        .map(|lv| (lv.px.to_bigdecimal(), lv))
        .collect();
    let one = BigDecimal::from(1);
    for lv in other {
        let p = &one - lv.px.to_bigdecimal();
        if let Some(mine) = by_price.get_mut(&p) {
            let sum = level_size(&mine.sz.to_bigdecimal(), mine.n)
                + level_size(&lv.sz.to_bigdecimal(), lv.n);
            mine.sz = size(&sum).parse().expect("a size's text parses");
            mine.n += lv.n;
        } else {
            let px = number(&p).parse().expect("a price's text parses");
            by_price.insert(p, Level { px, ..lv });
        }
    }
    let levels = by_price.into_values();
    if side == Side::Bid {
        levels.rev().collect()
    } else {
        levels.collect()
    }
}

fn side_levels(book: Option<&Book>, side: Side, sub: &Subscription) -> Vec<Value> {
    let Some(book) = book else {
        return Vec::new();
    };
    match sub.n_sig {
        None => {
            let n = if sub.n_levels >= MAX_LEVELS {
                0
            } else {
                sub.n_levels
            };
            book.top(side, n).iter().map(level).collect()
        }
        Some(n_sig) => {
            // the step's price: the best bid, else the best ask
            let Some(best) = [Side::Bid, Side::Ask]
                .into_iter()
                .find_map(|s| book.top(s, 1).into_iter().next())
            else {
                return Vec::new();
            };
            let levels = datahose_hyperliquid::core::backend::l2_levels(book, side);
            let reference = best.px.to_bigdecimal();
            grouped(levels, side, n_sig, sub.mantissa, &reference, sub.n_levels)
                .into_iter()
                .map(|(px, sz, n)| json!({"px": px, "sz": sz, "n": n}))
                .collect()
        }
    }
}

pub fn l2_book(sub: &Subscription, book: Option<&Book>, time_ms: i64) -> Value {
    let levels = [Side::Bid, Side::Ask].map(|side| Value::Array(side_levels(book, side, sub)));
    let mut data = json!({"coin": sub.coin, "time": time_ms, "levels": levels});
    if let Some(gap) = sub.n_sig.and(book).and_then(spread) {
        data["spread"] = gap.into();
    }
    json!({"channel": "l2Book", "data": data})
}

/// A grouped `l2Book`'s `spread` (spec/proxy.md section 3): the best ask minus the best bid,
/// before grouping, written as a group's price; none when a side is empty.
pub fn spread(book: &Book) -> Option<String> {
    let bid = book.best(Side::Bid)?;
    let ask = book.best(Side::Ask)?;
    Some(number(&(ask.px.to_bigdecimal() - bid.px.to_bigdecimal())))
}

pub fn bbo(coin: &str, book: Option<&Book>, time_ms: i64) -> Value {
    let best = [Side::Bid, Side::Ask].map(|side| {
        book.and_then(|b| b.best(side))
            .map_or(Value::Null, |lv| level(&lv))
    });
    json!({"channel": "bbo", "data": {"coin": coin, "time": time_ms, "bbo": best}})
}

pub fn trades(coin: &str, items: &[Event<Trade>]) -> Value {
    let data: Vec<Value> = items
        .iter()
        .map(|t| {
            let mut out = Map::new();
            out.insert("coin".into(), coin.into());
            if let Value::Object(fields) = serde_json::to_value(t).unwrap_or(Value::Null) {
                out.extend(fields);
            }
            Value::Object(out)
        })
        .collect();
    json!({"channel": "trades", "data": data})
}

// ---- L4

pub fn l4_snapshot(coin: &str, book: Option<&L4Book>, time_ms: i64, height: u64) -> Value {
    let levels = book.map_or(json!([[], []]), |b| json!(b.snapshot()));
    json!({"channel": "l4Book", "data": {"Snapshot": {"coin": coin, "time": time_ms, "height": height, "levels": levels}}})
}

pub fn l4_updates(statuses: Vec<Value>, diffs: Vec<Value>, time_ms: i64, height: u64) -> Value {
    json!({"channel": "l4Book", "data": {"Updates": {"time": time_ms, "height": height,
        "order_statuses": statuses, "book_diffs": diffs}}})
}

pub fn untriggered(coin: &str, book: Option<&L4Book>, time_ms: i64, height: u64) -> Value {
    let orders: Vec<Value> = book
        .map(|b| b.trigger_snapshot())
        .unwrap_or_default()
        .into_iter()
        .map(|(user, order)| json!([user, order]))
        .collect();
    json!({"channel": "untriggeredOrders", "data": {"coin": coin, "time": time_ms, "height": height, "orders": orders}})
}

// ---- answers

pub fn subscription_response(request: &Value) -> Value {
    json!({"channel": "subscriptionResponse", "data": request})
}

pub fn error(text: &str) -> Value {
    json!({"channel": "error", "data": text})
}

pub fn pong() -> Value {
    json!({"channel": "pong"})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times() {
        assert_eq!(block_ms("2026-11-13T18:00:28.107726469"), 1_794_592_828_107);
        assert_eq!(block_ms("1970-01-01T00:00:01.5"), 1500);
        assert_eq!(block_ms("1970-01-01T00:00:01"), 1000);
    }

    fn served(sub: Value) -> Subscription {
        match parse_subscription(&sub, false) {
            Ok(Parsed::Serve(s)) => s,
            other => panic!("{sub}: {other:?}"),
        }
    }

    #[test]
    fn subscriptions() {
        let s = served(json!({"type": "l2Book", "coin": "BTC"}));
        assert_eq!((s.n_levels, s.n_sig), (100, None));
        assert_eq!(
            parse_subscription(&json!({"type": "allMids"}), false),
            Ok(Parsed::Other)
        );
        let same = served(json!({"coin": "BTC", "type": "l2Book"}));
        assert_eq!(same.key, s.key);
        for (sub, says) in [
            (
                json!({"type": "l4Book", "coin": "BTC"}),
                "needs the proxy started on the l4 stream",
            ),
            (json!("l2Book"), "Invalid subscription"),
        ] {
            let got = parse_subscription(&sub, false).unwrap_err();
            assert!(got.contains(says), "{sub}: {got}");
        }
        // passed on to Hyperliquid, with the reason for the log
        for (sub, says) in [
            (json!({"type": "l2Book"}), "no coin"),
            (
                json!({"type": "l2Book", "coin": "BTC", "nlevels": 5, "aggregation": 1}),
                "unknown field \"aggregation\"",
            ),
            (
                json!({"type": "l2Book", "coin": "BTC", "nSigFigs": 1}),
                "nSigFigs must be null or 2 to 5, not 1",
            ),
            (
                json!({"type": "l2Book", "coin": "BTC", "nSigFigs": 4, "mantissa": 2}),
                "mantissa must be",
            ),
            (
                json!({"type": "l2Book", "coin": "BTC", "nLevels": 0}),
                "nLevels must be",
            ),
            (
                json!({"type": "l2Book", "coin": "BTC", "nLevels": true}),
                "nLevels must be",
            ),
            (
                json!({"type": "l2Book", "coin": "BTC", "nLevels": 1.5}),
                "nLevels must be a whole number",
            ),
        ] {
            let Ok(Parsed::PassOn(got)) = parse_subscription(&sub, false) else {
                panic!("{sub}: not passed on");
            };
            assert!(got.contains(says), "{sub}: {got}");
        }
    }

    #[test]
    fn outcome_sides() {
        assert_eq!(other_side("#14920").as_deref(), Some("#14921"));
        assert_eq!(other_side("#14921").as_deref(), Some("#14920"));
        assert_eq!(other_side("#7").as_deref(), Some("#6"));
        for coin in ["BTC", "#", "#x1", "#1a", "@107", "xyz:XYZ100", "#١"] {
            assert_eq!(other_side(coin), None, "{coin}");
        }
        let coins = |names: &[&str]| names.iter().map(|&c| c.to_owned()).collect::<Vec<_>>();
        assert_eq!(
            with_other_sides(&coins(&["BTC", "#14921", "#14920", "#7"])),
            coins(&["BTC", "#14921", "#14920", "#7", "#6"])
        );
    }

    #[test]
    fn numbers() {
        for (text, want) in [
            ("95000", "95000.0"),
            ("0.0123", "0.0123"),
            ("469.30180", "469.3018"),
            ("1E+3", "1000.0"),
        ] {
            assert_eq!(number(&text.parse().unwrap()), want);
        }
    }

    #[test]
    fn sizes() {
        // a level's text a few ulps off its orders' sum (Hyperliquid's binary64 sum) counts as that sum
        for (text, n, want) in [
            ("1963074.5999999999", 2, "1963074.6"),
            ("2319098650.100000003", 5, "2319098650.1"),
            ("0.0000001", 1, "0.0000001"),
        ] {
            let got = level_size(&text.parse().unwrap(), n);
            assert_eq!(got, want.parse::<BigDecimal>().unwrap(), "{text}");
        }
        // summed exactly, written as the nearest binary64 with 10 decimals
        assert_eq!(size(&"5304646.3".parse().unwrap()), "5304646.2999999998");
        let big = "123456789012345678901234567891.123456789".parse().unwrap();
        assert_eq!(size(&big), "123456789012345677877719597056.0");
        assert_eq!(size(&"1330427.3".parse().unwrap()), "1330427.3");
    }
}
