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

/// The subscription the proxy serves, none for a type it passes on to Hyperliquid. `l4`: the
/// proxy reads the L4 stream. The error is for the program's user.
pub fn parse_subscription(sub: &Value, l4: bool) -> Result<Option<Subscription>, String> {
    let invalid = || format!("Invalid subscription {}", python_json(sub));
    let Some(kind) = sub
        .get("type")
        .and_then(Value::as_str)
        .filter(|_| sub.is_object())
    else {
        return Err(invalid());
    };
    if !L2_TYPES.contains(&kind) && !L4_TYPES.contains(&kind) {
        return Ok(None);
    }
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
        return Err(format!("{}: no coin", invalid()));
    };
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
    Ok(Some(Subscription {
        kind: kind.to_owned(),
        coin: coin.to_owned(),
        n_sig,
        mantissa,
        n_levels,
        key: canonical(sub),
    }))
}

/// The `l2Book` an HTTP `POST /info` request asks for, as a subscription with [`INFO_LEVELS`]
/// unless it says `nLevels`; none for any other request, or one with an option out of range
/// (Hyperliquid answers those).
pub fn info_subscription(request: &Value) -> Option<Subscription> {
    if request.get("type").and_then(Value::as_str) != Some("l2Book") {
        return None;
    }
    let mut request = request.clone();
    if let Value::Object(map) = &mut request {
        map.entry("nLevels").or_insert(INFO_LEVELS.into());
    }
    parse_subscription(&request, false).ok().flatten()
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

// ---- L2

fn level(lv: &Level) -> Value {
    json!({"px": lv.px.to_string(), "sz": lv.sz.to_string(), "n": lv.n})
}

/// Price levels grouped to `n_sig` significant figures (spec/proxy.md section 3): bids rounded
/// down, asks up, sizes and order counts summed. `levels` best first; reads only as many as the
/// first `limit` groups need. Each group: (price, size, orders), as text.
pub fn grouped(
    levels: impl Iterator<Item = Level>,
    side: Side,
    n_sig: u32,
    mantissa: Option<u32>,
    limit: usize,
) -> Vec<(String, String, u64)> {
    let mut out: Vec<(BigDecimal, BigDecimal, u64)> = Vec::new();
    let zero = BigDecimal::from(0);
    for lv in levels {
        let p = lv.px.to_bigdecimal();
        if p <= zero {
            continue;
        }
        let (digits, scale) = p.as_bigint_and_exponent();
        let adjusted = digits.to_string().trim_start_matches('-').len() as i64 - 1 - scale;
        let exponent = adjusted + 1 - i64::from(n_sig);
        let unit = BigDecimal::new(1.into(), -exponent) * BigDecimal::from(mantissa.unwrap_or(1));
        let mode = if side == Side::Bid {
            RoundingMode::Floor
        } else {
            RoundingMode::Ceiling
        };
        let q = (&p / &unit).with_scale_round(0, mode) * &unit;
        let sz = lv.sz.to_bigdecimal();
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
        .map(|(q, s, n)| (number(&q), number(&s), n))
        .collect()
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
            let levels = datahose_hyperliquid::core::backend::l2_levels(book, side);
            grouped(levels, side, n_sig, sub.mantissa, sub.n_levels)
                .into_iter()
                .map(|(px, sz, n)| json!({"px": px, "sz": sz, "n": n}))
                .collect()
        }
    }
}

pub fn l2_book(sub: &Subscription, book: Option<&Book>, time_ms: i64) -> Value {
    let levels = [Side::Bid, Side::Ask].map(|side| Value::Array(side_levels(book, side, sub)));
    json!({"channel": "l2Book", "data": {"coin": sub.coin, "time": time_ms, "levels": levels}})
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

    #[test]
    fn subscriptions() {
        let s = parse_subscription(&json!({"type": "l2Book", "coin": "BTC"}), false)
            .unwrap()
            .unwrap();
        assert_eq!((s.n_levels, s.n_sig), (100, None));
        assert_eq!(
            parse_subscription(&json!({"type": "allMids"}), false),
            Ok(None)
        );
        let same = parse_subscription(&json!({"coin": "BTC", "type": "l2Book"}), false)
            .unwrap()
            .unwrap();
        assert_eq!(same.key, s.key);
        for (sub, says) in [
            (
                json!({"type": "l4Book", "coin": "BTC"}),
                "needs the proxy started on the l4 stream",
            ),
            (json!({"type": "l2Book"}), "no coin"),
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
            (json!("l2Book"), "Invalid subscription"),
        ] {
            let got = parse_subscription(&sub, false).unwrap_err();
            assert!(got.contains(says), "{sub}: {got}");
        }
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
}
