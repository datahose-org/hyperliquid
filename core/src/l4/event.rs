//! The events of an L4 block (spec/l4.md section 4) as typed fields. They become the stream's
//! text only when a program asks: `Display`, or serialized to the JSON of section 4.

use super::book::Symbol;
use crate::values::hex_text;
pub use crate::values::{Address, Side};
use crate::Decimal;
use serde::{ser::SerializeMap, Serialize, Serializer};
use serde_json::{value::RawValue, Value};
use std::{borrow::Cow, fmt, sync::Arc};

/// An event decoded from fields, or one the stream sent as the node's JSON text (l4.md
/// section 4: rare, when the encoding can't hold one of its values exactly).
#[derive(Clone, Debug, PartialEq)]
pub enum Event<T> {
    Fields(T),
    Raw(Value),
}

impl<T: Serialize> Serialize for Event<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Fields(event) => event.serialize(serializer),
            Self::Raw(value) => value.serialize(serializer),
        }
    }
}

impl Event<BookDiff> {
    pub fn coin(&self) -> Option<&str> {
        match self {
            Self::Fields(diff) => Some(&diff.coin),
            Self::Raw(value) => value.get("coin")?.as_str(),
        }
    }
}

impl Event<OrderStatus> {
    pub fn coin(&self) -> Option<&str> {
        match self {
            Self::Fields(status) => Some(&status.order.coin),
            Self::Raw(value) => value.get("order")?.get("coin")?.as_str(),
        }
    }
}

/// A name from an open set (`status`, `triggerCondition`, `orderType`, `tif`), held as the JSON
/// value the stream sends: a string, `tif` also `null`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Name(pub(super) Symbol);

impl Name {
    /// The name, or none for `null` (or a value that isn't a string).
    pub fn as_str(&self) -> Option<Cow<'_, str>> {
        let json = &*self.0;
        match json.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            Some(plain) if !plain.contains('\\') => Some(Cow::Borrowed(plain)),
            _ => serde_json::from_str(json).ok(),
        }
    }

    /// The JSON text, as the stream sends it.
    pub fn json(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Name({})", self.json())
    }
}

impl Serialize for Name {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        RawValue::from_string(self.json().to_owned())
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
}

/// A node timestamp: `2026-11-13T18:00:51.475405351`, with as many fractional digits as the node
/// wrote (l4.md section 7.1).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeTime {
    pub(super) ns: i64,
    pub(super) format: u8,
}

impl NodeTime {
    /// Nanoseconds since 1970-01-01 UTC.
    pub fn nanos(&self) -> i64 {
        self.ns
    }

    /// A node time's text (`2026-11-13T18:00:51.475405351`, 0 to 9 decimals), or none.
    pub fn parse(text: &str) -> Option<Self> {
        let bytes = text.as_bytes();
        let number = |range: std::ops::Range<usize>| -> Option<i64> {
            let digits = bytes.get(range)?;
            digits.iter().try_fold(0i64, |n, &b| {
                b.is_ascii_digit().then(|| n * 10 + i64::from(b - b'0'))
            })
        };
        let separators = [(4, b'-'), (7, b'-'), (10, b'T'), (13, b':'), (16, b':')];
        if bytes.len() < 19 || separators.iter().any(|&(i, c)| bytes[i] != c) {
            return None;
        }
        let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
        let (hour, minute, second) = (number(11..13)?, number(14..16)?, number(17..19)?);
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let days_in_month = match month {
            2 if leap => 29,
            2 => 28,
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        };
        if !(1..=12).contains(&month)
            || !(1..=days_in_month).contains(&day)
            || hour > 23
            || minute > 59
            || second > 59
        {
            return None;
        }
        let (fraction, format) = match &bytes[19..] {
            [] => (0, 0),
            [b'.', digits @ ..] if digits.len() <= 9 => {
                let value = if digits.is_empty() {
                    0
                } else {
                    number(20..bytes.len())?
                };
                (
                    value * 10i64.pow(9 - digits.len() as u32),
                    digits.len() as u8 + 1,
                )
            }
            _ => return None,
        };
        let seconds =
            days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second;
        // beyond 2262 the nanoseconds don't fit an i64
        let ns = seconds.checked_mul(1_000_000_000)?.checked_add(fraction)?;
        Some(Self { ns, format })
    }

    /// The text, written into `buffer`.
    pub fn text<'a>(&self, buffer: &'a mut [u8; 40]) -> &'a str {
        let seconds = self.ns.div_euclid(1_000_000_000);
        let fraction = self.ns.rem_euclid(1_000_000_000);
        let (days, of_day) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
        let (year, month, day) = civil_from_days(days);
        let mut out = Cursor(buffer, 0);
        if year < 0 {
            out.push(b'-');
        }
        out.number(year.unsigned_abs(), 4);
        out.push(b'-');
        out.number(month, 2);
        out.push(b'-');
        out.number(day, 2);
        out.push(b'T');
        out.number(of_day as u64 / 3600, 2);
        out.push(b':');
        out.number(of_day as u64 / 60 % 60, 2);
        out.push(b':');
        out.number(of_day as u64 % 60, 2);
        if self.format != 0 {
            out.push(b'.');
            let digits = usize::from(self.format - 1);
            out.number(fraction as u64 / 10u64.pow(9 - digits as u32), digits);
        }
        let end = out.1;
        std::str::from_utf8(&buffer[..end]).expect("ASCII time")
    }
}

struct Cursor<'a>(&'a mut [u8; 40], usize);

impl Cursor<'_> {
    fn push(&mut self, byte: u8) {
        self.0[self.1] = byte;
        self.1 += 1;
    }

    /// At least `width` digits, zero-padded.
    fn number(&mut self, mut value: u64, width: usize) {
        let mut digits = [0u8; 20];
        let mut n = 0;
        while value != 0 || n < width {
            digits[n] = b'0' + (value % 10) as u8;
            value /= 10;
            n += 1;
        }
        for &digit in digits[..n].iter().rev() {
            self.push(digit);
        }
    }
}

// Howard Hinnant's days_from_civil.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

// Howard Hinnant's days_from_civil, inverted: as the Python decoder's _civil_from_days.
fn civil_from_days(days: i64) -> (i64, u64, u64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u64;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u64;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

impl fmt::Display for NodeTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text(&mut [0; 40]))
    }
}

impl fmt::Debug for NodeTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeTime({self})")
    }
}

impl Serialize for NodeTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.text(&mut [0; 40]))
    }
}

/// A book diff: one order joins, changes or leaves the book.
#[derive(Clone, Debug, PartialEq)]
pub struct BookDiff {
    pub user: Address,
    pub oid: u64,
    pub coin: Arc<str>,
    pub side: Side,
    pub px: Decimal,
    pub raw_book_diff: RawBookDiff,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RawBookDiff {
    /// The order joins its queue: at the back, or directly in front of order `insert_before`.
    New {
        sz: Decimal,
        insert_before: Option<u64>,
    },
    /// The order's open size changes; its place in the queue stays.
    Update {
        orig_sz: Decimal,
        new_sz: Decimal,
    },
    Remove,
}

impl Serialize for BookDiff {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(6))?;
        map.serialize_entry("user", &self.user)?;
        map.serialize_entry("oid", &self.oid)?;
        map.serialize_entry("coin", &*self.coin)?;
        map.serialize_entry("side", self.side.letter())?;
        map.serialize_entry("px", &self.px)?;
        map.serialize_entry("raw_book_diff", &self.raw_book_diff)?;
        map.end()
    }
}

impl Serialize for RawBookDiff {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        struct New<'a>(&'a Decimal, Option<u64>);
        impl Serialize for New<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut map = serializer.serialize_map(None)?;
                map.serialize_entry("sz", self.0)?;
                if let Some(before) = self.1 {
                    map.serialize_entry("insertBefore", &before)?;
                }
                map.end()
            }
        }
        struct Update<'a>(&'a Decimal, &'a Decimal);
        impl Serialize for Update<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("origSz", self.0)?;
                map.serialize_entry("newSz", self.1)?;
                map.end()
            }
        }
        match self {
            Self::New { sz, insert_before } => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("new", &New(sz, *insert_before))?;
                map.end()
            }
            Self::Update { orig_sz, new_sz } => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("update", &Update(orig_sz, new_sz))?;
                map.end()
            }
            Self::Remove => serializer.serialize_str("remove"),
        }
    }
}

/// An order status: `open`, `filled`, `canceled`, ...
#[derive(Clone, Debug, PartialEq)]
pub struct OrderStatus {
    pub time: NodeTime,
    pub user: Address,
    pub status: Name,
    pub order: OrderDetails,
}

impl Serialize for OrderStatus {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(4))?;
        map.serialize_entry("time", &self.time)?;
        map.serialize_entry("user", &self.user)?;
        map.serialize_entry("status", &self.status)?;
        map.serialize_entry("order", &self.order)?;
        map.end()
    }
}

/// The order object of l4.md section 4, without its `user`.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderDetails {
    pub coin: Arc<str>,
    pub side: Side,
    pub limit_px: Decimal,
    pub sz: Decimal,
    pub oid: u64,
    /// Milliseconds since 1970-01-01 UTC.
    pub timestamp: i64,
    pub trigger_condition: Name,
    pub is_trigger: bool,
    pub trigger_px: Decimal,
    pub is_position_tpsl: bool,
    pub reduce_only: bool,
    pub order_type: Name,
    pub orig_sz: Decimal,
    pub tif: Name,
    pub cloid: Option<u128>,
}

impl OrderDetails {
    pub(super) fn serialize_with_user<S: Serializer>(
        &self,
        user: Option<&Address>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(15 + usize::from(user.is_some())))?;
        if let Some(user) = user {
            map.serialize_entry("user", user)?;
        }
        map.serialize_entry("coin", &*self.coin)?;
        map.serialize_entry("side", self.side.letter())?;
        map.serialize_entry("limitPx", &self.limit_px)?;
        map.serialize_entry("sz", &self.sz)?;
        map.serialize_entry("oid", &self.oid)?;
        map.serialize_entry("timestamp", &self.timestamp)?;
        map.serialize_entry("triggerCondition", &self.trigger_condition)?;
        map.serialize_entry("isTrigger", &self.is_trigger)?;
        map.serialize_entry("triggerPx", &self.trigger_px)?;
        map.serialize_entry("isPositionTpsl", &self.is_position_tpsl)?;
        map.serialize_entry("reduceOnly", &self.reduce_only)?;
        map.serialize_entry("orderType", &self.order_type)?;
        map.serialize_entry("origSz", &self.orig_sz)?;
        map.serialize_entry("tif", &self.tif)?;
        match self.cloid {
            Some(cloid) => map.serialize_entry("cloid", &cloid_text(cloid))?,
            None => map.serialize_entry("cloid", &())?,
        }
        map.end()
    }
}

/// A resting order's owner and its order object: serialized as the order object of l4.md
/// section 4 with `user` first, as `l4Book` gives it.
#[derive(Clone, Debug, PartialEq)]
pub struct UserOrder {
    pub user: Address,
    pub order: OrderDetails,
}

impl Serialize for UserOrder {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.order.serialize_with_user(Some(&self.user), serializer)
    }
}

impl Serialize for OrderDetails {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.serialize_with_user(None, serializer)
    }
}

/// A client order id's text: `0x` and 32 hex digits.
pub fn cloid_text(cloid: u128) -> String {
    format!("0x{cloid:032x}")
}

/// A trade of l2.md section 3 and l4.md section 4. `liq` and `dir` are only ever set by
/// [`Event::trade`] (a trade that carries them comes as [`Event::Raw`]).
#[derive(Clone, Debug, PartialEq)]
pub struct Trade {
    pub side: Side,
    pub px: Decimal,
    pub sz: Decimal,
    /// Milliseconds since 1970-01-01 UTC.
    pub time: i64,
    pub hash: Option<[u8; 32]>,
    pub tid: u64,
    /// Buyer and seller, where known.
    pub users: [Option<Address>; 2],
    /// On a liquidation: who was liquidated, at what mark price, how.
    pub liq: Option<Liquidation>,
    /// On a system trade (`tid` 0): what it was, e.g. `Spot Dust Conversion`.
    pub dir: Option<String>,
}

/// The `liq` of a liquidation's trade. The stream names the liquidated account `user` or
/// `liquidatedUser`.
#[derive(Clone, Debug, PartialEq)]
pub struct Liquidation {
    pub user: Option<Address>,
    pub mark_px: Option<Decimal>,
    pub method: Option<String>,
}

impl Event<Trade> {
    /// The trade, typed, from either form: none for a raw trade without the fields of l2.md
    /// section 3.
    pub fn trade(&self) -> Option<Trade> {
        match self {
            Self::Fields(trade) => Some(trade.clone()),
            Self::Raw(value) => Trade::from_value(value),
        }
    }
}

impl Trade {
    /// A trade object of l2.md section 3, as far as it has the fields; extra keys are left out.
    pub(crate) fn from_value(value: &Value) -> Option<Self> {
        let text = |v: &Value| v.as_str().and_then(|s| s.parse::<Decimal>().ok());
        let address = |v: &Value| v.as_str().and_then(|s| s.parse::<Address>().ok());
        let users = value.get("users")?.as_array()?;
        let [buyer, seller] = users.as_slice() else {
            return None;
        };
        let liq = value
            .get("liq")
            .and_then(Value::as_object)
            .map(|liq| Liquidation {
                user: liq
                    .get("user")
                    .or_else(|| liq.get("liquidatedUser"))
                    .and_then(address),
                mark_px: liq.get("markPx").and_then(text),
                method: liq.get("method").and_then(Value::as_str).map(str::to_owned),
            });
        Some(Self {
            side: match value.get("side")?.as_str()? {
                "B" => Side::Bid,
                "A" => Side::Ask,
                _ => return None,
            },
            px: text(value.get("px")?)?,
            sz: text(value.get("sz")?)?,
            time: value.get("time")?.as_i64()?,
            hash: match value.get("hash") {
                None | Some(Value::Null) => None,
                Some(hash) => Some(hash_bytes(hash.as_str()?)?),
            },
            tid: value.get("tid")?.as_u64()?,
            users: [address(buyer), address(seller)],
            liq,
            dir: value.get("dir").and_then(Value::as_str).map(str::to_owned),
        })
    }

    /// The typed trade when it serializes back to exactly `value` (the plain fields, the text
    /// as the stream wrote it): an L2 trade read from JSON.
    pub(crate) fn exact(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        let keys = ["side", "px", "sz", "time", "hash", "tid", "users"];
        if object.len() != keys.len() || !keys.iter().all(|k| object.contains_key(*k)) {
            return None;
        }
        let trade = Self::from_value(value)?;
        let users = object["users"].as_array()?;
        let same = trade.px.to_string() == object["px"].as_str()?
            && trade.sz.to_string() == object["sz"].as_str()?
            && object["time"].is_i64()
            && object["tid"].is_u64()
            && match &trade.hash {
                Some(hash) => object["hash"].as_str() == Some(hex_text(hash, &mut [0; 66])),
                None => object["hash"].is_null(),
            }
            && users
                .iter()
                .zip(&trade.users)
                .all(|(text, user)| match user {
                    Some(user) => text.as_str() == Some(user.text(&mut [0; 42])),
                    None => text.is_null(),
                });
        same.then_some(trade)
    }
}

fn hash_bytes(text: &str) -> Option<[u8; 32]> {
    let digits = text.strip_prefix("0x")?;
    let mut bytes = [0; 32];
    hex::decode_to_slice(digits, &mut bytes).ok()?;
    Some(bytes)
}

impl Serialize for Trade {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(7))?;
        map.serialize_entry("side", self.side.letter())?;
        map.serialize_entry("px", &self.px)?;
        map.serialize_entry("sz", &self.sz)?;
        map.serialize_entry("time", &self.time)?;
        match &self.hash {
            Some(hash) => map.serialize_entry("hash", hex_text(hash, &mut [0; 66]))?,
            None => map.serialize_entry("hash", &())?,
        }
        map.serialize_entry("tid", &self.tid)?;
        map.serialize_entry("users", &self.users)?;
        if let Some(liq) = &self.liq {
            map.serialize_entry("liq", liq)?;
        }
        if let Some(dir) = &self.dir {
            map.serialize_entry("dir", dir)?;
        }
        map.end()
    }
}

impl Serialize for Liquidation {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("user", &self.user)?;
        map.serialize_entry("markPx", &self.mark_px)?;
        map.serialize_entry("method", &self.method)?;
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use super::{Address, NodeTime};

    #[test]
    fn node_time_text() {
        for (ns, format, text) in [
            (0, 0, "1970-01-01T00:00:00"),
            (0, 1, "1970-01-01T00:00:00."),
            (1_796_102_700_120_000_000, 4, "2026-12-01T05:25:00.120"),
            (
                1_796_102_700_123_456_789,
                10,
                "2026-12-01T05:25:00.123456789",
            ),
            (951_782_400_000_000_001, 10, "2000-02-29T00:00:00.000000001"),
            (-1, 10, "1969-12-31T23:59:59.999999999"),
        ] {
            assert_eq!(NodeTime { ns, format }.to_string(), text);
            if ns >= 0 {
                assert_eq!(NodeTime::parse(text), Some(NodeTime { ns, format }));
            }
        }
    }

    #[test]
    fn address_text() {
        let text = "0x0123456789abcdef0123456789abcdef01234567";
        let address: Address = text.to_uppercase().parse().unwrap();
        assert_eq!(address.to_string(), text);
        assert_eq!(text.parse::<Address>().unwrap(), address);
        assert!("0x12".parse::<Address>().is_err());
    }
}
