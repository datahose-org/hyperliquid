//! Values every stream shares: sides, addresses and levels (spec/api.md section 10.1).

use crate::{wire, Decimal};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::borrow::Cow;
use std::fmt;

/// The side of a book, an order or a trade's taker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Side {
    Bid = 0,
    Ask = 1,
}

impl Side {
    /// Both sides, bids first.
    pub const BOTH: [Side; 2] = [Side::Bid, Side::Ask];

    /// 0 for bids, 1 for asks.
    pub fn index(self) -> usize {
        self as usize
    }

    pub fn opposite(self) -> Self {
        match self {
            Self::Bid => Self::Ask,
            Self::Ask => Self::Bid,
        }
    }

    /// The wire's letter: `B` or `A`.
    pub fn letter(self) -> &'static str {
        match self {
            Self::Bid => "B",
            Self::Ask => "A",
        }
    }

    pub(crate) fn from_index(side: u8) -> Self {
        if side == 0 {
            Self::Bid
        } else {
            Self::Ask
        }
    }
}

impl Serialize for Side {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.letter())
    }
}

/// An account address. Its text is `0x` and 40 lowercase hex digits.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Address(pub [u8; 20]);

impl Address {
    /// The text, written into `buffer`.
    pub fn text<'a>(&self, buffer: &'a mut [u8; 42]) -> &'a str {
        hex_text(&self.0, buffer)
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text(&mut [0; 42]))
    }
}

impl fmt::Debug for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Address({self})")
    }
}

impl std::str::FromStr for Address {
    type Err = wire::Error;

    /// Any case, with `0x`.
    fn from_str(text: &str) -> wire::Result<Self> {
        text.strip_prefix("0x")
            .or_else(|| text.strip_prefix("0X"))
            .filter(|digits| digits.len() == 40)
            .and_then(|digits| hex::decode(digits).ok())
            .map(|bytes| Self(bytes.try_into().expect("20 bytes")))
            .ok_or_else(|| wire::protocol(format!("not an address: {text:?}")))
    }
}

impl Serialize for Address {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.text(&mut [0; 42]))
    }
}

/// `0x` and the bytes in lowercase hex, written into `buffer` (2 + 2 × the bytes long).
pub(crate) fn hex_text<'a, const N: usize>(bytes: &[u8], buffer: &'a mut [u8; N]) -> &'a str {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    assert_eq!(N, 2 + 2 * bytes.len(), "hex buffer size");
    buffer[..2].copy_from_slice(b"0x");
    for (i, byte) in bytes.iter().enumerate() {
        buffer[2 + 2 * i] = DIGITS[usize::from(byte >> 4)];
        buffer[3 + 2 * i] = DIGITS[usize::from(byte & 15)];
    }
    std::str::from_utf8(&buffer[..]).expect("ASCII hex")
}

impl From<wire::Address> for Address {
    fn from(bytes: wire::Address) -> Self {
        Self(bytes)
    }
}

impl Address {
    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }
}

/// A price level: its price, the total size resting there, and the number of orders. An L4
/// level is one price queue, its price the text of the queue's first order.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Level {
    pub px: Decimal,
    pub sz: Decimal,
    pub n: u32,
}

impl Serialize for Level {
    /// As the stream writes one: `[px, sz, n]`.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (&self.px, &self.sz, self.n).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Level {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (px, sz, n) = <(Cow<'de, str>, Cow<'de, str>, u32)>::deserialize(deserializer)?;
        Ok(Self {
            px: px.parse().map_err(serde::de::Error::custom)?,
            sz: sz.parse().map_err(serde::de::Error::custom)?,
            n,
        })
    }
}
