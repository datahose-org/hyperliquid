//! Prices and sizes as the streams send them (spec/api.md section 10.1).

use crate::wire::{decode, zigzag, Reader, Result};
use num_bigint::BigUint;
use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

const LIMIT: u64 = 1 << 60;
const EXACT: u8 = 255;
const FRACTION: u8 = 18;

/// A price or size exactly as the stream sends it: its text ([`Display`](fmt::Display), and
/// serialized) is the stream's, `"100000.0"` stays `"100000.0"`. Equality, hashing and order
/// are by value (`"1.5"` equals `"1.50"`). Reading one costs no allocation for the numbers the
/// stream sends; only its text costs work.
#[derive(Clone)]
pub struct Decimal(Repr);

#[derive(Clone, Debug)]
enum Repr {
    /// The value in units of the last digit, and the format: 0 for no point, else 1 + the
    /// number of decimals.
    Number(u64, u8),
    /// Text that doesn't fit a number: kept as sent.
    Exact(Box<str>),
}

impl Decimal {
    pub(crate) const ZERO: Self = Self(Repr::Number(0, 0));
    pub(crate) const ZERO_PRICE: Self = Self(Repr::Number(0, 2));

    /// The value, for exact arithmetic.
    pub fn to_bigdecimal(&self) -> bigdecimal::BigDecimal {
        match &self.0 {
            Repr::Number(value, format) => {
                bigdecimal::BigDecimal::new((*value).into(), i64::from(scale(*format)))
            }
            Repr::Exact(text) => {
                // Text a program gave may leave out a digit on one side of the point.
                let text = text.strip_suffix('.').unwrap_or(text);
                let text = if text.starts_with('.') {
                    format!("0{text}")
                } else {
                    text.into()
                };
                text.parse().expect("validated exact decimal")
            }
        }
    }

    pub(crate) fn is_zero_number(&self) -> bool {
        matches!(self.0, Repr::Number(0, _))
    }

    pub(crate) fn number(value: u64, format: u8) -> Result<Self> {
        // Format 1 would write a point with no fractional digits.
        if value >= LIMIT || format > FRACTION + 1 {
            return Err(decode("decimal value or format out of range"));
        }
        Ok(Self(Repr::Number(value, format)))
    }

    pub(crate) fn value(&self) -> Result<u64> {
        match &self.0 {
            Repr::Number(value, _) => Ok(*value),
            Repr::Exact(_) => Err(decode("exact text used as a number")),
        }
    }

    pub(crate) fn key(&self) -> Result<u128> {
        match &self.0 {
            Repr::Number(value, format) => {
                Ok(u128::from(*value) * 10u128.pow(u32::from(FRACTION - scale(*format))))
            }
            Repr::Exact(_) => Err(decode("exact text used as a price")),
        }
    }

    /// The key of a book's price queue for this price: its value.
    pub(crate) fn lookup(&self) -> Option<u128> {
        match &self.0 {
            Repr::Number(..) => self.scaled(),
            Repr::Exact(text) => Self::lookup_key(text),
        }
    }

    fn lookup_key(text: &str) -> Option<u128> {
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        if (whole.is_empty() && fraction.is_empty())
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let whole = whole.trim_start_matches('0');
        let whole = if whole.is_empty() { "0" } else { whole };
        let fraction = fraction.trim_end_matches('0');
        let normalized = if fraction.is_empty() {
            whole.to_owned()
        } else {
            format!("{whole}.{fraction}")
        };
        Self::parse(&normalized, false)?.key().ok()
    }

    pub(crate) fn parse(text: &str, allow_exact: bool) -> Option<Self> {
        let (whole, fraction) = match text.split_once('.') {
            Some((whole, fraction))
                if !fraction.is_empty() && fraction.len() <= usize::from(FRACTION) =>
            {
                (whole, Some(fraction))
            }
            Some(_) => return None,
            None => (text, None),
        };
        if whole.is_empty() || (whole.len() > 1 && whole.starts_with('0')) {
            return None;
        }
        let digits = whole.bytes().chain(fraction.unwrap_or("").bytes());
        if !digits.clone().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let value = digits.into_iter().try_fold(0u64, |n, b| {
            n.checked_mul(10)?.checked_add(u64::from(b - b'0'))
        });
        if let Some(value) = value.filter(|&n| n < LIMIT) {
            Some(Self(Repr::Number(
                value,
                fraction.map_or(0, |s| s.len() as u8 + 1),
            )))
        } else if allow_exact && text.len() <= 80 {
            Some(Self(Repr::Exact(text.into())))
        } else {
            None
        }
    }

    pub(crate) fn hash_bytes(&self, bytes: &mut Vec<u8>) {
        match &self.0 {
            Repr::Number(value, format) => {
                bytes.extend(value.to_le_bytes());
                bytes.push(*format);
            }
            Repr::Exact(text) => {
                bytes.extend([0; 8]);
                bytes.push(EXACT);
                bytes.extend(text.as_bytes());
            }
        }
    }

    pub(crate) fn read(reader: &mut Reader<'_>, allow_exact: bool) -> Result<Self> {
        let value = reader.varint()?;
        let format = reader.byte()?;
        Self::read_parts(value, format, reader, allow_exact)
    }

    pub(crate) fn read_parts(
        value: u64,
        format: u8,
        text: &mut Reader<'_>,
        allow_exact: bool,
    ) -> Result<Self> {
        if allow_exact && format == EXACT && value == 0 {
            Self::parse(text.text()?, true).ok_or_else(|| decode("invalid exact decimal"))
        } else {
            Self::number(value, format)
        }
    }

    pub(crate) fn price(reader: &mut Reader<'_>, memory: &mut u8, base: u64) -> Result<Self> {
        let code = reader.varint()?;
        if code & 1 != 0 {
            *memory = reader.byte()?;
        }
        Self::from_delta(base, i128::from(zigzag(code >> 1)), *memory)
    }

    pub(crate) fn size(
        reader: &mut Reader<'_>,
        memory: &mut u8,
        base: &Self,
        sign: i128,
    ) -> Result<Self> {
        let code = reader.varint()?;
        if code & 1 != 0 {
            let format = reader.byte()?;
            if format == EXACT {
                if code != 1 {
                    return Err(decode("exact size has a numeric delta"));
                }
                return Self::read_parts(0, format, reader, true);
            }
            *memory = format;
        }
        Self::from_delta(base.value()?, sign * i128::from(zigzag(code >> 1)), *memory)
    }

    pub(crate) fn from_delta(base: u64, delta: i128, format: u8) -> Result<Self> {
        let value = u64::try_from(i128::from(base) + delta)
            .map_err(|_| decode("decimal delta out of range"))?;
        Self::number(value, format)
    }

    /// The total of `sizes`, exactly, with as many decimals as the longest of them.
    pub(crate) fn sum<'a>(sizes: impl Iterator<Item = &'a Self> + Clone) -> Self {
        if let Some(total) = Self::sum_numbers(sizes.clone()) {
            return total;
        }
        let mut total = BigUint::default();
        let mut precision = 0;
        for size in sizes {
            let (number, digits) = match &size.0 {
                Repr::Number(number, format) => (BigUint::from(*number), scale(*format)),
                Repr::Exact(text) => {
                    let fraction = text.split_once('.').map_or(0, |(_, s)| s.len() as u8);
                    let digits = text.replace('.', "");
                    (
                        BigUint::parse_bytes(digits.as_bytes(), 10).expect("validated exact size"),
                        fraction,
                    )
                }
            };
            if digits > precision {
                total *= BigUint::from(10u8).pow(u32::from(digits - precision));
                precision = digits;
            }
            total += number * BigUint::from(10u8).pow(u32::from(precision - digits));
        }
        let text = format_digits(&total.to_string(), precision, precision != 0);
        Self::parse(&text, true).unwrap_or_else(|| Self(Repr::Exact(text.into())))
    }

    /// The total without allocating, when every size is a number and the total fits one.
    fn sum_numbers<'a>(sizes: impl Iterator<Item = &'a Self> + Clone) -> Option<Self> {
        let mut precision = 0;
        for size in sizes.clone() {
            match size.0 {
                Repr::Number(_, format) => precision = precision.max(scale(format)),
                Repr::Exact(_) => return None,
            }
        }
        let mut total: u128 = 0;
        for size in sizes {
            let Repr::Number(value, format) = size.0 else {
                return None;
            };
            let shifted = u128::from(value) * 10u128.pow(u32::from(precision - scale(format)));
            total = total.checked_add(shifted)?;
        }
        let total = u64::try_from(total).ok().filter(|&t| t < LIMIT)?;
        Some(Self(Repr::Number(
            total,
            if precision == 0 { 0 } else { precision + 1 },
        )))
    }

    /// True for exactly the text `"0"`: L2's removal marker (spec/l2.md section 2).
    pub(crate) fn is_text_zero(&self) -> bool {
        matches!(self.0, Repr::Number(0, 0))
    }

    /// The nearest `f64`: for drawing and statistics, never for arithmetic that must be exact.
    pub fn to_f64(&self) -> f64 {
        const POWERS: [f64; 19] = [
            1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
            1e16, 1e17, 1e18,
        ];
        match &self.0 {
            // Both exact in an f64, so one division rounds correctly.
            Repr::Number(value, format) if *value < 1 << 53 => {
                *value as f64 / POWERS[usize::from(scale(*format))]
            }
            _ => self
                .text(&mut [0; 40])
                .trim_end_matches('.')
                .parse()
                .unwrap_or(f64::NAN),
        }
    }
}

impl std::str::FromStr for Decimal {
    type Err = crate::wire::Error;

    /// Any decimal the streams may send: digits with at most one `.`.
    fn from_str(text: &str) -> Result<Self> {
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        if (whole.is_empty() && fraction.is_empty())
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return Err(crate::wire::protocol(format!("not a decimal: {text:?}")));
        }
        Ok(Self::parse(text, true).unwrap_or_else(|| Self(Repr::Exact(text.into()))))
    }
}

impl Decimal {
    /// The value in units of 10^-18, for a number.
    fn scaled(&self) -> Option<u128> {
        match self.0 {
            Repr::Number(value, format) => {
                Some(u128::from(value) * 10u128.pow(u32::from(FRACTION - scale(format))))
            }
            Repr::Exact(_) => None,
        }
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Decimal {}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.scaled(), other.scaled()) {
            (Some(left), Some(right)) => left.cmp(&right),
            _ => self.to_bigdecimal().cmp(&other.to_bigdecimal()),
        }
    }
}

impl Hash for Decimal {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // By value, so equal decimals hash alike: the digits without trailing zeros, and scale.
        let (mut digits, mut scale) = match &self.0 {
            Repr::Number(value, format) => (u128::from(*value), i64::from(scale(*format))),
            Repr::Exact(_) => {
                let (digits, scale) = self.to_bigdecimal().normalized().into_bigint_and_exponent();
                match u128::try_from(digits) {
                    Ok(digits) => (digits, scale),
                    Err(digits) => return digits.into_original().hash(state),
                }
            }
        };
        // the same normal form as BigDecimal::normalized: no trailing zero digits at all
        while digits != 0 && digits % 10 == 0 {
            digits /= 10;
            scale -= 1;
        }
        if digits == 0 {
            scale = 0;
        }
        (digits, scale).hash(state);
    }
}

fn scale(format: u8) -> u8 {
    format.saturating_sub(1)
}

fn format_digits(digits: &str, scale: u8, point: bool) -> String {
    if !point {
        return digits.to_owned();
    }
    let scale = usize::from(scale);
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{whole}.{fraction}")
}

impl Decimal {
    /// The text, written into `buffer` unless it is held as text.
    pub fn text<'a>(&'a self, buffer: &'a mut [u8; 40]) -> &'a str {
        let (mut rest, format) = match &self.0 {
            Repr::Number(number, format) => (*number, *format),
            Repr::Exact(text) => return text,
        };
        // At most 19 digits (below 2^60), a point and a leading zero: written from the back.
        let fraction = usize::from(scale(format));
        let mut start = buffer.len();
        let mut digits = 0;
        while rest != 0 || digits <= fraction {
            if fraction != 0 && digits == fraction {
                start -= 1;
                buffer[start] = b'.';
            }
            start -= 1;
            buffer[start] = b'0' + (rest % 10) as u8;
            rest /= 10;
            digits += 1;
        }
        std::str::from_utf8(&buffer[start..]).expect("ASCII digits")
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text(&mut [0; 40]))
    }
}

impl fmt::Debug for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Decimal({self})")
    }
}

impl serde::Serialize for Decimal {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.text(&mut [0; 40]))
    }
}

#[cfg(test)]
mod tests {
    use super::Decimal;

    #[test]
    fn text() {
        for (value, format, text) in [
            (0, 0, "0"),
            (7, 0, "7"),
            (0, 2, "0.0"),
            (5, 2, "0.5"),
            (1_000_000, 2, "100000.0"),
            (1, 19, "0.000000000000000001"),
            ((1 << 60) - 1, 19, "1.152921504606846975"),
            ((1 << 60) - 1, 0, "1152921504606846975"),
            (12_345, 4, "12.345"),
        ] {
            assert_eq!(Decimal::number(value, format).unwrap().to_string(), text);
            assert_eq!(Decimal::parse(text, false).unwrap().to_string(), text);
        }
        let exact = "123456789012345678901234567890.5";
        let exact_value = Decimal::parse(exact, true).unwrap();
        assert_eq!(exact_value.to_string(), exact);
        assert_eq!(exact_value.to_bigdecimal().to_string(), exact);
        let number = Decimal::number(12_345, 4).unwrap();
        assert_eq!(number.to_bigdecimal().to_string(), "12.345");
    }
}
