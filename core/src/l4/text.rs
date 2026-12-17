use super::book::{Fields, Resting, Symbol};
use crate::wire;
use crate::Decimal;
use serde::de::{Deserialize, Deserializer, Error, MapAccess, Visitor};
use serde_json::{value::RawValue, Value};
use std::{collections::HashMap, fmt};

pub(super) fn reduced_status(mut event: Value) -> Value {
    if let Some(event) = event.as_object_mut() {
        event.shift_remove("hash");
        event.shift_remove("builder");
        if let Some(order) = event.get_mut("order").and_then(Value::as_object_mut) {
            order.shift_remove("children");
        }
    }
    event
}

pub(super) fn status_fields(raw: &str) -> Option<(u64, Resting, Symbol, Fields)> {
    let event: UniqueObject<'_> = serde_json::from_str(raw).ok()?;
    let order: UniqueObject<'_> = serde_json::from_str(event.get("order")?).ok()?;
    let user = plain_string(event.get("user")?)?;
    let user = wire::address(valid_hex(user, 40)?)?;
    let side = match plain_string(order.get("side")?)? {
        "B" => crate::SIDE_BID,
        "A" => crate::SIDE_ASK,
        _ => return None,
    };
    let price = Decimal::parse(plain_string(order.get("limitPx")?)?, false)?;
    let size = Decimal::parse(plain_string(order.get("sz")?)?, true)?;
    let oid = order.get("oid")?.parse().ok()?;
    let timestamp = order.get("timestamp")?.parse().ok()?;
    let status = event.get("status")?.into();
    let mut flags = 0;
    for (i, field) in ["isTrigger", "isPositionTpsl", "reduceOnly"]
        .into_iter()
        .enumerate()
    {
        match order.get(field)? {
            "true" => flags |= 1 << i,
            "false" => (),
            _ => return None,
        }
    }
    let cloid = match order.get("cloid") {
        None | Some("null") => None,
        Some(text) => Some(
            u128::from_str_radix(valid_hex(plain_string(text)?, 32)?.strip_prefix("0x")?, 16)
                .ok()?,
        ),
    };
    let fields = Fields {
        timestamp,
        orig_size: Decimal::parse(plain_string(order.get("origSz")?)?, true)?,
        trigger_price: Decimal::parse(plain_string(order.get("triggerPx")?)?, false)?,
        flags,
        cloid,
        condition: order.get("triggerCondition")?.into(),
        order_type: order.get("orderType")?.into(),
        tif: order.get("tif")?.into(),
    };
    Some((
        oid,
        Resting {
            user,
            side,
            price,
            size,
        },
        status,
        fields,
    ))
}

fn plain_string(raw: &str) -> Option<&str> {
    let value = raw.strip_prefix('"')?.strip_suffix('"')?;
    (!value.contains('\\')).then_some(value)
}

fn valid_hex(text: &str, len: usize) -> Option<&str> {
    let digits = text.strip_prefix("0x")?;
    (digits.len() == len
        && digits
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(text)
}

// The order fields checksum hashes the original JSON spellings, including any escapes.
struct UniqueObject<'a>(HashMap<String, &'a RawValue>);
impl<'a> UniqueObject<'a> {
    fn get(&self, key: &str) -> Option<&'a str> {
        self.0.get(key).map(|value| value.get())
    }
}

impl<'de> Deserialize<'de> for UniqueObject<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = UniqueObject<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<M: MapAccess<'de>>(
                self,
                mut map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                let mut values = HashMap::new();
                while let Some((key, value)) = map.next_entry()? {
                    if values.insert(key, value).is_some() {
                        return Err(M::Error::custom("duplicate key"));
                    }
                }
                Ok(UniqueObject(values))
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}
