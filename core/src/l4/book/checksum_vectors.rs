use super::{Decimal, Fields, Market, Resting};
use crate::{wire, SIDE_ASK, SIDE_BID};
use serde_json::Value;
use std::path::Path;

fn fields(row: &Value) -> Fields {
    let mut flags = 0;
    for (index, key) in ["isTrigger", "isPositionTpsl", "reduceOnly"]
        .into_iter()
        .enumerate()
    {
        if row[key].as_bool().unwrap() {
            flags |= 1 << index;
        }
    }
    Fields {
        timestamp: row["timestamp"].as_i64().unwrap(),
        orig_size: decimal(&row["origSz"]),
        trigger_price: decimal(&row["triggerPx"]),
        flags,
        cloid: row["cloid"]
            .as_str()
            .map(|s| u128::from_str_radix(&s[2..], 16).unwrap()),
        condition: row["triggerCondition"].to_string().into(),
        order_type: row["orderType"].to_string().into(),
        tif: row["tif"].to_string().into(),
    }
}

fn decimal(value: &Value) -> Decimal {
    Decimal::parse(value.as_str().unwrap(), true).unwrap()
}

fn order(row: &Value, price: &str) -> Resting {
    Resting {
        user: wire::address(row["user"].as_str().unwrap()).unwrap(),
        side: if row["side"] == "B" {
            SIDE_BID
        } else {
            SIDE_ASK
        },
        price: decimal(&row[price]),
        size: decimal(&row["sz"]),
    }
}

#[test]
fn wire_checksums() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    // The published crate omits the workspace fixtures.
    if !root.join("Cargo.toml").is_file() {
        return;
    }
    let input = std::fs::read(root.join("spec/vectors/l4/checksum.json")).unwrap();
    let v: Value = serde_json::from_slice(&input).unwrap();
    for row in v["decimals"].as_array().unwrap() {
        let value = decimal(&row["text"]);
        let mut bytes = Vec::new();
        value.hash_bytes(&mut bytes);
        assert_eq!(hex::encode(&bytes), row["bytes"].as_str().unwrap());
        assert_eq!(u64::from(bytes[8]), row["format"].as_u64().unwrap());
        assert_eq!(value.to_string(), row["text"].as_str().unwrap());
        assert_eq!(value.value().ok(), row["value"].as_u64());
    }
    for row in v["h16"].as_array().unwrap() {
        let bytes = hex::decode(row["bytes"].as_str().unwrap()).unwrap();
        assert_eq!(
            u64::from(wire::h32(&bytes) as u16),
            row["h16"].as_u64().unwrap()
        );
    }
    for row in v["orders"].as_array().unwrap() {
        let mut market = Market::default();
        let oid = row["oid"].as_u64().unwrap();
        market.orders.insert(oid, order(row, "px"));
        assert_eq!(
            u64::from(market.item(oid, row["ahead"].as_u64().unwrap())),
            row["h16"].as_u64().unwrap()
        );
    }
    for row in v["order_fields"].as_array().unwrap() {
        let hash = Market::field_item(row["oid"].as_u64().unwrap(), &fields(row), None);
        assert_eq!(u64::from(hash), row["h16"].as_u64().unwrap());
    }
    for row in v["trigger_orders"].as_array().unwrap() {
        let hash = Market::field_item(
            row["oid"].as_u64().unwrap(),
            &fields(row),
            Some(&order(row, "limitPx")),
        );
        assert_eq!(u64::from(hash), row["h16"].as_u64().unwrap());
    }
}
