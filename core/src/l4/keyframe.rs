use super::{
    book::{Addresses, Fields, Market, Resting, Symbol},
    Decoder, VERSION,
};
use crate::wire::{self, decode, Reader, Result};
use crate::Decimal;
use std::collections::HashSet;

pub(super) fn load(decoder: &mut Decoder, parts: wire::KeyframeParts<'_>) -> Result<()> {
    wire::check_keyframe_version(false, parts.version, VERSION)?;
    let global = parts
        .global
        .ok_or_else(|| decode("missing global keyframe part"))?;
    read_global(decoder, parts.block, &wire::unzstd(global)?)?;
    let mut markets = decoder.markets.write().unwrap();
    for (name, part) in parts.markets {
        let market = read_market(name, parts.block, &wire::unzstd(part)?)?;
        if markets.insert(name.to_owned(), market).is_some() {
            return Err(decode("duplicate market in L4 keyframe"));
        }
    }
    markets.synced = true;
    markets.block = Some(parts.block);
    Ok(())
}

fn magic(reader: &mut Reader<'_>, kind: &[u8; 5]) -> Result<()> {
    if reader.take(5)? != kind || reader.byte()? != 4 {
        return Err(decode("invalid keyframe part header"));
    }
    Ok(())
}

fn read_global(decoder: &mut Decoder, block: u64, bytes: &[u8]) -> Result<()> {
    let mut reader = Reader::new(bytes);
    magic(&mut reader, b"DHL4G")?;
    if reader.varint()? != block {
        return Err(decode("keyframe global block differs from document"));
    }
    decoder.block = block;
    decoder.block_ns = reader.signed()?;
    decoder.oid_base = reader.varint()?;
    for (index, table) in decoder.tables.iter_mut().enumerate() {
        for _ in 0..reader.count()? {
            let text = reader.text()?;
            if index != 0 {
                super::event_value(text.as_bytes())?;
            }
            table.push(text.into());
        }
    }
    if decoder.tables[0]
        .first()
        .is_none_or(|name| !name.is_empty())
    {
        return Err(decode(
            "keyframe market table must start with an empty name",
        ));
    }
    let distinct: HashSet<_> = decoder.tables[0].iter().collect();
    if distinct.len() != decoder.tables[0].len() {
        return Err(decode("duplicate market in keyframe table"));
    }
    reader.end()
}

fn read_addresses(reader: &mut Reader<'_>) -> Result<Addresses> {
    let count = reader.count()?;
    let mut addresses = Addresses::default();
    for _ in 0..count {
        let id = reader.count()?;
        let address = reader.array()?;
        reader.varint()?; // last use, not needed for decoding
        let cloid = if reader.byte()? != 0 {
            Some(u128::from_be_bytes(reader.array()?))
        } else {
            None
        };
        addresses.insert_at(id, address, cloid)?;
    }
    Ok(addresses)
}

fn read_fields(
    columns: &mut [Reader<'_>],
    symbols: &[Symbol],
    size: &Decimal,
    time: &mut i64,
) -> Result<Fields> {
    let flags = columns[0].byte()?;
    *time = super::add_time(*time, columns[1].signed()?)?;
    let orig_size = if flags & 16 == 0 {
        Decimal::read(&mut columns[2], true)?
    } else {
        size.clone()
    };
    let mut symbol = || super::symbol(symbols, columns[3].count()?);
    let (condition, order_type, tif) = (symbol()?, symbol()?, symbol()?);
    let trigger_price = Decimal::read(&mut columns[4], false)?;
    let cloid = if flags & 8 != 0 {
        Some(u128::from_be_bytes(columns[5].array()?))
    } else {
        None
    };
    Ok(Fields {
        timestamp: *time,
        orig_size,
        trigger_price,
        flags: flags & 7,
        cloid,
        condition,
        order_type,
        tif,
    })
}

struct LevelRow {
    side: u8,
    price: Decimal,
    queue: Vec<usize>,
}

fn read_market(name: &str, block: u64, bytes: &[u8]) -> Result<Market> {
    let mut reader = Reader::new(bytes);
    magic(&mut reader, b"DHL4C")?;
    if reader.text()? != name || reader.varint()? != block {
        return Err(decode(format!(
            "keyframe part for {name} has the wrong market or block"
        )));
    }
    let mut market = Market {
        diff_prices: [reader.varint()?, reader.varint()?],
        status_prices: [reader.varint()?, reader.varint()?],
        formats: reader.array()?,
        addresses: read_addresses(&mut reader)?,
        status_addresses: read_addresses(&mut reader)?,
        ..Market::default()
    };
    if market.formats.iter().any(|&f| f > 19) {
        return Err(decode("bad keyframe decimal format"));
    }
    let mut symbols = Vec::new();
    for _ in 0..reader.count()? {
        let text = reader.text()?;
        super::event_value(text.as_bytes())?;
        symbols.push(text.into());
    }
    let mut users = Vec::new();
    for _ in 0..reader.count()? {
        users.push(reader.array()?);
    }
    let (level_count, order_count, trigger_count) =
        (reader.count()?, reader.count()?, reader.count()?);
    let mut columns = [Reader::default(); 27];
    for column in &mut columns {
        *column = Reader::new(reader.bytes()?);
    }
    reader.end()?;

    let mut levels = Vec::new();
    let mut previous_price = [0; 2];
    let mut previous_level = None;
    for _ in 0..level_count {
        let side = read_side(&mut columns[0])?;
        let base = &mut previous_price[usize::from(side)];
        let price = Decimal::from_delta(*base, columns[1].signed()?.into(), columns[2].byte()?)?;
        *base = price.value()?;
        let key = (side, price.key()?);
        if previous_level.is_some_and(|previous| previous >= key) {
            return Err(decode("keyframe levels out of order"));
        }
        previous_level = Some(key);
        levels.push(LevelRow {
            side,
            price,
            queue: Vec::new(),
        });
    }

    let (mut oid, mut time) = (0u64, 0);
    let mut orders = Vec::new();
    for index in 0..order_count {
        let delta = columns[3].varint()?;
        let next = oid.wrapping_add(delta);
        if index != 0 && next <= oid {
            return Err(decode("keyframe order ids out of order"));
        }
        oid = next;
        let level = levels
            .get_mut(columns[4].count()?)
            .ok_or_else(|| decode("unknown keyframe level"))?;
        level.queue.push(index);
        let user = market.addresses.get(columns[5].count()?)?;
        let size_value = columns[6].varint()?;
        let size = Decimal::read_parts(size_value, columns[7].byte()?, &mut columns[6], true)?;
        let fields = read_fields(&mut columns[15..21], &symbols, &size, &mut time)?;
        let order = Resting {
            user,
            side: level.side,
            price: level.price.clone(),
            size,
        };
        orders.push((oid, order, fields));
    }
    for _ in 0..columns[8].count()? {
        let index = columns[8].count()?;
        let (_, order, _) = orders
            .get_mut(index)
            .ok_or_else(|| decode("unknown keyframe order"))?;
        let price = Decimal::read(&mut columns[8], false)?;
        if price.key()? != order.price.key()? {
            return Err(decode("keyframe order price differs from level"));
        }
        order.price = price;
    }
    for _ in 0..columns[9].count()? {
        let level = levels
            .get_mut(columns[9].count()?)
            .ok_or_else(|| decode("unknown keyframe queue"))?;
        let count = columns[9].count()?;
        if count != level.queue.len() {
            return Err(decode("keyframe queue has wrong length"));
        }
        let queue: Vec<_> = (0..count)
            .map(|_| columns[9].count())
            .collect::<Result<_>>()?;
        let mut sorted = queue.clone();
        sorted.sort_unstable();
        let mut original = level.queue.clone();
        original.sort_unstable();
        if sorted != original {
            return Err(decode("keyframe queue does not match level"));
        }
        level.queue = queue;
    }
    let mut orders: Vec<_> = orders.into_iter().map(Some).collect();
    for level in levels {
        for index in level.queue {
            let (oid, order, fields) = orders[index]
                .take()
                .ok_or_else(|| decode("duplicate keyframe order"))?;
            market.add(oid, order, None)?;
            market.set_fields(oid, fields);
        }
    }

    oid = 0;
    for index in 0..trigger_count {
        let next = oid.wrapping_add(columns[10].varint()?);
        if index != 0 && next <= oid {
            return Err(decode("keyframe trigger ids out of order"));
        }
        oid = next;
        let user_index = columns[11].count()?;
        let user = if user_index & 1 != 0 {
            market.addresses.get(user_index >> 1)?
        } else {
            *users
                .get(user_index >> 1)
                .ok_or_else(|| decode("unknown keyframe trigger user"))?
        };
        let side = read_side(&mut columns[12])?;
        let price = Decimal::read(&mut columns[13], false)?;
        let size = Decimal::read(&mut columns[14], true)?;
        let fields = read_fields(&mut columns[21..27], &symbols, &size, &mut time)?;
        market.add_trigger(
            oid,
            Resting {
                user,
                side,
                price,
                size,
            },
            fields,
        );
    }
    for column in columns {
        column.end()?;
    }
    Ok(market)
}

fn read_side(reader: &mut Reader<'_>) -> Result<u8> {
    let side = reader.byte()?;
    if side > crate::SIDE_ASK {
        return Err(decode("invalid order side"));
    }
    Ok(side)
}
