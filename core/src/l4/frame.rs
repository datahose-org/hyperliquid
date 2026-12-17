use super::{
    add_time,
    book::{Fields, Market, Resting, Symbol},
    event::{Address, BookDiff, Event, Name, NodeTime, OrderStatus, RawBookDiff, Side, Trade},
    event_value, symbol, text, Decoded, Decoder, CANON_EVERY,
};
use crate::Decimal;
use crate::{
    wire::{self, decode, Error, Reader, Result},
    SIDE_ASK, SIDE_BID,
};
use indexmap::IndexMap;
use serde_json::Value;
use std::{borrow::Cow, collections::HashMap};

const DIFFS: u8 = 0;
const STATUSES: u8 = 1;
const HASHES: u8 = 2;
const TRADES: u8 = 3;

const DIFF_DICTIONARY: &[u8] = include_bytes!("../../dict/diffs.zdict");
const STATUS_DICTIONARY: &[u8] = include_bytes!("../../dict/statuses.zdict");

struct Section<'a> {
    market: usize,
    kind: u8,
    bytes: Cow<'a, [u8]>,
}

pub(super) fn decode_frame_payload(kind: u8, data: &[u8]) -> Result<Vec<u8>> {
    let dictionary = match kind {
        DIFFS => DIFF_DICTIONARY,
        STATUSES => STATUS_DICTIONARY,
        TRADES => &[],
        _ => return Err(decode("unexpected compressed section")),
    };
    let mut frame = Vec::with_capacity(data.len() + 4);
    frame.extend([0x28, 0xb5, 0x2f, 0xfd]);
    frame.extend(data);
    let bad_size = || decode("zstd section without valid content size");
    let size = zstd::zstd_safe::get_frame_content_size(&frame)
        .map_err(|_| bad_size())?
        .filter(|&n| n <= 1 << 28)
        .ok_or_else(bad_size)? as usize;
    let mut decoder = zstd::bulk::Decompressor::with_dictionary(dictionary)
        .map_err(|e| decode(format!("zstd dictionary: {e}")))?;
    let out = decoder
        .decompress(&frame, size)
        .map_err(|e| decode(format!("zstd section: {e}")))?;
    if out.len() != size {
        return Err(decode("zstd section size mismatch"));
    }
    Ok(out)
}

pub(super) fn decode_block(state: &mut Decoder, expected: u64, body: &[u8]) -> Result<Decoded> {
    let mut reader = Reader::new(body);
    let flags = reader.byte()?;
    let block = reader.varint()?;
    if block != expected {
        return Err(wire::decode(
            "frame header block differs from encoded block",
        ));
    }
    if state.block != 0 && state.block.checked_add(1) != Some(block) {
        return Err(wire::decode(format!(
            "gap: block {block} after {}",
            state.block
        )));
    }

    let ns = add_time(state.block_ns, reader.signed()?)?;
    let format = reader.byte()?;
    let time = time_text(ns, format)?;
    let ms = ns.div_euclid(1_000_000);
    let oid_base = state.oid_base.wrapping_add_signed(reader.signed()?);
    let tables = &mut state.tables;
    for _ in 0..reader.count()? {
        let index = usize::from(reader.byte()?);
        let text = reader.text()?;
        let table = tables
            .get_mut(index)
            .ok_or_else(|| wire::decode("unknown global table"))?;
        if index != 0 {
            event_value(text.as_bytes())?;
        } else if table.iter().any(|name| &**name == text) {
            return Err(wire::decode("duplicate market name in global table"));
        }
        table.push(text.into());
    }
    let raw_diffs = if flags & 4 != 0 {
        Some(
            line_events(reader.bytes()?)?
                .into_iter()
                .map(Event::Raw)
                .collect(),
        )
    } else {
        None
    };
    let raw_statuses = if flags & 8 != 0 {
        Some(
            line_events(reader.bytes()?)?
                .into_iter()
                .map(|event| Event::Raw(text::reduced_status(event)))
                .collect(),
        )
    } else {
        None
    };

    let mut sections = Vec::new();
    let mut hashes = HashMap::new();
    while !reader.empty() {
        let code = reader.varint()?;
        let kind = (code & 7) as u8;
        let market =
            usize::try_from(code >> 3).map_err(|_| wire::decode("market id out of range"))?;
        if market >= tables[0].len() {
            return Err(wire::decode("unknown market id"));
        }
        let enc = reader.byte()?;
        let payload = reader.bytes()?;
        if kind == HASHES {
            if enc != 0 || hashes.insert(market, Reader::new(payload)).is_some() {
                return Err(wire::decode("invalid status hash section"));
            }
        } else {
            let bytes = match enc {
                0 => Cow::Borrowed(payload),
                1 => Cow::Owned(decode_frame_payload(kind, payload)?),
                _ => return Err(wire::decode("unknown section encoding")),
            };
            sections.push(Section {
                market,
                kind,
                bytes,
            });
        }
    }

    let mut book_diffs = Vec::new();
    let mut moved = Vec::new();
    let mut order_statuses = Vec::new();
    let mut market_trades = IndexMap::new();
    let mut markets = state.markets.write().unwrap();
    markets.synced = false; // until the block is applied in full
    for section in sections.iter().filter(|s| s.kind == DIFFS) {
        let name = &tables[0][section.market];
        let market = market_mut(&mut markets, name);
        market.start(block, ms);
        market.orders_changed();
        let empty = market.is_empty();
        let result = diffs(
            market,
            name,
            block,
            oid_base,
            &section.bytes,
            &mut book_diffs,
            &mut moved,
        );
        if empty != market.is_empty() {
            state.books_revision = state.books_revision.wrapping_add(1);
        }
        result?;
    }
    for section in sections.iter().filter(|s| s.kind == STATUSES) {
        let name = &tables[0][section.market];
        let market = market_mut(&mut markets, name);
        market.start(block, ms);
        let info = StatusInfo {
            tables,
            name,
            block,
            ns,
            format,
            oid_base,
        };
        let empty = market.is_empty();
        let result = statuses(
            market,
            &info,
            &section.bytes,
            hashes.get_mut(&section.market),
            &mut order_statuses,
        );
        if empty != market.is_empty() {
            state.books_revision = state.books_revision.wrapping_add(1);
        }
        result?;
    }
    for hash in hashes.values() {
        hash.end()?;
    }
    for section in sections.iter().filter(|s| s.kind == TRADES) {
        let name = &tables[0][section.market];
        let market = market_mut(&mut markets, name);
        market_trades.insert(name.to_string(), trades(market, &section.bytes, ms)?);
    }
    for section in sections.iter().filter(|s| s.kind == DIFFS) {
        let name = &tables[0][section.market];
        markets
            .get_mut(&**name)
            .expect("decoded diff market")
            .finish(ms);
    }

    markets.synced = true;
    markets.block = Some(block);
    state.block = block;
    state.block_ns = ns;
    state.oid_base = oid_base;
    if block % CANON_EVERY == 0 {
        markets.retain(|name, market| !name.is_empty() && !market.is_empty());
        for market in markets.values_mut() {
            market.canonicalize();
        }
        state.block_ns = 0;
        state.oid_base = 0;
        state.tables = Default::default();
        state.tables[0].push("".into());
        drop(markets);
        crate::memory::release();
    }

    Ok(Decoded {
        block,
        time,
        diffs: raw_diffs.or_else(|| (flags & 1 != 0).then(|| ordered(book_diffs))),
        statuses: raw_statuses.or_else(|| (flags & 2 != 0).then(|| ordered(order_statuses))),
        trades: (flags & 16 != 0).then_some(market_trades),
        moved,
    })
}

fn market_mut<'a>(markets: &'a mut IndexMap<String, Market>, name: &str) -> &'a mut Market {
    let index = match markets.get_index_of(name) {
        Some(index) => index,
        None => markets.insert_full(name.into(), Market::default()).0,
    };
    &mut markets[index]
}

fn ordered<T>(mut records: Vec<(u128, T)>) -> Vec<T> {
    records.sort_by_key(|(pos, _)| *pos);
    records.into_iter().map(|(_, value)| value).collect()
}

fn node_time(ns: i64, format: u8) -> Result<NodeTime> {
    if format > 10 {
        return Err(decode("time format out of range"));
    }
    Ok(NodeTime { ns, format })
}

fn time_text(ns: i64, format: u8) -> Result<String> {
    Ok(node_time(ns, format)?.to_string())
}

fn line_events(line: &[u8]) -> Result<Vec<Value>> {
    let mut object = wire::read_object(line).map_err(decode)?;
    match object.shift_remove("events") {
        Some(Value::Array(events)) => Ok(events),
        _ => Err(decode("text line without events")),
    }
}

fn columns<const N: usize>(payload: &[u8]) -> Result<[Reader<'_>; N]> {
    let mut reader = Reader::new(payload);
    let present = reader.varint()?;
    if present >> N != 0 {
        return Err(decode("unexpected section column"));
    }
    let mut sizes = [0; N];
    for (i, size) in sizes.iter_mut().enumerate() {
        if present & (1 << i) != 0 {
            *size = reader.count()?;
        }
    }
    let mut result = [Reader::default(); N];
    for (column, size) in result.iter_mut().zip(sizes) {
        *column = Reader::new(reader.take(size)?);
    }
    reader.end()?;
    Ok(result)
}

fn check_columns<const N: usize>(columns: [Reader<'_>; N]) -> Result<()> {
    for column in columns {
        column.end()?;
    }
    Ok(())
}

fn checksum(name: &str, block: u64, what: &str, ours: u16, sent: u16) -> Result<()> {
    if ours == sent {
        return Ok(());
    }
    Err(Error::ChecksumMismatch(format!(
        "{what} {name} block {block}: server {sent}, ours {ours}"
    )))
}

fn diffs(
    market: &mut Market,
    name: &Symbol,
    block: u64,
    oid_base: u64,
    payload: &[u8],
    out: &mut Vec<(u128, Event<BookDiff>)>,
    moved: &mut Vec<(String, Side, Decimal)>,
) -> Result<()> {
    let [mut positions, mut ops, mut oids, mut users, mut addresses, mut prices, mut sizes, mut insert_before, mut raw, mut sum] =
        columns(payload)?;
    let (mut position, mut previous_new, mut previous_ref) = (0u128, oid_base, oid_base);
    while !ops.empty() {
        position += u128::from(positions.varint()?);
        let op = ops.byte()?;
        let kind = op & 3;
        let event = if kind == 3 {
            Event::Raw(event_value(raw.bytes()?)?)
        } else {
            if name.is_empty() {
                return Err(decode("numeric diff for an unnamed market"));
            }
            let delta = oids.signed()?;
            let oid = if kind == 0 {
                previous_new = previous_new.wrapping_add_signed(delta);
                previous_new
            } else {
                previous_ref.wrapping_add_signed(delta)
            };
            previous_ref = oid;
            let (user, side, price, known_size) = if kind != 0 && op & 8 != 0 {
                let order = market
                    .orders
                    .get(&oid)
                    .ok_or_else(|| decode("known order missing from book"))?;
                (
                    order.user,
                    order.side,
                    order.price.clone(),
                    Some(order.size.clone()),
                )
            } else {
                let side = if op & 4 == 0 { SIDE_BID } else { SIDE_ASK };
                let (_, user) = market.addresses.read(users.count()?, &mut addresses)?;
                let base = &mut market.diff_prices[usize::from(side)];
                let price = Decimal::price(&mut prices, &mut market.formats[0], *base)?;
                *base = price.value()?;
                (user, side, price, None)
            };

            let px = price.clone();
            let change = match kind {
                0 => {
                    let size =
                        Decimal::size(&mut sizes, &mut market.formats[1], &Decimal::ZERO, 1)?;
                    let before = if op & 16 == 0 {
                        None
                    } else {
                        let from_back = insert_before.count()?;
                        Some(if from_back == 0 {
                            oid.wrapping_add_signed(insert_before.signed()?)
                        } else {
                            market
                                .queue(side, price.key()?)
                                .iter()
                                .rev()
                                .nth(from_back - 1)
                                .copied()
                                .ok_or_else(|| decode("insertBefore index outside queue"))?
                        })
                    };
                    let new = RawBookDiff::New {
                        sz: size.clone(),
                        insert_before: before,
                    };
                    if let Some(old) = market
                        .orders
                        .get(&oid)
                        .filter(|old| old.side != side || old.price.key().ok() != price.key().ok())
                    {
                        // it rested elsewhere: add takes it out there
                        moved.push((
                            name.to_string(),
                            Side::from_index(old.side),
                            old.price.clone(),
                        ));
                    }
                    market.add(
                        oid,
                        Resting {
                            user,
                            side,
                            price,
                            size,
                        },
                        before,
                    )?;
                    market.new_orders.push(oid);
                    new
                }
                1 => {
                    let original = match known_size {
                        Some(size) => size,
                        None => {
                            Decimal::size(&mut sizes, &mut market.formats[1], &Decimal::ZERO, 1)?
                        }
                    };
                    let size = Decimal::size(&mut sizes, &mut market.formats[2], &original, -1)?;
                    let update = RawBookDiff::Update {
                        orig_sz: original,
                        new_sz: size.clone(),
                    };
                    market.update(oid, size)?;
                    update
                }
                _ => {
                    market.remove(oid)?;
                    RawBookDiff::Remove
                }
            };
            Event::Fields(BookDiff {
                user: Address(user),
                oid,
                coin: name.clone(),
                side: Side::from_index(side),
                px,
                raw_book_diff: change,
            })
        };
        out.push((position, event));
        position += 1;
    }
    checksum(
        name,
        block,
        "book checksum mismatch",
        market.book_sum,
        sum.u16()?,
    )?;
    check_columns([
        positions,
        ops,
        oids,
        users,
        addresses,
        prices,
        sizes,
        insert_before,
        raw,
        sum,
    ])
}

struct StatusInfo<'a> {
    tables: &'a [Vec<Symbol>; 6],
    name: &'a Symbol,
    block: u64,
    ns: i64,
    format: u8,
    oid_base: u64,
}

fn statuses(
    market: &mut Market,
    info: &StatusInfo<'_>,
    payload: &[u8],
    mut hashes: Option<&mut Reader<'_>>,
    out: &mut Vec<(u128, Event<OrderStatus>)>,
) -> Result<()> {
    let [mut positions, mut flags, mut oids, mut times, mut users, mut addresses, mut builders, mut status_ids, mut prices, mut sizes, mut timestamps, mut trigger_prices, mut enums, mut cloids, mut raw, mut sum] =
        columns(payload)?;
    let (mut position, mut oid) = (0u128, info.oid_base);
    let ms = info.ns.div_euclid(1_000_000);
    while !flags.empty() {
        position += u128::from(positions.varint()?);
        let flags = flags.varint()?;
        let event = if flags & 1 != 0 {
            let raw = raw.text()?;
            let event = Event::Raw(text::reduced_status(event_value(raw.as_bytes())?));
            if !info.name.is_empty() {
                if let Some((oid, order, status, fields)) = text::status_fields(raw) {
                    market.status(oid, order, &status, fields, ms);
                }
            }
            event
        } else {
            if info.name.is_empty() {
                return Err(decode("numeric status for an unnamed market"));
            }
            let side = if flags & 2 == 0 { SIDE_BID } else { SIDE_ASK };
            oid = oid.wrapping_add_signed(oids.signed()?);
            let (ns, format) = if flags & 64 != 0 {
                (info.ns, info.format)
            } else {
                let format = times.byte()?;
                (add_time(info.ns, times.signed()?)?, format)
            };
            let (uid, user) = if flags & 128 != 0 {
                let user = market.reference(oid)?.user;
                (market.status_addresses.intern(user), user)
            } else {
                market
                    .status_addresses
                    .read(users.count()?, &mut addresses)?
            };
            if flags & 32 != 0 {
                if let Some(hash) = hashes.as_deref_mut() {
                    hash.take(32)?;
                }
            }
            symbol(&info.tables[1], builders.count()?)?;
            let status = symbol(&info.tables[2], status_ids.count()?)?;
            let price = if flags & 256 != 0 {
                market.reference(oid)?.price.clone()
            } else {
                Decimal::price(
                    &mut prices,
                    &mut market.formats[3],
                    market.status_prices[usize::from(side)],
                )?
            };
            market.status_prices[usize::from(side)] = price.value()?;
            let size = if flags & 512 != 0 {
                market.reference(oid)?.size.clone()
            } else {
                Decimal::size(&mut sizes, &mut market.formats[4], &Decimal::ZERO, 1)?
            };
            let orig_size = Decimal::size(&mut sizes, &mut market.formats[5], &size, 1)?;
            let timestamp = add_time(ms, timestamps.signed()?)?;
            let condition = symbol(&info.tables[3], enums.count()?)?;
            let order_type = symbol(&info.tables[4], enums.count()?)?;
            let tif = symbol(&info.tables[5], enums.count()?)?;
            let base = if flags & 4 != 0 { price.value()? } else { 0 };
            let trigger_price = Decimal::price(&mut trigger_prices, &mut market.formats[6], base)?;
            let cloid = read_cloid(&mut market.status_addresses, uid, &mut cloids)?;
            let fields = Fields {
                timestamp,
                orig_size,
                trigger_price,
                flags: ((flags >> 2) & 7) as u8,
                cloid,
                condition,
                order_type,
                tif,
            };
            let order = Resting {
                user,
                side,
                price,
                size,
            };
            let event = Event::Fields(OrderStatus {
                time: node_time(ns, format)?,
                user: Address(user),
                status: Name(status.clone()),
                order: order.details(info.name.clone(), oid, &fields),
            });
            market.status(oid, order, &status, fields, ms);
            event
        };
        out.push((position, event));
        position += 1;
    }
    market.finish(ms);
    checksum(
        info.name,
        info.block,
        "order fields checksum mismatch",
        market.fields_sum,
        sum.u16()?,
    )?;
    check_columns([
        positions,
        flags,
        oids,
        times,
        users,
        addresses,
        builders,
        status_ids,
        prices,
        sizes,
        timestamps,
        trigger_prices,
        enums,
        cloids,
        raw,
        sum,
    ])
}

fn read_cloid(
    addresses: &mut super::book::Addresses,
    uid: usize,
    reader: &mut Reader<'_>,
) -> Result<Option<u128>> {
    let value = match reader.byte()? {
        0 => return Ok(None),
        1 => addresses
            .cloid(uid)?
            .wrapping_add_signed(i128::from(reader.signed()?)),
        2 => u128::from_be_bytes(reader.array()?),
        3 => {
            let previous = addresses.cloid(uid)?;
            let mask = reader.u16()?;
            let mut bytes = [0; 16];
            for (index, byte) in bytes.iter_mut().enumerate() {
                if mask & (1 << (15 - index)) != 0 {
                    *byte = reader.byte()?;
                }
            }
            previous ^ u128::from_be_bytes(bytes)
        }
        _ => return Err(decode("unknown cloid encoding")),
    };
    addresses.set_cloid(uid, value);
    Ok(Some(value))
}

fn trades(market: &Market, payload: &[u8], block_ms: i64) -> Result<Vec<Event<Trade>>> {
    let [mut flags, mut tids, mut prices, mut sizes, mut times, mut users, mut addresses, mut hashes, mut raw] =
        columns(payload)?;
    let mut trades = Vec::new();
    let (mut tid, mut price_base) = (0u64, 0);
    while !flags.empty() {
        let flags = flags.varint()?;
        let trade = if flags & 16 != 0 {
            match event_value(raw.bytes()?)? {
                trade @ Value::Object(_) => Event::Raw(trade),
                _ => return Err(decode("trade must be a JSON object")),
            }
        } else {
            tid = tid.wrapping_add_signed(tids.signed()?);
            let price = Decimal::from_delta(price_base, prices.signed()?.into(), prices.byte()?)?;
            price_base = price.value()?;
            let size = Decimal::read(&mut sizes, true)?;
            let time = add_time(block_ms, times.signed()?)?;
            let mut parties = [None, None];
            for (party, bit) in parties.iter_mut().zip([2, 4]) {
                if flags & bit != 0 {
                    let uid = users.count()?;
                    let address = if uid == 0 {
                        addresses.array()?
                    } else {
                        market.addresses.get(uid - 1)?
                    };
                    *party = Some(Address(address));
                }
            }
            let hash = if flags & 8 == 0 {
                None
            } else {
                Some(hashes.array()?)
            };
            Event::Fields(Trade {
                side: if flags & 1 == 0 { Side::Bid } else { Side::Ask },
                px: price,
                sz: size,
                time,
                hash,
                tid,
                users: parties,
                liq: None,
                dir: None,
            })
        };
        trades.push(trade);
    }
    check_columns([
        flags, tids, prices, sizes, times, users, addresses, hashes, raw,
    ])?;
    Ok(trades)
}
