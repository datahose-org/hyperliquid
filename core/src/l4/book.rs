use super::event::{self, Name, OrderDetails, Side, UserOrder};
use crate::wire::{self, Address, Result, Shelf, Store};
use crate::{Decimal, Level, SIDE_ASK, SIDE_BID};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLockReadGuard};

pub(super) type Symbol = Arc<str>;

#[derive(Clone, Debug)]
pub(super) struct Fields {
    pub timestamp: i64,
    pub orig_size: Decimal,
    pub trigger_price: Decimal,
    pub flags: u8,
    pub cloid: Option<u128>,
    pub condition: Symbol,
    pub order_type: Symbol,
    pub tif: Symbol,
}

impl Fields {
    fn defaults(order: &Resting, block_ms: i64) -> Self {
        Self {
            timestamp: block_ms,
            orig_size: order.size.clone(),
            trigger_price: Decimal::ZERO_PRICE,
            flags: 0,
            cloid: None,
            condition: "\"N/A\"".into(),
            order_type: "\"Limit\"".into(),
            tif: if order.user == [255; 20] {
                "\"Alo\""
            } else {
                "\"Gtc\""
            }
            .into(),
        }
    }

    fn hash_bytes(&self, bytes: &mut Vec<u8>) {
        bytes.extend(self.timestamp.to_le_bytes());
        self.orig_size.hash_bytes(bytes);
        self.trigger_price.hash_bytes(bytes);
        bytes.push(self.flags | if self.cloid.is_some() { 8 } else { 0 });
        bytes.extend(self.cloid.unwrap_or(0).to_le_bytes());
        for symbol in [&self.condition, &self.order_type, &self.tif] {
            bytes.extend((symbol.len() as u32).to_le_bytes());
            bytes.extend(symbol.as_bytes());
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct Resting {
    pub user: Address,
    pub side: u8,
    pub price: Decimal,
    pub size: Decimal,
}

impl Resting {
    fn value(&self, oid: u64, timestamp: i64) -> Order {
        Order {
            oid,
            user: event::Address(self.user),
            side: Side::from_index(self.side),
            px: self.price.clone(),
            sz: self.size.clone(),
            timestamp,
        }
    }

    pub fn details(&self, coin: Arc<str>, oid: u64, fields: &Fields) -> OrderDetails {
        OrderDetails {
            coin,
            side: Side::from_index(self.side),
            limit_px: self.price.clone(),
            sz: self.size.clone(),
            oid,
            timestamp: fields.timestamp,
            trigger_condition: Name(fields.condition.clone()),
            is_trigger: fields.flags & 1 != 0,
            trigger_px: fields.trigger_price.clone(),
            is_position_tpsl: fields.flags & 2 != 0,
            reduce_only: fields.flags & 4 != 0,
            order_type: Name(fields.order_type.clone()),
            orig_sz: fields.orig_size.clone(),
            tif: Name(fields.tif.clone()),
            cloid: fields.cloid,
        }
    }

    fn hash_bytes(&self, bytes: &mut Vec<u8>) {
        bytes.extend(self.user);
        bytes.push(self.side);
        self.price.hash_bytes(bytes);
        self.size.hash_bytes(bytes);
    }
}

/// A resting order, or a trigger order waiting for its trigger.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Order {
    pub oid: u64,
    pub user: event::Address,
    pub side: Side,
    /// The limit price.
    pub px: Decimal,
    /// The size left.
    pub sz: Decimal,
    /// When the order was placed, in milliseconds since 1970-01-01 UTC (a trigger order that
    /// fired: the block it fired in).
    pub timestamp: i64,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Addresses {
    by_id: HashMap<usize, (Address, Option<u128>)>,
    next_id: usize,
    ids: HashMap<Address, usize>,
}

impl Addresses {
    pub fn insert(&mut self, address: Address, cloid: Option<u128>) -> usize {
        let id = self.next_id;
        self.by_id.insert(id, (address, cloid));
        self.ids.insert(address, id);
        self.next_id += 1;
        id
    }

    pub fn insert_at(&mut self, id: usize, address: Address, cloid: Option<u128>) -> Result<()> {
        if id > isize::MAX as usize || self.by_id.insert(id, (address, cloid)).is_some() {
            return Err(wire::decode("invalid keyframe address id"));
        }
        self.next_id = self.next_id.max(id + 1);
        self.ids.insert(address, id);
        Ok(())
    }

    pub fn intern(&mut self, address: Address) -> usize {
        match self.ids.get(&address) {
            Some(&id) => id,
            None => self.insert(address, None),
        }
    }

    pub fn read(
        &mut self,
        id: usize,
        addresses: &mut wire::Reader<'_>,
    ) -> Result<(usize, Address)> {
        if id != 0 {
            return Ok((id - 1, self.get(id - 1)?));
        }
        let address = addresses.array()?;
        Ok((self.insert(address, None), address))
    }

    pub fn get(&self, id: usize) -> Result<Address> {
        self.by_id
            .get(&id)
            .map(|&(addr, _)| addr)
            .ok_or_else(|| wire::decode("unknown address id"))
    }

    pub fn cloid(&self, id: usize) -> Result<u128> {
        self.by_id
            .get(&id)
            .and_then(|x| x.1)
            .ok_or_else(|| wire::decode("missing previous cloid"))
    }

    pub fn set_cloid(&mut self, id: usize, value: u128) {
        self.by_id.get_mut(&id).expect("known status user").1 = Some(value);
    }
}

#[derive(Clone, Default, Debug)]
pub(crate) struct Market {
    pub(super) addresses: Addresses,
    pub(super) status_addresses: Addresses,
    pub(super) orders: HashMap<u64, Resting>,
    pub(super) queues: [BTreeMap<u128, Vec<u64>>; 2],
    pub(super) fields: HashMap<u64, Fields>,
    pub(super) triggers: BTreeMap<u64, (Resting, Fields)>,
    pub(super) diff_prices: [u64; 2],
    pub(super) status_prices: [u64; 2],
    pub(super) formats: [u8; 7],
    pub(super) removed_block: Option<u64>,
    pub(super) removed: HashMap<u64, Resting>,
    pub(super) new_orders: Vec<u64>,
    pub(super) book_sum: u16,
    pub(super) fields_sum: u16,
    pub(super) revision: Revision,
    /// The time of the block being applied: what an order gets before its fields are set
    /// (they are, once the block is applied in full).
    pub(super) block_ms: i64,
}

/// Which state of a market's resting orders a book shows: new with every market and every block
/// with book diffs for it (the markets of [`L4Block`](super::L4Block)`::changed`), never the same
/// for two (an [`Orders`] walk checks it at each step).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Revision(u64);

impl Default for Revision {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

impl Market {
    pub(crate) fn is_empty(&self) -> bool {
        self.orders.is_empty() && self.triggers.is_empty()
    }

    pub(super) fn start(&mut self, block: u64, block_ms: i64) {
        self.block_ms = block_ms;
        if self.removed_block != Some(block) {
            self.removed.clear();
            self.removed_block = Some(block);
        }
    }

    pub(super) fn orders_changed(&mut self) {
        self.revision = Revision::default();
    }

    pub(super) fn reference(&self, oid: u64) -> Result<&Resting> {
        self.orders
            .get(&oid)
            .or_else(|| self.removed.get(&oid))
            .ok_or_else(|| wire::decode(format!("unknown referenced order {oid}")))
    }

    pub(super) fn queue(&self, side: u8, key: u128) -> &[u64] {
        self.queues[usize::from(side)]
            .get(&key)
            .map_or(&[], Vec::as_slice)
    }

    fn item(&self, oid: u64, ahead: u64) -> u16 {
        let mut bytes = Vec::with_capacity(55);
        bytes.extend(oid.to_le_bytes());
        bytes.extend(ahead.to_le_bytes());
        self.orders[&oid].hash_bytes(&mut bytes);
        wire::h32(&bytes) as u16
    }

    fn field_item(oid: u64, fields: &Fields, trigger: Option<&Resting>) -> u16 {
        let mut bytes = Vec::with_capacity(110);
        if trigger.is_some() {
            bytes.push(b'T');
        }
        bytes.extend(oid.to_le_bytes());
        if let Some(order) = trigger {
            order.hash_bytes(&mut bytes);
        }
        fields.hash_bytes(&mut bytes);
        wire::h32(&bytes) as u16
    }

    pub(super) fn add(&mut self, oid: u64, order: Resting, before: Option<u64>) -> Result<()> {
        self.remove(oid)?;
        let side = order.side;
        let key = order.price.key()?;
        let queue = self.queue(side, key);
        let index = before
            .and_then(|id| queue.iter().rposition(|&x| x == id))
            .unwrap_or(queue.len());
        let ahead = if index == 0 { oid } else { queue[index - 1] };
        let next = queue.get(index).copied();
        if let Some(next) = next {
            self.book_sum = self
                .book_sum
                .wrapping_sub(self.item(next, if index == 0 { next } else { ahead }));
        }
        self.orders.insert(oid, order);
        self.queues[usize::from(side)]
            .entry(key)
            .or_default()
            .insert(index, oid);
        self.book_sum = self.book_sum.wrapping_add(self.item(oid, ahead));
        if let Some(next) = next {
            self.book_sum = self.book_sum.wrapping_add(self.item(next, oid));
        }
        Ok(())
    }

    pub(super) fn update(&mut self, oid: u64, size: Decimal) -> Result<()> {
        let Some(order) = self.orders.get(&oid) else {
            return Ok(());
        };
        let queue = self.queue(order.side, order.price.key()?);
        let index = queue
            .iter()
            .position(|&x| x == oid)
            .expect("order in its queue");
        let ahead = if index == 0 { oid } else { queue[index - 1] };
        self.book_sum = self.book_sum.wrapping_sub(self.item(oid, ahead));
        self.orders.get_mut(&oid).expect("order exists").size = size;
        self.book_sum = self.book_sum.wrapping_add(self.item(oid, ahead));
        Ok(())
    }

    pub(super) fn remove(&mut self, oid: u64) -> Result<()> {
        let Some(order) = self.orders.get(&oid) else {
            return Ok(());
        };
        let (side, key) = (order.side, order.price.key()?);
        let queue = self.queue(side, key);
        let index = queue
            .iter()
            .position(|&x| x == oid)
            .expect("order in its queue");
        let ahead = if index == 0 { oid } else { queue[index - 1] };
        let next = queue.get(index + 1).copied();
        self.book_sum = self.book_sum.wrapping_sub(self.item(oid, ahead));
        if let Some(next) = next {
            self.book_sum = self
                .book_sum
                .wrapping_sub(self.item(next, oid))
                .wrapping_add(self.item(next, if index == 0 { next } else { ahead }));
        }
        let queues = &mut self.queues[usize::from(side)];
        let queue = queues.get_mut(&key).expect("order's queue exists");
        queue.remove(index);
        if queue.is_empty() {
            queues.remove(&key);
        }
        self.removed
            .insert(oid, self.orders.remove(&oid).expect("order exists"));
        if let Some(fields) = self.fields.remove(&oid) {
            self.fields_sum = self
                .fields_sum
                .wrapping_sub(Self::field_item(oid, &fields, None));
        }
        Ok(())
    }

    pub(super) fn set_fields(&mut self, oid: u64, fields: Fields) {
        if !self.orders.contains_key(&oid) {
            return;
        }
        self.fields_sum = self
            .fields_sum
            .wrapping_add(Self::field_item(oid, &fields, None));
        if let Some(old) = self.fields.insert(oid, fields) {
            self.fields_sum = self
                .fields_sum
                .wrapping_sub(Self::field_item(oid, &old, None));
        }
    }

    pub(super) fn add_trigger(&mut self, oid: u64, order: Resting, fields: Fields) {
        self.remove_trigger(oid);
        self.fields_sum =
            self.fields_sum
                .wrapping_add(Self::field_item(oid, &fields, Some(&order)));
        self.triggers.insert(oid, (order, fields));
    }

    fn remove_trigger(&mut self, oid: u64) {
        if let Some((order, fields)) = self.triggers.remove(&oid) {
            self.fields_sum =
                self.fields_sum
                    .wrapping_sub(Self::field_item(oid, &fields, Some(&order)));
        }
    }

    pub(super) fn status(
        &mut self,
        oid: u64,
        order: Resting,
        status: &str,
        mut fields: Fields,
        block_ms: i64,
    ) {
        if status == "\"open\"" && fields.flags & 1 != 0 {
            self.add_trigger(oid, order, fields);
            return;
        }
        self.remove_trigger(oid);
        if status == "\"triggered\"" && fields.flags & 1 != 0 {
            fields.timestamp = block_ms;
            fields.condition = "\"Triggered\"".into();
            fields.flags &= !1;
            fields.trigger_price = Decimal::ZERO_PRICE;
            if &*fields.tif == "null" {
                fields.tif = "\"Gtc\"".into();
            }
            if fields.orig_size.is_zero_number() {
                if let Some(resting) = self.orders.get(&oid) {
                    fields.orig_size = resting.size.clone();
                }
            }
            self.set_fields(oid, fields);
        } else if status == "\"open\"" && &*fields.tif != "\"Ioc\"" {
            self.set_fields(oid, fields);
        }
    }

    pub(super) fn finish(&mut self, block_ms: i64) {
        for oid in std::mem::take(&mut self.new_orders) {
            if let Some(order) = self
                .orders
                .get(&oid)
                .filter(|_| !self.fields.contains_key(&oid))
            {
                self.set_fields(oid, Fields::defaults(order, block_ms));
            }
        }
    }

    pub(super) fn canonicalize(&mut self) {
        let mut addresses: Vec<_> = self.orders.values().map(|order| order.user).collect();
        addresses.sort_unstable();
        addresses.dedup();
        self.addresses = Addresses::default();
        for address in addresses {
            self.addresses.insert(address, None);
        }
        self.status_addresses = Addresses::default();
        self.diff_prices = [SIDE_BID, SIDE_ASK].map(|side| {
            self.queues_in_order(side).next().map_or(0, |queue| {
                self.orders[&queue[0]]
                    .price
                    .value()
                    .expect("numeric order price")
            })
        });
        self.status_prices = self.diff_prices;
        self.formats = [0; 7];
        self.removed.clear();
        self.shrink();
    }

    /// Give back capacity left over from busy blocks: a map or queue keeps its largest size,
    /// and over hours the markets' peaks add up while the books stay the same size.
    fn shrink(&mut self) {
        fn spare(len: usize, capacity: usize, slack: usize) -> Option<usize> {
            (capacity > 2 * len + slack).then_some(len + len / 4)
        }
        if let Some(n) = spare(self.orders.len(), self.orders.capacity(), 64) {
            self.orders.shrink_to(n);
        }
        if let Some(n) = spare(self.fields.len(), self.fields.capacity(), 64) {
            self.fields.shrink_to(n);
        }
        for queue in self.queues.iter_mut().flat_map(BTreeMap::values_mut) {
            if let Some(n) = spare(queue.len(), queue.capacity(), 8) {
                queue.shrink_to(n);
            }
        }
        self.removed.shrink_to(64);
    }

    fn queues_in_order(&self, side: u8) -> Box<dyn Iterator<Item = &Vec<u64>> + '_> {
        match side {
            SIDE_BID => Box::new(self.queues[0].values().rev()),
            SIDE_ASK => Box::new(self.queues[1].values()),
            _ => Box::new(std::iter::empty()),
        }
    }

    fn level(&self, queue: &[u64]) -> Level {
        let sizes = queue.iter().map(|oid| &self.orders[oid].size);
        Level {
            px: self.orders[&queue[0]].price.clone(),
            sz: Decimal::sum(sizes),
            n: queue.len() as u32,
        }
    }

    fn order(&self, oid: u64) -> Option<Order> {
        let order = self.orders.get(&oid)?;
        let timestamp = self.fields.get(&oid).map_or(self.block_ms, |f| f.timestamp);
        Some(order.value(oid, timestamp))
    }

    fn user_order(&self, coin: &Arc<str>, oid: u64) -> Option<UserOrder> {
        let order = self.orders.get(&oid)?;
        // A block applied in full has set default fields for its new orders.
        let fields = self.fields.get(&oid)?;
        Some(UserOrder {
            user: event::Address(order.user),
            order: order.details(coin.clone(), oid, fields),
        })
    }

    fn orders_of(&self, side: Side) -> impl Iterator<Item = Order> + '_ {
        self.queues_in_order(side as u8)
            .flatten()
            .filter_map(|&oid| self.order(oid))
    }

    fn triggers_in_order(&self) -> impl Iterator<Item = Order> + '_ {
        self.triggers
            .iter()
            .map(|(&oid, (order, fields))| order.value(oid, fields.timestamp))
    }
}

/// A live view of the orders, queues and waiting triggers of one market (spec/api.md section
/// 10.3). Each method reads under the state's lock once; [`read`](Self::read) holds it for a
/// walk.
#[derive(Debug, Clone)]
pub struct L4Book {
    pub(crate) store: Store<Market>,
    pub(crate) coin: String,
}

impl L4Book {
    fn with<T: Default>(&self, f: impl FnOnce(&Market) -> T) -> T {
        self.store
            .read()
            .unwrap()
            .get(&self.coin)
            .map(f)
            .unwrap_or_default()
    }

    /// Hold the lock and read the book of one block: its walks borrow the book. Hold one guard
    /// at a time, call nothing else of the stream while it lives, and drop it soon: the stream
    /// can't apply its next block meanwhile.
    pub fn read(&self) -> L4BookRead<'_> {
        L4BookRead {
            shelf: self.store.read().unwrap(),
            coin: &self.coin,
        }
    }

    pub fn coin(&self) -> &str {
        &self.coin
    }
    pub fn checksum(&self) -> u16 {
        self.with(|m| m.book_sum)
    }
    /// Resting orders.
    pub fn len(&self) -> usize {
        self.with(|m| m.orders.len())
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Price levels: (bids, asks).
    pub fn depth(&self) -> (usize, usize) {
        self.with(|m| (m.queues[0].len(), m.queues[1].len()))
    }

    /// The best `n` levels of `side` (0: all), best first.
    pub fn top(&self, side: Side, n: usize) -> Vec<Level> {
        self.with(|m| {
            m.queues_in_order(side as u8)
                .take(if n == 0 { usize::MAX } else { n })
                .map(|q| m.level(q))
                .collect()
        })
    }

    pub fn best(&self, side: Side) -> Option<Level> {
        self.top(side, 1).pop()
    }

    /// The level of `side` at `price`, matched by value.
    pub fn level(&self, side: Side, price: &Decimal) -> Option<Level> {
        let key = price.lookup()?;
        self.with(|m| m.queues[side.index()].get(&key).map(|q| m.level(q)))
    }

    pub fn order(&self, oid: u64) -> Option<Order> {
        self.with(|m| m.order(oid))
    }

    /// A resting order's owner and order object (l4.md section 4).
    pub fn details(&self, oid: u64) -> Option<UserOrder> {
        self.with(|m| m.user_order(&self.coin.as_str().into(), oid))
    }

    /// Every resting order's [`details`](Self::details): bids, then asks, each best price
    /// first and in fill order (an `l4Book` snapshot).
    pub fn snapshot(&self) -> [Vec<UserOrder>; 2] {
        let coin: Arc<str> = self.coin.as_str().into();
        self.with(|m| {
            [SIDE_BID, SIDE_ASK].map(|side| {
                m.queues_in_order(side)
                    .flatten()
                    .filter_map(|&id| m.user_order(&coin, id))
                    .collect()
            })
        })
    }

    /// The trigger orders as (owner, order object), by order id (`untriggeredOrders`).
    pub fn trigger_snapshot(&self) -> Vec<(event::Address, OrderDetails)> {
        let coin: Arc<str> = self.coin.as_str().into();
        self.with(|m| {
            m.triggers
                .iter()
                .map(|(&id, (order, fields))| {
                    (
                        event::Address(order.user),
                        order.details(coin.clone(), id, fields),
                    )
                })
                .collect()
        })
    }
}

/// An [`L4Book`] held for reading: everything it gives is of one block. While it lives the
/// stream can't apply its next block.
pub struct L4BookRead<'a> {
    shelf: RwLockReadGuard<'a, Shelf<Market>>,
    coin: &'a str,
}

impl L4BookRead<'_> {
    fn market(&self) -> Option<&Market> {
        self.shelf.get(self.coin)
    }

    /// In sync: the books after [`block`](Self::block). Not in sync: stale books, which may
    /// hold part of a block that failed to apply.
    pub fn synced(&self) -> bool {
        self.shelf.synced
    }

    /// The last block applied in full.
    pub fn block(&self) -> Option<u64> {
        self.shelf.block
    }

    /// Every level of `side`, best first.
    pub fn levels(&self, side: Side) -> impl Iterator<Item = Level> + '_ {
        self.market()
            .into_iter()
            .flat_map(move |m| m.queues_in_order(side as u8).map(move |q| m.level(q)))
    }

    /// Every resting order of `side`, best price first, each queue in fill order.
    pub fn orders(&self, side: Side) -> impl Iterator<Item = Order> + '_ {
        self.market()
            .into_iter()
            .flat_map(move |m| m.orders_of(side))
    }

    /// The orders of the queue of `side` at `price` (matched by value), in fill order.
    pub fn queue(&self, side: Side, price: &Decimal) -> impl Iterator<Item = Order> + '_ {
        let queue = price
            .lookup()
            .and_then(|key| self.market()?.queues[side.index()].get(&key))
            .map_or(&[][..], Vec::as_slice);
        queue
            .iter()
            .filter_map(move |&oid| self.market().and_then(|m| m.order(oid)))
    }

    /// The trigger orders waiting for their trigger, by order id.
    pub fn triggers(&self) -> impl Iterator<Item = Order> + '_ {
        self.market()
            .into_iter()
            .flat_map(Market::triggers_in_order)
    }

    pub fn order(&self, oid: u64) -> Option<Order> {
        self.market()?.order(oid)
    }

    pub fn details(&self, oid: u64) -> Option<UserOrder> {
        self.market()?.user_order(&self.coin.into(), oid)
    }
}

/// The book changed while a [`backend::Orders`](crate::backend::Orders) walk went through it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BookChanged;

impl std::fmt::Display for BookChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the book changed during iteration: start again")
    }
}

impl std::error::Error for BookChanged {}

/// The resting orders of an L4 book, best price first, each queue in fill order, read one at a
/// time with the lock taken for each: Python's `L4Book.orders`. Once a block changes the
/// orders or a snapshot replaces the book, the next step is [`BookChanged`].
#[derive(Debug)]
pub struct Orders {
    book: L4Book,
    revision: Option<Revision>, // the market's when the walk started; None: there was none
    sides: std::vec::IntoIter<u8>,
    at: Option<(u8, Option<u128>, usize)>, // side, price (None: its best, still to find), next in its queue
    users: Option<Vec<event::Address>>,
    done: bool, // the last order given, or the book changed: nothing more, ever
}

impl Orders {
    pub fn new(book: &L4Book, side: Option<Side>, users: Option<&[event::Address]>) -> Self {
        let sides = Side::BOTH
            .into_iter()
            .filter(|s| side.is_none_or(|side| *s == side))
            .map(|s| s as u8)
            .collect::<Vec<_>>();
        Self {
            book: book.clone(),
            revision: book.with(|m| Some(m.revision)),
            sides: sides.into_iter(),
            at: None,
            users: users.map(<[event::Address]>::to_vec),
            done: false,
        }
    }
}

impl Orders {
    /// A walk that gives nothing: of a side that doesn't exist.
    pub fn none(book: &L4Book) -> Self {
        let mut walk = Self::new(book, None, None);
        walk.sides = Vec::new().into_iter();
        walk
    }
}

impl Iterator for Orders {
    type Item = std::result::Result<Order, BookChanged>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.step();
        self.done = !matches!(item, Some(Ok(_)));
        item
    }
}

impl Orders {
    fn step(&mut self) -> Option<std::result::Result<Order, BookChanged>> {
        let store = self.book.store.read().unwrap();
        let market = store.get(&self.book.coin);
        if market.map(|m| m.revision) != self.revision {
            return Some(Err(BookChanged));
        }
        let m = market?;
        loop {
            let Some((side, price, index)) = self.at else {
                self.at = Some((self.sides.next()?, None, 0));
                continue;
            };
            let queues = &m.queues[usize::from(side)];
            let bid = side == SIDE_BID;
            let best = || {
                if bid {
                    queues.last_key_value()
                } else {
                    queues.first_key_value()
                }
            };
            let Some(key) = price.or_else(|| best().map(|(k, _)| *k)) else {
                self.at = None; // an empty side
                continue;
            };
            if let Some(&id) = queues[&key].get(index) {
                self.at = Some((side, Some(key), index + 1));
                let resting = &m.orders[&id];
                if self
                    .users
                    .as_ref()
                    .is_none_or(|users| users.contains(&event::Address(resting.user)))
                {
                    return m.order(id).map(Ok);
                }
                continue;
            }
            let after = if bid {
                queues.range(..key).next_back()
            } else {
                queues.range(key + 1..).next()
            };
            self.at = after.map(|(k, _)| (side, Some(*k), 0)); // None: the side is done
        }
    }
}

/// Every level of `side`, best first, one at a time with the lock taken for each: Python's
/// `L4Book.levels`. Its prices are those of the book at the first step; a level gone by the
/// time it is reached is skipped.
pub fn levels(book: &L4Book, side: Side) -> impl Iterator<Item = Level> + Send + Sync + 'static {
    let book = book.clone();
    let mut prices: Option<std::vec::IntoIter<u128>> = None;
    std::iter::from_fn(move || {
        let prices = prices.get_or_insert_with(|| {
            let mut keys: Vec<u128> =
                book.with(|m| m.queues[side.index()].keys().copied().collect());
            if side == Side::Bid {
                keys.reverse();
            }
            keys.into_iter()
        });
        prices.find_map(|key| book.with(|m| m.queues[side.index()].get(&key).map(|q| m.level(q))))
    })
}

/// Trigger orders of the given owners (`None`: everyone), by order id: Python's
/// `L4Book.triggers`.
pub fn triggers(book: &L4Book, users: Option<&[event::Address]>) -> Vec<Order> {
    book.with(|m| {
        m.triggers_in_order()
            .filter(|o| users.is_none_or(|users| users.contains(&o.user)))
            .collect()
    })
}

#[cfg(test)]
mod checksum_vectors;

#[cfg(test)]
mod tests {
    use super::{Decimal, Fields, Market, Resting};
    use crate::SIDE_BID;

    #[test]
    fn canonicalize_gives_back_spare_capacity() {
        let mut market = Market::default();
        let order = |price: &str| Resting {
            user: [1; 20],
            side: SIDE_BID,
            price: Decimal::parse(price, true).unwrap(),
            size: Decimal::parse("1", true).unwrap(),
        };
        for oid in 0..10_000 {
            let order = order(if oid % 2 == 0 { "1" } else { "2" });
            market.add(oid, order.clone(), None).unwrap();
            market.set_fields(oid, Fields::defaults(&order, 0));
        }
        for oid in 0..9_990 {
            market.remove(oid).unwrap();
        }
        assert!(market.orders.capacity() >= 10_000);
        let checksums = (market.book_sum, market.fields_sum);
        market.canonicalize();
        assert!(market.orders.capacity() < 100);
        assert!(market.fields.capacity() < 100);
        assert!(market.removed.capacity() < 200);
        assert!(market
            .queues
            .iter()
            .flat_map(|q| q.values())
            .all(|q| q.capacity() < 20));
        assert_eq!((market.book_sum, market.fields_sum), checksums);
        assert_eq!(market.orders.len(), 10);
    }
}
