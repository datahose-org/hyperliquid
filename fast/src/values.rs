//! Convert at the boundary to the Python package's own dataclasses and exceptions.

use core_api::{
    l4::{cloid_text, BookDiff, Name, OrderStatus, RawBookDiff},
    Address, Block, Decimal, Error, Event, Feed, L4Block, Level, NodeTime, Notice, Order,
    OrderDetails, PMBlock, Position, Side, SnapshotRef, Stopped, StreamStatus, Switch, Trade,
};
use datahose_hyperliquid_core as core_api;
use pyo3::{
    intern,
    prelude::*,
    sync::PyOnceLock,
    types::{PyBool, PyDict, PyFloat, PyFrozenSet, PyList, PyModule, PyString, PyTuple, PyType},
    PyTypeInfo,
};
use serde_json::Value;
use std::collections::HashMap;

macro_rules! python_type {
    ($function:ident, $module:literal, $class:literal) => {
        fn $function(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
            static CLASS: PyOnceLock<Py<PyType>> = PyOnceLock::new();
            Ok(CLASS
                .get_or_try_init(py, || {
                    let module =
                        PyModule::import(py, concat!("datahose.hyperliquid.core.", $module))?;
                    Ok::<_, PyErr>(module.getattr($class)?.cast_into::<PyType>()?.unbind())
                })?
                .bind(py))
        }
    };
}
python_type!(l2_block_type, "state", "Block");
python_type!(l4_block_type, "l4state", "L4Block");
python_type!(pm_block_type, "posstate", "PMBlock");
python_type!(ref_type, "envelope", "SnapshotRef");
python_type!(notice_type, "l2", "Notice");
python_type!(switch_type, "l2", "Switch");
python_type!(status_type, "l2", "StreamStatus");
python_type!(position_type, "posbook", "Position");
python_type!(order_type, "l4book", "Order");
python_type!(protocol_error_type, "l2", "ProtocolError");
python_type!(decode_error_type, "l4", "DecodeError");
python_type!(checksum_error_type, "l4", "ChecksumMismatch");
python_type!(l2_version_error_type, "l2", "UnknownVersion");
python_type!(encoding_version_error_type, "l4", "UnknownVersion");

pub fn error(py: Python<'_>, error: Error) -> PyErr {
    let message = match &error {
        Error::Stopped(Stopped::UnknownVersion(message)) => message.clone(),
        _ => error.to_string(),
    };
    let class = match &error {
        Error::Stopped(Stopped::UnknownVersion(version)) => {
            if version.starts_with("format ") {
                l2_version_error_type(py)
            } else {
                encoding_version_error_type(py)
            }
        }
        Error::ProtocolError(_) => protocol_error_type(py),
        Error::ChecksumMismatch(_) => checksum_error_type(py),
        _ => decode_error_type(py),
    };
    class
        .and_then(|class| class.call1((message,)))
        .map(PyErr::from_value)
        .unwrap_or_else(|e| e)
}

pub fn json<'py>(py: Python<'py>, value: &Value) -> PyResult<Bound<'py, PyAny>> {
    Ok(match value {
        Value::Null => py.None().into_bound(py),
        Value::Bool(value) => value.into_pyobject(py)?.to_owned().into_any(),
        Value::Number(number) => {
            if let Some(n) = number.as_i64() {
                n.into_pyobject(py)?.into_any()
            } else if let Some(n) = number.as_u64() {
                n.into_pyobject(py)?.into_any()
            } else if number.as_str().contains(['.', 'e', 'E']) {
                let n = number
                    .as_str()
                    .parse()
                    .map_err(|_| pyo3::exceptions::PyValueError::new_err("invalid JSON number"))?;
                PyFloat::new(py, n).into_any()
            } else {
                pyo3::types::PyInt::type_object(py).call1((number.as_str(),))?
            }
        }
        Value::String(value) => PyString::new(py, value).into_any(),
        Value::Array(values) => json_list(py, values)?.into_any(),
        Value::Object(values) => object(py, values)?.into_any(),
    })
}

pub fn object<'py>(
    py: Python<'py>,
    object: &serde_json::Map<String, Value>,
) -> PyResult<Bound<'py, PyDict>> {
    let result = PyDict::new(py);
    for (key, value) in object {
        result.set_item(key, json(py, value)?)?;
    }
    Ok(result)
}

pub fn json_list<'py>(py: Python<'py>, values: &[Value]) -> PyResult<Bound<'py, PyList>> {
    let result = PyList::empty(py);
    for value in values {
        result.append(json(py, value)?)?;
    }
    Ok(result)
}

pub trait Record {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>>;
}

impl Record for SnapshotRef {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        ref_type(py)?.call1((self.block, &self.time, self.sent, &self.url))
    }
}

impl Record for Switch {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        switch_type(py)?.call1((&self.stream, self.v, self.at))
    }
}

impl Record for Notice {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let switch = optional(py, self.switch.as_ref())?;
        notice_type(py)?.call1((&self.id, self.level.as_str(), &self.text, self.sent, switch))
    }
}

impl Record for StreamStatus {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        status_type(py)?.call1((self.state.as_str(), self.delayed_s, self.sent, &self.stream))
    }
}

/// A position of the market named: Python's `Position` carries its market.
pub struct MarketPosition<'a>(pub &'a str, pub Position);

impl Record for MarketPosition<'_> {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let MarketPosition(market, position) = self;
        let account = PyString::new(py, position.account.text(&mut [0; 42]));
        position_type(py)?.call1((*market, account, position.s8, position.e))
    }
}

impl Record for Order {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        order_type(py)?.call1((
            self.oid,
            PyString::new(py, self.user.text(&mut [0; 42])),
            self.side as u8,
            PyString::new(py, self.px.text(&mut [0; 40])),
            PyString::new(py, self.sz.text(&mut [0; 40])),
            self.timestamp,
        ))
    }
}

impl Record for Level {
    /// Python's level: `(px, sz, n)`.
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(PyTuple::new(
            py,
            [
                PyString::new(py, self.px.text(&mut [0; 40])).into_any(),
                PyString::new(py, self.sz.text(&mut [0; 40])).into_any(),
                self.n.into_pyobject(py)?.into_any(),
            ],
        )?
        .into_any())
    }
}

impl Record for Block {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        l2_block_type(py)?.call1((
            self.block,
            &self.time,
            self.sent,
            self.received,
            PyFrozenSet::new(py, self.changed.iter())?,
            trades(&mut Texts::new(py), &self.trades)?,
            self.snapshot,
        ))
    }
}

impl Record for L4Block {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let mut texts = Texts::new(py);
        let diffs = PyList::empty(py);
        for event in &self.diffs {
            diffs.append(texts.event(event, Texts::diff)?)?;
        }
        let statuses = PyList::empty(py);
        for event in &self.statuses {
            statuses.append(texts.event(event, Texts::status)?)?;
        }
        let trades = trades(&mut texts, &self.trades)?;
        let moved: Vec<(&str, u8, String)> = self
            .moved
            .iter()
            .map(|(coin, side, px)| (coin.as_str(), *side as u8, px.to_string()))
            .collect();
        l4_block_type(py)?.call1((
            self.block,
            &self.time,
            self.sent,
            self.received,
            PyFrozenSet::new(py, self.changed.iter())?,
            diffs,
            statuses,
            trades,
            self.snapshot,
            moved,
        ))
    }
}

/// Builds the event dicts of one block, as the Python decoder does, sharing the strings that
/// repeat (markets, names, times) within the block.
pub struct Texts<'py> {
    py: Python<'py>,
    shared: HashMap<*const u8, Bound<'py, PyString>>,
    times: HashMap<NodeTime, Bound<'py, PyString>>,
}

impl<'py> Texts<'py> {
    pub fn new(py: Python<'py>) -> Self {
        Self {
            py,
            shared: HashMap::new(),
            times: HashMap::new(),
        }
    }

    fn event<T>(
        &mut self,
        event: &Event<T>,
        fields: fn(&mut Self, &T) -> PyResult<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        match event {
            Event::Fields(event) => Ok(fields(self, event)?.into_any()),
            Event::Raw(value) => json(self.py, value),
        }
    }

    fn coin(&mut self, coin: &str) -> Bound<'py, PyString> {
        let py = self.py;
        self.shared
            .entry(coin.as_ptr())
            .or_insert_with(|| PyString::new(py, coin))
            .clone()
    }

    fn name(&mut self, name: &Name) -> PyResult<Bound<'py, PyAny>> {
        if let Some(text) = name.as_str() {
            let py = self.py;
            let key = name.json().as_ptr();
            return Ok(self
                .shared
                .entry(key)
                .or_insert_with(|| PyString::new(py, &text))
                .clone()
                .into_any());
        }
        json(
            self.py,
            &serde_json::from_str(name.json()).expect("JSON name"),
        )
    }

    fn time(&mut self, time: NodeTime) -> Bound<'py, PyString> {
        let py = self.py;
        self.times
            .entry(time)
            .or_insert_with(|| PyString::new(py, time.text(&mut [0; 40])))
            .clone()
    }

    fn decimal(&self, value: &Decimal) -> Bound<'py, PyString> {
        PyString::new(self.py, value.text(&mut [0; 40]))
    }

    fn address(&self, address: &Address) -> Bound<'py, PyString> {
        PyString::new(self.py, address.text(&mut [0; 42]))
    }

    fn side(&self, side: Side) -> &Bound<'py, PyString> {
        match side {
            Side::Bid => intern!(self.py, "B"),
            Side::Ask => intern!(self.py, "A"),
        }
    }

    fn diff(&mut self, diff: &BookDiff) -> PyResult<Bound<'py, PyDict>> {
        let py = self.py;
        let change: Bound<'py, PyAny> = match &diff.raw_book_diff {
            RawBookDiff::New { sz, insert_before } => {
                let new = PyDict::new(py);
                new.set_item(intern!(py, "sz"), self.decimal(sz))?;
                if let Some(before) = insert_before {
                    new.set_item(intern!(py, "insertBefore"), before)?;
                }
                let change = PyDict::new(py);
                change.set_item(intern!(py, "new"), new)?;
                change.into_any()
            }
            RawBookDiff::Update { orig_sz, new_sz } => {
                let update = PyDict::new(py);
                update.set_item(intern!(py, "origSz"), self.decimal(orig_sz))?;
                update.set_item(intern!(py, "newSz"), self.decimal(new_sz))?;
                let change = PyDict::new(py);
                change.set_item(intern!(py, "update"), update)?;
                change.into_any()
            }
            RawBookDiff::Remove => intern!(py, "remove").clone().into_any(),
        };
        let result = PyDict::new(py);
        result.set_item(intern!(py, "user"), self.address(&diff.user))?;
        result.set_item(intern!(py, "oid"), diff.oid)?;
        result.set_item(intern!(py, "coin"), self.coin(&diff.coin))?;
        result.set_item(intern!(py, "side"), self.side(diff.side))?;
        result.set_item(intern!(py, "px"), self.decimal(&diff.px))?;
        result.set_item(intern!(py, "raw_book_diff"), change)?;
        Ok(result)
    }

    fn status(&mut self, status: &OrderStatus) -> PyResult<Bound<'py, PyDict>> {
        let py = self.py;
        let order = self.order(&status.order, None)?;
        let result = PyDict::new(py);
        result.set_item(intern!(py, "time"), self.time(status.time))?;
        result.set_item(intern!(py, "user"), self.address(&status.user))?;
        result.set_item(intern!(py, "status"), self.name(&status.status)?)?;
        result.set_item(intern!(py, "order"), order)?;
        Ok(result)
    }

    /// The order object of l4.md section 4, with `user` first when given (a resting order's
    /// details).
    pub fn order(
        &mut self,
        o: &OrderDetails,
        user: Option<&Address>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let py = self.py;
        let order = PyDict::new(py);
        if let Some(user) = user {
            order.set_item(intern!(py, "user"), self.address(user))?;
        }
        order.set_item(intern!(py, "coin"), self.coin(&o.coin))?;
        order.set_item(intern!(py, "side"), self.side(o.side))?;
        order.set_item(intern!(py, "limitPx"), self.decimal(&o.limit_px))?;
        order.set_item(intern!(py, "sz"), self.decimal(&o.sz))?;
        order.set_item(intern!(py, "oid"), o.oid)?;
        order.set_item(intern!(py, "timestamp"), o.timestamp)?;
        order.set_item(
            intern!(py, "triggerCondition"),
            self.name(&o.trigger_condition)?,
        )?;
        order.set_item(intern!(py, "isTrigger"), PyBool::new(py, o.is_trigger))?;
        order.set_item(intern!(py, "triggerPx"), self.decimal(&o.trigger_px))?;
        order.set_item(
            intern!(py, "isPositionTpsl"),
            PyBool::new(py, o.is_position_tpsl),
        )?;
        order.set_item(intern!(py, "reduceOnly"), PyBool::new(py, o.reduce_only))?;
        order.set_item(intern!(py, "orderType"), self.name(&o.order_type)?)?;
        order.set_item(intern!(py, "origSz"), self.decimal(&o.orig_sz))?;
        order.set_item(intern!(py, "tif"), self.name(&o.tif)?)?;
        order.set_item(intern!(py, "cloid"), o.cloid.map(cloid_text))?;
        Ok(order)
    }

    fn trade(&mut self, trade: &Trade) -> PyResult<Bound<'py, PyDict>> {
        let py = self.py;
        let users = PyList::empty(py);
        for user in &trade.users {
            match user {
                Some(user) => users.append(self.address(user))?,
                None => users.append(py.None())?,
            }
        }
        let hash = trade.hash.map(|hash| {
            let digits: String = hash.iter().map(|b| format!("{b:02x}")).collect();
            format!("0x{digits}")
        });
        let result = PyDict::new(py);
        result.set_item(intern!(py, "side"), self.side(trade.side))?;
        result.set_item(intern!(py, "px"), self.decimal(&trade.px))?;
        result.set_item(intern!(py, "sz"), self.decimal(&trade.sz))?;
        result.set_item(intern!(py, "time"), trade.time)?;
        result.set_item(intern!(py, "hash"), hash)?;
        result.set_item(intern!(py, "tid"), trade.tid)?;
        result.set_item(intern!(py, "users"), users)?;
        Ok(result)
    }
}

impl Record for PMBlock {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let changes = PyDict::new(py);
        for (market, positions) in &self.changes {
            let positions = positions.iter().map(|p| MarketPosition(market, *p));
            changes.set_item(market, records(py, positions)?)?;
        }
        pm_block_type(py)?.call1((
            self.block,
            &self.time,
            self.sent,
            self.received,
            PyFrozenSet::new(py, self.changed.iter())?,
            changes,
            self.snapshot,
        ))
    }
}

fn trades<'py, 'a>(
    texts: &mut Texts<'py>,
    trades: impl IntoIterator<Item = (&'a String, &'a Vec<Event<Trade>>)>,
) -> PyResult<Bound<'py, PyDict>> {
    let result = PyDict::new(texts.py);
    for (market, events) in trades {
        let values = PyList::empty(texts.py);
        for event in events {
            values.append(texts.event(event, Texts::trade)?)?;
        }
        result.set_item(market, values)?;
    }
    Ok(result)
}

pub fn records<'py, T: Record>(
    py: Python<'py>,
    rows: impl IntoIterator<Item = T>,
) -> PyResult<Bound<'py, PyList>> {
    let result = PyList::empty(py);
    for row in rows {
        result.append(row.to_python(py)?)?;
    }
    Ok(result)
}

impl<T: Record> Record for &T {
    fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        (*self).to_python(py)
    }
}

pub fn optional<'py, T: Record>(py: Python<'py>, value: Option<T>) -> PyResult<Bound<'py, PyAny>> {
    match value {
        Some(value) => value.to_python(py),
        None => Ok(py.None().into_bound(py)),
    }
}

pub fn feed<'py, B: Record>(
    py: Python<'py>,
    value: Option<Feed<B>>,
) -> PyResult<Bound<'py, PyAny>> {
    match value {
        Some(Feed::Block(block)) => block.to_python(py),
        Some(Feed::Notice(notice)) => notice.to_python(py),
        Some(Feed::SnapshotRef(reference)) => reference.to_python(py),
        None => Ok(py.None().into_bound(py)),
    }
}

pub fn reference(reference: &Bound<'_, PyAny>) -> PyResult<SnapshotRef> {
    Ok(SnapshotRef {
        block: reference.getattr("block")?.extract()?,
        time: reference.getattr("time")?.extract()?,
        sent: reference.getattr("sent")?.extract()?,
        url: reference.getattr("url")?.extract()?,
    })
}

/// A trigger order as `untriggeredOrders` holds it: `(user, order object)`.
pub fn trigger_detail<'py>(
    texts: &mut Texts<'py>,
    user: &Address,
    order: &OrderDetails,
) -> PyResult<Bound<'py, PyTuple>> {
    let user = texts.address(user).into_any();
    PyTuple::new(texts.py, [user, texts.order(order, None)?.into_any()])
}
