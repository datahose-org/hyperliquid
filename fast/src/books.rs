use crate::values::{self, MarketPosition, Record, Texts};
use datahose_hyperliquid_core::{
    backend::{self, Orders},
    Address, Book, Decimal, L4Book, Level, MarketPositions, Side,
};
use pyo3::{
    exceptions::{PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyList, PyTuple},
};

/// Python's side: 0 or 1 (or -2, -1 as indexes from the end); anything else has no levels.
fn side(side: i64) -> Option<Side> {
    match side {
        0 | -2 => Some(Side::Bid),
        1 | -1 => Some(Side::Ask),
        _ => None,
    }
}

/// An account as Python's `MarketPositions.get` and `account` take it: 40 hex digits, `0x` or
/// not, any case; none for anything else.
pub fn account(text: &str) -> Option<Address> {
    let digits = text
        .strip_prefix("0x")
        .or_else(|| text.strip_prefix("0X"))
        .unwrap_or(text);
    format!("0x{digits}").parse().ok()
}

/// The owners a filter keeps: `0x` addresses, checked by the Python API.
fn addresses(users: Option<Vec<String>>) -> PyResult<Option<Vec<Address>>> {
    users
        .map(|users| {
            users
                .iter()
                .map(|u| u.parse().map_err(|e| PyValueError::new_err(format!("{e}"))))
                .collect()
        })
        .transpose()
}

fn levels<'py>(py: Python<'py>, levels: Vec<Level>) -> PyResult<Bound<'py, PyList>> {
    values::records(py, levels)
}

fn level<'py>(py: Python<'py>, level: Option<Level>) -> PyResult<Bound<'py, PyAny>> {
    values::optional(py, level)
}

/// Python's price lookup: digits with at most one `.`; other text finds none.
fn price(price: &str) -> Option<Decimal> {
    price.parse().ok()
}

#[pyclass(module = "datahose.hyperliquid_rs")]
pub struct LevelWalk(Box<dyn Iterator<Item = Level> + Send + Sync>);

#[pymethods]
impl LevelWalk {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.0.next().map(|level| level.to_python(py)).transpose()
    }
}

/// The orders of an L4 book, one at a time (`L4Book.orders`); `RuntimeError` once the book
/// changed under it.
#[pyclass(module = "datahose.hyperliquid_rs")]
pub struct OrderWalk(Orders);

#[pymethods]
impl OrderWalk {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self.0.next() {
            None => Ok(None),
            Some(Ok(order)) => order.to_python(py).map(Some),
            Some(Err(e)) => Err(PyRuntimeError::new_err(e.to_string())),
        }
    }
}

#[pyclass(module = "datahose.hyperliquid_rs")]
pub struct L2View(pub Book);

#[pymethods]
impl L2View {
    fn top<'py>(&self, py: Python<'py>, side_index: i64, n: i64) -> PyResult<Bound<'py, PyList>> {
        match side(side_index).filter(|_| n >= 0) {
            Some(side) => levels(py, self.0.top(side, n as usize)),
            None => Ok(PyList::empty(py)),
        }
    }
    fn levels(&self, side_index: i64) -> LevelWalk {
        LevelWalk(match side(side_index) {
            Some(side) => Box::new(backend::l2_levels(&self.0, side)),
            None => Box::new(std::iter::empty()),
        })
    }
    fn best<'py>(&self, py: Python<'py>, side_index: i64) -> PyResult<Bound<'py, PyAny>> {
        level(py, side(side_index).and_then(|side| self.0.best(side)))
    }
    fn level<'py>(
        &self,
        py: Python<'py>,
        side_index: i64,
        px: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let found = side(side_index).zip(price(px));
        level(py, found.and_then(|(side, px)| self.0.level(side, &px)))
    }
    fn depth(&self) -> (usize, usize) {
        self.0.depth()
    }
    fn checksum(&self) -> u16 {
        self.0.checksum()
    }
    fn levels_by_side<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        let [bids, asks] = backend::levels_by_side(&self.0);
        PyTuple::new(py, [levels(py, bids)?, levels(py, asks)?])
    }
}

#[pyclass(module = "datahose.hyperliquid_rs")]
pub struct L4View(pub L4Book);

#[pymethods]
impl L4View {
    fn top<'py>(&self, py: Python<'py>, side_index: i64, n: i64) -> PyResult<Bound<'py, PyList>> {
        match side(side_index).filter(|_| n >= 0) {
            Some(side) => levels(py, self.0.top(side, n as usize)),
            None => Ok(PyList::empty(py)),
        }
    }
    fn levels(&self, side_index: i64) -> LevelWalk {
        LevelWalk(match side(side_index) {
            Some(side) => Box::new(backend::l4_levels(&self.0, side)),
            None => Box::new(std::iter::empty()),
        })
    }
    fn best<'py>(&self, py: Python<'py>, side_index: i64) -> PyResult<Bound<'py, PyAny>> {
        level(py, side(side_index).and_then(|side| self.0.best(side)))
    }
    fn depth(&self) -> (usize, usize) {
        self.0.depth()
    }
    fn checksum(&self) -> u16 {
        self.0.checksum()
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn coin(&self) -> &str {
        self.0.coin()
    }

    fn level<'py>(
        &self,
        py: Python<'py>,
        side_index: i64,
        px: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let found = side(side_index).zip(price(px));
        level(py, found.and_then(|(side, px)| self.0.level(side, &px)))
    }
    fn order<'py>(&self, py: Python<'py>, oid: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        values::optional(py, oid.extract().ok().and_then(|oid| self.0.order(oid)))
    }

    #[pyo3(signature = (side_index, users))]
    fn orders(&self, side_index: Option<i64>, users: Option<Vec<String>>) -> PyResult<OrderWalk> {
        let users = addresses(users)?;
        let side = match side_index {
            None => None,
            Some(index) => match side(index) {
                Some(side) => Some(side),
                None => return Ok(OrderWalk(Orders::none(&self.0))),
            },
        };
        Ok(OrderWalk(Orders::new(&self.0, side, users.as_deref())))
    }

    #[pyo3(signature = (users))]
    fn triggers<'py>(
        &self,
        py: Python<'py>,
        users: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let users = addresses(users)?;
        values::records(py, backend::triggers(&self.0, users.as_deref()))
    }

    fn details<'py>(
        &self,
        py: Python<'py>,
        oid: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let detail = oid
            .extract()
            .ok()
            .and_then(|oid| self.0.details(oid))
            .ok_or_else(|| pyo3::exceptions::PyKeyError::new_err(oid.clone().unbind()))?;
        Ok(Texts::new(py)
            .order(&detail.order, Some(&detail.user))?
            .into_any())
    }

    fn snapshot<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut texts = Texts::new(py);
        let sides = PyList::empty(py);
        for side in self.0.snapshot() {
            let orders = PyList::empty(py);
            for detail in &side {
                orders.append(texts.order(&detail.order, Some(&detail.user))?)?;
            }
            sides.append(orders)?;
        }
        Ok(sides)
    }

    fn trigger_snapshot<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut texts = Texts::new(py);
        let out = PyList::empty(py);
        for (user, order) in self.0.trigger_snapshot() {
            out.append(values::trigger_detail(&mut texts, &user, &order)?)?;
        }
        Ok(out)
    }
}

#[pyclass(module = "datahose.hyperliquid_rs")]
pub struct PMView(pub MarketPositions);

#[pymethods]
impl PMView {
    fn checksum(&self) -> u32 {
        self.0.checksum()
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn market(&self) -> &str {
        self.0.market()
    }
    fn open_interest(&self) -> (u128, u128) {
        self.0.open_interest()
    }
    fn positions<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let market = self.0.market();
        let positions = backend::positions(&self.0);
        values::records(py, positions.into_iter().map(|p| MarketPosition(market, p)))
    }
    fn largest<'py>(&self, py: Python<'py>, n: i64) -> PyResult<Bound<'py, PyList>> {
        if n < 0 {
            return Ok(PyList::empty(py));
        }
        let market = self.0.market();
        let largest = self.0.largest(n as usize);
        values::records(py, largest.into_iter().map(|p| MarketPosition(market, p)))
    }
    fn get<'py>(&self, py: Python<'py>, account: &str) -> PyResult<Bound<'py, PyAny>> {
        let position = self::account(account).and_then(|account| self.0.get(&account));
        values::optional(py, position.map(|p| MarketPosition(self.0.market(), p)))
    }
}
