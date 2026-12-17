mod books;
mod values;

use books::{L2View, L4View, PMView};
use core_api::{
    Block, L4Block, L4StreamState, Message, PMBlock, PMStreamState, StateOptions, StreamState,
};
use datahose_hyperliquid_core as core_api;
use pyo3::{
    exceptions::PyValueError,
    prelude::*,
    types::{PyBytes, PyDict, PyString},
};
use std::collections::BTreeSet;

/// A header's version as the core takes it: a Python int (not a bool), one past 64 bits as the
/// nearest 64-bit one (beyond any version read either way); None for anything else.
fn version(v: &Bound<'_, PyAny>) -> Option<i64> {
    if !v.is_exact_instance_of::<pyo3::types::PyInt>() {
        return None;
    }
    v.extract::<i64>().ok().or_else(|| {
        let negative = v.lt(0).unwrap_or(false);
        Some(if negative { i64::MIN } else { i64::MAX })
    })
}

#[pyclass(frozen, module = "datahose.hyperliquid_rs")]
pub struct Envelope(core_api::Envelope);

#[pymethods]
impl Envelope {
    #[new]
    fn new(py: Python<'_>, raw: &Bound<'_, PyAny>) -> PyResult<Self> {
        let message = if let Ok(bytes) = raw.cast::<PyBytes>() {
            Message::Binary(bytes.as_bytes())
        } else {
            Message::Text(raw.cast::<PyString>()?.to_str()?)
        };
        Ok(Self(py.detach(|| core_api::envelope(message))))
    }

    fn head<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        self.0
            .head()
            .map(|head| values::object(py, head))
            .transpose()
    }

    #[getter]
    fn error(&self) -> &str {
        self.0.error()
    }
    #[getter]
    fn body(&self) -> usize {
        self.0.body_offset()
    }
    #[getter]
    fn kind(&self) -> Option<&str> {
        self.0.kind()
    }
    #[getter]
    fn block(&self) -> Option<u64> {
        self.0.block()
    }
    fn owner<'a>(&'a self, main: &'a str) -> Option<&'a str> {
        self.0.owner(main)
    }
    fn reference<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        values::optional(py, self.0.reference())
    }
}

enum Kind {
    L2(StreamState),
    L4(L4StreamState),
    PM(PMStreamState),
}

macro_rules! each {
    ($value:expr, |$state:ident| $body:expr) => {
        match $value {
            Kind::L2($state) => $body,
            Kind::L4($state) => $body,
            Kind::PM($state) => $body,
        }
    };
}

#[pyclass(module = "datahose.hyperliquid_rs")]
pub struct State(Kind);

enum Joined {
    L2(core_api::Join<Block>),
    L4(core_api::Join<L4Block>),
    PM(core_api::Join<PMBlock>),
}

#[pyclass(module = "datahose.hyperliquid_rs")]
pub struct Join(Joined);

#[pymethods]
impl Join {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        use values::Record;
        match &mut self.0 {
            Joined::L2(pending) => py
                .detach(|| pending.next())
                .map(|b| b.to_python(py))
                .transpose(),
            Joined::L4(pending) => py
                .detach(|| pending.next())
                .map(|b| b.to_python(py))
                .transpose(),
            Joined::PM(pending) => py
                .detach(|| pending.next())
                .map(|b| b.to_python(py))
                .transpose(),
        }
    }
}

#[pymethods]
impl State {
    #[new]
    #[pyo3(signature = (name, max_buffer, events=true))]
    fn new(name: &str, max_buffer: usize, events: bool) -> PyResult<Self> {
        let options = StateOptions {
            max_buffer,
            events,
            ..StateOptions::default()
        };
        let mut state = match name {
            "l2" => Kind::L2(StreamState::new(options)),
            "l4" => Kind::L4(L4StreamState::new(options)),
            "posmap" => Kind::PM(PMStreamState::new(options)),
            _ => return Err(PyValueError::new_err("unknown stream")),
        };
        // Python logs these messages once across a combined connection.
        each!(&mut state, |state| state.set_control_logging(false));
        Ok(Self(state))
    }

    #[pyo3(signature = (coins))]
    fn configure(&mut self, coins: Option<BTreeSet<String>>) {
        each!(&mut self.0, |state| state.set_coins(coins));
    }

    fn connected(&mut self, resume: bool) {
        each!(&mut self.0, |state| state.connected(resume));
    }

    fn feed<'py>(
        &mut self,
        py: Python<'py>,
        env: &Envelope,
        received: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        each!(&mut self.0, |state| {
            let before = state.status_revision();
            let result = py
                .detach(|| state.feed_envelope(&env.0, received))
                .map_err(|e| values::error(py, e))?;
            if before != state.status_revision() {
                return values::optional(py, state.status());
            }
            values::feed(py, result)
        })
    }

    fn take<'py>(&mut self, py: Python<'py>, block: u64) -> PyResult<Bound<'py, PyAny>> {
        values::optional(py, each!(&mut self.0, |state| state.take(block)))
    }

    #[pyo3(signature = (reference, content, received))]
    fn begin_join(
        &mut self,
        py: Python<'_>,
        reference: &Bound<'_, PyAny>,
        content: Option<&[u8]>,
        received: f64,
    ) -> PyResult<Join> {
        let reference = values::reference(reference)?;
        let result = py.detach(|| match &mut self.0 {
            Kind::L2(state) => state.join(&reference, content, received).map(Joined::L2),
            Kind::L4(state) => state.join(&reference, content, received).map(Joined::L4),
            Kind::PM(state) => state.join(&reference, content, received).map(Joined::PM),
        });
        result.map(Join).map_err(|e| values::error(py, e))
    }

    /// Join on parts handed over as Python values. Whatever can't be taken as given is passed
    /// on as unreadable parts, so the core judges them in its own order (a reference no longer
    /// fetched, then the version, then the rest) and logs why.
    #[pyo3(signature = (reference, header, global, markets, received))]
    fn begin_join_parts(
        &mut self,
        py: Python<'_>,
        reference: &Bound<'_, PyAny>,
        header: &Bound<'_, PyAny>,
        global: &Bound<'_, PyAny>,
        markets: &Bound<'_, PyAny>,
        received: f64,
    ) -> PyResult<Join> {
        let reference = values::reference(reference)?;
        let version = header.get_item(2).ok().and_then(|v| version(&v));
        let taken = (|| -> PyResult<_> {
            let (block, time): (u64, String) = (
                header.get_item(0)?.extract()?,
                header.get_item(1)?.extract()?,
            );
            // the parts borrowed, not copied: bytes objects, read where they are
            let global: Option<Bound<'_, PyBytes>> = global.extract()?;
            let markets: Vec<(String, Bound<'_, PyBytes>)> = markets.extract()?;
            Ok((block, time, global, markets))
        })();
        let given = match (version, taken) {
            (None, _) => Err(format!(
                "version {} isn't an integer",
                header
                    .get_item(2)
                    .map_or_else(|_| "?".into(), |v| v.to_string())
            )),
            (Some(_), Err(e)) => Err(format!("snapshot parts that can't be read ({e})")),
            (Some(version), Ok(taken)) => Ok((version, taken)),
        };
        let joined = match given {
            Ok((version, (block, time, global, markets))) => {
                let parts = core_api::KeyframeParts {
                    block,
                    time: &time,
                    version,
                    global: global.as_ref().map(|g| g.as_bytes()),
                    markets: markets
                        .iter()
                        .map(|(name, part)| (name.as_str(), part.as_bytes()))
                        .collect(),
                };
                py.detach(|| match &mut self.0 {
                    Kind::L4(state) => state
                        .join_keyframe_parts(&reference, parts, received)
                        .map(Joined::L4),
                    Kind::PM(state) => state
                        .join_keyframe_parts(&reference, parts, received)
                        .map(Joined::PM),
                    Kind::L2(state) => state
                        .join_keyframe_parts(&reference, parts, received)
                        .map(Joined::L2),
                })
            }
            Err(why) => py.detach(|| match &mut self.0 {
                Kind::L4(state) => state
                    .join_unreadable_parts(&reference, version, why, received)
                    .map(Joined::L4),
                Kind::PM(state) => state
                    .join_unreadable_parts(&reference, version, why, received)
                    .map(Joined::PM),
                Kind::L2(state) => state
                    .join_unreadable_parts(&reference, version, why, received)
                    .map(Joined::L2),
            }),
        };
        joined.map(Join).map_err(|e| values::error(py, e))
    }

    #[getter]
    fn block(&self) -> Option<u64> {
        each!(&self.0, |state| state.block())
    }
    #[getter]
    fn received(&self) -> Option<u64> {
        each!(&self.0, |state| state.received())
    }
    #[getter]
    fn synced(&self) -> bool {
        each!(&self.0, |state| state.synced())
    }
    #[getter]
    fn buffered(&self) -> Vec<u64> {
        each!(&self.0, |state| state.buffered())
    }
    fn fork(&self) -> Self {
        Self(match &self.0 {
            Kind::L2(state) => Kind::L2(state.fork()),
            Kind::L4(state) => Kind::L4(state.fork()),
            Kind::PM(state) => Kind::PM(state.fork()),
        })
    }

    #[getter]
    fn books_revision(&self) -> u64 {
        each!(&self.0, |state| state.books_revision())
    }

    #[getter]
    fn fetch_revision(&self) -> u64 {
        each!(&self.0, |state| state.fetch_revision())
    }

    #[getter]
    fn fetching<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        values::optional(py, each!(&self.0, |state| state.fetching()))
    }
    #[getter]
    fn gaps(&self) -> u64 {
        each!(&self.0, |state| state.gaps())
    }
    #[getter]
    fn snapshots(&self) -> u64 {
        each!(&self.0, |state| state.snapshots())
    }
    #[getter]
    fn failed_snapshots(&self) -> u64 {
        each!(&self.0, |state| state.failed_snapshots())
    }
    #[getter]
    fn errors(&self) -> u64 {
        each!(&self.0, |state| state.errors())
    }
    #[getter]
    fn mismatches(&self) -> u64 {
        each!(&self.0, |state| state.mismatches())
    }
    #[getter]
    fn unknown(&self) -> u64 {
        each!(&self.0, |state| state.unknown())
    }
    #[getter]
    fn missed(&self) -> u64 {
        each!(&self.0, |state| state.missed())
    }
    #[getter]
    fn last_missed(&self) -> Option<(u64, u64)> {
        each!(&self.0, |state| state.last_missed())
    }

    fn books<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let out = PyDict::new(py);
        match &self.0 {
            Kind::L2(state) => {
                for (name, book) in state.books() {
                    out.set_item(name, L2View(book))?;
                }
            }
            Kind::L4(state) => {
                for (name, book) in state.books() {
                    out.set_item(name, L4View(book))?;
                }
            }
            Kind::PM(state) => {
                for (name, book) in state.books() {
                    out.set_item(name, PMView(book))?;
                }
            }
        }
        Ok(out)
    }

    fn account<'py>(&self, py: Python<'py>, account: &str) -> PyResult<Bound<'py, PyDict>> {
        let out = PyDict::new(py);
        if let Kind::PM(state) = &self.0 {
            let Some(account) = books::account(account) else {
                return Ok(out);
            };
            for (market, position) in state.account(&account) {
                let position = values::MarketPosition(&market, position);
                out.set_item(&market, values::Record::to_python(&position, py)?)?;
            }
        }
        Ok(out)
    }
}

type KeyframeRanges = (u64, String, i64, usize, Vec<(String, usize, usize)>);

#[pyfunction]
fn keyframe_index(py: Python<'_>, stream: &str, data: &[u8]) -> PyResult<KeyframeRanges> {
    let stream = match stream {
        "l2" => core_api::StreamName::L2,
        "l4" => core_api::StreamName::L4,
        "posmap" => core_api::StreamName::PositionMap,
        _ => return Err(PyValueError::new_err("unknown keyframe stream")),
    };
    let index = py
        .detach(|| core_api::keyframe_index(stream, data))
        .map_err(|e| values::error(py, e))?;
    Ok((
        index.block,
        index.time,
        index.version,
        index.body,
        index.ranges,
    ))
}

#[pymodule(gil_used = true)]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    // A Rust application embedding Python can already have installed a logger.
    if let Ok(logger) = pyo3_log::Logger::new(module.py(), pyo3_log::Caching::Loggers) {
        let _ = logger.install();
    }
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add_class::<Envelope>()?;
    module.add_class::<State>()?;
    module.add_function(wrap_pyfunction!(keyframe_index, module)?)?;
    Ok(())
}
