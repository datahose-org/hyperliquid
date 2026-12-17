use indexmap::IndexMap;
use serde_json::{Map, Value};
use std::{
    fmt,
    sync::{Arc, RwLock},
};

pub type Object = Map<String, Value>;
pub type Address = [u8; 20];
pub type Store<T> = Arc<RwLock<Shelf<T>>>;

/// The books of one stream, by market, and which block they show: one lock for all of them, so a
/// reader sees the markets and the block of one moment (spec/api.md section 10.3).
#[derive(Clone, Debug)]
pub struct Shelf<T> {
    pub markets: IndexMap<String, T>,
    /// The last block applied in full.
    pub block: Option<u64>,
    /// False while the books are stale: not yet loaded, resyncing, or a block failed to apply.
    pub synced: bool,
}

impl<T> Default for Shelf<T> {
    fn default() -> Self {
        Self {
            markets: IndexMap::new(),
            block: None,
            synced: false,
        }
    }
}

impl<T> std::ops::Deref for Shelf<T> {
    type Target = IndexMap<String, T>;
    fn deref(&self) -> &Self::Target {
        &self.markets
    }
}

impl<T> std::ops::DerefMut for Shelf<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.markets
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtocolError(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeError(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stopped {
    UnknownVersion(String),
    ClientTooOld(String),
    RequestRefused(String),
    /// The API key doesn't give the stream (spec/l2.md section 1): `error` is the server's code
    /// (`revoked`, `superseded`, ...), `message` says why, for the user.
    AccessRefused {
        error: String,
        message: String,
    },
    /// A setting of this machine the client can't use (a proxy in the environment): the message
    /// says which. Python raises a plain `Stopped`.
    Setting(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Stopped(Stopped),
    ProtocolError(ProtocolError),
    DecodeError(DecodeError),
    ChecksumMismatch(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped(Stopped::UnknownVersion(version)) => write!(
                f,
                "this version of datahose-hyperliquid can't read the stream ({version}); please update it"
            ),
            Self::Stopped(
                Stopped::ClientTooOld(s)
                | Stopped::RequestRefused(s)
                | Stopped::AccessRefused { message: s, .. }
                | Stopped::Setting(s),
            )
            | Self::ProtocolError(ProtocolError(s))
            | Self::DecodeError(DecodeError(s))
            | Self::ChecksumMismatch(s) => f.write_str(s),
        }
    }
}

impl std::error::Error for Error {}

pub(crate) type Result<T> = std::result::Result<T, Error>;

pub(crate) fn decode(message: impl Into<String>) -> Error {
    Error::DecodeError(DecodeError(message.into()))
}

pub(crate) fn protocol(message: impl Into<String>) -> Error {
    Error::ProtocolError(ProtocolError(message.into()))
}

/// The stop for a version this client doesn't read, worded as the Python client words it: L2's
/// is a "format version", L4's and PositionMap's an "encoding version". The Python backend picks
/// the exception class by it (`l2.UnknownVersion` is no `DecodeError`).
fn unknown_version(l2: bool, value: impl std::fmt::Display) -> Error {
    let which = if l2 { "format" } else { "encoding" };
    Error::Stopped(Stopped::UnknownVersion(format!("{which} version {value}")))
}

pub(crate) fn version(head: &Object, l2: bool, current: i64) -> Result<()> {
    let value = head
        .get("v")
        .filter(|v| {
            v.as_number()
                .is_some_and(|n| !n.as_str().contains(['.', 'e', 'E']))
        })
        .ok_or_else(|| decode("v must be an integer"))?;
    if value.as_i64() != Some(current) {
        return Err(unknown_version(l2, value));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub enum Message<'a> {
    Text(&'a str),
    Binary(&'a [u8]),
}

/// A text message or binary frame with its JSON read once. Cheap to clone for another consumer.
#[derive(Clone, Debug)]
pub struct Envelope(Arc<EnvelopeData>);

#[derive(Debug)]
struct EnvelopeData {
    raw: Box<[u8]>,
    binary: bool,
    head: std::result::Result<Object, String>,
    body: usize,
}

pub fn envelope(message: Message<'_>) -> Envelope {
    let (raw, binary) = match message {
        Message::Text(s) => (s.as_bytes(), false),
        Message::Binary(b) => (b, true),
    };
    let split = if binary {
        raw.iter().position(|&b| b == b'\n')
    } else {
        Some(raw.len())
    };
    let head = match split {
        Some(end) => read_object(&raw[..end]),
        None => Err("frame without header line".into()),
    };
    Envelope(Arc::new(EnvelopeData {
        raw: raw.into(),
        binary,
        head,
        body: if binary {
            split.map_or(0, |end| end + 1)
        } else {
            0
        },
    }))
}

impl Envelope {
    pub fn head(&self) -> Option<&Object> {
        self.0.head.as_ref().ok()
    }
    pub fn error(&self) -> &str {
        self.0.head.as_ref().err().map_or("", String::as_str)
    }
    pub fn binary(&self) -> bool {
        self.0.binary
    }
    pub fn body_offset(&self) -> usize {
        self.0.body
    }
    pub fn raw(&self) -> &[u8] {
        &self.0.raw
    }
    pub fn body(&self) -> &[u8] {
        &self.0.raw[self.0.body..]
    }
    pub fn kind(&self) -> Option<&str> {
        self.head()?.get("type")?.as_str()
    }
    /// The reference of a snapshot reference with every field it needs, `stream` included.
    pub fn reference(&self) -> Option<crate::SnapshotRef> {
        if self.binary() || self.kind() != Some("snapshot_ref") {
            return None;
        }
        self.head()?.get("stream")?.as_str()?;
        crate::SnapshotRef::read(self.head()?).ok()
    }
    /// The block of a block message: an L2, L4 or PositionMap frame.
    pub fn block(&self) -> Option<u64> {
        self.kind()
            .is_some_and(|kind| self.binary() && ["l2", "l4", "posmap"].contains(&kind))
            .then(|| self.head()?.get("block")?.as_u64())
            .flatten()
    }
    /// Which stream of a connection the message is of: a frame by its type, a reference or status by its `stream`; none for a notice, the connection's. Anything else:
    /// `main`, the first stream.
    pub fn owner<'a>(&'a self, main: &'a str) -> Option<&'a str> {
        if self.binary() {
            return self.kind().or(Some(main));
        }
        match self.kind() {
            Some("notice") => None,
            Some("snapshot_ref" | "stream_status") => self
                .head()
                .and_then(|h| h.get("stream"))
                .and_then(Value::as_str)
                .or(Some(main)),
            _ => Some(main),
        }
    }
}

pub(crate) fn read_object(raw: &[u8]) -> std::result::Result<Object, String> {
    match serde_json::from_slice(raw) {
        Ok(Value::Object(head)) => Ok(head),
        Ok(_) => Err("expected a JSON object".into()),
        Err(e) => Err(format!("not JSON: {e}")),
    }
}

pub(crate) fn header_line(raw: &[u8]) -> Result<(Object, &[u8])> {
    let end = raw
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| decode("missing header line"))?;
    Ok((read_object(&raw[..end]).map_err(decode)?, &raw[end + 1..]))
}

#[derive(Clone, Debug)]
pub(crate) struct Header {
    pub block: u64,
    pub time: String,
    pub sent: i64,
}

pub(crate) fn header(head: &Object) -> Result<Header> {
    Ok(Header {
        block: block_field(head)?,
        time: time_field(head)?.to_owned(),
        sent: head
            .get("sent")
            .and_then(Value::as_i64)
            .ok_or_else(|| decode("sent must be an integer"))?,
    })
}

pub(crate) fn block_field(head: &Object) -> Result<u64> {
    head.get("block")
        .and_then(Value::as_u64)
        .ok_or_else(|| decode("block must be an unsigned integer"))
}

pub(crate) fn time_field(head: &Object) -> Result<&str> {
    head.get("time")
        .and_then(Value::as_str)
        .ok_or_else(|| decode("time must be a string"))
}

pub(crate) fn frame_header(env: &Envelope, kind: &str, current: i64) -> Result<Header> {
    let head = env.head().ok_or_else(|| decode(env.error()))?;
    if !env.binary() || env.kind() != Some(kind) {
        return Err(decode(format!("expected a {kind} frame")));
    }
    version(head, kind == "l2", current)?;
    header(head)
}

pub(crate) fn keyframe_header<'a>(
    doc: &'a [u8],
    kind: &str,
    current: i64,
) -> Result<(Object, &'a [u8])> {
    let (head, body) = header_line(doc)?;
    if head.get("type").and_then(Value::as_str) != Some(kind) {
        return Err(decode(format!("expected a {kind} document")));
    }
    version(&head, kind == crate::l2::SNAPSHOT_DOCUMENT, current)?;
    if head.get("enc").and_then(Value::as_str) != Some("zstd") {
        return Err(decode("unknown keyframe compression"));
    }
    Ok((head, body))
}

/// The byte ranges needed to download a binary keyframe. The empty name is L4's global part.
pub struct KeyframeIndex {
    pub block: u64,
    pub time: String,
    pub version: i64,
    pub body: usize,
    pub ranges: Vec<(String, usize, usize)>,
}

/// Read a keyframe header from a complete document or the beginning of a range response.
pub fn keyframe_index(stream: crate::StreamName, document: &[u8]) -> Result<KeyframeIndex> {
    let (kind, version) = match stream {
        crate::StreamName::L2 => (crate::l2::SNAPSHOT_DOCUMENT, crate::l2::VERSION),
        crate::StreamName::L4 => ("l4_keyframe", crate::l4::VERSION),
        crate::StreamName::PositionMap => ("posmap_keyframe", crate::posmap::VERSION),
    };
    let (head, body) = keyframe_header(document, kind, version)?;
    let parse_range = |fields: &[Value]| {
        let [start, end] = fields else {
            return Err(decode("bad keyframe range"));
        };
        let offset = |v: &Value| {
            v.as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| decode("invalid keyframe offset"))
        };
        let (start, end) = (offset(start)?, offset(end)?);
        if start > end {
            return Err(decode("inverted keyframe range"));
        }
        Ok((start, end))
    };
    let mut ranges = Vec::new();
    if stream == crate::StreamName::L4 {
        let global = head
            .get("global")
            .and_then(Value::as_array)
            .ok_or_else(|| decode("missing global keyframe range"))?;
        let (start, end) = parse_range(global)?;
        ranges.push((String::new(), start, end));
    }
    let index = head
        .get("idx")
        .and_then(Value::as_array)
        .ok_or_else(|| decode("missing keyframe index"))?;
    let mut names = std::collections::HashSet::new();
    for entry in index {
        let fields = entry
            .as_array()
            .ok_or_else(|| decode("bad keyframe index"))?;
        let [name, range @ ..] = fields.as_slice() else {
            return Err(decode("bad keyframe index"));
        };
        let name = name
            .as_str()
            .filter(|name| !name.is_empty())
            .ok_or_else(|| decode("invalid keyframe market"))?;
        let (start, end) = parse_range(range)?;
        if !names.insert(name) {
            return Err(decode("a market with two parts"));
        }
        ranges.push((name.to_owned(), start, end));
    }
    Ok(KeyframeIndex {
        block: block_field(&head)?,
        time: time_field(&head)?.to_owned(),
        version,
        body: document.len() - body.len(),
        ranges,
    })
}

/// Compressed parts fetched by range. L4 requires the global part and PositionMap has none.
pub struct KeyframeParts<'a> {
    pub block: u64,
    pub time: &'a str,
    pub version: i64,
    pub global: Option<&'a [u8]>,
    pub markets: Vec<(&'a str, &'a [u8])>,
}

impl KeyframeIndex {
    pub(crate) fn parts<'a>(&'a self, document: &'a [u8]) -> Result<KeyframeParts<'a>> {
        let body = document
            .get(self.body..)
            .ok_or_else(|| decode("missing keyframe body"))?;
        let mut global = None;
        let mut markets = Vec::new();
        for (name, start, end) in &self.ranges {
            let part = body
                .get(*start..*end)
                .ok_or_else(|| decode("keyframe part outside document"))?;
            if name.is_empty() {
                global = Some(part);
            } else {
                markets.push((name.as_str(), part));
            }
        }
        Ok(KeyframeParts {
            block: self.block,
            time: &self.time,
            version: self.version,
            global,
            markets,
        })
    }
}

pub(crate) fn check_keyframe_version(l2: bool, version: i64, expected: i64) -> Result<()> {
    if version != expected {
        return Err(unknown_version(l2, version));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }
    pub fn remaining(&self) -> usize {
        self.0.len()
    }
    pub fn empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let (value, rest) = self
            .0
            .split_at_checked(count)
            .ok_or_else(|| decode("truncated binary data"))?;
        self.0 = rest;
        Ok(value)
    }

    pub fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut value = [0; N];
        value.copy_from_slice(self.take(N)?);
        Ok(value)
    }

    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    pub fn varint(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let byte = self.byte()?;
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(value);
            }
        }
        Err(decode("varint exceeds ten bytes"))
    }

    pub fn count(&mut self) -> Result<usize> {
        usize::try_from(self.varint()?).map_err(|_| decode("length out of range"))
    }

    pub fn signed(&mut self) -> Result<i64> {
        Ok(zigzag(self.varint()?))
    }
    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.count()?;
        self.take(n)
    }
    pub fn text(&mut self) -> Result<&'a str> {
        std::str::from_utf8(self.bytes()?).map_err(|_| decode("invalid UTF-8"))
    }

    pub fn end(&self) -> Result<()> {
        if self.empty() {
            Ok(())
        } else {
            Err(decode("trailing binary data"))
        }
    }
}

pub(crate) fn zigzag(value: u64) -> i64 {
    (value >> 1) as i64 ^ -((value & 1) as i64)
}

pub(crate) fn h32(bytes: &[u8]) -> u32 {
    let mut h = crc32fast::hash(bytes);
    h = (h ^ (h >> 16)).wrapping_mul(0x85ebca6b);
    h = (h ^ (h >> 13)).wrapping_mul(0xc2b2ae35);
    h ^ (h >> 16)
}

pub(crate) fn address(text: &str) -> Option<Address> {
    let text = text
        .strip_prefix("0x")
        .or_else(|| text.strip_prefix("0X"))
        .unwrap_or(text);
    let mut bytes = [0; 20];
    hex::decode_to_slice(text, &mut bytes).ok()?;
    Some(bytes)
}

pub(crate) fn unzstd(bytes: &[u8]) -> Result<Vec<u8>> {
    zstd::stream::decode_all(bytes).map_err(|e| decode(format!("zstd: {e}")))
}
