//! Reading archive files (spec/archive.md): the header and the records, without what they mean
//! for the client (that is the replay's job).

use crate::error::ArchiveError;
use serde_json::{Map, Value};
use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
};

pub(crate) const SUFFIX: &str = ".dharc.zst";
const TYPE: &str = "datahose_archive";
/// 2: references and statuses without `stream` are the file's stream's.
const READS: [i64; 2] = [2, 3];

pub(crate) const K_HEADER: u8 = 0;
pub(crate) const K_TEXT: u8 = 1;
pub(crate) const K_BINARY: u8 = 2;
pub(crate) const K_DOCUMENT: u8 = 3;
pub(crate) const K_CONNECTED: u8 = 4;
pub(crate) const K_FAILED: u8 = 5;
/// Fetched by the recorder for a new file, to play it back on its own.
pub(crate) const K_FILE_DOCUMENT: u8 = 6;

const HEAD: usize = 13; // kind, received (ns), length
const REF: usize = 8; // a document or failed fetch: the block of its reference

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Header {
    pub stream: String,
    /// None: all markets.
    pub coins: Option<Vec<String>>,
}

impl Header {
    /// The same stream and markets, in whatever order the header names them (as Python).
    pub(crate) fn same_markets(&self, other: &Header) -> bool {
        fn markets(h: &Header) -> Option<std::collections::BTreeSet<&str>> {
            h.coins
                .as_ref()
                .map(|c| c.iter().map(String::as_str).collect())
        }
        self.stream == other.stream && markets(self) == markets(other)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Record {
    pub kind: u8,
    /// When the client received it: nanoseconds since 1970-01-01 UTC.
    pub received_ns: u64,
    pub data: Vec<u8>,
}

impl Record {
    /// Seconds since 1970-01-01 UTC.
    pub fn received(&self) -> f64 {
        self.received_ns as f64 / 1e9
    }

    /// A document's or failed fetch's reference block (checked when the record was read).
    pub fn reference(&self) -> u64 {
        u64::from_le_bytes(self.data[..REF].try_into().expect("checked length"))
    }

    pub fn document(&self) -> &[u8] {
        &self.data[REF..]
    }
}

/// The records after the header; after an error (damage, or a file that ends inside a record)
/// nothing more.
pub(crate) struct Records {
    z: zstd::stream::read::Decoder<'static, BufReader<File>>,
    version: i64,
    stream: String,
    done: bool,
}

impl Iterator for Records {
    type Item = Result<Record, ArchiveError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let record = match next(&mut self.z) {
            Ok(Some(r)) => r,
            Ok(None) => {
                self.done = true;
                return None;
            }
            Err(e) => {
                self.done = true;
                return Some(Err(e));
            }
        };
        Some(Ok(if self.version >= 3 {
            record
        } else {
            labeled(record, &self.stream)
        }))
    }
}

/// The header of an archive file and its other records. A file without a readable header
/// gives an error whose `is_no_header` is set.
pub(crate) fn read_archive(path: &Path) -> Result<(Header, Records), ArchiveError> {
    let file = File::open(path)
        .map_err(|e| ArchiveError::new(format!("can't open {}: {e}", path.display())))?;
    let mut z = zstd::stream::read::Decoder::new(file)
        .map_err(|e| ArchiveError::new(format!("can't read {}: {e}", path.display())))?;
    let first = next(&mut z).ok().flatten();
    let Some(first) = first.filter(|r| r.kind == K_HEADER) else {
        return Err(ArchiveError::no_header(
            "not an archive file, or one cut off before its header (no header)",
        ));
    };
    let head: Map<String, Value> = match serde_json::from_slice(&first.data) {
        Ok(Value::Object(head)) => head,
        Ok(_) => return Err(ArchiveError::new("not an archive file")),
        Err(_) => return Err(ArchiveError::new("unreadable archive header")),
    };
    if head.get("type").and_then(Value::as_str) != Some(TYPE) {
        return Err(ArchiveError::new("not an archive file"));
    }
    let version = head.get("v");
    let Some(v) = version
        .and_then(Value::as_i64)
        .filter(|v| READS.contains(v))
    else {
        let shown = version.map_or_else(|| "None".to_owned(), Value::to_string);
        return Err(ArchiveError::new(format!(
            "archive version {shown}: this version of datahose-hyperliquid can't read it"
        )));
    };
    let stream = head.get(if v >= 3 { "stream" } else { "channel" });
    let coins = match head.get("coins") {
        None | Some(Value::Null) => Some(None),
        Some(Value::Array(list)) => list
            .iter()
            .map(|c| c.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .map(Some),
        Some(_) => None,
    };
    let (Some(stream), Some(coins)) = (stream.and_then(Value::as_str), coins) else {
        return Err(ArchiveError::new("bad archive header"));
    };
    let header = Header {
        stream: stream.to_owned(),
        coins,
    };
    let records = Records {
        z,
        version: v,
        stream: stream.to_owned(),
        done: false,
    };
    Ok((header, records))
}

/// Read until `buf` is full or the content ends: the number of bytes read.
fn fill(z: &mut impl Read, buf: &mut [u8]) -> Result<usize, ArchiveError> {
    let mut got = 0;
    while got < buf.len() {
        match z.read(&mut buf[got..]) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(ArchiveError::new(format!("damaged file: {e}"))),
        }
    }
    Ok(got)
}

fn next(z: &mut impl Read) -> Result<Option<Record>, ArchiveError> {
    let mut head = [0; HEAD];
    match fill(z, &mut head)? {
        0 => return Ok(None),
        HEAD => {}
        _ => return Err(ArchiveError::new("the file ends inside a record")),
    }
    let kind = head[0];
    let received_ns = u64::from_le_bytes(head[1..9].try_into().expect("8 bytes"));
    let length = u32::from_le_bytes(head[9..13].try_into().expect("4 bytes")) as usize;
    // read as it comes, not allocated from the length: a damaged length can claim gigabytes
    let mut data = Vec::new();
    z.take(length as u64)
        .read_to_end(&mut data)
        .map_err(|e| ArchiveError::new(format!("damaged file: {e}")))?;
    if data.len() < length {
        return Err(ArchiveError::new("the file ends inside a record"));
    }
    if kind == K_TEXT && std::str::from_utf8(&data).is_err() {
        return Err(ArchiveError::new(
            "damaged file: a text record that isn't UTF-8",
        ));
    }
    if matches!(kind, K_DOCUMENT | K_FAILED | K_FILE_DOCUMENT) && data.len() < REF {
        return Err(ArchiveError::new(
            "damaged file: document record without its reference block",
        ));
    }
    Ok(Some(Record {
        kind,
        received_ns,
        data,
    }))
}

/// What a version 2 record to relabel holds: one of the types, or an escape that may spell one.
const V2_TYPES: [&[u8]; 4] = [
    b"\"snapshot_ref\"",
    b"\"stream_status\"",
    b"\"notice\"",
    b"\\u",
];

/// A version 2 record as version 3 holds it (spec/archive.md section 2): a reference or stream
/// status without `stream` (or with `null`) is the file's stream's, and a notice's `switch`
/// names its stream in `stream` instead of `channel`.
fn labeled(record: Record, stream: &str) -> Record {
    let holds = |t: &[u8]| record.data.windows(t.len()).any(|w| w == t);
    if record.kind != K_TEXT || !V2_TYPES.iter().any(|t| holds(t)) {
        return record;
    }
    let Ok(Value::Object(m)) = serde_json::from_slice::<Value>(&record.data) else {
        return record;
    };
    let kind = m.get("type").and_then(Value::as_str);
    let relabeled = if matches!(kind, Some("snapshot_ref" | "stream_status"))
        && m.get("stream").is_none_or(Value::is_null)
    {
        let mut out = Map::new();
        out.insert("type".into(), m["type"].clone());
        out.extend(m);
        out.insert("stream".into(), stream.into());
        out
    } else if let Some(Value::Object(switch)) = m.get("switch").filter(|_| kind == Some("notice")) {
        if !switch.contains_key("channel") || switch.contains_key("stream") {
            return record;
        }
        let switch: Map<String, Value> = switch
            .iter()
            .map(|(k, v)| {
                (
                    if k == "channel" { "stream" } else { k }.to_owned(),
                    v.clone(),
                )
            })
            .collect();
        let mut out = m;
        out.insert("switch".into(), Value::Object(switch));
        out
    } else {
        return record;
    };
    Record {
        data: serde_json::to_vec(&Value::Object(relabeled)).expect("JSON from JSON"),
        ..record
    }
}

/// Sort key for file names, oldest first: by hour, then a file of a restart within the hour
/// (`<stream>-<YYYY-MM-DD>T<HH>-<seconds>.dharc.zst`) after the hour's first.
pub(crate) fn file_order(name: &str) -> (String, u64) {
    let stem = name.strip_suffix(SUFFIX).unwrap_or(name);
    if name.ends_with(SUFFIX) {
        if let Some((hour, seconds)) = stem.rsplit_once('-') {
            let b = hour.as_bytes();
            let is_hour = b.len() >= 3
                && b[b.len() - 3] == b'T'
                && b[b.len() - 2..].iter().all(u8::is_ascii_digit);
            if is_hour && !seconds.is_empty() && seconds.bytes().all(|c| c.is_ascii_digit()) {
                if let Ok(n) = seconds.parse() {
                    return (hour.to_owned(), n);
                }
            }
        }
    }
    (stem.to_owned(), 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_of_a_restart_come_after_the_hours_first() {
        let mut names = [
            "l4-2026-12-01T06.dharc.zst",
            "l4-2026-12-01T05-1796102700.dharc.zst",
            "l4-2026-12-01T05.dharc.zst",
        ];
        names.sort_by_key(|n| file_order(n));
        assert_eq!(
            names,
            [
                "l4-2026-12-01T05.dharc.zst",
                "l4-2026-12-01T05-1796102700.dharc.zst",
                "l4-2026-12-01T06.dharc.zst",
            ]
        );
    }
}
