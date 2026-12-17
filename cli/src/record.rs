//! Archive sink: records a source into hourly archive files (spec/archive.md section 3).
//!
//! Any source records: the live stream, a cache process, a replay, or two streams of one
//! connection. The files hold the messages as they arrived (a replay's as recorded): the
//! source's markets go into the header, for the readers to keep, but the messages aren't cut
//! down to them (an L4 frame can't be). The recorder is one of the source's taps: it writes every
//! new connection, message and fetched snapshot the source receives. At the stream's first
//! snapshot reference after each full hour it starts a new file that plays back on its own: the
//! recent block messages from that reference's block on, the reference, and its document, which
//! it fetches itself.
//!
//! Two streams of one connection (L2 or L4 with PositionMap) are recorded into two series of
//! files, one per stream: each gets its stream's messages and documents and the connection's
//! notices and new connections.

use datahose_hyperliquid::{core::Envelope, Fetcher, SnapshotRef, Source, StreamName, Tap};
use futures::FutureExt;
use std::{
    collections::VecDeque,
    fs::File,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

const LOG: &str = "datahose.hyperliquid.record";

/// Block messages kept for the start of the next file.
pub const RECENT: usize = 2_000;
/// How long closing waits for a document still being fetched for a new file.
const CLOSE_WAIT: std::time::Duration = std::time::Duration::from_secs(1);
/// A file being written is readable up to its last flush.
const FLUSH_EVERY_S: f64 = 60.0;
const HOUR: f64 = 3600.0;

pub const TYPE: &str = "datahose_archive";
pub const VERSION: u64 = 3;
pub const SUFFIX: &str = ".dharc.zst";

pub const K_HEADER: u8 = 0;
pub const K_TEXT: u8 = 1;
pub const K_BINARY: u8 = 2;
pub const K_DOCUMENT: u8 = 3;
pub const K_CONNECTED: u8 = 4;
pub const K_FAILED: u8 = 5;
/// Fetched by the recorder for a new file, to play it back on its own.
pub const K_FILE_DOCUMENT: u8 = 6;

/// `<stream>-<YYYY-MM-DD>T<HH>.dharc.zst` for the UTC hour of `started` (seconds since 1970).
pub fn file_name(stream: &str, started: f64) -> String {
    let at = chrono::DateTime::from_timestamp(started as i64, 0).unwrap_or_default();
    format!("{stream}-{}{SUFFIX}", at.format("%Y-%m-%dT%H"))
}

/// Writes one archive file (spec/archive.md section 2).
pub struct ArchiveWriter {
    z: Option<zstd::stream::write::Encoder<'static, BufWriter<File>>>,
    level: i32,
}

impl ArchiveWriter {
    pub fn new(
        file: File,
        stream: &str,
        coins: Option<&[String]>,
        received: f64,
        level: i32,
    ) -> std::io::Result<Self> {
        let z = zstd::stream::write::Encoder::new(BufWriter::new(file), level)?;
        let mut writer = Self { z: Some(z), level };
        let head =
            serde_json::json!({"type": TYPE, "v": VERSION, "stream": stream, "coins": coins});
        writer.write(K_HEADER, received, head.to_string().as_bytes())?;
        Ok(writer)
    }

    pub fn connected(&mut self, received: f64) -> std::io::Result<()> {
        self.write(K_CONNECTED, received, b"")
    }

    pub fn message(&mut self, env: &Envelope, received: f64) -> std::io::Result<()> {
        let kind = if env.binary() { K_BINARY } else { K_TEXT };
        self.write(kind, received, env.raw())
    }

    /// The document fetched for the reference of block `reference`.
    pub fn document(&mut self, reference: u64, doc: &[u8], received: f64) -> std::io::Result<()> {
        self.write(
            K_DOCUMENT,
            received,
            &[&reference.to_le_bytes()[..], doc].concat(),
        )
    }

    /// The document the recorder fetched for the reference of block `reference` that starts
    /// this file, so that it plays back on its own.
    pub fn file_document(
        &mut self,
        reference: u64,
        doc: &[u8],
        received: f64,
    ) -> std::io::Result<()> {
        self.write(
            K_FILE_DOCUMENT,
            received,
            &[&reference.to_le_bytes()[..], doc].concat(),
        )
    }

    /// The fetch for the reference of block `reference` failed.
    pub fn failed(&mut self, reference: u64, received: f64) -> std::io::Result<()> {
        self.write(K_FAILED, received, &reference.to_le_bytes())
    }

    /// End the current zstd frame, so that the file can be read up to here.
    pub fn flush(&mut self) -> std::io::Result<()> {
        if let Some(z) = self.z.take() {
            let mut file = z.finish()?;
            file.flush()?;
            self.z = Some(zstd::stream::write::Encoder::new(file, self.level)?);
        }
        Ok(())
    }

    pub fn close(&mut self) -> std::io::Result<()> {
        if let Some(z) = self.z.take() {
            z.finish()?.flush()?;
        }
        Ok(())
    }

    fn write(&mut self, kind: u8, received: f64, data: &[u8]) -> std::io::Result<()> {
        let z = self.z.as_mut().ok_or(std::io::ErrorKind::BrokenPipe)?;
        let len = u32::try_from(data.len()).map_err(|_| std::io::ErrorKind::InvalidInput)?;
        z.write_all(&[kind])?;
        z.write_all(&((received * 1e9).round() as u64).to_le_bytes())?;
        z.write_all(&len.to_le_bytes())?;
        z.write_all(data)
    }
}

impl Drop for ArchiveWriter {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// A new file, never one that exists (another recorder's, or this one's restarted within the
/// hour): `path`, else the name with the start second, else with the next free second, which
/// keeps the files in the order they were started (spec/archive.md section 1).
fn create(path: &Path, mut start: i64) -> std::io::Result<(PathBuf, File)> {
    let open = |p: &Path| File::options().write(true).create_new(true).open(p);
    match open(path) {
        Ok(file) => return Ok((path.to_owned(), file)),
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e),
        Err(_) => {}
    }
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    loop {
        let other = path.with_file_name(name.replace(SUFFIX, &format!("-{start}{SUFFIX}")));
        match open(&other) {
            Ok(file) => return Ok((other, file)),
            Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e),
            Err(_) => start += 1,
        }
    }
}

/// What a recorder reads of its source while it records: the clock (a replay's: the record being
/// played) and each stream's markets (a replay's follow each file's header).
struct Reading(std::sync::Weak<Source>);

impl Reading {
    fn clock(&self) -> f64 {
        self.0.upgrade().map_or_else(now, |s| s.clock())
    }

    fn coins(&self, stream: StreamName) -> Option<Vec<String>> {
        self.0.upgrade().and_then(|s| s.coins_of(stream))
    }
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// A fetch the recorder's task drives and its taps can look at.
type Fetching = futures::future::Shared<futures::future::BoxFuture<'static, Option<Vec<u8>>>>;

/// The files of one stream: a new one at its first snapshot reference after each full hour.
struct Track {
    stream: &'static str,
    name: StreamName,
    fetcher: Fetcher,
    writer: Option<ArchiveWriter>,
    /// The markets in the current file's header.
    coins: Option<Vec<String>>,
    hour: i64,
    flushed: f64,
    /// (block, message, received)
    recent: VecDeque<(u64, Envelope, f64)>,
    /// The document being fetched for the current file: its reference, the fetch.
    pending: Option<(SnapshotRef, Fetching)>,
    /// An earlier file still waiting for its document: it ends when that has come. With the
    /// block that started the next file: the earlier one's frames end before it.
    retiring: Vec<(ArchiveWriter, SnapshotRef, u64, Fetching)>,
    /// The fetches need a task to drive them (live); a replay's come as playback reaches their
    /// document, and are written at the next record, in the order of the recording.
    drive: bool,
    fetches: Vec<tokio::task::JoinHandle<()>>,
}

struct Inner {
    out: PathBuf,
    /// The stream whose connection carries them all (the first).
    connection: &'static str,
    names: Vec<&'static str>,
    tracks: Vec<Track>,
    files: Vec<PathBuf>,
    source: Reading,
    closed: bool,
    /// The first file that couldn't be written: the recording has failed.
    error: Option<String>,
}

/// Writes what a source receives into archive files in `out`: one series of files per stream.
/// [`close`](Self::close) it, so the last files are complete. [`files`](Self::files): every
/// file, oldest first.
pub struct Recorder(Arc<Mutex<Inner>>);

fn lock(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(|e| e.into_inner())
}

impl Recorder {
    pub fn new(source: &Arc<Source>, out: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(out)?;
        let tracks: Vec<Track> = source
            .streams()
            .into_iter()
            .map(|stream| Track {
                stream: stream.name(),
                name: stream,
                fetcher: match stream {
                    StreamName::L2 => source.l2().expect("an L2 stream").fetcher(),
                    StreamName::L4 => source.l4().expect("an L4 stream").fetcher(),
                    StreamName::PositionMap => source.pm().expect("a PositionMap stream").fetcher(),
                },
                writer: None,
                coins: None,
                hour: -1,
                flushed: 0.0,
                recent: VecDeque::with_capacity(RECENT),
                pending: None,
                retiring: Vec::new(),
                drive: source.transport() == "live",
                fetches: Vec::new(),
            })
            .collect();
        let names: Vec<&'static str> = tracks.iter().map(|t| t.stream).collect();
        let inner = Arc::new(Mutex::new(Inner {
            out: out.to_owned(),
            connection: names[0],
            names,
            tracks,
            files: Vec::new(),
            source: Reading(Arc::downgrade(source)),
            closed: false,
            error: None,
        }));
        source.taps().push(Box::new(RecorderTap(inner.clone())));
        Ok(Self(inner))
    }

    pub fn files(&self) -> Vec<PathBuf> {
        lock(&self.0).files.clone()
    }

    /// Why the recording failed (a file that couldn't be written), if it did.
    pub fn error(&self) -> Option<String> {
        lock(&self.0).error.clone()
    }

    /// Ends when the recording has failed: why.
    pub async fn failed(&self) -> String {
        let mut every = tokio::time::interval(std::time::Duration::from_millis(250));
        loop {
            every.tick().await;
            if let Some(why) = self.error() {
                return why;
            }
        }
    }

    /// Finish every file (a document fetched for a new file gets a moment to be written); the
    /// recorder writes nothing more. The error if a file couldn't be written.
    pub async fn close(&self) -> Result<(), String> {
        let fetches: Vec<_> = lock(&self.0)
            .tracks
            .iter_mut()
            .flat_map(|t| t.fetches.drain(..))
            .collect();
        for mut fetch in fetches {
            if tokio::time::timeout(CLOSE_WAIT, &mut fetch).await.is_err() {
                fetch.abort();
            }
        }
        let mut inner = lock(&self.0);
        for i in 0..inner.tracks.len() {
            inner.settle(i);
        }
        inner.closed = true;
        for i in 0..inner.tracks.len() {
            inner.tracks[i].recent = VecDeque::new();
            inner.tracks[i].pending = None;
            for (mut writer, _, _, _) in std::mem::take(&mut inner.tracks[i].retiring) {
                let done = writer.close(); // its document never came
                inner.written(done, i);
            }
            if let Some(mut writer) = inner.tracks[i].writer.take() {
                let done = writer.close();
                inner.written(done, i);
            }
        }
        inner.error.clone().map_or(Ok(()), Err)
    }
}

struct RecorderTap(Arc<Mutex<Inner>>);

impl Inner {
    /// The current file of track `i`, opened if there is none.
    fn current(&mut self, i: usize, received: f64) -> Option<&mut ArchiveWriter> {
        if self.tracks[i].writer.is_some()
            && self.source.coins(self.tracks[i].name) != self.tracks[i].coins
        {
            // a replay reached a file of other markets (spec/archive.md section 5): its records
            // go under their own header, not under the markets of the file before
            self.end_file(i, u64::MAX);
            self.tracks[i].recent.clear(); // the old markets' blocks: never the new file's
        }
        if self.tracks[i].writer.is_none() {
            self.open(i, received);
        }
        self.tracks[i].writer.as_mut()
    }

    fn open(&mut self, i: usize, received: f64) {
        let coins = self.source.coins(self.tracks[i].name); // the markets now
        let track = &mut self.tracks[i];
        let path = self.out.join(file_name(track.stream, received));
        let opened = create(&path, received as i64).and_then(|(path, file)| {
            let writer = ArchiveWriter::new(file, track.stream, coins.as_deref(), received, 19)?;
            Ok((path, writer))
        });
        match opened {
            Ok((path, writer)) => {
                log::info!(target: LOG, "recording into {}", path.display());
                track.writer = Some(writer);
                track.coins = coins;
                track.hour = (received / HOUR).floor() as i64;
                self.files.push(path);
            }
            Err(e) => {
                log::error!(target: LOG, "can't write {}: {e}", path.display());
                self.error
                    .get_or_insert_with(|| format!("can't write {}: {e}", path.display()));
            }
        }
    }

    fn written(&mut self, what: std::io::Result<()>, i: usize) {
        if let Err(e) = what {
            let stream = self.tracks[i].stream;
            log::error!(target: LOG, "can't write the {stream} file: {e}");
            self.error
                .get_or_insert_with(|| format!("can't write the {stream} file: {e}"));
        }
    }

    fn message(&mut self, i: usize, env: &Envelope, received: f64, shared: &Arc<Mutex<Inner>>) {
        self.settle(i); // a document that came before this record goes first
        let stream = self.tracks[i].stream;
        // a message of the stream itself; any other is recorded, but never a file's start
        let own = env.owner(stream) == Some(stream);
        let reference = env.reference().filter(|_| own);
        let block = env.block().filter(|_| own);
        if let Some(reference) = reference {
            let track = &self.tracks[i];
            // a later hour only: a clock set back doesn't start a file named before this one
            if track.writer.is_some() && (received / HOUR).floor() as i64 > track.hour {
                let done = self.tracks[i]
                    .writer
                    .as_mut()
                    .map(|w| w.message(env, received));
                self.written(done.unwrap_or(Ok(())), i); // the old file ends with it
                self.start(i, received, reference, shared);
            }
        }
        if let Some(writer) = self.current(i, received) {
            let done = writer.message(env, received);
            self.written(done, i);
        }
        let track = &mut self.tracks[i];
        if let Some(block) = block {
            if track.recent.len() == RECENT {
                track.recent.pop_front();
            }
            track.recent.push_back((block, env.clone(), received));
        }
        if received - track.flushed >= FLUSH_EVERY_S {
            track.flushed = received;
            let done = track.writer.as_mut().map(ArchiveWriter::flush);
            self.written(done.unwrap_or(Ok(())), i);
        }
    }

    /// A new file at `reference`: the block messages from its block on, the reference (written
    /// by the caller), then its document once fetched. A file whose document hasn't come yet stays
    /// open for it (or until the recorder closes).
    fn start(
        &mut self,
        i: usize,
        received: f64,
        reference: SnapshotRef,
        shared: &Arc<Mutex<Inner>>,
    ) {
        self.end_file(i, reference.block);
        self.open(i, received);
        let track = &mut self.tracks[i];
        let Some(writer) = track.writer.as_mut() else {
            return;
        };
        // its own block too: without a later one yet, the reference is still usable
        let copied = track
            .recent
            .iter()
            .filter(|(block, _, _)| *block >= reference.block)
            .try_for_each(|(_, env, at)| writer.message(env, *at));
        self.written(copied, i);
        // a replay's fetch waits for its document from here on; the document is written as soon
        // as it has come, at the next record or by the task that drives the fetch, whichever is first
        let (stream, block) = (self.tracks[i].stream, reference.block);
        let track = &mut self.tracks[i];
        let fetching: Fetching = track
            .fetcher
            .fetch(&reference)
            .map(move |r| match r {
                Ok(content) => content,
                Err(e) => {
                    // a version this client can't read, say: the file has no document to start from
                    log::error!(target: LOG, "the {stream} document of block {block} for a new file can't be had: {e}");
                    None
                }
            })
            .boxed()
            .shared();
        track.pending = Some((reference, fetching.clone()));
        if !track.drive {
            return;
        }
        let shared = shared.clone();
        track.fetches.retain(|f| !f.is_finished());
        track.fetches.push(tokio::spawn(async move {
            fetching.await;
            lock(&shared).settle(i);
        }));
    }

    /// End track `i`'s current file: closed, or, while its document is still being fetched, kept
    /// open for it, its frames those before block `until`.
    fn end_file(&mut self, i: usize, until: u64) {
        self.settle(i);
        if let Some(mut old) = self.tracks[i].writer.take() {
            match self.tracks[i].pending.take() {
                Some((r, fetching)) => {
                    // one file waits at a time: an earlier one still waiting won't get its document
                    for (mut earlier, _, _, _) in std::mem::take(&mut self.tracks[i].retiring) {
                        let done = earlier.close();
                        self.written(done, i);
                    }
                    self.tracks[i].retiring.push((old, r, until, fetching));
                }
                None => {
                    let done = old.close();
                    self.written(done, i);
                }
            }
        }
    }

    /// Write every document fetched for track `i`'s files that has come: into the current file,
    /// or into an earlier one waiting for it, which then ends.
    fn settle(&mut self, i: usize) {
        if self.closed {
            return;
        }
        let ready = |f: &Fetching| f.clone().now_or_never();
        if let Some(content) = self.tracks[i].pending.as_ref().and_then(|(_, f)| ready(f)) {
            let (reference, _) = self.tracks[i].pending.take().expect("pending");
            if let Some(doc) = self.file_document(i, &reference, u64::MAX, content) {
                let at = self.source.clock();
                let done = self.tracks[i]
                    .writer
                    .as_mut()
                    .map(|w| w.file_document(reference.block, &doc, at));
                self.written(done.unwrap_or(Ok(())), i);
            }
        }
        let mut k = 0;
        while k < self.tracks[i].retiring.len() {
            let Some(content) = ready(&self.tracks[i].retiring[k].3) else {
                k += 1;
                continue;
            };
            let (mut writer, reference, until, _) = self.tracks[i].retiring.remove(k);
            let doc = self.file_document(i, &reference, until, content);
            let at = self.source.clock();
            let done = doc
                .map_or(Ok(()), |doc| {
                    writer.file_document(reference.block, &doc, at)
                })
                .and_then(|()| writer.close());
            self.written(done, i);
        }
    }

    /// The document a new file at `reference` gets from fetched `content`: none for a failed fetch,
    /// or one a client couldn't use (tried as the client's own fetches are; one that can't be
    /// tried yet is kept: playback tries it itself).
    fn file_document(
        &self,
        i: usize,
        reference: &SnapshotRef,
        until: u64,
        content: Option<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        let content = content?;
        let track = &self.tracks[i];
        let after: Vec<Envelope> = track
            .recent
            .iter()
            .filter(|(b, _, _)| *b >= reference.block && *b < until) // the frames of its file
            .map(|(_, env, _)| env.clone())
            .collect();
        let coins = self.source.coins(track.name);
        let tried = datahose_hyperliquid::usable(
            track.stream,
            coins.as_deref(),
            reference,
            &content,
            &after,
        );
        if tried == Some(false) {
            return None;
        }
        document(track.stream, reference, &content)
    }
}

/// The fetched content as a file's document; none (logged) if it can't be read.
fn document(stream: &str, reference: &SnapshotRef, content: &[u8]) -> Option<Vec<u8>> {
    match datahose_hyperliquid::document(stream, content) {
        Ok(doc) => Some(doc),
        Err(e) => {
            log::warn!(target: LOG, "unreadable document {} ({e})", datahose_hyperliquid::core::shown_reference(&reference.url));
            None
        }
    }
}

impl Tap for RecorderTap {
    fn connected(&mut self, received: f64) {
        let mut inner = lock(&self.0);
        if inner.closed {
            return;
        }
        for i in 0..inner.tracks.len() {
            inner.settle(i); // a document that came before the new connection goes first
            if let Some(writer) = inner.current(i, received) {
                let done = writer.connected(received);
                inner.written(done, i);
            }
        }
    }

    fn message(&mut self, env: &Envelope, received: f64) {
        let mut inner = lock(&self.0);
        if inner.closed {
            return;
        }
        let owner = env.owner(inner.connection).map(str::to_owned); // none: a notice, the connection's
        let names = inner.names.clone();
        for i in 0..inner.tracks.len() {
            if datahose_hyperliquid::takes(owner.as_deref(), names[i], &names) {
                inner.message(i, env, received, &self.0);
            }
        }
    }

    fn fetched(
        &mut self,
        reference: &SnapshotRef,
        content: Option<&[u8]>,
        received: f64,
        stream: &str,
    ) {
        let mut inner = lock(&self.0);
        if inner.closed {
            return;
        }
        let Some(i) = inner.tracks.iter().position(|t| t.stream == stream) else {
            return;
        };
        inner.settle(i); // a document that came before this one goes first
                         // the client can't use an unreadable one either: it takes it as a failed fetch
        let doc = content.and_then(|c| document(stream, reference, c));
        if let Some(writer) = inner.current(i, received) {
            let done = match doc {
                Some(doc) => writer.document(reference.block, &doc, received),
                None => writer.failed(reference.block, received),
            };
            inner.written(done, i);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(
            file_name("l4", 1_764_565_200.5),
            "l4-2025-12-01T05.dharc.zst"
        );
    }
}
