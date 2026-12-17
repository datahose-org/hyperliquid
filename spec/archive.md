# Archive files

An archive file holds one stream exactly as a client received it: every message,
every document it fetched (snapshots, keyframes), and when each arrived. Playing it back
through the client rules of [l2.md](l2.md), [l4.md](l4.md) or [posmap.md](posmap.md) section 5
gives the same books and blocks the client had live. Nothing in it is new wire format: the
messages and documents are those of the stream's specification; this document only adds the
framing around them.

## 1. File

- A file is zstd-compressed: one or more complete zstd frames, one after the other. A
  recorder may end a frame and start the next at any time (so that a file being written can
  be read up to there).
- Name: `<stream>-<YYYY-MM-DD>T<HH>.dharc.zst`, the UTC hour the recording of the file
  started in, e.g. `l4-2026-12-01T05.dharc.zst`. Readers take the stream from the header,
  not from the name.
- If a file of that name exists already (the recorder was restarted within the hour), the new
  file is `<stream>-<YYYY-MM-DD>T<HH>-<seconds>.dharc.zst`, `<seconds>` being its start in
  seconds since 1970-01-01 UTC, e.g. `l4-2026-12-01T05-1796102700.dharc.zst`. If that name
  exists too (two recordings started in the same second), the next second whose name is free.
  A recorder never overwrites a file: it creates the file only if no file of that name exists
  (an atomic check, so that two recorders writing to one directory can't both take a name).
  In time order it comes after the hour's first file and before the next hour's (sorting the
  names as text doesn't give that order).
- A recorder starts a new file every hour (section 3); a file can be played back on its own.

## 2. Records

The decompressed content is a sequence of records:

| Bytes | Field | Meaning |
|---|---|---|
| 1 | `kind` | What the record holds (below). |
| 8 | `received` | When the client received it: nanoseconds since 1970-01-01 UTC, unsigned little-endian. |
| 4 | `length` | Length of `data` in bytes, unsigned little-endian. |
| `length` | `data` | The content. |

| `kind` | `data` |
|---|---|
| 0 | **Header**: a JSON object (below). Always the first record, and only there. |
| 1 | A **text message** from the stream, as received (UTF-8). |
| 2 | A **binary message** from the stream, as received. |
| 3 | A **fetched document**: the block of the reference it was fetched for (8 bytes, unsigned little-endian), then the document (below). |
| 4 | A **new connection**: the client connected (again). `data` is empty. |
| 5 | A **failed fetch**: the block of the reference whose document couldn't be fetched (8 bytes, unsigned little-endian). |
| 6 | A **document for this file**: as kind 3, but fetched by the recorder, not the client, for the reference that starts the file (section 3). |

Readers skip records of a kind they don't know.

The **header**:

```json
{"type":"datahose_archive","v":3,"stream":"l4","coins":["BTC","ETH"]}
```

| Field | Type | Meaning |
|---|---|---|
| `type` | string | `datahose_archive`. |
| `v` | integer | Version of this format: 3. A reader that doesn't know the version stops. |
| `stream` | string | The stream recorded: `l2`, `l4` or `posmap`. |
| `coins` | array of strings or null | The markets the connection asked for; null: all markets. |

Readers ignore header fields they don't know.

**Version 2** files are read too. Their header has `channel` instead of `stream` (the same
values), and may have `rides`, which readers ignore. Their references and stream statuses were
recorded from connections that labeled only a second stream's: in a version 2 file, a reference
or stream status without `stream`, or with `null`, is the file's stream's, and a notice's
`switch` names its stream in `channel`. Every other rule is the same, and
files of both versions play back one after the other (section 4).

A **fetched document** is the document behind a reference's `url`:

- `l2`: a snapshot document (l2.md section 2), of the asked markets only as for `l4`, with
  its own `idx` ranges.
- `l4`: a keyframe document (l4.md section 2). When the connection asked for some markets
  only, it holds the global part and those markets' parts, with its own `global` and `idx`
  ranges: a valid keyframe document of fewer markets, with the fetched document's `v`.
- `posmap`: a PositionMap keyframe document (posmap.md section 2), of the asked markets only
  as for `l4`, with its own `idx` ranges.

A document or failed fetch names its reference by block, so it can't be taken for another
reference's: a reference can arrive while a fetch runs. Messages that arrived while a fetch
ran come between the reference and the fetch's record, as they did live.

Records are in the order the client got them; that order is what a reader relies on. It is
also the order of `received`, unless the computer's clock was set back while recording.

## 3. Recording

A recorder is a client following the stream by its rules. It writes:

1. the header;
2. a new-connection record each time it connects;
3. every message it receives, in order;
4. every fetch the client makes, once the client has loaded what it got: the document, or a
   failed fetch (also for a document the client can't use, e.g. a snapshot cut short or a part
   that doesn't decompress: the client takes it as a failed fetch too, l2.md rule 3).

So that every file can be played back on its own, a recorder starts a new file at the first
snapshot reference of the file's stream after each full hour (UTC): one whose `stream` names
it. A reference of another stream, or one without `stream`, is recorded like any message but
never starts a file, since its document isn't this stream's. The new file begins with the header, the
block messages it received for that reference's block and the blocks after it (they arrived
before the reference), and the reference itself; the recorder fetches that reference's document itself,
even when the client is in sync and wouldn't need it, and writes it as a document for this
file (kind 6) once it has it, wherever the stream has got to by then. If that fetch fails or
its document can't be read, it writes nothing and goes on recording. The reference's own block is among those messages so that the reference is
usable (l2.md rule 2) even when it arrived before the next block's message, as it can from a
cache process. Those first messages are in both files; played back one file after the other, the second file's copies
are repeats, which the client rules ignore. A new file has no new-connection record of its
own: the connection goes on; there is one only if the client connects again.

**The start of a recording.** The first file of a recording starts where the recorder
connected, not at a snapshot reference, so it holds the blocks that came before the client's
first snapshot too. Played back from that file, the client waits for its first usable
snapshot as it did live (l2.md rules 1 to 3: normally up to one snapshot interval, longer when
a reference can't be used or its fetch fails, and a recording may end before one comes;
a player doesn't wait out that time, section 4), and
the blocks up to the snapshot's block never reach the books: the snapshot already holds what
they changed. These records are kept anyway, because an archive is a copy of what the client
received: playing it back shows what the client saw live (its gaps, delays, notices and
reconnects included), and a reader of the records, or a recorder of a replay, still finds in
them what doesn't need the books, such as trades. Later files start at a reference (above)
and have no such lead-in.

**A connection with two streams** (`streams=l2,posmap` or `l4,posmap`) is recorded into a
series of files for each stream, each as above: a file gets its own stream's messages (a
frame by its `type`, a reference or stream status by its `stream`; what names neither stream
goes to the L2 or L4 files, [posmap.md](posmap.md) section 1) and fetches, and the
connection's notices and new connections. Each series plays back on its own; played
together, the records of both are merged in `received` order, each series' own in file order.
Within a series `received` can go back: the first messages of an hour's file are copies with
their first times, and the computer's clock can be set back. So the merge goes by each
series' latest `received` so far (a record that goes back is merged at the time of the
record before it); at equal times the L2 or L4 series comes first. Nothing depends on the
exact interleaving: the two streams have no order between them ([posmap.md](posmap.md)
section 1).

A file being written may end in the middle of a record (the recorder stopped or crashed).
A reader stops there; what came before stays usable. A damaged file (zstd that can't be
decompressed, a text record that isn't UTF-8, a document or failed-fetch record shorter than
its 8-byte reference block) is read the same way: up to the first damaged record. Played as
one of several files, playback goes on with the next file as if the damaged one ended there
(the blocks lost in between are a gap, l2.md rule 6). A player tells its user which files it
could only play in part.

## 4. Playing back

Read the records in order and act as the client did live. A client fetches one document at
a time, but playback doesn't need to know which: a fetch's record says that the client
fetched that reference, and the client state has to keep, while waiting, every usable
reference that arrived (also those that came while a fetch ran) until the buffer no longer
reaches back to it, or until a resync, which forgets them all.

- **Header**: set up the stream's client state.
- **New connection**: as a reconnect that resumes (l2.md rule 10): in sync, stay in sync; the
  next block continues the books or is a gap. Otherwise "after connecting" (l2.md rule 1).
- **Text or binary message**: handle it by the stream's rules, with `received` as its
  arrival time.
- **Fetched document**: if the client is waiting, a reference of the record's block arrived
  while it was waiting (since its last resync or new connection: a resync abandons every
  fetch), and the buffer still reaches back to it (its first block ≤ the
  reference's block + 1, l2.md rule 2), load the document by the rules for that reference
  (a document it can't use leaves it waiting, l2.md rule 3). Otherwise ignore it, unread: a
  document the client no longer had use for must not stop playback (an unknown version, for
  example). Played through, this loads exactly the documents the client loaded live.
- **Document for this file**: the same, but only while playback hasn't been in sync yet
  (since it started, or since a file that starts again, below; a snapshot whose checksums
  disagree doesn't count, l2.md rule 3): it lets a file played on its
  own, or after files that never got in sync, start where the client was already in sync.
  Once playback has been in sync, ignore it: the client didn't have it live. If loading it
  doesn't leave playback in sync (the document can't be used, is of a version the player
  doesn't read, or a checksum disagrees, in the
  snapshot or in a buffered block applied after it), go on as if the record weren't there:
  the buffer and the references the client found usable stay as they were.
- **Failed fetch**: under the same test, the fetch of that reference failed (l2.md rule 3):
  the client stays waiting. Otherwise ignore it.

Acks are not part of playing back. A player may wait between records so that they come at
the recorded pace (or faster); `received` gives the times. Until playback is first in sync
(when two streams play together, both of them at the same time), it doesn't wait: the lead-in at the start of a
recording (section 3), which kept the client waiting live for up to a snapshot interval or
longer, plays at once. From the record that first brings it in sync, it keeps the pace,
measured from that record as it is played, before the program has taken its blocks (not from
the first record, which would let the records after it come in a burst, to make up the time
not waited). Every later wait is the recorded one, also after a
gap or a file that starts again: those show what happened live.

Several files, one hour after the other, play back as one stream when their headers record
the same stream and the same `coins` (the same markets, in any order), whatever their version: continue with the next file's records after the last
record of the previous one. A file whose `coins` differ (from the last file that held a
record of a kind played: a file of only its header, or of records skipped, changes nothing) starts as a new connection that
doesn't resume (l2.md rule 1), of its own `coins`: the books of the files before it held
other markets, and nothing in the stream would correct them. It starts so as its first record
is played: two streams played together play the other stream's earlier records before it, with
this stream's books still those of the file before. (A player asked for some markets
of its own keeps to those, whatever each file holds.)

## 5. Test vectors

[vectors/archive/](vectors/archive/) holds `l4.dharc.zst`, an archive of the first 40 frames
of [vectors/l4/stream.json](vectors/l4/stream.json): the header, a new connection, three
frames, the keyframe reference, the frames that arrived during the fetch, a failed fetch, the
reference again, the frames that arrived during the second fetch, the keyframe document, then
the other frames. `l4.json` gives its header, then every record
after the header in file order (`kind`, `received`, the `length` and SHA-256 of `data`), and
the blocks a client gets playing it back: the keyframe block, then every frame's block.

`playback.json` holds the rules of section 4 as cases: L2 archive files written out as their
records (text messages, new connections, documents, documents for a file and failed fetches,
each document with its reference's block and its text), and for each way of playing them (one
file on its own, or several one after the other) the blocks a player gives, and whether it
then stops at a version it doesn't read. The cases cover a failed fetch, a reference kept
during it, a document for a fetch the client dropped, a version the player doesn't read, a
file played on its own that loads the client's fetch of a later reference, a new file starting
with its reference's own block, a document for the file once and never in sync, one that
doesn't bring playback in sync or is of a version the player doesn't read, a resync that
forgets the references before it, files of other markets (and ones without records), and damage: a text record that
isn't UTF-8, a document record without its reference block, a file that ends inside a record,
and files without a header (empty, or cut inside it), each with the files a player reports
as played only in part; and a version 2 file, alone and followed by a version 3 file. `tools/archive_vectors.py` writes it; its expected blocks are written
from this document, not from a player. (Two series played together have no vector: no block
depends on how their records interleave, section 3; only when the pace starts does, and the
pace, a player's choice, has no vector.)
