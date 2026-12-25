# Cache process

A cache process keeps one or more Datahose streams ready and serves them again, in the same
format, to programs that connect to it ([l2.md](l2.md), [l4.md](l4.md),
[posmap.md](posmap.md)). A program that connects has its books after one fast download from
the cache process, instead of waiting for the next snapshot reference from Datahose (about 30
seconds, [l2.md](l2.md) section 5, rule 2). To a program it is a Datahose server: the programs
of [l2.md](l2.md), [l4.md](l4.md) and [posmap.md](posmap.md) work against it by changing the
address, and need no token (the cache process holds it).

What a cache process adds is this document's: how it joins a program (section 3), the documents
it serves (section 4), what it does when upstream misbehaves (section 6) and where it may listen
(section 2). Everything else (messages, checksums, acks, close codes) is the stream's own.

## 1. What it serves

- **Streams**: any of `l2`, `l4` and `posmap` (and later streams with the same shape: messages
  by block number, snapshot references, documents). PositionMap may come on the upstream
  connection of `l2` or `l4` ([posmap.md](posmap.md) section 1), as an API key that gives both
  allows: one connection for both streams. Each stream still has its own window and documents
  (section 3); a program asks for either or both (section 2).
- **Markets**: those it was started with; all markets if none were named. A program asks for
  markets inside that set (section 2).
- It reads each stream like any client does, so it checks every checksum and notices every gap
  upstream ([l2.md](l2.md) section 5); it keeps serving while upstream is in sync or resyncs.

## 2. Connecting

```text
wss://<cache>/subscribe?streams=l2&coins=BTC,ETH&from=1220034657
```

The parameters, WebSocket settings and `User-Agent` are as in [l2.md](l2.md) section 1, with
these differences:

- **Address**: the cache process's own; a default of `ws://127.0.0.1:8766` on the machine it runs
  on. There is no access token and no other restriction on who connects: a cache process can
  be run for other machines. It is the operator's to protect. A program must not send its
  Datahose access token to a cache process: the token is Datahose's, and the cache process holds
  its own (our clients send none when told to use a cache process, `--source cache`).
- **Encryption**: `ws://` and `http://` only on the loopback address. On any other address it
  serves `wss://` and `https://` only, with a certificate and key its operator gives it; an
  operator can switch this off (the CLI's `--insecure-plain`), and it then warns every time it
  starts. A program trusts the certificate with its own trust store; nothing here is specified
  for that.
- **`coins`**: market names inside the set the cache process serves. As in l2.md, the number is
  checked (more than 1000 names gets HTTP 400, with the reason as plain text) and the names are
  not: a name it doesn't serve is accepted and never appears. The messages hold only the markets
  asked for (`l2`, `posmap`). For `l4` they hold every market the cache process serves, because
  a frame can only be decoded with the state of every market in it ([l4.md](l4.md) section 2): a connection to the `l4` stream that names markets other than exactly the ones the
  cache process serves gets HTTP 400, and says so. Leave `coins` out to get them all.
- **`streams`**: as upstream ([posmap.md](posmap.md) section 1): `l2,posmap` and `l4,posmap`
  (either order) make one connection carry both streams, if the cache process serves both.
  Each stream joins and resumes by itself (section 3, `from` applies to both), with its own
  window and documents. The messages differ from upstream's in nothing (section 5). Notices
  belong to the connection and are sent once.
- **Refused** with HTTP 400, the reason as plain text: a stream the cache process doesn't
  serve, any `streams` upstream refuses, a `channel` parameter, and a `from` that isn't a block
  number.
- **Version**: a program whose `User-Agent` names a version the cache process can't serve is
  closed with 4010 and a reason naming the version to update to (l2.md section 5). The cache
  process itself is a client of its upstream and gets the same treatment there, so a version
  fits only if it fits both steps: upstream, cache process, program.

## 3. Joining

The cache process holds, per stream:

- the **window**: the last block messages, raw, as upstream sent them, in block order without
  gaps (a repeat is dropped; a gap empties the window and it starts again at the message after
  the gap);
- its **documents** (section 4), each for the block of an upstream snapshot reference it has
  fetched.

A document of block `d` is **usable** when the window isn't empty, starts at a block ≤ `d` + 1,
and reaches at least `d`. That is exactly the test a client applies to a reference
([l2.md](l2.md) section 5, rule 2), made on the window.

**A program joins** (no `from`, or a `from` the window can't continue, below):

1. Pick the usable document with the highest block `d`. If there is none (a window with a
   gap, or a cache process just started), send the notices and status of step 2 and the whole
   window, then go on with step 4: the program buffers, and the first document that becomes
   usable is announced to it as after a gap (below). It is never left without messages, which
   would look like a dead connection (l2.md section 5, rule 11).
2. Send every notice it holds ([l2.md](l2.md) section 2) and upstream's `delayed` stream status
   if that is the newest, then the window's messages from block
   `d` on (the block `d` message itself if the window still has it), each as the program should
   get it (section 5).
3. Send a snapshot reference of block `d` (the same fields as upstream's reference, with the
   `time` and `sent` of upstream's) whose `url` is the document's address on this cache process
   (section 4).
4. After that, send every message of the stream as it arrives.

A client that follows rule 2 of l2.md section 5 is now in sync after fetching the document
over this connection. Messages of blocks ≤ `d` that it buffered are ignored once the document is
applied.

**A program resumes** with `from=B`: when the window starts at a block ≤ `B` + 1, send the
notices and a `delayed` as in step 2, then the window's messages after `B`, then the stream. No
document is needed. A window that ends before `B` (the cache process is behind the program,
for example after the program moved from another one) has no messages after `B`: the program
ignores the stream up to `B` (l2.md section 5, rule 4) and goes on at `B` + 1.

Otherwise (the window starts after `B` + 1, or is empty) the program joins as above: it
receives messages starting after a gap, which is how it learns to resync (l2.md section 5,
rule 6), and the reference that follows brings it back.

`from` belongs to the same markets (l2.md section 5, rule 10). A cache process can't tell
when the markets a program gets from it changed under the program's `B`: a restart with other
markets, or a program that moved to another cache process serving others. The program, or its
operator, restarts it then, with fresh books and without `from`.

**After a gap upstream** every program connected sees the gap too: the cache process passes on
the message after it as it came. The window starts again there, and each document fetched
after that, as soon as it is usable, is announced to every connected program with a reference
like step 3, so a program that went back to waiting is brought back in sync. Its buffer starts
no later than the window, so a document usable on the window is usable for it.

## 4. Documents

The cache process fetches, at every snapshot reference upstream sends, the document it points
to, and serves it itself:

```text
GET /documents/<stream>/<block>
```

- The reference's `url` is `<scheme>://<address>/documents/<stream>/<block>` with the scheme
  of the connection (`https` over `wss`, `http` over `ws`) and the address the program
  connected to (the `Host` header). A program takes it as given, as always.
- The body is upstream's document, limited to the markets the cache process serves (upstream's
  has every market, and the others get no updates here, so a program that loaded them would
  show stale books): the snapshot (`l2`) or keyframe document (`l4`, `posmap`) of those
  markets, without HTTP compression. It keeps upstream's `v`: the cache process never changes
  a document's version. A cache process that serves every market serves upstream's document
  as it came.
- **Ranges**: `Range: bytes=a-b` is answered with 206, `Content-Range` and those bytes (`b`
  beyond the end is the end; `a` beyond the end gets 416). Documents are fetched in parts
  ([l2.md](l2.md) and [l4.md](l4.md) section 2), so this is required for every stream.
- A document stays fetchable for at least 5 minutes after the cache process fetched it, and
  the newest one always. After that, and for a block it never had, the answer is 404.
- The `User-Agent` rules of l2.md section 2 apply as for the stream.

## 5. What the messages are

Block messages and frames are upstream's, unchanged and in order, with these exceptions:

- `l2` frames are cut to the markets the program asked for (without `coins`: those the cache
  process serves, as its documents hold): the header line as it came, then only the parts of
  those markets, in their order and byte for byte; a frame that has none of them keeps its
  place as the header line alone ([l2.md](l2.md) section 2). Nothing else in a frame changes;
  `sent` is upstream's, so a program's receive time minus `sent` still measures the delay since
  Datahose sent it.
- `posmap` frames are cut the same way: the header line as it came, then only the sections of
  those markets, in their order and byte for byte; a frame that has none of them keeps its
  place as the header line alone, as a Datahose server sends it ([posmap.md](posmap.md)
  section 2). The section checksums stay valid: each covers its own market only.
- Upstream's snapshot references are not passed on: they point upstream. The cache process
  sends its own (section 3), each with the `stream` it belongs to.
- A notice is passed on once to the programs connected, and sent to every program that joins
  or resumes (the same notice, with the same `id`).
- A stream status is passed on to the programs connected, every one as it came. A program that
  joins or resumes while upstream's newest status is `delayed` gets that message. A new upstream
  connection ends it: a delay still on is announced again on that connection
  ([l2.md](l2.md) section 2). If the new connection's first block of the stream comes before
  any status of it, the programs connected get a `recovered` the cache process makes, before
  that block: `sent` by its own clock, `delayedS` the delay's last `delayedS` plus the seconds
  since the cache process received that message, rounded (no clock of upstream's is compared
  with its own). A status belongs to the stream it names; on an upstream
  connection with two streams, each stream keeps its own.
- Only the stream's own block messages count ([posmap.md](posmap.md) section 1); anything else
  that carries a block number is dropped.

The cache process sends no message of its own beyond these, and none that a Datahose server
doesn't.

## 6. When upstream ends

- Upstream disconnects or resyncs: the cache process reconnects and resyncs as any client does
  ([l2.md](l2.md) section 5, rule 10). Programs see what upstream's gap shows them (section 3).
- Upstream refuses for good (HTTP 400, 401, close code 4010, or an API key it no longer
  accepts: [l2.md](l2.md) section 1 and close codes 4011–4013), or sends a format version the
  cache process can't read ([l2.md](l2.md) section 6; the cache process needs updating): the
  cache process stops serving that stream (both, when they share the upstream connection). It doesn't retry a 401 as a client does: only its
  operator can fix the token, and programs are better told than left waiting. Programs
  connected are closed with 1013 and a reason that says why; a new connection to that stream
  is closed the same way. Programs reconnect by l2.md's rule 10, which is what they do for an
  overloaded server.

## 7. Acks and closing

As in [l2.md](l2.md) section 5, rule 9 and the close codes: a program sends `ack <block>` every
second. The cache process closes (4008) a program whose newest ack is more than 300 blocks
behind the stream, one that sent no ack within 60 seconds of its first block message, and one for
which more messages are waiting than it can hold. On a connection with two streams, "the stream"
is whichever is ahead, and the first block message is the first of either
([posmap.md](posmap.md) section 1). It closes with 1008 a program that sends anything
else. A program that doesn't answer a close is let go after a short time (1 second).

## 8. Test vectors

[vectors/cache/join.json](vectors/cache/join.json): cases for `l2` of a cache process fed an
upstream (messages by block, documents, notices, stream statuses) and programs that connect at given points,
with the messages each must receive. A step is one of:

| Step | Meaning |
|---|---|
| `{"block": N}` | upstream sends the L2 message of block `N`, with BTC and ETH in it |
| `{"document": N}` | the cache process has fetched the document of block `N` |
| `{"notice": "id"}` | upstream sends the notice with this id |
| `{"status": "delayed" or "recovered"}` | upstream sends a stream status with this state |
| `{"upstream": "reconnected"}` | the cache process connects to upstream again, resuming |
| `{"attach": name, "from": B or null, "coins": [...] or null, "host": "...", "secure": bool}` | a program connects |

`expect` gives, per program name, every message it gets by the end of the steps, in order:
`["l2", block, [markets]]`, `["snapshot_ref", block, url]`, `["notice", id]` or
`["stream_status", state]`.

[vectors/cache/acks.json](vectors/cache/acks.json): when a program is closed for its acks
(section 7), on one stream or two: block messages, other messages and acks at given times, and
what a check at a given time finds (`open`, `behind` or `no ack`).
