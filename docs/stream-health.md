# Stream health

## Delayed data and reconnects

When Datahose reports a delay, the connection can stay open. Blocks catch up as the
upstream feed recovers. Read the latest `StreamStatus` via `stream.status` in Python
or `stream.status()` in Rust. Use it to surface a delay in your application's
health reporting. Read the status separately for each stream in a combined source.

The streams are served from Cloudflare's network, which restarts its servers now and then
as part of normal operation, up to several times a day. Each restart closes the
connection; the client reconnects and resumes after the last block it applied, usually in
about a second, and the books carry on without a gap. `reconnects` (Python) or
`reconnects()` (Rust) counts these; a program needs to do nothing about them.

The client handles dropped connections and can resume when the missing blocks are
available. If it has to reload a full book, wait for the next snapshot block before
using the books again. Use the client's state counters to track gaps, snapshots and
checksum mismatches. With Rust, read the state between blocks and release the guard
from `state()` before awaiting the next block.

## Notices

Datahose may send a notice about a format change or an upcoming minimum client
version. If a format notice says your version cannot read the new format, update by
the date in the notice.

- **Python** — Read `stream.notices`, or collect the client's logs from
  `datahose.hyperliquid.notice` and `datahose.hyperliquid.status`.
- **Rust** — Read `stream.notices()` or configure a logger to collect notices and status
  updates from the client.

Notices are available by ID, oldest first. If you display a notice after each
block, track which IDs you have already shown.

## When the stream stops

Python raises `Stopped` from its live block iterator. Rust yields `Error::Stopped`.
Use the reason to decide what to tell the operator.

| Reason | Action |
|---|---|
| `UnknownVersion` | Update the client to read the stream's format. |
| `ClientTooOld` | Update to a version the service supports. |
| `RequestRefused` | Show the server's reason and correct the request before trying again. |

The [API contract](../spec/api.md#11-errors) describes other errors, including invalid
arguments and archive errors.
