# hyperliquid — agent rules

Client side of the Datahose Hyperliquid streams (L2, L4, PositionMap): receives and decodes them
on the user's machine. A datahose.org project, not affiliated with Hyperliquid.

## Git

- **Attribution:** the human maintainer is author and committer; an AI agent goes in a
  `Co-Authored-By: <Name> <email>` trailer (last block, blank line before), e.g.
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never commit under an agent
  identity. `🤖 Generated with …` goes in PR descriptions only, never in commits.
- Commit only your own files (`git add <paths>`, never `-A`).
- This repository gets only `main` and release tags; work in progress is never pushed here.

## Layout: sources × sinks

Everything is a source (delivers blocks and keeps books) or a sink (consumes a source) on one
core; any source plugs into any sink (`spec/api.md` section 1).

| Part | Where | What |
|---|---|---|
| core | `src/datahose/hyperliquid/core/` (Python), `core/` (Rust crate `datahose-hyperliquid-core`) | codecs, books, client states; no I/O |
| Rust backend | `fast/` (`datahose-hyperliquid-fast`) | the Rust core behind the Python API |
| sources | `live.py`, `replay.py`, `sources.py`, `stream.py` (Python), `sources/` (Rust crate `datahose-hyperliquid`) | the live stream (also from a cache process), archive files played back |
| sinks | `record.py`, `proxy/`, `cache/` | archive files, the local proxy, the cache process |
| CLI | `cli/` (Python), `cli/` (Rust crate `datahose-hyperliquid-cli`, program `datahose`) | `datahose` with a subcommand per tool (`check`, `record`, `proxy`, `cache`), shared flags (`--source`, `--streams`, `--coins`) |
| spec | `spec/` | wire formats, archive format, API, test vectors |

## Spec first

- `spec/` is the source of truth for the wire format: framing, L2/L4 messages, snapshot/diff
  semantics, sequence numbers, gap handling.
- Any codec change updates `spec/` in the same commit. The spec must let a third party write a
  decoder in another language without reading our code.
- `spec/api.md` is the source of truth for the programming interface every implementation
  offers (Python, Rust, and the Rust backend behind the Python API). A change to a public name
  or its behaviour updates `spec/api.md` in the same commit; everything it doesn't list is
  internal.

## Languages and packages

- **Python and Rust are released together.** The Rust crates follow the logic of the Python API
  (`spec/api.md`) in Rust's own idioms; wire behaviour comes from `spec/` and its vectors, not
  from either implementation's code.
- Two independent implementations: the Python package is pure Python (it installs anywhere,
  users never need a Rust toolchain), the Rust crates are written from the spec, not from the
  producer's code (vectors written by the producer must be able to catch a shared bug).
- **Rust backend for Python:** the Rust core (decoders, client states, books) can run behind the
  same Python API, an invisible speed-up. It ships as the optional distribution
  `datahose-hyperliquid-fast` (import `datahose.hyperliquid_rs`, installed with
  `pip install "datahose-hyperliquid[fast]"`), the only one with prebuilt wheels. The Python
  package uses it only at its own exact version, and falls back to pure Python when it is
  missing. Only the core is wrapped: sources and sinks stay Python. See `spec/api.md` section 9.
- **The `datahose` program in Rust** (`cli/`, crate `datahose-hyperliquid-cli`): the same
  commands, flags, output and exit codes as the Python one, with its own sinks (cache process,
  proxy, archive writer) on the Rust sources; no Python needed. It is the version users install
  and run; the Python command is the fallback where it isn't available, and the one to modify.
  Each command's behaviour comes from `spec/` and its vectors, as for the libraries. It ships
  inside the backend's wheels (`datahose/hyperliquid_rs/bin/`; the installed Python command
  hands over to it, `spec/api.md` section 9), as a download per platform on the release page,
  and with `cargo install datahose-hyperliquid-cli`.
- `spec/vectors/` keeps them equal: every test suite runs against the same vector files; a
  behaviour every implementation must share gets a vector. The Python test suite runs with both
  backends (`DATAHOSE_BACKEND=python` and `rust`).
- Binaries: pure-Python package and the backend's wheels on PyPI, Rust crates on crates.io.
- Python: 3.11 or newer. Distribution `datahose-hyperliquid`, import `datahose.hyperliquid.<part>`,
  sources in `src/datahose/hyperliquid/`. `datahose` is a namespace package: never ship a
  `datahose/__init__.py`.
- Rust crates: `datahose-hyperliquid-<part>` (e.g. `datahose-hyperliquid-core`); the sources are
  the crate `datahose-hyperliquid` itself.
- License: `MIT OR Apache-2.0` (`LICENSE-MIT`, `LICENSE-APACHE`; same string in
  `Cargo.toml` and `pyproject.toml`).

## Writing

- README, docs, error messages and CLI help are for users: plain English, no jargon.
- Brand: "Datahose" (not DataHose); the domain always lowercase, datahose.org (also in "A datahose.org
  project"), here and on the website; "Hyperliquid" spelled out, never "HL" in user-facing text.
- "Level" means order book level only (L1 BBO … L4 orders with owner). Call alternatives
  "Option 1/2/3".

## Sessions

- One job per session; the repo carries the context, not the chat. Open work is tracked
  outside this repo, which has to be release ready.
- Scratch output goes to `tmp/ai/<YYYY-MM-DD>-<session-id[:8]>/` (git-ignored), never `/tmp`.
