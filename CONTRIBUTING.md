# Contributing

Use Python 3.11 or newer. Building the optional Python extension, the `datahose`
program or testing the Rust crates also requires a Rust toolchain.

The specifications in [spec/](spec/) come first: a change to the wire format or to the
programming interface updates them in the same change, and a behaviour every client must
share gets a test vector in [spec/vectors/](spec/vectors/). Python and Rust follow the
same interface and are released together.

Run the tests and checks that CI runs:

```sh
DATAHOSE_BACKEND=python uv run --locked --extra dev pytest
DATAHOSE_BACKEND=rust uv run --locked --extra dev --extra fast pytest
uv run --locked --extra dev ruff check
uv run --locked --extra dev ruff format --check
uv run --locked --extra dev mypy
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked -p datahose-hyperliquid-core -p datahose-hyperliquid -p datahose-hyperliquid-cli
python3 tools/third_party_licenses.py --check
```

The wheels and program downloads carry the licenses of the third-party code compiled into
them, in `fast/LICENSE-THIRD-PARTY.txt`. After a change of `Cargo.lock`, write it again with
`python3 tools/third_party_licenses.py`.

From a checkout, `uv sync --extra fast` builds and installs the Rust backend. Keep
`--extra fast` on subsequent `uv run` commands that use it.

The `datahose` command in a checkout is the Python one. To have it hand over to the
Rust program as an installed one does, with the backend installed (`uv sync --extra fast`):

```sh
cargo build --release -p datahose-hyperliquid-cli
mkdir -p fast/python/datahose/hyperliquid_rs/bin
cp target/release/datahose fast/python/datahose/hyperliquid_rs/bin/   # datahose.exe on Windows
```

The folder is ignored by git. Copy the program again after each change: the command runs
whatever program it finds there.

Keep the Python version, the Cargo workspace version, and the `fast` extra's exact
dependency in sync when preparing a release (a test checks it). Publishing a GitHub release
named `v<version>` starts the Package workflow. It runs the Tests, Static and Vectors
workflows, builds the Python package with README links to the release tag, builds the
`datahose` program for each target, checks it and puts it into the extension's wheel, builds
the optional extension and installs it through `[fast]` on each target, and builds the crates
as crates.io would. Only when all of that passed do the publishing jobs start, and each waits
for a maintainer's approval in the `release` environment: the program downloads on the
release page, both Python packages on PyPI, and the crates on crates.io (core, sources, cli).
A version number can never be uploaded again: a fix is a new version. A publishing job that
failed half way can be re-run: it skips what PyPI or crates.io already has.

Running the workflow by hand (Actions, Package, Run workflow) is the trial: the same checks,
then TestPyPI (environment `testpypi`) and a crates.io dry run, no downloads.

Set up once, with no stored token anywhere: on PyPI and TestPyPI, a trusted publisher for
`datahose-hyperliquid` and for `datahose-hyperliquid-fast` (repository `datahose-org/hyperliquid`,
workflow `package.yml`, environment `release` on PyPI, `testpypi` on TestPyPI; the same values on
both packages, or a run may upload only one of them); on crates.io, the same trusted publisher
(environment `release`) for each of the three crates; in GitHub, the environments `release`
(required reviewer, `v*` tags only) and `testpypi` (`main` only). crates.io takes a trusted
publisher only for a crate it already has: a new crate's first version goes up with a token
that is revoked afterwards.
