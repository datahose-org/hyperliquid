"""Writes fast/LICENSE-THIRD-PARTY.txt: the licenses of all third-party code in the backend's wheels.

A wheel holds the compiled extension and the datahose program, which is also a download of its own.
Many licenses require that their text comes with every binary. fast/pyproject.toml puts the file into
the wheel, the release workflow into the program downloads.

Run it again after each change of ``Cargo.lock``::

    python3 tools/third_party_licenses.py           # writes the file
    python3 tools/third_party_licenses.py --check   # fails if the file is out of date
"""

import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

REPOSITORY = Path(__file__).resolve().parent.parent
OUTPUT = REPOSITORY / "fast" / "LICENSE-THIRD-PARTY.txt"

# musl is the C library linked into the Linux program; Cargo doesn't list it. The version is the one
# the release's Rust brings (src/ci/docker/scripts/musl.sh in rust-lang/rust).
MUSL_VERSION = "1.2.5"
MUSL_LICENSE = REPOSITORY / "tools" / "licenses" / "musl-COPYRIGHT.txt"

# Each Rust package of ours that ends up in a binary, with the platforms it is built for: those of
# the fast-wheels and program jobs in .github/workflows/package.yml.
OTHER_PLATFORMS = ["x86_64-apple-darwin", "aarch64-apple-darwin", "x86_64-pc-windows-msvc"]
BUILDS = {
    "datahose-hyperliquid-fast": ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", *OTHER_PLATFORMS],
    "datahose-hyperliquid-cli": ["x86_64-unknown-linux-musl", "aarch64-unknown-linux-musl", *OTHER_PLATFORMS],
}

LICENSE_FILE = re.compile(r"(licen[cs]e|copying|copyright|notice|unlicense)", re.IGNORECASE)

INTRO = """\
Licenses of third-party software in this package

The compiled parts of this software (the Python extension and the datahose program) contain the Rust
packages listed below, unchanged. Their source code is at the address given with each. Where a
package offers several licenses ("OR"), you may choose one. The license of Datahose's own code is in
LICENSE-MIT and LICENSE-APACHE.

They also contain parts of the Rust standard library (https://github.com/rust-lang/rust), copyright
(c) The Rust Project Contributors, licensed under MIT OR Apache-2.0. The text of both licenses is
below.

The datahose program for Linux also contains the C library musl (https://musl.libc.org). Its
copyright notice is at the end.
"""

# zstd is offered under BSD or GPL version 2; we take BSD, so its GPL text is left out.
NOT_CHOSEN = {("zstd-sys", "zstd/COPYING")}


def compiled_packages(root: str, target: str) -> list[dict[str, Any]]:
    """Return the packages that are compiled into one of our packages for a platform."""
    command = ["cargo", "metadata", "--locked", "--format-version=1", "--filter-platform", target]
    result = subprocess.run(command, cwd=REPOSITORY, check=True, stdout=subprocess.PIPE)
    metadata = json.loads(result.stdout)
    packages = {package["id"]: package for package in metadata["packages"]}
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    waiting = [id for id, package in packages.items() if package["name"] == root]
    found = set()
    while waiting:
        id = waiting.pop()
        if id in found:
            continue
        found.add(id)
        for dependency in nodes[id]["deps"]:
            kinds = packages[dependency["pkg"]]["targets"][0]["kind"]
            # build scripts, tests and macros run at build time and aren't in the binary
            if "proc-macro" not in kinds and any(k["kind"] is None for k in dependency["dep_kinds"]):
                waiting.append(dependency["pkg"])
    return [packages[id] for id in found]


def license_texts(package: dict[str, Any]) -> list[str]:
    """Return the text of every license file in a package, with those of C code it contains."""
    folder = Path(package["manifest_path"]).parent
    files = [
        path
        for path in sorted(folder.rglob("*"))
        if path.is_file()
        and LICENSE_FILE.match(path.name)
        and path.suffix not in (".rs", ".py", ".toml")
        and (package["name"], path.relative_to(folder).as_posix()) not in NOT_CHOSEN
    ]
    if not files:
        raise SystemExit(f"{package['name']} {package['version']} has no license file")
    return [path.read_text(encoding="utf-8", errors="replace").strip() for path in files]


def render() -> str:
    """Return the content of the file: the list of packages, then each license text once."""
    packages = {}
    for root, targets in BUILDS.items():
        for target in targets:
            for package in compiled_packages(root, target):
                if not package["name"].startswith("datahose-hyperliquid"):  # our own
                    packages[package["name"], package["version"]] = package
    # Texts that differ only in white space count as the same.
    texts: dict[str, tuple[str, list[str]]] = {}
    lines = []
    for (name, version), package in sorted(packages.items()):
        license = package["license"] or "see its license file"
        lines.append(f"- {name} {version}: {license}, https://crates.io/crates/{name}/{version}")
        for text in license_texts(package):
            users = texts.setdefault(" ".join(text.split()), (text, []))[1]
            if f"{name} {version}" not in users:
                users.append(f"{name} {version}")
    parts = [INTRO, "\n".join(lines) + "\n"]
    for text, users in texts.values():
        text = "\n".join(line.rstrip() for line in text.splitlines())
        parts.append(f"{'=' * 80}\n{', '.join(users)}\n{'=' * 80}\n\n{text}\n")
    musl = MUSL_LICENSE.read_text(encoding="utf-8").strip()
    parts.append(f"{'=' * 80}\nmusl {MUSL_VERSION}\n{'=' * 80}\n\n{musl}\n")
    return "\n".join(parts)


def main() -> None:
    """Write the file, or compare it with ``--check``."""
    text = render()
    if "--check" not in sys.argv[1:]:
        OUTPUT.write_text(text, encoding="utf-8", newline="\n")
    elif not OUTPUT.exists() or OUTPUT.read_text(encoding="utf-8") != text:
        raise SystemExit(f"{OUTPUT.name} is out of date: run {Path(__file__).name}")


if __name__ == "__main__":
    main()
