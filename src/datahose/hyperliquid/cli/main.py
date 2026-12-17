"""The ``datahose`` command: finds the installed chains, parses the command line, runs one command.

Knows no chain (see :mod:`datahose.hyperliquid.cli`); moves into its own ``datahose`` package
once a second chain exists. Rules for every command:

- data on stdout; logs, progress and errors on stderr
- errors as one line ``datahose: error: ...``, a traceback only with ``--debug``
- exit codes: 0 OK, 1 failed, 2 usage error, 130 Ctrl-C, 141 output pipe closed (``| head``)
- logging: warnings by default, ``-v`` info, ``-vv`` debug, ``-q`` errors only

The installed command (:func:`entry`) first hands over to the Rust ``datahose`` program when the
Rust backend's package carries it at this package's version (``DATAHOSE_BACKEND=python`` keeps
the Python one): the same commands, faster, without Python.
"""

from __future__ import annotations

import argparse
import difflib
import importlib
import logging
import os
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, entry_points, version
from importlib.util import find_spec
from pathlib import Path
from types import ModuleType
from typing import Final

from datahose.hyperliquid._backend import BackendUnavailable, InvalidBackend

EXIT_OK: Final[int] = 0
EXIT_FAILED: Final[int] = 1
EXIT_USAGE: Final[int] = 2
EXIT_INTERRUPTED: Final[int] = 130
EXIT_BROKEN_PIPE: Final[int] = 141
ENTRY_POINTS: Final[str] = "datahose.chains"
RUST_PACKAGE: Final[str] = "datahose-hyperliquid-fast"


class CliError(Exception):
    """A failure the user can do something about: printed as one line, exit code 1."""


@dataclass(frozen=True)
class Chain:
    name: str
    version: str
    commands: dict[str, ModuleType]  # command name -> module (NAME, HELP, DESCRIPTION, add_arguments, run)


def _load(name: str, module: ModuleType) -> Chain:
    commands = {}
    for path in module.COMMANDS:
        cmd = importlib.import_module(path)
        commands[cmd.NAME] = cmd
    return Chain(name, module.VERSION, commands)


def find_chains() -> dict[str, Chain]:
    """Every installed chain, by name."""
    chains: dict[str, Chain] = {}
    for ep in entry_points(group=ENTRY_POINTS):
        if ep.name in chains:
            continue
        try:
            chains[ep.name] = _load(ep.name, ep.load())
        except Exception as e:  # a broken chain package must not break the others
            print(f"datahose: warning: can't load the {ep.name} commands, skipping them: {e}", file=sys.stderr)
    # the dispatcher ships with this chain for now, so it is there even when run from a source tree
    from datahose.hyperliquid import cli

    if cli.CHAIN not in chains:
        chains[cli.CHAIN] = _load(cli.CHAIN, cli)
    return dict(sorted(chains.items()))


def _prescan(argv: Sequence[str]) -> tuple[str | None, int | None]:
    """``--chain`` and where the command is in ``argv``, before parsing: the parser depends on them."""
    chain = command = None
    skip = False
    for i, a in enumerate(argv):
        if a == "--":
            break
        if skip:
            skip = False
        elif a == "--chain":
            chain, skip = (argv[i + 1] if i + 1 < len(argv) else None), True
        elif a.startswith("--chain="):
            chain = a.partition("=")[2]
        elif not a.startswith("-") and command is None:
            command = i
    return chain, command


def _misplaced(parser: argparse.ArgumentParser, argv: Sequence[str], at: int) -> str | None:
    """The option before ``argv[at]`` if it took that as its value: an option with a value that the
    command after it (past other flags) takes."""
    sub = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    name = next((a for a in argv[at + 1 :] if not a.startswith("-")), None) if at else None
    after = None if name is None else sub.choices.get(name)
    option = argv[at - 1]
    if after is not None and any(option in a.option_strings and a.nargs != 0 for a in after._actions):
        return option
    return None


def _commands(chains: dict[str, Chain], chain: str | None) -> dict[str, ModuleType]:
    """The commands to offer: the chosen chain's, or every chain's (the first chain with a name wins)."""
    if chain is not None:
        return chains[chain].commands
    found: dict[str, ModuleType] = {}
    for c in chains.values():
        for name, cmd in c.commands.items():
            found.setdefault(name, cmd)
    return dict(sorted(found.items()))


class _Formatter(argparse.RawDescriptionHelpFormatter):
    """Lists the commands without the bare ``COMMAND`` line argparse puts above them."""

    def _format_action(self, action: argparse.Action) -> str:
        if isinstance(action, argparse._SubParsersAction):
            return "".join(self._format_action(a) for a in action._get_subactions())
        return super()._format_action(action)


def _add_general_flags(p: argparse.ArgumentParser, chains: dict[str, Chain]) -> None:
    g = p.add_argument_group("general options")
    only = next(iter(chains)) if len(chains) == 1 else None
    g.add_argument(
        "--chain",
        choices=list(chains),
        default=only,
        metavar="NAME",
        help=f"which chain's data to use: {', '.join(chains)}" + (" (default: the only one installed)" if only else ""),
    )
    loud = g.add_mutually_exclusive_group()
    loud.add_argument("-v", "--verbose", action="count", default=0, help="show more of what is going on (-vv for everything)")
    loud.add_argument("-q", "--quiet", action="store_true", help="show errors only")
    g.add_argument("--log-file", type=Path, metavar="FILE", help="also write the log to FILE")
    g.add_argument("--debug", action="store_true", help="show the full details when something goes wrong")


def build_parser(chains: dict[str, Chain], chain: str | None = None) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="datahose",
        description="Datahose market data on your own machine.",
        epilog="Run 'datahose help COMMAND' to see a command's options.",
        formatter_class=_Formatter,
    )
    versions = "\n".join(f"datahose {c.name} {c.version}" for c in chains.values())
    parser.add_argument("--version", action="version", version=versions, help="show the version and exit")
    sub = parser.add_subparsers(dest="command", metavar="COMMAND", title="commands", required=True)
    commands = _commands(chains, chain)
    for name, cmd in commands.items():
        p = sub.add_parser(name, help=cmd.HELP, description=cmd.DESCRIPTION, usage="%(prog)s [options]", formatter_class=_Formatter)
        cmd.add_arguments(p)
        _add_general_flags(p, chains)
        p.set_defaults(run=cmd.run)
    h = sub.add_parser("help", help="show help for a command", description="Show help for a command.")
    h.add_argument("topic", nargs="?", choices=list(commands), metavar="COMMAND", help="the command to explain")
    return parser


def _setup_logging(verbose: int, quiet: bool, log_file: Path | None) -> None:
    level = logging.ERROR if quiet else (logging.WARNING, logging.INFO)[verbose] if verbose < 2 else logging.DEBUG
    root = logging.getLogger()
    root.handlers.clear()
    console = logging.StreamHandler(sys.stderr)
    console.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%H:%M:%S"))
    console.setLevel(level)
    root.addHandler(console)
    root.setLevel(level)
    if log_file is not None:
        try:
            file = logging.FileHandler(log_file.expanduser(), encoding="utf-8")
        except OSError as e:
            raise CliError(f"can't write the log file {log_file}: {e.strerror}") from e
        file.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        file.setLevel(min(level, logging.INFO))
        root.addHandler(file)
        root.setLevel(min(level, logging.INFO))


def _error(text: str) -> None:
    print(f"datahose: error: {text}", file=sys.stderr)


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    chains = find_chains()
    chain, at = _prescan(argv)
    command = None if at is None else argv[at]
    parser = build_parser(chains, chain if chain in chains else None)  # an unknown --chain: argparse lists the choices
    names = [*_commands(chains, chain if chain in chains else None), "help"]
    if command is not None and command not in names:
        assert at is not None
        if option := _misplaced(parser, argv, at):
            parser.error(f"{option} goes after the command: datahose COMMAND {option} ...")
        close = difflib.get_close_matches(command, names, n=1)
        hint = f"; did you mean '{close[0]}'?" if close else f" (choose from {', '.join(names)})"
        parser.error(f"unknown command '{command}'{hint}")
    args = parser.parse_args(argv)
    if args.command == "help":
        if args.topic is None:
            parser.print_help()
            return EXIT_OK
        parser.parse_args([args.topic, "--help"])  # exits
    try:
        _setup_logging(args.verbose, args.quiet, args.log_file)
        if args.chain is None:
            raise CliError(f"several chains are installed ({', '.join(chains)}); add --chain NAME")
        code: int = args.run(args)
        return code
    except KeyboardInterrupt:
        return EXIT_INTERRUPTED
    except BrokenPipeError:
        # the reader is gone: send the rest of our output nowhere, so exiting doesn't complain again
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
        os.close(devnull)
        return EXIT_BROKEN_PIPE
    except (CliError, BackendUnavailable, InvalidBackend) as e:
        _error(str(e))
        return EXIT_FAILED
    except Exception as e:
        if args.debug:
            raise
        _error(f"something unexpected went wrong: {type(e).__name__}: {e}")
        print("Run the same command again with --debug and please report what it shows.", file=sys.stderr)
        return EXIT_FAILED


def rust_program() -> Path | None:
    """The Rust ``datahose`` program to hand over to, or None: not with ``DATAHOSE_BACKEND=python``,
    not when another chain's commands are installed (the Rust program has only these), and only
    from the Rust backend's package at exactly this package's version."""
    if os.environ.get("DATAHOSE_BACKEND", "auto") not in ("auto", "rust"):
        return None  # python, or a setting the Python command rejects
    if any(ep.name != "hyperliquid" for ep in entry_points(group=ENTRY_POINTS)):
        return None
    from datahose.hyperliquid import __version__

    try:
        if version(RUST_PACKAGE) != __version__:
            return None
        spec = find_spec("datahose.hyperliquid_rs")
    except (PackageNotFoundError, ImportError, ValueError):
        return None
    if spec is None or not spec.submodule_search_locations:
        return None
    program = Path(next(iter(spec.submodule_search_locations)), "bin", "datahose.exe" if sys.platform == "win32" else "datahose")
    return program if program.is_file() and os.access(program, os.X_OK) else None


def entry() -> int:
    """The installed ``datahose`` command: the Rust program when there is one (:func:`rust_program`),
    else :func:`main`."""
    program = rust_program()
    if program is not None:
        argv = [str(program), *sys.argv[1:]]
        try:
            if sys.platform != "win32":
                os.execv(program, argv)  # replaces this process: signals and exit code are the program's
            with subprocess.Popen(argv) as child:  # Windows has no exec: wait for it, Ctrl-C reaches both
                while True:
                    try:
                        return child.wait()
                    except KeyboardInterrupt:
                        continue
        except OSError as e:
            print(f"datahose: warning: can't start the Rust program ({e}); using the Python one", file=sys.stderr)
    return main()
