from __future__ import annotations

import asyncio
import logging
import os
import re
import sys
import types
from collections.abc import Iterator
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from typing import Any

import pytest
from helpers import ASKS, BIDS, L4_FRAMES, VECTORS, Snapshots, combined_server, frag, l4_streamer, msg, pm_streamer, ref_msg, streamer
from websockets.asyncio.server import ServerConnection, serve
from websockets.http11 import Request, Response

from datahose.hyperliquid import __version__, live, sources
from datahose.hyperliquid.cli import check as check_cmd
from datahose.hyperliquid.cli import main as cli
from datahose.hyperliquid.cli.main import Chain, main
from datahose.hyperliquid.core.archive import ArchiveWriter
from datahose.hyperliquid.core.l2 import TYPE_L2, TYPE_SNAPSHOT, book_checksum
from datahose.hyperliquid.live import L4Stream
from datahose.hyperliquid.routes import DNS, Route

GOLDEN = Path(__file__).resolve().parent / "cli"


@pytest.fixture(autouse=True)
def plain_terminal(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Help text as on an 80-column terminal without colours; logging as before the test."""
    monkeypatch.setenv("COLUMNS", "80")
    monkeypatch.setenv("NO_COLOR", "1")
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:], root.level = handlers, level


def run(argv: list[str]) -> int:
    """main(), with argparse's exits as exit codes."""
    try:
        return main(argv)
    except SystemExit as e:
        return int(e.code or 0)


def golden(name: str, text: str) -> None:
    """Compare user-facing text with tests/cli/<name>; DATAHOSE_UPDATE_GOLDEN=1 rewrites the file."""
    path = GOLDEN / name
    if os.environ.get("DATAHOSE_UPDATE_GOLDEN"):
        path.write_text(text)
    assert text == path.read_text()


@pytest.mark.parametrize(
    ("argv", "name"),
    [
        ([], "help.txt"),
        (["check"], "check_help.txt"),
        (["record"], "record_help.txt"),
        (["proxy"], "proxy_help.txt"),
        (["cache"], "cache_help.txt"),
    ],
)
def test_help_text(capsys: pytest.CaptureFixture[str], argv: list[str], name: str) -> None:
    assert run([*argv, "--help"]) == 0
    text = capsys.readouterr().out
    golden(name, text)
    assert run(["help", *argv]) == 0  # `datahose help check` = `datahose check --help`
    assert capsys.readouterr().out == text


@pytest.mark.parametrize("argv", [["--vers"], ["--he"], ["--version", "-v"]])
def test_abbreviated_top_level_options(argv: list[str]) -> None:
    assert run(argv) == 0


def test_version(capsys: pytest.CaptureFixture[str]) -> None:
    assert run(["--version"]) == 0
    assert capsys.readouterr().out == f"datahose hyperliquid {__version__}\n"


@pytest.mark.parametrize(
    ("argv", "error"),
    [
        ([], "the following arguments are required: COMMAND"),
        (["chek"], "unknown command 'chek'; did you mean 'check'?"),
        (["zzz"], "unknown command 'zzz' (choose from cache, check, proxy, record, help)"),
        (["--log-file", "x", "check"], "--log-file goes after the command: datahose COMMAND --log-file ..."),
        (["--chain", "hyperliquid", "--log-file", "hyperliquid", "check"], "--log-file goes after the command"),
        (["--log-file", "x", "-v", "check"], "--log-file goes after the command"),
        (["-v", "chek"], "unknown command 'chek'; did you mean 'check'?"),
        (["--port", "8123", "record"], "unknown command '8123'"),
        (["check", "--chain", "solana"], "argument --chain: invalid choice: 'solana'"),
        (["check", "--source", "file"], "unknown source 'file': use 'live', 'cache', 'replay:FILE' or 'sample'"),
        (["check", "--url", "https://user:secret@x"], "not a WebSocket address both clients take"),
        (["check", "--coins", ","], "no market names"),
        (["check", "--seconds", "0"], "'0' is not a number of seconds above 0"),
        (["check", "-v", "-q"], "not allowed with argument"),
        (["record", "--slot", ""], "'' is not a connection name: 1 to 64 characters"),
        (["proxy", "--trade-history", "5"], "'5' is not 0 or a number of trades of at least 10"),
    ],
)
def test_usage_errors(capsys: pytest.CaptureFixture[str], argv: list[str], error: str) -> None:
    assert run(argv) == 2
    out, err = capsys.readouterr()
    assert out == "" and err.startswith("usage: datahose") and error in err
    assert "secret" not in err


ARCHIVE = VECTORS / "archive" / "l4.dharc.zst"


@pytest.mark.parametrize(
    ("argv", "error"),
    [
        (["check", "--source", "replay:missing.dharc.zst"], "no such file or folder: missing.dharc.zst"),
        (["check", "--source", f"replay:{ARCHIVE}", "--streams", "l2"], "holds the l4 stream, not l2"),
        (["check", "--source", f"replay:{ARCHIVE.parent}", "--streams", "l2"], "no l2 archive files (.dharc.zst) in"),
        (["check", "--speed", "-1"], "is not a speed"),
        (["proxy", "--streams", "posmap"], "invalid choice: 'posmap'"),
        (["check", "--coins", ",".join(f"C{i}" for i in range(1001))], "datahose: error: at most 1000 markets per subscription"),
    ],
)
def test_replay_errors(capsys: pytest.CaptureFixture[str], argv: list[str], error: str) -> None:
    assert run(argv) in (1, 2)
    assert error in capsys.readouterr().err


def test_report_names_the_default_server() -> None:
    text, _ = check_cmd.report(check_cmd.Result(1.0), L4Stream(), None)
    assert re.search(r"\n  server +wss://l4\.datahose\.org\n", text)


def test_way_in_only_when_there_is_something_to_tell() -> None:
    assert check_cmd._way_in(Route(DNS, "", 0.0)) is None  # nothing measured: no search, or a cache
    assert check_cmd._way_in(Route(DNS, "NRT", 1.6)) == "the address DNS gives (Cloudflare NRT, 1.6 ms away)"
    assert check_cmd._way_in(Route("192.0.2.1", "", 0.0)) == "192.0.2.1"


def test_replay_folder(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert run(["check", "--source", f"replay:{tmp_path}"]) == 1
    assert "no archive files (.dharc.zst) in" in capsys.readouterr().err
    (tmp_path / "l2-2026-12-01T05.dharc.zst").touch()
    (tmp_path / "l4-2026-12-01T05.dharc.zst").touch()
    assert run(["check", "--source", f"replay:{tmp_path}"]) == 1
    assert "holds l2 and l4 archive files: choose one with --streams" in capsys.readouterr().err
    (tmp_path / "l4-2026-12-01T05-1796102700.dharc.zst").touch()  # a restart within the hour
    (tmp_path / "l4-2026-12-01T06.dharc.zst").touch()
    names = ["l4-2026-12-01T05.dharc.zst", "l4-2026-12-01T05-1796102700.dharc.zst", "l4-2026-12-01T06.dharc.zst"]
    assert [p.name for p in sources.replay_files(str(tmp_path), "l4")] == names


def test_record_a_replay(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """A recording played back records too: here cut down to one market."""
    assert run(["record", "--source", f"replay:{ARCHIVE}", "--coins", "W", "--speed", "0", "--out", str(tmp_path), "-q"]) == 0
    files = sorted(tmp_path.glob("l4-*.dharc.zst"))
    assert len(files) == 1 and str(files[0]) in capsys.readouterr().out
    assert run(["check", "--source", f"replay:{files[0]}", "--speed", "0", "-q"]) == 0
    assert re.search(r"\n  stream +l4\n", capsys.readouterr().out)


def test_check_replay(capsys: pytest.CaptureFixture[str]) -> None:
    # the folder holds only l4 files: no --streams needed
    assert run(["check", "--source", f"replay:{ARCHIVE.parent}", "--speed", "0", "-q"]) == 0
    out = capsys.readouterr().out
    assert re.search(r"\n  source +replay of 1 archive file\n  stream +l4\n", out) and "(as recorded)" in out
    assert "way in" not in out and out.endswith("OK, with warnings: 1 snapshot could not be loaded.\n")  # the vector's failed fetch


def test_check_slow_replay_loads_at_once(capsys: pytest.CaptureFixture[str]) -> None:
    # the lead-in up to the recording's snapshot plays at once, however slow the playback
    assert run(["check", "--source", f"replay:{ARCHIVE}", "--speed", "0.001", "--wait", "0.5", "--seconds", "0.5", "-q"]) == 0
    assert "2 markets, block 1220034960" in capsys.readouterr().out  # loaded within the 0.5 s --wait


def test_check_a_cut_off_recording(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """A recording that ends inside a record (the recorder stopped) is checked up to there, and says so."""
    path = tmp_path / "l2-2026-12-01T05.dharc.zst"
    w = ArchiveWriter(path.open("wb"), "l2", None, 1.0)
    w.message(msg(TYPE_L2, 11, {}), 1.1)
    w.message(ref_msg(10), 1.2)
    w.document(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag([("100", "1", 1)], [])}), 1.3)
    w.message(msg(TYPE_L2, 12, {}), 1.4)
    w.flush()
    w.message(msg(TYPE_L2, 13, {}) * 50, 1.5)
    w.close()
    path.write_bytes(path.read_bytes()[:-10])
    assert run(["check", "--source", f"replay:{path}", "--speed", "0", "-q"]) == 0
    out = capsys.readouterr().out
    assert f"{path.name}: damaged file" in out and "only what came before it was checked" in out and "OK, with warnings" in out


def fake_chain(name: str, behaviour: Any) -> Chain:
    """A chain with one command, ``crash``, that calls ``behaviour``."""
    cmd = types.SimpleNamespace(NAME="crash", HELP="crash", DESCRIPTION="", add_arguments=lambda p: None, run=lambda a: behaviour())
    return Chain(name, "9.9", {"crash": cmd})  # type: ignore[dict-item]


@pytest.mark.parametrize(
    ("raise_", "code", "err"),
    [
        (KeyboardInterrupt, 130, ""),
        (cli.CliError("no luck"), 1, "datahose: error: no luck\n"),
        (ZeroDivisionError("x"), 1, "datahose: error: something unexpected went wrong: ZeroDivisionError: x\n"),
    ],
)
def test_failures(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], raise_: BaseException, code: int, err: str) -> None:
    def behaviour() -> None:
        raise raise_

    monkeypatch.setattr(cli, "find_chains", lambda: {"test": fake_chain("test", behaviour)})
    assert run(["crash"]) == code
    out, got = capsys.readouterr()
    assert out == "" and got.startswith(err)
    if code == 1 and isinstance(raise_, ZeroDivisionError):
        assert "--debug" in got
        with pytest.raises(ZeroDivisionError):
            main(["crash", "--debug"])


def test_broken_pipe(monkeypatch: pytest.MonkeyPatch) -> None:
    # stdout goes to /dev/null (here only recorded: pytest's own stdout must stay)
    calls: list[tuple[str, int, int]] = []

    def fake_open(path: str, flags: int) -> int:
        calls.append(("open", 0, 0))
        return 99

    monkeypatch.setattr(os, "open", fake_open)
    monkeypatch.setattr(os, "dup2", lambda fd, fd2: calls.append(("dup2", fd, fd2)))
    monkeypatch.setattr(os, "close", lambda fd: calls.append(("close", fd, 0)))
    monkeypatch.setattr(sys.stdout, "fileno", lambda: 1, raising=False)

    def behaviour() -> None:
        raise BrokenPipeError

    monkeypatch.setattr(cli, "find_chains", lambda: {"test": fake_chain("test", behaviour)})
    assert run(["crash"]) == 141
    assert calls == [("open", 0, 0), ("dup2", 99, 1), ("close", 99, 0)]


def test_several_chains(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    ran: list[str] = []

    def runs(name: str) -> Any:
        def behaviour() -> int:
            ran.append(name)
            return 0

        return behaviour

    chains = {n: fake_chain(n, runs(n)) for n in ("one", "two")}
    monkeypatch.setattr(cli, "find_chains", lambda: chains)
    assert run(["crash"]) == 1
    assert capsys.readouterr().err == "datahose: error: several chains are installed (one, two); add --chain NAME\n"
    assert run(["crash", "--chain", "two"]) == 0 and ran == ["two"]
    assert run(["--version"]) == 0 and capsys.readouterr().out == "datahose one 9.9\ndatahose two 9.9\n"


def test_prescan() -> None:
    assert cli._prescan(["check", "--chain", "x", "-v"]) == ("x", 0)
    assert cli._prescan(["--chain=x", "check"]) == ("x", 1)
    assert cli._prescan(["--chain", "check"]) == ("check", None)
    assert cli._prescan(["--", "check"]) == (None, None)


def test_logging_flags(tmp_path: Path) -> None:
    for argv, level in [([], logging.WARNING), (["-v"], logging.INFO), (["-vv"], logging.DEBUG), (["-q"], logging.ERROR)]:
        p = cli.build_parser(cli.find_chains())
        a = p.parse_args(["check", *argv])
        cli._setup_logging(a.verbose, a.quiet, a.log_file)
        assert logging.getLogger().handlers[0].level == level
    with pytest.raises(cli.CliError, match="can't write the log file"):
        cli._setup_logging(0, False, tmp_path / "missing" / "x.log")


async def check(snapshots: Snapshots, capsys: pytest.CaptureFixture[str], handler: Any, *argv: str) -> tuple[int, str, str]:
    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        args = ["check", "--url", f"ws://localhost:{port}", "--seconds", "0.3", "--wait", "5", *argv]
        code = await asyncio.to_thread(run, args)
    out, err = capsys.readouterr()
    return code, out, err


async def test_check_ok(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, err = await check(snapshots, capsys, streamer(snapshots))
    assert code == 0, out
    # "Connected" only if the snapshot took a moment
    assert err.endswith("Books loaded at block 10; following the stream and checking blocks for 0.3 s...\n")
    assert "books loaded    after" in out and "1 market, block 10" in out and "all books matched" in out
    assert out.endswith("OK: the stream works on this machine.\n")


async def test_check_mismatch(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = await check(snapshots, capsys, streamer(snapshots, checksum=book_checksum(BIDS, ASKS) + 1), "-q")
    assert code == 1
    assert "FAILED:" in out and "did not match the server's checksum" in out


async def test_check_missing_market(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = await check(snapshots, capsys, streamer(snapshots), "--coins", "BTC,btc")
    assert code == 1
    assert "not in the stream: btc (market names are case-sensitive" in out


async def test_check_gap_not_reloaded(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag(BIDS, ASKS)}))

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, url))
        for block in (12, 14, 15, 16):  # 13 missing, and no new snapshot before the check ends
            await asyncio.sleep(0.05)
            await ws.send(msg(TYPE_L2, block, {}))
        await ws.wait_closed()

    code, out, _ = await check(snapshots, capsys, handler, "-q")
    assert code == 0
    assert out.endswith(
        "OK, with warnings: blocks after 12 are missing and the books were still reloading when the check ended,"
        " so the last blocks weren't checked.\n"
    )


async def test_check_gap_reloaded(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    url = snapshots.add(10, msg(TYPE_SNAPSHOT, 10, {"BTC": frag(BIDS, ASKS)}))
    url14 = snapshots.add(14, msg(TYPE_SNAPSHOT, 14, {"BTC": frag(BIDS, ASKS)}))

    async def handler(ws: ServerConnection) -> None:
        await ws.send(msg(TYPE_L2, 11, {}))
        await ws.send(ref_msg(10, url))
        for block in (12, 14, 15):  # 13 missing; the snapshot at 14 brings the books back
            await asyncio.sleep(0.05)
            await ws.send(msg(TYPE_L2, block, {}))
        await ws.send(ref_msg(14, url14))
        await ws.wait_closed()

    code, out, _ = await check(snapshots, capsys, handler)
    assert code == 0
    assert "missing blocks  2 (the latest: blocks 13 to 14)" in out
    assert out.endswith("OK, with warnings: 2 missing blocks: the books were reloaded, their trades are lost.\n")


async def test_check_no_snapshot(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    async def handler(ws: ServerConnection) -> None:
        await ws.wait_closed()

    code, out, err = await check(snapshots, capsys, handler, "--wait", "0.3", "-q")
    assert err == ""
    assert code == 1
    assert "connected, but the books did not load within 0.3 s" in out


def test_check_cannot_connect(capsys: pytest.CaptureFixture[str]) -> None:
    assert run(["check", "--url", "ws://localhost:1", "--wait", "0.3", "-q"]) == 1
    out, err = capsys.readouterr()
    assert "connected  no" in out and "could not connect to the stream within 0.3 s" in out and err == ""


@pytest.mark.parametrize("command", [["check"], ["record", "--minutes", "1"], ["proxy", "--port", "0"]])
async def test_token_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str], command: list[str]
) -> None:
    """A stream refused for its token (HTTP 401) stops the command at once, exit 1: waiting can't help."""
    monkeypatch.delenv("DATAHOSE_TOKEN", raising=False)

    async def handler(ws: ServerConnection) -> None:
        raise AssertionError("not reached")

    async with serve(handler, "localhost", 0, process_request=lambda ws, _: ws.respond(401, "token missing or invalid\n")) as server:
        argv = [*command, "--url", f"ws://localhost:{server.sockets[0].getsockname()[1]}", "-q"]
        code = await asyncio.wait_for(asyncio.to_thread(run, argv + (["--out", str(tmp_path)] if command[0] == "record" else [])), 20)
    out, err = capsys.readouterr()
    assert code == 1
    assert "this stream needs a token (HTTP 401): set DATAHOSE_TOKEN" in out + err
    assert not list(tmp_path.iterdir())  # record: no file


@pytest.mark.parametrize("command", [["check"], ["record", "--minutes", "1"], ["proxy", "--port", "0"]])
async def test_api_key_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str], command: list[str]
) -> None:
    """--slot goes to /connect as the connection's name; a refusal says what to do."""
    asked: list[str] = []

    def connect_ticket(base: str, key: str, streams: list[str], coins: Any, slot: str, plain: bool) -> Any:
        asked.append(slot)
        raise live._ConnectRefused(401, "revoked", "API key revoked")

    monkeypatch.setenv("DATAHOSE_TOKEN", "dh_k")
    monkeypatch.setattr(live, "connect_ticket", connect_ticket)
    argv = [*command, "--url", "ws://localhost:1", "--slot", "desk", "--no-route-search", "-q"]
    code = await asyncio.to_thread(run, argv + (["--out", str(tmp_path)] if command[0] == "record" else []))
    out, err = capsys.readouterr()
    assert code == 1 and asked == ["desk"]
    assert "the server refused the API key (revoked): API key revoked. What to do: this key no longer works" in out + err


@pytest.mark.parametrize(
    ("command", "coins"),
    [
        (["proxy", "--port", "0", "--url", "wss://l2.datahose.org"], ["BTC", "#14921", "#14920", "#7", "#6"]),
        (["cache", "--port", "0", "--url", "ws://localhost:1"], ["BTC", "#14921", "#14920", "#7"]),
    ],
)
async def test_both_sides_of_an_outcome_market_asked_for(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], command: list[str], coins: list[str]
) -> None:
    """The proxy on Datahose's live stream asks for an outcome market's other side too (one market
    on a key); the cache asks for what it was told (an L4 reader names the cache's markets exactly)."""
    asked: list[Any] = []

    def connect_ticket(base: str, key: str, streams: list[str], coins: Any, slot: str, plain: bool) -> Any:
        asked.append(coins)
        raise live._ConnectRefused(401, "revoked", "API key revoked")

    monkeypatch.setenv("DATAHOSE_TOKEN", "dh_k")
    monkeypatch.setattr(live, "connect_ticket", connect_ticket)
    argv = [*command, "--no-route-search", "-q", "--coins", "BTC,#14921,#14920,#7"]
    code = await asyncio.to_thread(run, argv)
    capsys.readouterr()
    assert code == 1 and asked and list(asked[0]) == coins


async def test_check_too_old_and_notice(capsys: pytest.CaptureFixture[str]) -> None:
    async def handler(ws: ServerConnection) -> None:
        await ws.send('{"type":"notice","id":"v6","level":"error","text":"Format 6 starts on Friday.","sent":1}')
        await ws.close(4010, "update to 0.4 or newer")

    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        code = await asyncio.to_thread(run, ["check", "--url", f"ws://localhost:{port}", "--wait", "5", "-q"])
    out, err = capsys.readouterr()
    assert code == 1
    assert re.search(r"\n  notice +Format 6 starts on Friday\.\n", out), out
    assert f"datahose-hyperliquid {__version__} can no longer read the stream; please update it (server: update to 0.4 or newer)" in out
    assert "books did not load" not in out and "notice from Datahose" in err


@pytest.mark.parametrize("command", [["check"], ["record", "--minutes", "1"], ["proxy", "--port", "0"]])
async def test_request_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str], command: list[str]) -> None:
    def refuse(ws: ServerConnection, request: Request) -> Response:
        return ws.respond(400, "from must be a block number")

    async def handler(ws: ServerConnection) -> None:
        raise AssertionError("not reached")

    async with serve(handler, "localhost", 0, process_request=refuse) as server:
        port = server.sockets[0].getsockname()[1]
        argv = [*command, "--url", f"ws://localhost:{port}", "-q"] + (["--out", str(tmp_path)] if command[0] == "record" else [])
        code = await asyncio.to_thread(run, argv)
    out, err = capsys.readouterr()
    assert code == 1
    assert "the server refused the request (HTTP 400): from must be a block number" in out + err and "unexpected" not in err


async def test_check_l4(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, _ = await check(snapshots, capsys, l4_streamer(snapshots), "--streams", "l4", "-q")
    assert code == 0, out
    assert re.search(r"\n  stream +l4\n", out) and "2 markets, block 1220034960" in out and "all books matched" in out


async def test_check_posmap(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, err = await check(snapshots, capsys, pm_streamer(snapshots), "--streams", "posmap")
    assert code == 0, out
    assert "Positions loaded at block 1244570040" in err
    assert re.search(r"\n  stream +posmap\n", out) and "positions loaded" in out and "5 markets, block 1244570040" in out
    assert "all markets matched" in out and out.endswith("OK: the stream works on this machine.\n")


async def test_check_l2_and_posmap(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    code, out, err = await check(snapshots, capsys, combined_server(snapshots, []), "--streams", "l2,posmap")
    assert code == 0, out
    assert "following the stream and checking blocks for 0.3 s..." in err
    assert re.search(r"\n  stream +l2,posmap\n", out)
    assert re.search(r"\n  l2 books loaded +after .*: 1 market, block 10\n", out)
    assert re.search(r"\n  posmap positions loaded +after .*: 5 markets, block 1244570040\n", out)
    assert "all books matched" in out and "all markets matched" in out and out.endswith("OK: the stream works on this machine.\n")


async def test_check_posmap_missing_market(snapshots: Snapshots, capsys: pytest.CaptureFixture[str]) -> None:
    """A market without a keyframe part may exist but hold no positions: the report says both."""
    code, out, _ = await check(snapshots, capsys, pm_streamer(snapshots), "--streams", "posmap", "--coins", "io:SOXL,NOPE", "-q")
    assert code == 1 and "not in the stream, or no open positions: NOPE (market names are case-sensitive" in out


async def test_check_l4_unknown_version(capsys: pytest.CaptureFixture[str]) -> None:
    head, body = L4_FRAMES[0].split(b"\n", 1)

    async def handler(ws: ServerConnection) -> None:
        await ws.send(head.replace(b'"v":6', b'"v":7') + b"\n" + body)
        await ws.wait_closed()

    async with serve(handler, "localhost", 0) as server:
        port = server.sockets[0].getsockname()[1]
        code = await asyncio.to_thread(run, ["check", "--streams", "l4", "--url", f"ws://localhost:{port}", "--wait", "5", "-q"])
    out = capsys.readouterr().out
    assert code == 1 and "can't read the stream (encoding version 7); please update it" in out


async def test_check_a_failure_inside_is_not_its_time_running_out() -> None:
    """A TimeoutError from inside the source (a file's read, say) is a failure, not the end of
    the check's time."""

    class Failing:
        STREAM = "l2"
        connected_at = 0.0

        async def blocks(self) -> Any:
            raise TimeoutError("the file's read timed out")
            yield

    with pytest.raises(TimeoutError, match="read timed out"):
        await check_cmd._check(Failing(), 10, 10, say=lambda _: None)  # type: ignore[arg-type]


@pytest.fixture
def rust_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A Rust backend package at this version, carrying the program."""
    program = tmp_path / "hyperliquid_rs" / "bin" / ("datahose.exe" if sys.platform == "win32" else "datahose")
    program.parent.mkdir(parents=True)
    program.write_text("#!/bin/sh\n")
    program.chmod(0o755)
    monkeypatch.setattr(cli, "version", lambda name: __version__)
    monkeypatch.setattr(cli, "find_spec", lambda name: types.SimpleNamespace(submodule_search_locations=[str(program.parent.parent)]))
    monkeypatch.delenv("DATAHOSE_BACKEND", raising=False)
    return program


def test_rust_program(rust_package: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert cli.rust_program() == rust_package
    monkeypatch.setenv("DATAHOSE_BACKEND", "rust")
    assert cli.rust_program() == rust_package
    monkeypatch.setenv("DATAHOSE_BACKEND", "python")  # the way to keep the Python command
    assert cli.rust_program() is None
    monkeypatch.setenv("DATAHOSE_BACKEND", "fast")  # an invalid setting: the Python command says so
    assert cli.rust_program() is None
    monkeypatch.delenv("DATAHOSE_BACKEND")
    monkeypatch.setattr(cli, "version", lambda name: "0.0.0.other")  # another version: not that one
    assert cli.rust_program() is None


def test_no_rust_program_without_the_package(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(name: str) -> str:
        raise PackageNotFoundError(name)

    monkeypatch.setattr(cli, "version", missing)
    monkeypatch.delenv("DATAHOSE_BACKEND", raising=False)
    assert cli.rust_program() is None


def test_no_rust_program_with_another_chain(rust_package: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    other = types.SimpleNamespace(name="solana")
    monkeypatch.setattr(cli, "entry_points", lambda group: [other])
    assert cli.rust_program() is None


@pytest.mark.skipif(sys.platform == "win32", reason="exec is POSIX")
def test_entry_hands_over(rust_package: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    calls: list[tuple[Path, list[str]]] = []

    def execv(path: Path, argv: list[str]) -> None:
        calls.append((path, argv))
        raise OSError("Exec format error")

    monkeypatch.setattr(os, "execv", execv)
    monkeypatch.setattr(sys, "argv", ["datahose", "--version"])
    with pytest.raises(SystemExit):  # the program didn't start: the Python command runs instead
        cli.entry()
    assert calls == [(rust_package, [str(rust_package), "--version"])]
    out, err = capsys.readouterr()
    assert out == f"datahose hyperliquid {__version__}\n"
    assert "can't start the Rust program (Exec format error); using the Python one" in err
