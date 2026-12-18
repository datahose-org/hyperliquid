"""What the graph examples share: the command line, a small web server, and the page around
each graph. Nothing here is about market data; each graph's own file holds that.

A graph is a module with:

- ``TITLE``, ``ABOUT``: its name, and one sentence for the list of graphs.
- ``STREAMS``: the streams it reads, as ``--streams`` names them (``l2``, ``l4,posmap``, ...). A
  graph on ``l2`` only reads price levels, which an L4 book has too: ``--book l4`` runs it on
  ``l4`` (:func:`streams_of`).
- ``NOTE``: what the picture shows, as HTML, above the graph.
- ``HEIGHT``: the drawing's height in pixels; its width ``W`` is the width of the page.
- ``DRAW``: JavaScript that defines ``draw(frame)``: it paints one frame on the canvas and
  returns the text for the line under it.
- ``frames(source, coin)``: an async generator that reads the source's blocks and yields
  ``(block, frame)``: a frame is the JSON-ready data of one picture, sent to the page.

The server opens the source anew for each page that connects, so reloading the page starts
again from the beginning of a replay.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import html
import itertools
import json
import logging
import math
import sys
import time
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any, Protocol

from websockets.asyncio.server import ServerConnection, serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from datahose.hyperliquid.core import SIDE_ASK, SIDE_BID, Stopped
from datahose.hyperliquid.core.archive import read_archive
from datahose.hyperliquid.live import L2_URL, L4_URL, AccessRefused, RequestRefused
from datahose.hyperliquid.replay import read_header
from datahose.hyperliquid.sources import CACHE, LIVE, REPLAY, SAMPLE, SourceError, cache_url, open_source, replay_files, sample_file

log = logging.getLogger("graphs")

Frame = dict[str, Any]


class HasBlock(Protocol):
    @property
    def block(self) -> int: ...
    @property
    def time(self) -> str: ...


Frames = AsyncIterator[tuple[HasBlock, Frame]]


class Every:
    """True at most once every ``seconds`` of this computer's clock: a picture changes at most
    this often, however fast the blocks come (a replay with ``--speed 0`` skips pictures)."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.last = -math.inf

    def due(self) -> bool:
        now = time.monotonic()
        if now - self.last < self.seconds:
            return False
        self.last = now
        return True


def nice_step(raw: float) -> float:
    """The round number (1, 2, 2.5 or 5 times a power of ten) at or above ``raw``, for price
    buckets a reader can follow."""
    power = 10 ** math.floor(math.log10(raw))
    return float(next(m * power for m in (1, 2, 2.5, 5, 10) if raw <= m * power))


class Traders:
    """Names owners Trader1, Trader2, ... in the order a graph first shows them: the pictures
    tell owners apart without showing their addresses."""

    def __init__(self) -> None:
        self.names: dict[str, str] = {}

    def __call__(self, address: str) -> str:
        return self.names.setdefault(address, f"Trader{len(self.names) + 1}")


def synced(*streams: Any) -> bool:
    """Whether every stream is in sync. One that missed blocks keeps its last books until it
    has caught up; a graph draws nothing from them meanwhile."""
    return all(s.state.synced for s in streams)


def mid(book: Any) -> float | None:
    """The middle between the best bid and the best ask of an L2 or L4 book, or None while a
    side is empty."""
    if not book:
        return None
    bid, ask = book.best(SIDE_BID), book.best(SIDE_ASK)
    return (float(bid[0]) + float(ask[0])) / 2 if bid and ask else None


def streams_of(graph: ModuleType, book: str) -> str:
    """The streams ``graph`` reads with ``book`` (``l2`` or ``l4``) as its book stream: a graph on
    L2 runs on L4 too, so an L4 subscription covers every graph."""
    streams = graph.STREAMS.split(",")
    return ",".join(book if s == "l2" else s for s in streams)


def not_covered(e: Stopped, streams: str) -> str | None:
    """Why the ``streams`` a page needs are refused, as a sentence: the API key doesn't cover
    them, or the cache process doesn't serve them. None for any other stop."""
    them = "it" if "," not in streams else "them"
    # an L2 key asking the L4 address (or the other way round) is sent to its own address
    if isinstance(e, AccessRefused) and e.error in ("stream_not_entitled", "wrong_endpoint"):
        return f"Your Datahose subscription doesn't include {them}."
    served = str(e).partition("this cache process doesn't serve ")[2].strip()
    if isinstance(e, RequestRefused) and served:  # e.g. "l4: it serves l2, posmap"
        return f"The cache process this page reads from doesn't serve {them} ({served.partition(': ')[2]})."
    return None


def origin(source: str, streams: Sequence[str], speed: float, coin: str, loop: bool = False) -> str:
    """Where a page's data comes from, in words (HTML): every page says it. ``loop``: a recording
    that starts again at its end; the page fills in which pass it is on (``#loop``)."""
    market = f"Market <code>{html.escape(coin)}</code>, streams <code>{','.join(streams)}</code>."
    if source == LIVE:  # PositionMap comes on the L2 or L4 connection, or on L4's address alone
        urls = [u for u, used in ((L2_URL, "l2" in streams), (L4_URL, "l4" in streams or "l2" not in streams)) if used]
        return f"Live from the Datahose stream ({', '.join(urls)}). {market}"
    if source == CACHE or source.startswith(CACHE + ":"):
        try:
            where = f"the cache process at {html.escape(cache_url(source))}"
        except SourceError:
            where = f"a cache process ({html.escape(source)})"
        return f"Live from the Datahose stream, through {where}. {market}"
    pace = "as fast as possible" if speed == 0 else "at the recorded pace" if speed == 1 else f"at {speed:g} times the recorded pace"
    what = "the Datahose sample recording" if source == SAMPLE else "archive files"
    played = "played back <span id=loop>(in a loop)</span>" if loop else "played back"
    try:
        by_stream = {  # the files each stream plays, as a replay picks them: by the stream their header names
            s: [sample_file(s)]
            if source == SAMPLE
            else [f for f in replay_files(source.removeprefix(REPLAY), s) if read_header(f).stream == s]
            for s in streams
        }
        started = min(first_received(files[0]) for files in by_stream.values())  # the streams play merged by time
    except (SourceError, OSError, ValueError, IndexError, StopIteration):  # the page says what it can; opening the source tells the rest
        return f"Recorded: {played} from {what} ({html.escape(source)}), {pace}. {market}"
    files = [f for fs in by_stream.values() for f in fs]
    when = time.strftime("%Y-%m-%d %H:%M", time.gmtime(started))
    names = ", ".join(html.escape(f.name) for f in files[:4]) + (f" and {len(files) - 4} more" if len(files) > 4 else "")
    return f"Recorded: {played} from {what} ({names}), recorded from {when} UTC, {pace}. {market}"


def first_received(path: Path) -> float:
    """When the first record of an archive file arrived."""
    with path.open("rb") as f:
        return next(read_archive(f)[1]).received


# The page around every graph, in the look of the live graphs on datahose.org: light or dark as the
# computer is set. Colors are CSS variables, read by the drawing code as ``C``. Green and red only
# ever mean bid and ask, long and short, bought and sold, profit and loss; positions are hatched,
# resting orders solid.
STYLE = """
:root{color-scheme:light dark;--bg:#f8fafc;--fg:#16324f;--muted:#4a6885;--blue:#2f7fe0;--card:#fff;--border:#e2e8f0;
--text:#16324f;--line:#cbd5e1;--bid:#16a34a;--ask:#dc2626;--price:#d97706}
@media (prefers-color-scheme:dark){:root{--bg:#101c2b;--fg:#dbe7f3;--muted:#8ba3be;--blue:#6ea8ff;--card:#16263a;
--border:#243a55;--text:#dbe7f3;--line:#35506f;--bid:#22c55e;--ask:#f87171;--price:#fbbf24}}
*{box-sizing:border-box}
body{margin:0;font-family:ui-sans-serif,system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;
  background:var(--bg);color:var(--fg);line-height:1.5;-webkit-font-smoothing:antialiased}
main{max-width:1100px;margin:0 auto;padding:2rem 1rem 3rem}
header{display:flex;align-items:center;gap:1rem;flex-wrap:wrap;margin-bottom:1.25rem}
h1{font-size:1.6rem;margin:0;letter-spacing:-0.02em}
#status{margin-left:auto;min-width:22rem;text-align:right;font-size:1.05rem;color:var(--muted);font-variant-numeric:tabular-nums}
.lead{color:var(--muted);max-width:46rem;margin:0 0 1.5rem}
.lead b,.muted b{color:var(--fg)}
section{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:1rem 1.25rem 1.25rem;margin-bottom:1.25rem}
.group{margin:1.75rem 0 .6rem;font-size:.95rem;font-weight:600;color:var(--fg)}
.group span{font-weight:400;color:var(--muted);margin-left:.4rem}
code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:.9em;background:var(--card);border:1px solid var(--border);
  border-radius:4px;padding:0 .3em}
section h2{font-size:1.05rem;margin:0 0 .2rem}
section p{margin:0 0 .75rem;color:var(--muted);font-size:.9rem}
section p#stats{margin:.75rem 0 0}
canvas{display:block;width:100%}
.muted{color:var(--muted);font-size:.85rem}
a{color:var(--blue);font-weight:600;text-decoration:none}
"""

WORDS = """<b>Words</b>: <b>mid price</b>: halfway between the best bid and the best ask.
<b>bps</b>: basis points, hundredths of a percent (10 bps = 0.1%). <b>Open interest</b>: the total size of the open
positions, long and short (the two are equal). <b>Unrealized</b> profit or loss: what a position would make or lose if
it were closed at the mid price now. <b>Colors</b>: green and red always mean bid and ask, long and short, bought and
sold, profit and loss; positions are hatched, resting orders solid."""

GRAPH_PAGE = """<!doctype html><html lang=en><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>{title}</title><style>{style}</style>
<main>
{back}<header><h1>{title}</h1><div id=status role=status aria-live=polite>connecting…</div></header>
<p class=lead><b>Data:</b> {data}</p>
<section><p>{note}</p><canvas id=graph aria-label="{title}"></canvas><p id=stats></p></section>
<p class=muted>{words}</p>
</main>
<script>
const css = getComputedStyle(document.documentElement);
const C = Object.fromEntries(['text', 'muted', 'line', 'bid', 'ask', 'price'].map((k) => [k, css.getPropertyValue('--' + k).trim()]));
const MONO = 'ui-monospace, SFMono-Regular, Menlo, monospace', SANS = 'system-ui, sans-serif';
const canvas = document.getElementById('graph'), ctx = canvas.getContext('2d');
const H = {height};  // the drawing's height; its width W is the canvas's width on the page
let W = 0;
const status = document.getElementById('status'), stats = document.getElementById('stats');

// sizes the canvas to its width on the page and clears it
function fit() {{
  const dpr = devicePixelRatio || 1;
  W = Math.max(320, Math.round(canvas.clientWidth));
  if (canvas.width !== W * dpr || canvas.height !== H * dpr) {{
    canvas.width = W * dpr; canvas.height = H * dpr; canvas.style.height = H + 'px';
  }}
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);
}}

// helpers for the drawings
function alpha(hex, a) {{
  const n = parseInt(hex.slice(1, 7), 16);
  return `rgba(${{n >> 16}},${{(n >> 8) & 255}},${{n & 255}},${{a}})`;
}}
function money(v) {{
  const a = Math.abs(v), s = v < 0 ? '−$' : '+$';
  return a >= 1e6 ? s + (a / 1e6).toFixed(2) + 'M' : a >= 1e3 ? s + (a / 1e3).toFixed(1) + 'k' : s + a.toFixed(0);
}}
function price(v) {{ return v.toLocaleString('en-US', {{ maximumSignificantDigits: 6 }}); }}
function size(v) {{
  const a = Math.abs(v);
  return a >= 1000 ? (v / 1000).toFixed(1) + 'k' : a >= 100 ? v.toFixed(0) : a >= 1 ? v.toFixed(2)
    : a >= .001 || a === 0 ? v.toFixed(3) : String(Number(v.toPrecision(2)));  // 0.00012, not 0.000
}}
function text(s, x, y, color = C.muted, font = `11px ${{SANS}}`, align = 'left') {{
  ctx.fillStyle = color; ctx.font = font; ctx.textAlign = align; ctx.fillText(s, x, y); ctx.textAlign = 'left';
}}
// positions are hatched, resting orders solid: the same green and red mean long and bid, short and ask
const tiles = new Map();
function hatched(color, a, x, y, w, h) {{
  let tile = tiles.get(color);
  if (!tile) {{
    tile = document.createElement('canvas');
    tile.width = tile.height = 7;
    const t = tile.getContext('2d');
    t.fillStyle = alpha(color, .22); t.fillRect(0, 0, 7, 7);
    t.strokeStyle = color; t.lineWidth = 2;
    t.beginPath(); t.moveTo(-1, 8); t.lineTo(8, -1); t.moveTo(-1, 1); t.lineTo(1, -1); t.moveTo(6, 8); t.lineTo(8, 6); t.stroke();
    tiles.set(color, tile);
  }}
  ctx.save(); ctx.globalAlpha = a; ctx.fillStyle = ctx.createPattern(tile, 'repeat'); ctx.fillRect(x, y, w, h); ctx.restore();
}}

{draw}

// a stream the subscription (or the cache process) doesn't include: say so, instead of a graph
function notIncluded(n) {{
  const cx = W / 2, cy = H / 2 - 60;
  ctx.strokeStyle = C.muted; ctx.lineWidth = 6;  // a padlock
  ctx.beginPath(); ctx.arc(cx, cy - 34, 22, Math.PI, 0); ctx.stroke(); ctx.lineWidth = 1;
  ctx.fillStyle = C.muted; ctx.fillRect(cx - 34, cy - 36, 68, 52);
  text('Not included', cx, cy + 62, C.text, `bold 22px ${{SANS}}`, 'center');
  const what = n.streams.includes(',') ? `the ${{n.streams.replace(',', ' and ')}} streams` : `the ${{n.streams}} stream`;
  text(`This graph needs ${{what}}. ${{n.why}}`, cx, cy + 96, C.text, `15px ${{SANS}}`, 'center');
  if (n.cache) {{
    const them = n.streams.includes(',') ? 'them' : 'it';
    text(`Start a cache process that serves ${{them}}: datahose cache --streams ${{n.streams}} --coins ${{n.coin}}`, cx, cy + 126,
      C.muted, `14px ${{SANS}}`, 'center');
  }} else if (n.streams.includes('l4')) {{
    text('L4 shows every order with its owner. With an L4 subscription every graph here works, the L2 ones too:', cx, cy + 126,
      C.muted, `14px ${{SANS}}`, 'center');
    text('start them with --book l4. See datahose.org for subscriptions.', cx, cy + 148, C.muted, `14px ${{SANS}}`, 'center');
  }} else text('With an L4 subscription, start the graphs with --book l4. See datahose.org for subscriptions.', cx, cy + 126,
    C.muted, `14px ${{SANS}}`, 'center');
}}

let shown = null;  // the frame or picture on the canvas: drawn again at the new width when the page is resized
function paint(m) {{
  shown = m;
  fit();
  if (m === null) return;
  if (m.frame) stats.textContent = draw(m.frame);
  else notIncluded(m.not_included);
}}
addEventListener('resize', () => paint(shown));
fit();

const ws = new WebSocket(`ws://${{location.host}}/{name}/frames`);
ws.onmessage = (e) => {{
  const m = JSON.parse(e.data);
  if (m.frame) {{
    status.textContent = `block ${{m.block.toLocaleString('en-US')}} · ${{m.time.slice(0, 10)}} ${{m.time.slice(11, 19)}} UTC`;
    paint(m);
  }} else {{
    if (m.loop) {{  // a new pass: nothing of the last one stays on the page
      document.getElementById('loop').textContent = `(loop ${{m.loop}})`;
      stats.textContent = '';
      paint(null);
    }}
    if (m.not_included) paint(m);
    status.textContent = m.message;
  }}
}};
ws.onclose = () => {{ if (status.textContent === 'connecting…') status.textContent = 'not connected'; }};
</script>"""

LIST_PAGE = """<!doctype html><html lang=en><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>Graph examples</title><style>{style}</style>
<main>
<header><h1>Datahose for Hyperliquid: graph examples</h1></header>
<p class=lead><b>Data:</b> {data} Each graph is one Python file in <code>examples/python/graphs/</code>.</p>
{groups}
<p class=muted>{words}</p>
</main>"""

# what each group of streams carries, as the list page says it
CARRIES = {
    "l2": "price levels",
    "l4": "orders with their owners",
    "l2,posmap": "price levels and positions",
    "l4,posmap": "orders and positions",
}


def graph_page(graph: ModuleType, name: str, data: str, alone: bool) -> str:
    """``data``: where its data comes from, see :func:`origin`."""
    return GRAPH_PAGE.format(
        name=name,
        title=html.escape(graph.TITLE),
        style=STYLE,
        words=WORDS,
        back="" if alone else '<p class=muted><a href="/">← all graphs</a></p>',
        note=graph.NOTE,
        data=data,
        height=graph.HEIGHT,
        draw=graph.DRAW,
    )


def list_page(graphs: dict[str, ModuleType], streams: dict[str, str], data: str) -> str:
    by_streams: dict[str, list[str]] = {}
    for name, g in graphs.items():
        by_streams.setdefault(streams[name], []).append(
            f'<section><h2><a href="/{name}">{html.escape(g.TITLE)}</a></h2><p>{html.escape(g.ABOUT)}</p></section>'
        )
    groups = "".join(
        f"<h3 class=group>Streams {' + '.join(f'<code>{s}</code>' for s in key.split(','))} <span>{CARRIES.get(key, '')}</span></h3>"
        + "".join(sections)
        for key, sections in by_streams.items()
    )
    return LIST_PAGE.format(style=STYLE, data=data, words=WORDS, groups=groups)


async def send(ws: ServerConnection, **message: Any) -> None:
    await ws.send(json.dumps(message, separators=(",", ":"), allow_nan=False))


async def run(
    graphs: Sequence[ModuleType],
    coin: str,
    source: str,
    speed: float,
    port: int,
    ready: asyncio.Event | None = None,
    loop: bool = False,
    book: str = "l2",
) -> None:
    """Serve ``graphs`` on http://127.0.0.1:``port`` until cancelled. With one graph, its page
    is the start page; with several, a list of them is. ``ready`` is set once it listens.
    ``loop``: a recording starts again at its end, from scratch (books, ages, totals).
    ``book``: the book stream of the graphs that read only price levels, ``l2`` or ``l4``."""
    by_name = {Path(g.__file__ or "").stem: g for g in graphs}  # depth.py: /depth
    alone = len(by_name) == 1
    streams = {name: streams_of(g, book) for name, g in by_name.items()}
    every = sorted({s for name in by_name for s in streams[name].split(",")}, key=["l2", "l4", "posmap"].index)
    data = {name: origin(source, streams[name].split(","), speed, coin, loop) for name in by_name}
    data[""] = origin(source, every, speed, coin, loop)  # the list page: all the graphs' streams

    def page(text: str, status: int = 200) -> Response:
        response = Response(status, "OK" if status == 200 else "Not Found", Headers(), text.encode())
        response.headers["Content-Type"] = "text/html; charset=utf-8"
        return response

    def http(ws: ServerConnection, request: Request) -> Response | None:
        name = request.path.strip("/")
        if name.endswith("/frames") and name.removesuffix("/frames") in by_name:
            return None  # the page's WebSocket: go on with the handshake
        if name in by_name:
            return page(graph_page(by_name[name], name, data[name], alone))
        if name == "":
            if alone:
                name = next(iter(by_name))
                return page(graph_page(by_name[name], name, data[name], alone))
            return page(list_page(by_name, streams, data[""]))
        return page("<!doctype html><title>Not found</title>No such page.", 404)

    async def pictures(ws: ServerConnection, name: str) -> None:
        graph = by_name[name]
        waiting = "Waiting for the first full copy of the books (one comes about every 30 seconds)…"
        try:
            for n in itertools.count(1):  # once, or until the page is closed with loop
                # a cache process's l4 stream comes with every market it serves, or not at all
                coins = None if "l4" in streams[name] and (source == CACHE or source.startswith(CACHE + ":")) else [coin]
                opened = open_source(source, streams[name], coins, speed=speed)
                if loop:
                    again = "End of the recording; starting again. " if n > 1 else ""
                    await send(ws, loop=n, message=again + waiting)
                else:
                    await send(ws, message=waiting)
                drawn = False
                async with contextlib.aclosing(graph.frames(opened, coin)) as frames:
                    async for b, frame in frames:
                        await send(ws, block=b.block, time=b.time, frame=frame)
                        drawn = True
                if not loop or not drawn:  # a recording with nothing to draw would only start again at once
                    break
            await send(ws, message="End of the recording. Reload the page to play it again.")
        except ConnectionClosed:
            pass  # the page was closed
        except Stopped as e:
            log.warning("%s: %s", graph.TITLE, e)
            with contextlib.suppress(ConnectionClosed):
                why = not_covered(e, streams[name])
                if why is None:
                    await send(ws, message=f"Stopped: {e}")
                else:  # a stream the subscription or the cache process doesn't include: a picture says so
                    picture = {"streams": streams[name], "coin": coin, "why": why, "cache": isinstance(e, RequestRefused)}
                    await send(ws, not_included=picture, message=f"Not included: {why}")
        except (OSError, ValueError) as e:  # e.g. no sample, a market with no orders
            log.warning("%s: %s", graph.TITLE, e)
            with contextlib.suppress(ConnectionClosed):
                await send(ws, message=f"Stopped: {e}")

    async def frames(ws: ServerConnection) -> None:
        """One page's frames, until the page is closed: then its source is closed too, also
        while it waits for data."""
        assert ws.request is not None
        drawing = asyncio.create_task(pictures(ws, ws.request.path.strip("/").removesuffix("/frames")))
        closed = asyncio.create_task(ws.wait_closed())
        await asyncio.wait({drawing, closed}, return_when=asyncio.FIRST_COMPLETED)
        for task in (drawing, closed):
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async with serve(frames, "127.0.0.1", port, process_request=http, max_size=None):
        # only now: a port that's taken ends the program before it names a page to open
        print(f"Open http://127.0.0.1:{port}/ in your browser. Ctrl-C stops.", file=sys.stderr)
        if ready is not None:
            ready.set()
        await asyncio.Future()  # until Ctrl-C


def fetch_sample(graphs: Sequence[ModuleType], book: str = "l2") -> None:
    """Download the sample files the graphs need, once, before any page opens them: the
    server then never waits for a download."""
    for stream in sorted({s for g in graphs for s in streams_of(g, book).split(",")}):
        sample_file(stream)


def main(graphs: Sequence[ModuleType], description: str) -> None:
    """The command line of every graph example."""
    p = argparse.ArgumentParser(description=description)
    p.add_argument("market", nargs="?", default="BTC", help="market name (default: BTC)")
    p.add_argument(
        "--source",
        default="live",
        help="live (default), cache (a cache process on this machine), replay:FOLDER (archive files from 'datahose record'), "
        "or sample (a short recording we publish; no token needed)",
    )
    p.add_argument("--speed", type=float, default=1.0, help="replay speed: 1 = as recorded (default), 10 = ten times faster")
    p.add_argument("--loop", action="store_true", help="play a recording again from the start when it ends (each pass starts from scratch)")
    p.add_argument(
        "--book",
        choices=("l2", "l4"),
        default="l2",
        help="book stream of the graphs that need only price levels: l2 (default) or l4, which has them too (an L4 subscription "
        "then runs every graph)",
    )
    p.add_argument("--port", type=int, default=8090, help="web page port on this computer (default: 8090)")
    a = p.parse_args()
    if a.speed < 0:
        p.error(f"--speed must be 0 or more, not {a.speed:g}")
    if a.loop and not (a.source == SAMPLE or a.source.startswith(REPLAY)):
        p.error("--loop is for recordings: --source sample or replay:FOLDER")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("websockets").setLevel(logging.WARNING)  # not a line per page request
    if a.source == SAMPLE:
        try:
            fetch_sample(graphs, a.book)
        except SourceError as e:
            sys.exit(str(e))
    with contextlib.suppress(KeyboardInterrupt):
        try:
            asyncio.run(run(graphs, a.market, a.source, a.speed, a.port, loop=a.loop, book=a.book))
        except OSError as e:  # e.g. the port is taken
            sys.exit(f"Can't serve on port {a.port}: {e}")
