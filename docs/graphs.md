# Graph examples

Five graphs in your browser show what the streams make possible. Each one is a
short Python file in [examples/python/graphs/](../examples/python/graphs/) that you
can read, change and run. They are examples, not a product: one picture each,
drawn simply, in the look of the live graphs on [datahose.org/live](https://datahose.org/live/).

| Graph | Streams | What it shows |
|---|---|---|
| [Order book depth near the price](../examples/python/graphs/depth.py) | `l2` or `l4` | The size resting within 0.5% of the mid price, from every price level |
| [Open positions by entry price](../examples/python/graphs/entry_prices.py) | `l2,posmap` or `l4,posmap` | Open positions by their entry price, in profit or at a loss at the mid price |
| [Largest profits and losses](../examples/python/graphs/profit_and_loss.py) | `l2,posmap` or `l4,posmap` | The five largest unrealized profits and losses on open positions |
| [Most active traders' orders](../examples/python/graphs/active_traders.py) | `l4` | Ten of the most active traders near the mid price and where their orders rest |
| [Positions and resting orders near the price](../examples/python/graphs/positions_and_orders.py) | `l4,posmap` | Open positions near the mid price above the orders resting there, by how long they have been resting |

The graphs on L2 read only price levels, which L4 has too: `--book l4` runs them on L4,
so an L4 subscription runs all five.

## Run them

From the root of a checkout, with the package installed, play the sample in a
loop. No token is needed.

```sh
python examples/python/graphs/index.py BTC --source sample --loop
```

Open http://127.0.0.1:8090/ and pick a graph. Every page, the list too, says where
its data comes from: live, through a cache process, or played back from which
files. Each page opens its own source when you load it, so reloading starts the
recording again. The sample covers 15 minutes of BTC, ETH and HYPE. L4 starts
from its first full copy of the books, which comes about every 30 seconds.

`--loop` plays a recording again from the start when it ends; the "Data:" line
says which pass it is on ("played back (loop 3)"). Each pass starts from scratch,
as the recording did: the page waits again for the first full copy of the books,
and what it builds up as it watches (the most active traders, what they bought
and sold) starts again at zero. Carrying it over would mix two
moments of the market. Without `--loop`, the page stops at the end of the
recording and says so.

Run one graph on its own the same way:

```sh
python examples/python/graphs/depth.py ETH --source sample --speed 5 --loop
```

For live data, set `DATAHOSE_TOKEN` and leave out `--source`. Each open page then
has a connection of its own. To share one, run a
[cache](tools.md#share-a-live-connection-with-a-cache) and use `--source cache`.

With an L4 subscription, one cache with L4 and PositionMap serves all five graphs:

```sh
datahose cache --streams l4,posmap --coins BTC
python examples/python/graphs/index.py BTC --source cache --book l4
```

With an L2 subscription, the cache serves L2 and PositionMap:

```sh
datahose cache --streams l2,posmap --coins BTC
python examples/python/graphs/index.py BTC --source cache
```

The two graphs that need L4 then show "Not included" instead of a graph: the
subscription, or the cache process, doesn't include the L4 stream. They say the
same when the live stream refuses a stream the subscription doesn't cover. When a
cache process lacks a stream, the picture gives the command for one that serves it. A
recording has no subscription: it plays what it holds. To play
your own recording, record the streams a graph needs together, then replay the
folder:

```sh
datahose record --streams l4,posmap --coins BTC --minutes 15 --out archive
python examples/python/graphs/positions_and_orders.py BTC --source replay:archive --loop
```

`--port` picks another port when 8090 is taken.

## Change them

Each graph file has three parts:

- `frames(source, coin)` reads the blocks and computes what to draw. The result is
  a plain dictionary, the *frame*, sent to the page at most a few times a second.
- `DRAW` is the JavaScript that paints one frame on the canvas.
- `TITLE`, `STREAMS` and `NOTE` name the graph and explain it on its page.

[_page.py](../examples/python/graphs/_page.py) holds what the graphs share: the
command line, the small web server and the page around each graph.
[_positions.py](../examples/python/graphs/_positions.py) reads PositionMap
positions for the three graphs that use them. To add a graph, copy the file
closest to what you need, then add it to `GRAPHS` in
[index.py](../examples/python/graphs/index.py).

## Read them with care

- Traders appear as Trader1, Trader2, …, numbered as each page first shows them.
  The pages never show addresses, and the numbers start again when a page is reloaded.
- PositionMap knows sizes and costs, not margin, leverage or funding. Profit and
  loss in these graphs come from the price alone, and say nothing about how close a
  position is to being liquidated.
- An order's age counts from when it was placed, as the stream says, to the block shown.
- Any resting order can be pulled at once. Resting size is an upper bound on what
  may be there under stress, never a promise.
