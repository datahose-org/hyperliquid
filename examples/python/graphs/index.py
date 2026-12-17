"""All graph examples on one page.

    python examples/python/graphs/index.py BTC --source sample --loop

Then open http://127.0.0.1:8090/ and pick a graph. Each graph is a file of its own in this
folder, and runs on its own the same way, e.g. ``python examples/python/graphs/depth.py``.
"""

from __future__ import annotations

import active_traders
import depth
import entry_prices
import positions_and_orders
import profit_and_loss
from _page import main

GRAPHS = [depth, entry_prices, profit_and_loss, active_traders, positions_and_orders]  # in the order of the list page

if __name__ == "__main__":
    main(GRAPHS, "All graph examples on one page.")
