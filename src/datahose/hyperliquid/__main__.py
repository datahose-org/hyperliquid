"""``python -m datahose.hyperliquid``: the same as the ``datahose`` command."""

import sys

from datahose.hyperliquid.cli.main import main

sys.exit(main())
