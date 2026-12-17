"""Hyperliquid's commands for the ``datahose`` command line.

The dispatcher (:mod:`.main`) knows no chain: it finds every installed chain through the
entry-point group ``datahose.chains`` (name = chain, value = a module like this one with
:data:`COMMANDS` and :data:`VERSION`). Several chain packages can then share one ``datahose``
command, picked with ``--chain``.

- :mod:`.main`    the dispatcher: parser, ``--chain``, logging, errors, exit codes
- :mod:`.common`  flags and helpers shared by Hyperliquid's commands
- :mod:`.check`   ``datahose check``
- :mod:`.record`  ``datahose record``
- :mod:`.proxy`   ``datahose proxy``
- :mod:`.cache`   ``datahose cache``
"""

from __future__ import annotations

from typing import Final

from datahose.hyperliquid import __version__

CHAIN: Final[str] = "hyperliquid"
VERSION: Final[str] = __version__
# modules with NAME, HELP, DESCRIPTION, add_arguments(parser) and run(args) -> int
COMMANDS: Final[tuple[str, ...]] = (
    "datahose.hyperliquid.cli.check",
    "datahose.hyperliquid.cli.record",
    "datahose.hyperliquid.cli.proxy",
    "datahose.hyperliquid.cli.cache",
)
