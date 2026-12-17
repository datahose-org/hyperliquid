"""The logger of every WebSocket connection this package opens or serves.

websockets logs every handshake at debug level, sent and received: the request line (received
as ``("< %s %s %s", "GET", path, "HTTP/1.1")``, sent as ``("> GET %s HTTP/1.1", path)``) and
each header as ``("> %s: %s", name, value)``. The token, a ticket or a program's key must not
reach any handler, the application's own included, in a header or in the path's query (a
browser's ``token``, spec/l2.md section 1, however it is percent-encoded): header values are
hidden, and the query of a path or address. A filter on the logger the record is made on runs before any
handler sees it."""

from __future__ import annotations

import logging
from typing import Final


class _HideCredentials(logging.Filter):
    SECRET: Final = frozenset({"authorization", "proxy-authorization", "cookie", "set-cookie"})

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if not isinstance(args, tuple):
            return True
        if len(args) == 2 and str(args[0]).lower() in self.SECRET:
            record.args = (args[0], "[hidden]")
        else:  # a request line's path: its query goes, whatever the line's layout
            record.args = tuple(_without_query(a) for a in args)
        return True


def _without_query(arg: object) -> object:
    if isinstance(arg, str) and "?" in arg and (arg.startswith("/") or "://" in arg):  # origin or absolute form
        return arg.split("?", 1)[0] + "?[query hidden]"
    return arg


LOG: Final = logging.getLogger("datahose.hyperliquid.websockets")
LOG.addFilter(_HideCredentials())
