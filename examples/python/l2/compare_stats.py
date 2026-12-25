"""Statistics over the CSV files of ``compare_api.py --csv``.

    python examples/python/l2/compare_stats.py tokyo-BTC.csv sin-BTC.csv

One line per file: requests, how many failed (Hyperliquid didn't answer with a book), how many of the answers
matched a block of the stream, how many were ambiguous (the
book of several blocks), how often the API's book was newer than the stream's newest block, and round
trip, book age (blocks and ms) and the stream's own delay as p50 / p90 / p99 / max. Book age counts
matched answers only.
"""

from __future__ import annotations

import argparse
import csv
import statistics
import sys
from pathlib import Path


def pct(values: list[float], p: int) -> float:
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[p - 1]


def spread(values: list[float]) -> str:
    if not values:
        return "-"
    return " / ".join(f"{pct(values, p):.0f}" for p in (50, 90, 99)) + f" / {max(values):.0f}"


def stats(path: Path) -> dict[str, str]:
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        return {"file": path.name, "requests": "0"}
    failed = [r for r in rows if r.get("error")]
    answered = [r for r in rows if not r.get("error")]
    matched = [r for r in answered if r["block"]]
    age = [float(r["age_blocks"]) for r in matched]
    return {
        "file": path.name,
        "from": min(r["sent"] for r in rows)[:16] + "Z",  # rows aren't in order: a failed request's comes at once,
        "to": max(r["sent"] for r in rows)[:16] + "Z",  # an answered one's after the wait for later blocks
        "requests": str(len(rows)),
        "failed": str(len(failed)),
        "matched": f"{len(matched) / max(len(answered), 1):.2%}",
        "ambiguous": f"{sum(int(r['matches']) > 1 for r in matched) / max(len(matched), 1):.0%}",
        "api_newer": str(sum(a < 0 for a in age)),
        "round_trip_ms": spread([float(r["round_trip_ms"]) for r in answered]),
        "age_blocks": spread(age),
        "age_ms": spread([float(r["age_ms"]) for r in matched]),
        "stream_delay_ms": spread([float(r["stream_delay_ms"]) for r in answered]),
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Statistics over compare_api.py --csv files (p50 / p90 / p99 / max).")
    p.add_argument("files", nargs="+", type=Path)
    a = p.parse_args()
    results = [stats(f) for f in a.files]
    fields = list(dict.fromkeys(k for r in results for k in r))
    w = csv.DictWriter(sys.stdout, fieldnames=fields)
    w.writeheader()
    w.writerows(results)
