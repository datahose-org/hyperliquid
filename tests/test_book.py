from __future__ import annotations

from datahose.hyperliquid.core.book import Book
from datahose.hyperliquid.core.l2 import SIDE_ASK, SIDE_BID


def test_apply_top_best() -> None:
    b = Book(bids=[("100", "1", 1), ("99.5", "2", 2)], asks=[("101", "3", 1)])
    b.apply(SIDE_BID, [("100.5", "4", 1), ("99.5", "0", 0), ("98", "0", 0)])  # add, remove, remove unknown
    b.apply(SIDE_ASK, [("101", "2.5", 2), ("1000", "1", 1)])
    assert b.top(SIDE_BID) == [("100.5", "4", 1), ("100", "1", 1)]
    assert b.top(SIDE_ASK, 1) == [("101", "2.5", 2)]
    assert b.top(SIDE_ASK) == [("101", "2.5", 2), ("1000", "1", 1)]
    assert b.best(SIDE_BID) == ("100.5", "4", 1)
    assert b.depth() == (2, 2)


def test_levels_and_level() -> None:
    b = Book(bids=[("100", "1", 1), ("99.5", "2", 2)], asks=[("101", "3", 1)])
    assert list(b.levels(SIDE_BID)) == b.top(SIDE_BID) and list(b.levels(SIDE_ASK)) == b.top(SIDE_ASK)
    assert b.level(SIDE_BID, "99.5") == ("99.5", "2", 2)
    assert b.level(SIDE_BID, "099.50") == ("99.5", "2", 2)  # matched by value, as the book writes it
    assert b.level(SIDE_ASK, "100") is None
    assert b.level(SIDE_ASK, "0" * 5000 + "101." + "0" * 5000) == ("101", "3", 1)
    assert b.level(SIDE_ASK, "1" * 5000) is None
    for text in ("x", "", ".", "1e2", "100.0.0", "-100", " 100"):  # digits with at most one point only
        assert b.level(SIDE_BID, text) is None


def test_price_order_is_numeric_not_lexical() -> None:
    b = Book(bids=[("9", "1", 1), ("10", "1", 1), ("9.5", "1", 1)], asks=[("0.00012", "1", 1), ("0.0001", "1", 1)])
    assert [lv[0] for lv in b.top(SIDE_BID, 2)] == ["10", "9.5"]
    assert [lv[0] for lv in b.top(SIDE_ASK)] == ["0.0001", "0.00012"]


def test_empty_copy() -> None:
    b = Book()
    assert not b and b.best(SIDE_BID) is None and b.top(SIDE_ASK, 5) == []
    b.apply(SIDE_BID, [("1", "1", 1)])
    c = b.copy()
    b.apply(SIDE_BID, [("1", "0", 0)])
    assert not b and c.top(SIDE_BID) == [("1", "1", 1)]


def test_checksum_follows_every_change() -> None:
    import random

    from datahose.hyperliquid.core.l2 import book_checksum

    rng = random.Random(5)
    b = Book(bids=[("100", "1", 1)], asks=[("101", "2", 1)])
    for i in range(2000):
        side = rng.choice((SIDE_BID, SIDE_ASK))
        px = str(rng.randint(90, 110))
        lv = (px, "0", 0) if rng.random() < 0.3 else (px, f"{rng.randint(1, 9)}.5", rng.randint(1, 4))
        b.apply(side, [lv])
        assert b.checksum == book_checksum(b.top(SIDE_BID), b.top(SIDE_ASK)), i
    c = b.copy()
    b.apply(SIDE_BID, [("1", "1", 1)])
    assert c.checksum == book_checksum(c.top(SIDE_BID), c.top(SIDE_ASK)) != b.checksum


def test_price_keys_keep_full_precision() -> None:
    prices = ["0.0000000021", "0.00000001", "0.000000002", "0.00000000200000000000000000000001"]
    book = Book(asks=[(px, "1", 1) for px in prices])
    assert [px for px, _, _ in book.top(SIDE_ASK)] == [prices[2], prices[3], prices[0], prices[1]]
    book.apply(SIDE_ASK, [(prices[2], "0", 0), (prices[3], "2", 1)])
    assert book.best(SIDE_ASK) == (prices[3], "2", 1)
