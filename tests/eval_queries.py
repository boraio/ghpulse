"""Composed baseline queries over the eval_fixtures tables, so the checks stay one line long."""

from __future__ import annotations

import evaluate


def pop(since=None) -> str:
    """Popularity over the fixture's train table, as a parenthesised subquery."""
    return "(" + evaluate.popularity_sql("train", since) + ")"


def recs(k: int = 2) -> str:
    """Top-k most-popular recommendations over the fixture tables, as a parenthesised subquery."""
    return "(" + evaluate.recommend_sql("train", "targets", pop(), k) + ")"
