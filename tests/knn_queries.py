"""Composed item-kNN queries over the eval_fixtures tables, so the checks stay one line long."""

from __future__ import annotations

import eval_queries
import knn


def sim(neighbours: int = 50) -> str:
    """Repo similarities over the fixture's train table, as a parenthesised subquery."""
    return "(" + knn.similarity_sql("train", neighbours) + ")"


def recs(k: int = 2) -> str:
    """Pure item-kNN recommendations over the fixture tables, as a parenthesised subquery."""
    return "(" + knn.knn_recs_sql("train", "targets", sim(), eval_queries.pop(), k) + ")"
