"""Baseline evaluation on gold: most-popular rankings, per-actor top-k recommendations and Recall/NDCG/HitRate."""

from __future__ import annotations

K = 10
# Pre-registered recency variant: popularity over the last 7 training days only (milestone_01_step7.md).
RECENT_SINCE = "2026-09-22 00:00:00"


def popularity_sql(train: str = "interactions_train", since: str | None = None) -> str:
    """Training repos ranked by distinct actors (ties by repo_id); with since, only pairs last seen at or after it count."""
    return "SELECT 1 AS x"  # stub: popularity_sql


def recommend_sql(train: str = "interactions_train", targets: str = "test_targets", pop: str = "popularity", k: int = K) -> str:
    """Top-k popular repos per evaluable actor, skipping repos already in that actor's training history."""
    return "SELECT 1 AS x"  # stub: recommend_sql
