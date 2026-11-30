"""Baseline evaluation on gold: most-popular rankings, per-actor top-k recommendations and Recall/NDCG/HitRate."""

from __future__ import annotations

K = 10
# Pre-registered recency variant: popularity over the last 7 training days only (milestone_01_step7.md).
RECENT_SINCE = "2026-09-22 00:00:00"


def popularity_sql(train: str = "interactions_train", since: str | None = None) -> str:
    """Training repos ranked by distinct actors (ties by repo_id); with since, only pairs last seen at or after it count."""
    where = f"WHERE last_seen >= TIMESTAMP '{since}' " if since else ""
    return (
        "SELECT repo_id, count(DISTINCT actor_id) AS popularity, "
        "row_number() OVER (ORDER BY count(DISTINCT actor_id) DESC, repo_id) AS rank "
        f"FROM {train} {where}GROUP BY repo_id"
    )


def recommend_sql(train: str = "interactions_train", targets: str = "test_targets", pop: str = "popularity", k: int = K) -> str:
    """Top-k popular repos per evaluable actor, skipping repos already in that actor's training history."""
    # Enough candidates that every actor still has k after removing what they have seen.
    seen_max = f"(SELECT max(n) FROM (SELECT actor_id, count(*) AS n FROM {train} GROUP BY actor_id))"
    return (
        "SELECT actor_id, repo_id, row_number() OVER (PARTITION BY actor_id ORDER BY rank) AS pos FROM ("
        f"SELECT a.actor_id, p.repo_id, p.rank FROM (SELECT DISTINCT actor_id FROM {targets}) a "
        f"CROSS JOIN (SELECT repo_id, rank FROM {pop} WHERE rank <= {k} + {seen_max}) p "
        f"WHERE NOT EXISTS (SELECT 1 FROM {train} s WHERE s.actor_id = a.actor_id AND s.repo_id = p.repo_id)"
        f") QUALIFY pos <= {k}"
    )
