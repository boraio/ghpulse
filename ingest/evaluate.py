"""Baseline evaluation on gold: most-popular rankings, per-actor top-k recommendations and Recall/NDCG/HitRate."""

from __future__ import annotations

import argparse
import os
import sys

import backfill
import duckdb
import fetch

def main(argv=None) -> int:
    """Score the pre-registered most-popular baselines on gold and write the results file."""
    return 2  # stub: main

#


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


def metrics_sql(recs: str = "recommendations", targets: str = "test_targets", k: int = K) -> str:
    """Per evaluable actor: number of test repos, hits in the top k, Recall@k, NDCG@k (binary relevance) and whether any hit."""
    return (
        f"WITH a AS (SELECT actor_id, count(*) AS n_targets FROM {targets} GROUP BY actor_id), "
        f"h AS (SELECT r.actor_id, r.pos FROM {recs} r WHERE EXISTS "
        f"(SELECT 1 FROM {targets} t WHERE t.actor_id = r.actor_id AND t.repo_id = r.repo_id)), "
        f"idcg AS (SELECT i AS n, sum(1 / log2(i + 1)) OVER (ORDER BY i) AS v FROM range(1, {k} + 1) t(i)) "
        "SELECT a.actor_id, a.n_targets, count(h.pos) AS hits, count(h.pos) / a.n_targets AS recall, "
        "coalesce(sum(1 / log2(h.pos + 1)), 0) / any_value(idcg.v) AS ndcg, count(h.pos) > 0 AS hit "
        f"FROM a LEFT JOIN h USING (actor_id) JOIN idcg ON idcg.n = least(a.n_targets, {k}) "
        "GROUP BY a.actor_id, a.n_targets"
    )


def reach_sql(train: str = "interactions_train", targets: str = "test_targets") -> str:
    """Per evaluable actor: share of their test repos that exist in training at all (the reachability ceiling)."""
    return (
        f"SELECT actor_id, avg((repo_id IN (SELECT repo_id FROM {train}))::INT) AS reachable "
        f"FROM {targets} GROUP BY actor_id"
    )


def random_floor_sql(train: str = "interactions_train", targets: str = "test_targets", k: int = K) -> str:
    """Per evaluable actor: expected Recall@k of k repos drawn uniformly from the training repos they have not seen."""
    # Exact expectation: each of the actor's reachable test repos is one of the (catalogue - seen) candidates,
    # and min(k, candidates) of those are drawn without replacement.
    return (
        f"WITH n AS (SELECT count(DISTINCT repo_id) AS n FROM {train}), "
        f"s AS (SELECT actor_id, count(*) AS seen FROM {train} GROUP BY actor_id), "
        f"r AS (SELECT actor_id, count(*) AS n_targets, sum((repo_id IN (SELECT repo_id FROM {train}))::INT) AS reach "
        f"FROM {targets} GROUP BY actor_id) "
        f"SELECT r.actor_id, least({k}, n.n - s.seen) * r.reach / (n.n - s.seen) / r.n_targets AS expected_recall "
        "FROM r JOIN s USING (actor_id) CROSS JOIN n"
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


if __name__ == "__main__":
    sys.exit(main())
