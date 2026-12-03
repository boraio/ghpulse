"""Item-kNN on co-occurrence (milestone 2, step 3): cosine similarity between repos, scored over each actor's training history."""

from __future__ import annotations

import argparse
import os
import sys

import duckdb
import evaluate
import fetch

NEIGHBOURS = 50


def similarity_sql(train: str = "interactions_train", neighbours: int = NEIGHBOURS) -> str:
    """(repo_id, neighbour_id, sim): binary cosine similarity between co-occurring repos, top `neighbours` per repo, ties by neighbour_id."""
    return (
        f"WITH pairs AS (SELECT DISTINCT actor_id, repo_id FROM {train}), "
        "n AS (SELECT repo_id, count(*) AS n FROM pairs GROUP BY repo_id), "
        "co AS (SELECT a.repo_id, b.repo_id AS neighbour_id, count(*) AS c FROM pairs a "
        "JOIN pairs b ON a.actor_id = b.actor_id AND a.repo_id <> b.repo_id GROUP BY a.repo_id, b.repo_id) "
        "SELECT co.repo_id, co.neighbour_id, co.c / sqrt(na.n * nb.n) AS sim "
        "FROM co JOIN n na ON na.repo_id = co.repo_id JOIN n nb ON nb.repo_id = co.neighbour_id "
        "QUALIFY row_number() OVER (PARTITION BY co.repo_id "
        f"ORDER BY co.c / sqrt(na.n * nb.n) DESC, co.neighbour_id) <= {neighbours}"
    )


def knn_recs_sql(train: str = "interactions_train", targets: str = "test_targets", sim: str = "knn_sim", pop: str = "pop_all", k: int = 10) -> str:
    """Pure item-kNN: per evaluable actor, unseen repos scored by summed similarity to their training repos; top k, ties by popularity rank then repo_id; may give fewer than k."""
    return (
        f"WITH h AS (SELECT DISTINCT actor_id, repo_id FROM {train} WHERE actor_id IN (SELECT actor_id FROM {targets})), "
        f"s AS (SELECT h.actor_id, m.neighbour_id AS repo_id, sum(m.sim) AS score FROM h JOIN {sim} m ON m.repo_id = h.repo_id "
        f"WHERE NOT EXISTS (SELECT 1 FROM {train} x WHERE x.actor_id = h.actor_id AND x.repo_id = m.neighbour_id) "
        "GROUP BY h.actor_id, m.neighbour_id) "
        "SELECT s.actor_id, s.repo_id, row_number() OVER (PARTITION BY s.actor_id ORDER BY s.score DESC, p.rank, s.repo_id) AS pos "
        f"FROM s JOIN {pop} p USING (repo_id) QUALIFY pos <= {k}"
    )


def fill_sql(knn: str = "knn_recs", train: str = "interactions_train", targets: str = "test_targets", pop: str = "pop_all", k: int = 10) -> str:
    """kNN with popularity fill: each actor's kNN list, then empty slots up to k filled from the popularity ranking, skipping seen and already-recommended repos; filled marks the fill."""
    # Enough popular candidates that k slots can still be filled after removing seen and already-recommended repos.
    seen_max = f"(SELECT max(n) FROM (SELECT actor_id, count(*) AS n FROM {train} GROUP BY actor_id))"
    return (
        f"WITH a AS (SELECT DISTINCT actor_id FROM {targets}), "
        f"m AS (SELECT a.actor_id, count(r.repo_id) AS n FROM a LEFT JOIN {knn} r USING (actor_id) GROUP BY a.actor_id), "
        f"c AS (SELECT a.actor_id, p.repo_id, p.rank FROM a CROSS JOIN (SELECT repo_id, rank FROM {pop} WHERE rank <= 2 * {k} + {seen_max}) p "
        f"WHERE NOT EXISTS (SELECT 1 FROM {train} s WHERE s.actor_id = a.actor_id AND s.repo_id = p.repo_id) "
        f"AND NOT EXISTS (SELECT 1 FROM {knn} r WHERE r.actor_id = a.actor_id AND r.repo_id = p.repo_id)), "
        "f AS (SELECT actor_id, repo_id, row_number() OVER (PARTITION BY actor_id ORDER BY rank) AS fpos FROM c) "
        f"SELECT actor_id, repo_id, pos, false AS filled FROM {knn} "
        "UNION ALL "
        f"SELECT f.actor_id, f.repo_id, m.n + f.fpos AS pos, true AS filled FROM f JOIN m USING (actor_id) WHERE m.n + f.fpos <= {k}"
    )


def main(argv=None) -> int:
    """Fit item-kNN on gold and write the pure and popularity-filled recommendation tables."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
