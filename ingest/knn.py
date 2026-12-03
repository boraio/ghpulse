"""Item-kNN on co-occurrence (milestone 2, step 3): cosine similarity between repos, scored over each actor's training history."""

from __future__ import annotations

import sys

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
    return "SELECT NULL::BIGINT AS actor_id, NULL::BIGINT AS repo_id, NULL::BIGINT AS pos WHERE false"


def main(argv=None) -> int:
    """Fit item-kNN on gold and write the pure and popularity-filled recommendation tables."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
