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
    p = argparse.ArgumentParser(description=main.__doc__)
    p.add_argument("--gold-root", default="s3://ghpulse/gold")
    p.add_argument("--models-root", default="s3://ghpulse/models")
    p.add_argument("--neighbours", type=int, default=NEIGHBOURS)
    p.add_argument("--k", type=int, default=evaluate.K)
    args = p.parse_args(argv)
    k = args.k
    con = duckdb.connect()
    con.execute("SET enable_progress_bar=false")
    if args.gold_root.startswith("s3://") or args.models_root.startswith("s3://"):
        fetch.s3_config(con)
    for t in ("interactions_train", "test_targets"):
        con.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet('{args.gold_root}/{t}/data.parquet')")
    con.execute(f"CREATE TABLE pop_all AS {evaluate.popularity_sql('interactions_train')}")
    con.execute(f"CREATE TABLE knn_sim AS {similarity_sql('interactions_train', args.neighbours)}")
    con.execute(f"CREATE TABLE knn_recs AS {knn_recs_sql('interactions_train', 'test_targets', 'knn_sim', 'pop_all', k)}")
    con.execute(f"CREATE TABLE knn_fill AS {fill_sql('knn_recs', 'interactions_train', 'test_targets', 'pop_all', k)}")
    for name, table in (("knn", "knn_recs"), ("knn-fill", "knn_fill")):
        path = f"{args.models_root}/{name}/recs/data.parquet"
        if not path.startswith("s3://"):
            os.makedirs(os.path.dirname(path), exist_ok=True)
        con.execute(f"COPY {table} TO '{path}' (FORMAT PARQUET)")
        print(f"wrote {path}")
    n_sim, n_sim_repos = con.execute("SELECT count(*), count(DISTINCT repo_id) FROM knn_sim").fetchone()
    n_actors = con.execute("SELECT count(DISTINCT actor_id) FROM test_targets").fetchone()[0]
    n_knn, n_knn_actors = con.execute("SELECT count(*), count(DISTINCT actor_id) FROM knn_recs").fetchone()
    n_fill, filled = con.execute("SELECT count(*), avg(filled::INT) FROM knn_fill").fetchone()
    print(f"similarities: {n_sim:,} rows over {n_sim_repos:,} repos (at most {args.neighbours} neighbours each)")
    print(f"knn: {n_knn:,} recommendations for {n_knn_actors:,} of {n_actors:,} evaluable actors")
    print(f"knn-fill: {n_fill:,} recommendations, filled share {filled:.4f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
