"""Baseline evaluation on gold: most-popular rankings, per-actor top-k recommendations and Recall/NDCG/HitRate."""

from __future__ import annotations

import argparse
import os
import random
import sys

import backfill
import duckdb
import fetch


def main(argv=None) -> int:
    """Score the pre-registered most-popular baselines on gold and write the results file."""
    p = argparse.ArgumentParser(description=main.__doc__)
    p.add_argument("--gold-root", default="s3://ghpulse/gold")
    p.add_argument("--out", default="results/baseline_most_popular.md")
    p.add_argument("--k", type=int, default=K)
    args = p.parse_args(argv)
    k = args.k
    con = duckdb.connect()
    con.execute("SET enable_progress_bar=false")
    if args.gold_root.startswith("s3://"):
        fetch.s3_config(con)
    for t in ("interactions_train", "test_targets"):
        con.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet('{args.gold_root}/{t}/data.parquet')")
    con.execute(f"CREATE TABLE pop_all AS {popularity_sql('interactions_train')}")
    n_repos, n_pairs = con.execute("SELECT count(DISTINCT repo_id), count(*) FROM interactions_train").fetchone()
    n_actors, n_targets = con.execute("SELECT count(DISTINCT actor_id), count(*) FROM test_targets").fetchone()
    reach = con.execute(f"SELECT avg(reachable) FROM ({reach_sql()})").fetchone()[0]
    floor = con.execute(f"SELECT avg(expected_recall) FROM ({random_floor_sql(k=k)})").fetchone()[0]
    rows = []
    for name, since in (("most-popular (all training)", None), ("most-popular (last 7 training days)", RECENT_SINCE)):
        con.execute(f"CREATE OR REPLACE TABLE pop AS {popularity_sql('interactions_train', since)}")
        con.execute(f"CREATE OR REPLACE TABLE recs AS {recommend_sql('interactions_train', 'test_targets', 'pop', k)}")
        recall, ndcg, hit = con.execute(
            f"SELECT avg(recall), avg(ndcg), avg(hit::INT) FROM ({metrics_sql('recs', 'test_targets', k)})"
        ).fetchone()
        coverage = con.execute("SELECT count(DISTINCT repo_id) FROM recs").fetchone()[0] / n_repos
        # Ranked on the all-training popularity for both variants, so the two are comparable.
        mean_rank = con.execute("SELECT avg(p.rank) FROM recs JOIN pop_all p USING (repo_id)").fetchone()[0]
        rows.append(f"| {name} | {recall:.4f} | {ndcg:.4f} | {hit:.4f} | {coverage:.4f} | {mean_rank:.2f} |")
    lines = [
        f"# Most-popular baseline (k = {k})",
        "",
        f"Protocol: milestone_01_step7.md (pre-registered 2026-11-30). Code version: {backfill.code_version()}.",
        (f"Data: {args.gold_root}; {n_pairs:,} training pairs over {n_repos:,} repos; "
        f"{n_targets:,} test targets from {n_actors:,} evaluable actors."),
        "",
        f"| Baseline | Recall@{k} | NDCG@{k} | HitRate@{k} | Catalogue coverage | Mean popularity rank of recommended |",
        "|---|---|---|---|---|---|",
        *rows,
        "",
        f"- reachability ceiling (mean per actor): {reach:.4f}",
        f"- random floor (expected Recall@{k}, mean per actor): {floor:.3e}",
        ("- caveats: 135 of 552 training hours masked as unstable; GH Archive holds about 2% of PR activity, "
        "so targets are a sample; the test week runs at about 2.3x the Sep 22-28 capture rate."),
    ]
    text = "\n".join(lines) + "\n"
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w") as f:
        f.write(text)
    print(text)
    return 0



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


def paired_bootstrap(model: list[float], baseline: list[float], n: int = 1000, seed: int = 0) -> tuple[float, float, float]:
    """Mean per-actor difference model - baseline, with a 95% percentile interval from n paired resamples."""
    if len(model) != len(baseline):
        raise ValueError(f"paired_bootstrap needs equal lengths, got {len(model)} and {len(baseline)}")
    diffs = [m - b for m, b in zip(model, baseline, strict=True)]
    rng = random.Random(seed)
    means = sorted(sum(rng.choices(diffs, k=len(diffs))) / len(diffs) for _ in range(n))
    # Percentile interval: with n = 1000 resamples, the 26th and 975th smallest means.
    return sum(diffs) / len(diffs), means[int(0.025 * n)], means[int(0.975 * n) - 1]


def summarise(con, recs: str = "recs", train: str = "interactions_train", targets: str = "test_targets", pop_all: str = "pop_all", k: int = K) -> tuple:
    """Recall@k, NDCG@k and HitRate@k (means per actor), catalogue coverage, and mean all-training popularity rank of recs."""
    recall, ndcg, hit = con.execute(
        f"SELECT avg(recall), avg(ndcg), avg(hit::INT) FROM ({metrics_sql(recs, targets, k)})"
    ).fetchone()
    n_repos = con.execute(f"SELECT count(DISTINCT repo_id) FROM {train}").fetchone()[0]
    coverage = con.execute(f"SELECT count(DISTINCT repo_id) FROM {recs}").fetchone()[0] / n_repos
    # Ranked on the all-training popularity for every model, so mean ranks are comparable across models.
    mean_rank = con.execute(f"SELECT avg(p.rank) FROM {recs} JOIN {pop_all} p USING (repo_id)").fetchone()[0]
    return recall, ndcg, hit, coverage, mean_rank


def recall_by_actor(con, recs: str = "recs", targets: str = "test_targets", k: int = K) -> list:
    """Recall@k per evaluable actor, ordered by actor_id, so two models' lists pair up actor by actor."""
    rows = con.execute(f"SELECT actor_id, recall FROM ({metrics_sql(recs, targets, k)}) ORDER BY actor_id").fetchall()
    return [recall for _, recall in rows]

def recs_violations(con, recs: str = "recs", train: str = "interactions_train", k: int = K) -> tuple:
    """Integrity of a recommendations table, as counts that must all be 0 before it is scored: positions outside 1..k, (actor, repo) pairs repeated, (actor, position) pairs repeated, and repos already in the actor's training history."""
    out_of_range = con.execute(f"SELECT count(*) FROM {recs} WHERE pos < 1 OR pos > {k}").fetchone()[0]
    repeated_pairs = con.execute(f"SELECT count(*) FROM (SELECT actor_id, repo_id FROM {recs} GROUP BY ALL HAVING count(*) > 1)").fetchone()[0]
    repeated_positions = con.execute(f"SELECT count(*) FROM (SELECT actor_id, pos FROM {recs} GROUP BY ALL HAVING count(*) > 1)").fetchone()[0]
    seen = con.execute(f"SELECT count(*) FROM {recs} r WHERE EXISTS (SELECT 1 FROM {train} s WHERE s.actor_id = r.actor_id AND s.repo_id = r.repo_id)").fetchone()[0]
    return out_of_range, repeated_pairs, repeated_positions, seen


if __name__ == "__main__":
    sys.exit(main())
