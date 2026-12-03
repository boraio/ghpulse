"""Score one model's recommendations on gold with the step 7 protocol, against both most-popular baselines."""

from __future__ import annotations

import argparse
import os
import sys

import backfill
import duckdb
import evaluate
import fetch


def main(argv=None) -> int:
    """Score a recommendations table (actor_id, repo_id, pos) and write results/models/<name>.md."""
    p = argparse.ArgumentParser(description=main.__doc__)
    p.add_argument("--recs", required=True, help="Parquet path or glob of the model's recommendations")
    p.add_argument("--name", required=True)
    p.add_argument("--gold-root", default="s3://ghpulse/gold")
    p.add_argument("--out-dir", default="results/models")
    p.add_argument("--k", type=int, default=evaluate.K)
    args = p.parse_args(argv)
    k = args.k
    con = duckdb.connect()
    con.execute("SET enable_progress_bar=false")
    if args.gold_root.startswith("s3://") or args.recs.startswith("s3://"):
        fetch.s3_config(con)
    for t in ("interactions_train", "test_targets"):
        con.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet('{args.gold_root}/{t}/data.parquet')")
    # Only evaluable actors' rows count; any others would inflate catalogue coverage without being scored.
    con.execute(f"CREATE TABLE model AS SELECT actor_id, repo_id, pos FROM read_parquet('{args.recs}') WHERE actor_id IN (SELECT actor_id FROM test_targets)")
    bad = evaluate.recs_violations(con, "model", "interactions_train", k)
    if any(bad):
        print(f"refusing to score {args.name}: (out of range, repeated pairs, repeated positions, seen) = {bad}", file=sys.stderr)
        return 3
    con.execute(f"CREATE TABLE pop_all AS {evaluate.popularity_sql('interactions_train')}")
    recall, ndcg, hit, coverage, mean_rank = evaluate.summarise(con, "model", "interactions_train", "test_targets", "pop_all", k)
    n_actors = con.execute("SELECT count(DISTINCT actor_id) FROM test_targets").fetchone()[0]
    n_with = con.execute("SELECT count(DISTINCT actor_id) FROM model").fetchone()[0]
    model_recall = evaluate.recall_by_actor(con, "model", "test_targets", k)
    boot = []
    for label, since in (("all training", None), ("last 7 training days", evaluate.RECENT_SINCE)):
        con.execute(f"CREATE OR REPLACE TABLE pop AS {evaluate.popularity_sql('interactions_train', since)}")
        con.execute(f"CREATE OR REPLACE TABLE base AS {evaluate.recommend_sql('interactions_train', 'test_targets', 'pop', k)}")
        mean, lo, hi = evaluate.paired_bootstrap(model_recall, evaluate.recall_by_actor(con, "base", "test_targets", k))
        boot.append(f"| most-popular ({label}) | {mean:+.4f} | [{lo:+.4f}, {hi:+.4f}] | {'yes' if lo > 0 else 'no'} |")
    lines = [
        f"# {args.name} (k = {k})",
        "",
        f"Protocol: milestone_02.md (pre-registered). Code version: {backfill.code_version()}.",
        f"Recommendations: {args.recs}; {n_actors:,} evaluable actors, {n_with:,} with at least one recommendation.",
        "",
        f"| Model | Recall@{k} | NDCG@{k} | HitRate@{k} | Catalogue coverage | Mean popularity rank of recommended |",
        "|---|---|---|---|---|---|",
        f"| {args.name} | {recall:.4f} | {ndcg:.4f} | {hit:.4f} | {coverage:.4f} | {mean_rank:.2f} |",
        "",
        f"Paired bootstrap of per-actor Recall@{k}, model minus baseline (1,000 resamples, seed 0, 95% percentile interval):",
        "",
        "| Baseline | Mean difference | 95% interval | Beats it (interval above 0) |",
        "|---|---|---|---|",
        *boot,
    ]
    text = "\n".join(lines) + "\n"
    os.makedirs(args.out_dir, exist_ok=True)
    with open(os.path.join(args.out_dir, f"{args.name}.md"), "w") as f:
        f.write(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
