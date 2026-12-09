"""Milestone 2, step 5: one comparison table of all models, from the per-model results files plus gold."""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

import backfill
import duckdb
import evaluate
import fetch

# A results-table row: a name, then five numbers (Recall, NDCG, HitRate, catalogue coverage, mean popularity rank).
METRICS_ROW = re.compile(r"^\| ([^|]+?) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \|$")
# A bootstrap row: the baseline, the mean difference, [low, high], and whether the model beats that baseline.
BOOTSTRAP_ROW = re.compile(r"^\| ([^|]+?) \| ([-+0-9.]+) \| \[([-+0-9.]+), ([-+0-9.]+)\] \| (yes|no) \|$")

# The models compared by default, each with the recommendation table it was scored on.
MODELS = (
    "knn=s3://ghpulse/models/knn/recs/data.parquet",
    "knn-fill=s3://ghpulse/models/knn-fill/recs/data.parquet",
    "als=s3://ghpulse/models/als/recs/*.parquet",
)


def parse_model_file(text: str) -> dict:
    """A per-model results file as the scoring script writes it: name, the five metrics, actors with recommendations, bootstrap rows."""
    lines = text.splitlines()
    name = lines[0].removeprefix("# ").split(" (k = ")[0]
    metrics = next(tuple(float(x) for x in m.groups()[1:]) for m in map(METRICS_ROW.match, lines) if m and m.group(1) == name)
    with_recs = int(re.search(r"evaluable actors, ([0-9,]+) with at least one recommendation", text).group(1).replace(",", ""))
    boot = [(m.group(1), float(m.group(2)), float(m.group(3)), float(m.group(4)), m.group(5) == "yes") for m in map(BOOTSTRAP_ROW.match, lines) if m]
    return {"name": name, "metrics": metrics, "actors_with_recs": with_recs, "bootstrap": boot}


def parse_baseline_file(text: str) -> dict:
    """The most-popular results file: each baseline's five metrics, the reachability ceiling and the random floor."""
    rows = [(m.group(1), tuple(float(x) for x in m.groups()[1:])) for m in map(METRICS_ROW.match, text.splitlines()) if m]
    ceiling = float(re.search(r"reachability ceiling \(mean per actor\): ([0-9.e+-]+)", text).group(1))
    floor = float(re.search(r"random floor \(expected Recall@[0-9]+, mean per actor\): ([0-9.e+-]+)", text).group(1))
    return {"rows": rows, "ceiling": ceiling, "floor": floor}


def same_owner_sql(recs: str, train: str = "interactions_train", targets: str = "test_targets", names: str = "interactions_train") -> str:
    """One row: recommendations and hits, the share of each from an owner already in the actor's history, and Recall@k from all hits and from other-owner hits only."""
    # Owner = the part of repo_name before the slash (own repos are excluded in gold, so a match is an organisation); a renamed or transferred repo counts under every owner it has had.
    return (
        f"WITH own AS (SELECT DISTINCT repo_id, lower(split_part(repo_name, '/', 1)) AS o FROM {names}), "
        f"ho AS (SELECT DISTINCT t.actor_id, own.o FROM {train} t JOIN own USING (repo_id)), "
        "r AS (SELECT m.actor_id, m.repo_id, "
        f"EXISTS (SELECT 1 FROM {targets} g WHERE g.actor_id = m.actor_id AND g.repo_id = m.repo_id) AS hit, "
        "EXISTS (SELECT 1 FROM own x JOIN ho ON ho.o = x.o WHERE x.repo_id = m.repo_id AND ho.actor_id = m.actor_id) AS same_owner "
        f"FROM {recs} m WHERE m.repo_id IN (SELECT repo_id FROM own)), "
        f"n AS (SELECT actor_id, count(*) AS nt FROM {targets} GROUP BY actor_id), "
        "h AS (SELECT actor_id, count(*) AS all_hits, count(*) FILTER (WHERE NOT same_owner) AS other FROM r WHERE hit GROUP BY actor_id) "
        "SELECT (SELECT count(*) FROM r) AS recs, (SELECT avg(same_owner::INT) FROM r) AS same_owner_share_of_recs, "
        "(SELECT count(*) FROM r WHERE hit) AS hits, (SELECT avg(same_owner::INT) FROM r WHERE hit) AS same_owner_share_of_hits, "
        "sum(coalesce(h.all_hits, 0) / n.nt) / count(*) AS recall_all_hits, sum(coalesce(h.other, 0) / n.nt) / count(*) AS recall_other_owner_hits "
        "FROM n LEFT JOIN h USING (actor_id)"
    )


def main(argv=None) -> int:
    """Assemble the comparison table from the baseline and per-model results files, adding each table's same-owner breakdown from gold."""
    p = argparse.ArgumentParser(description=main.__doc__)
    p.add_argument("--results-dir", default="results")
    p.add_argument("--gold-root", default="s3://ghpulse/gold")
    p.add_argument("--model", action="append", help="name=parquet path or glob of its recommendations; repeatable")
    p.add_argument("--out", default="results/models.md")
    p.add_argument("--k", type=int, default=evaluate.K)
    args = p.parse_args(argv)
    k = args.k
    models = dict(m.split("=", 1) for m in (args.model or MODELS))
    con = duckdb.connect()
    con.execute("SET enable_progress_bar=false")
    if args.gold_root.startswith("s3://") or any(path.startswith("s3://") for path in models.values()):
        fetch.s3_config(con)
    for t in ("interactions_train", "test_targets"):
        con.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet('{args.gold_root}/{t}/data.parquet')")
    base = parse_baseline_file(pathlib.Path(args.results_dir, "baseline_most_popular.md").read_text())
    entries, notes = [], []
    for i, ((label, metrics), since) in enumerate(zip(base["rows"], (None, evaluate.RECENT_SINCE), strict=True)):
        con.execute(f"CREATE TABLE pop_{i} AS {evaluate.popularity_sql('interactions_train', since)}")
        con.execute(f"CREATE TABLE recs_{i} AS {evaluate.recommend_sql('interactions_train', 'test_targets', f'pop_{i}', k)}")
        entries.append((label, metrics, ["", ""], f"recs_{i}"))
    for name, path in models.items():
        parsed = parse_model_file(pathlib.Path(args.results_dir, "models", f"{name}.md").read_text())
        src = f"read_parquet('{path}')"
        rel = f"recs_{len(entries)}"
        con.execute(f"CREATE TABLE {rel} AS SELECT actor_id::BIGINT AS actor_id, repo_id::BIGINT AS repo_id, pos FROM {src} WHERE actor_id IN (SELECT actor_id FROM test_targets)")
        if "filled" in [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()]:
            notes.append(f"- {name}: {con.execute(f'SELECT avg(filled::INT) FROM {src}').fetchone()[0]:.4f} of its slots are filled from most-popular")
        cells = [f"{mean:+.4f} [{lo:+.4f}, {hi:+.4f}] {'yes' if beats else 'no'}" for _, mean, lo, hi, beats in parsed["bootstrap"]]
        entries.append((name, parsed["metrics"], cells, rel))
    rows, owners = [], []
    for label, m, cells, rel in entries:
        n_with = con.execute(f"SELECT count(DISTINCT actor_id) FROM {rel}").fetchone()[0]
        rows.append(f"| {label} | {m[0]:.4f} | {m[1]:.4f} | {m[2]:.4f} | {m[3]:.4f} | {m[4]:.2f} | {n_with:,} | {cells[0]} | {cells[1]} |")
        n, share_recs, hits, share_hits, rec_all, rec_other = con.execute(same_owner_sql(rel, "interactions_train", "test_targets", "interactions_train")).fetchone()
        # Recall recomputed from the stored recommendations must match the committed results file.
        if round(rec_all, 4) != round(m[0], 4):
            print(f"{label}: Recall {rec_all:.4f} from the stored recommendations, {m[0]:.4f} in the results file", file=sys.stderr)
            return 3
        owners.append(f"| {label} | {n:,} | {share_recs:.4f} | {hits:,} | {share_hits:.4f} | {rec_all:.4f} | {rec_other:.4f} |")
    mean, lo, hi = evaluate.paired_bootstrap(evaluate.recall_by_actor(con, "recs_0", "test_targets", k), evaluate.recall_by_actor(con, "recs_1", "test_targets", k))
    lines = [
        f"# Model comparison (k = {k})",
        "",
        f"Protocol: milestone_02.md (pre-registered). Code version: {backfill.code_version()}.",
        "Metrics and bootstrap intervals are read from the committed results files; the same-owner breakdown is computed from gold and the stored recommendations.",
        "",
        f"| Model | Recall@{k} | NDCG@{k} | HitRate@{k} | Catalogue coverage | Mean popularity rank | Actors with recommendations | vs most-popular (all training) | vs most-popular (last 7 training days) |",
        "|---|---|---|---|---|---|---|---|---|",
        *rows,
        "",
        "Bootstrap cells: mean per-actor Recall difference, model minus baseline, [95% interval], and whether the interval lies above 0.",
        "",
        "Same-owner breakdown (an owner, in practice an organisation, already in the actor's training history):",
        "",
        f"| Model | Recommendations | Same-owner share of recommendations | Hits | Same-owner share of hits | Recall@{k}, all hits | Recall@{k}, other-owner hits only |",
        "|---|---|---|---|---|---|---|",
        *owners,
        "",
        f"- reachability ceiling (mean per actor): {base['ceiling']:.4f}; random floor (expected Recall@{k}): {base['floor']:.3e}",
        f"- the two baselines, all training minus last 7 training days: {mean:+.4f} [{lo:+.4f}, {hi:+.4f}]; an interval containing 0 means they are not distinguishable",
        *notes,
        "- caveats: GH Archive holds about 2% of PR activity, so targets are a sample; 135 of 552 training hours masked as unstable; the test week runs at about 2.3x the Sep 22-28 capture rate.",
        "- settings were declared before any score and not tuned; each model scored the test week once; no model-versus-model test was pre-registered, so differences between models are descriptive.",
    ]
    text = "\n".join(lines) + "\n"
    pathlib.Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    pathlib.Path(args.out).write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
