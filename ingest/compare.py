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
    # Owner = the part of repo_name before the slash; own repos were already excluded in gold, so a match is an organisation.
    return (
        f"WITH own AS (SELECT repo_id, lower(split_part(any_value(repo_name), '/', 1)) AS o FROM {names} GROUP BY repo_id), "
        f"ho AS (SELECT DISTINCT t.actor_id, own.o FROM {train} t JOIN own USING (repo_id)), "
        "r AS (SELECT m.actor_id, m.repo_id, "
        f"EXISTS (SELECT 1 FROM {targets} g WHERE g.actor_id = m.actor_id AND g.repo_id = m.repo_id) AS hit, "
        "EXISTS (SELECT 1 FROM ho WHERE ho.actor_id = m.actor_id AND ho.o = own.o) AS same_owner "
        f"FROM {recs} m JOIN own USING (repo_id)), "
        f"n AS (SELECT actor_id, count(*) AS nt FROM {targets} GROUP BY actor_id), "
        "h AS (SELECT actor_id, count(*) AS all_hits, count(*) FILTER (WHERE NOT same_owner) AS other FROM r WHERE hit GROUP BY actor_id) "
        "SELECT (SELECT count(*) FROM r) AS recs, (SELECT avg(same_owner::INT) FROM r) AS same_owner_share_of_recs, "
        "(SELECT count(*) FROM r WHERE hit) AS hits, (SELECT avg(same_owner::INT) FROM r WHERE hit) AS same_owner_share_of_hits, "
        "sum(coalesce(h.all_hits, 0) / n.nt) / count(*) AS recall_all_hits, sum(coalesce(h.other, 0) / n.nt) / count(*) AS recall_other_owner_hits "
        "FROM n LEFT JOIN h USING (actor_id)"
    )


def main(argv=None) -> int:
    """Assemble the comparison table from the baseline and per-model results files, adding each table's same-owner breakdown from gold."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
