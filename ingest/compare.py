"""Milestone 2, step 5: one comparison table of all models, from the per-model results files plus gold."""

from __future__ import annotations

import re
import sys

# A results-table row: a name, then five numbers (Recall, NDCG, HitRate, catalogue coverage, mean popularity rank).
METRICS_ROW = re.compile(r"^\| ([^|]+?) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \| ([-+0-9.e]+) \|$")
# A bootstrap row: the baseline, the mean difference, [low, high], and whether the model beats that baseline.
BOOTSTRAP_ROW = re.compile(r"^\| ([^|]+?) \| ([-+0-9.]+) \| \[([-+0-9.]+), ([-+0-9.]+)\] \| (yes|no) \|$")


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
    return "SELECT 0 AS recs, 0.0 AS same_owner_share_of_recs, 0 AS hits, 0.0 AS same_owner_share_of_hits, 0.0 AS recall_all_hits, 0.0 AS recall_other_owner_hits WHERE false"


def main(argv=None) -> int:
    """Assemble the comparison table from the baseline and per-model results files, adding each table's same-owner breakdown from gold."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
