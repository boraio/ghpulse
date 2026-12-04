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
    return {}


def parse_baseline_file(text: str) -> dict:
    """The most-popular results file: each baseline's five metrics, the reachability ceiling and the random floor."""
    return {}


def same_owner_sql(recs: str, train: str = "interactions_train", targets: str = "test_targets", names: str = "interactions_train") -> str:
    """One row: recommendations and hits, the share of each from an owner already in the actor's history, and Recall@k from all hits and from other-owner hits only."""
    return "SELECT 0 AS recs, 0.0 AS same_owner_share_of_recs, 0 AS hits, 0.0 AS same_owner_share_of_hits, 0.0 AS recall_all_hits, 0.0 AS recall_other_owner_hits WHERE false"


def main(argv=None) -> int:
    """Assemble the comparison table from the baseline and per-model results files, adding each table's same-owner breakdown from gold."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
