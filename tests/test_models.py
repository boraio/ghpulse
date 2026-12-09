#!/usr/bin/env python3
"""Offline checks for milestone 2: scoring any model's recommendations, and the paired bootstrap.

Run as a script, not with pytest. One-line checks inside main(), in the same style as the transform checks.
"""

from __future__ import annotations

import sys
from pathlib import Path


def check(label: str, got, want) -> bool:
    """Print one PASS or FAIL line and return whether got equals want."""
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {label}: {got!r}" + ("" if ok else f" (expected {want!r})"))
    return ok


def raises(exc_type, fn) -> bool:
    """Whether calling fn raises exc_type; any other exception counts as no, so a broken check prints FAIL."""
    try:
        fn()
    except exc_type:
        return True
    except Exception:  # noqa: BLE001
        return False
    return False


def main() -> int:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingest"))
    import compare
    import compare_runner_fixtures
    import eval_fixtures
    import eval_queries
    import eval_runner_fixtures
    import evaluate
    import knn
    import knn_queries
    import knn_runner_fixtures
    import model_runner_fixtures

    one_rec = "(SELECT 2::BIGINT AS actor_id, 2::BIGINT AS repo_id, 1 AS pos)"
    results = [
        check("an actor with targets but no recommendations scores zero and stays in", eval_fixtures.rows(f"SELECT actor_id, hits, round(recall, 4), round(ndcg, 4), hit FROM ({evaluate.metrics_sql(one_rec, 'targets', 2)})"), [(2, 1, 0.5, 0.6131, True), (4, 0, 0.0, 0.0, False)]),
        check("bootstrap: identical inputs give (0, 0, 0)", evaluate.paired_bootstrap([0.5, 0.0, 1.0], [0.5, 0.0, 1.0]), (0.0, 0.0, 0.0)),
        check("bootstrap: a constant +0.5 shift gives (0.5, 0.5, 0.5)", evaluate.paired_bootstrap([1.0, 0.5, 0.75], [0.5, 0.0, 0.25]), (0.5, 0.5, 0.5)),
        check("bootstrap: mean difference on a varied input", evaluate.paired_bootstrap([1.0, 0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 0.0, 0.0, 1.0])[0], 0.4),
        check("bootstrap: interval has width on a varied input", evaluate.paired_bootstrap([1.0, 0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 0.0, 0.0, 1.0], seed=3)[1] < evaluate.paired_bootstrap([1.0, 0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 0.0, 0.0, 1.0], seed=3)[2], True),
        check("bootstrap: interval brackets the mean", evaluate.paired_bootstrap([1.0, 0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 0.0, 0.0, 1.0], seed=3)[1] <= 0.4 <= evaluate.paired_bootstrap([1.0, 0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 0.0, 0.0, 1.0], seed=3)[2], True),
        check("bootstrap: same seed, same result", evaluate.paired_bootstrap([1.0, 0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 0.0, 0.0, 1.0], seed=3) == evaluate.paired_bootstrap([1.0, 0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 0.0, 0.0, 1.0], seed=3), True),
        check("bootstrap: unequal lengths raise ValueError", raises(ValueError, lambda: evaluate.paired_bootstrap([1.0], [1.0, 0.0])), True),
        check("summarise reproduces the all-training baseline row (k = 2)", [round(x, 4) for x in evaluate.summarise(eval_fixtures.eval_con(), eval_queries.recs(), "train", "targets", eval_queries.pop(), 2)], [0.75, 0.8066, 1.0, 0.75, 2.25]),
        check("recall_by_actor on the baseline, in actor order", evaluate.recall_by_actor(eval_fixtures.eval_con(), eval_queries.recs(), "targets", 2), [0.5, 1.0]),
        check("recall_by_actor keeps an actor with no recommendations, as 0", evaluate.recall_by_actor(eval_fixtures.eval_con(), one_rec, "targets", 2), [0.5, 0.0]),
        check("recs_violations finds one of each defect in a bad table", evaluate.recs_violations(eval_fixtures.eval_con(), "(SELECT * FROM (VALUES (2, 3, 1), (2, 3, 2), (4, 5, 3), (4, 1, 1), (4, 4, 1), (3, 3, 1)) v(actor_id, repo_id, pos))", "train", 2), (1, 1, 1, 1)),
        check("recs_violations finds nothing in the baseline's table", evaluate.recs_violations(eval_fixtures.eval_con(), eval_queries.recs(), "train", 2), (0, 0, 0, 0)),
        check("score_model on the baseline's own table exits 0", model_runner_fixtures.run()[0], 0),
        check("score_model row equals the baseline row", "| fixture | 0.7500 | 0.8066 | 1.0000 | 0.7500 | 2.25 |" in model_runner_fixtures.run()[1], True),
        check("score_model: zero difference against both baselines", ("| most-popular (all training) | +0.0000 | [+0.0000, +0.0000] | no |" in model_runner_fixtures.run()[1], "| most-popular (last 7 training days) | +0.0000 | [+0.0000, +0.0000] | no |" in model_runner_fixtures.run()[1]), (True, True)),
        check("score_model refuses a table with a seen repo: exit 3, no file", model_runner_fixtures.run("seen"), (3, "")),
        check("knn similarity on the fixture: cosine of co-occurring repos, both directions", eval_fixtures.rows(f"SELECT repo_id, neighbour_id, round(sim, 4) FROM ({knn.similarity_sql('train', 50)})"), [(1, 2, 0.4082), (1, 3, 0.5774), (2, 1, 0.4082), (3, 1, 0.5774)]),
        check("knn keeps only the top neighbour per repo with neighbours=1", eval_fixtures.rows(f"SELECT repo_id, neighbour_id FROM ({knn.similarity_sql('train', 1)})"), [(1, 3), (2, 1), (3, 1)]),
        check("knn pure recommendations: actor 2 gets [3, 2], actor 4 only [1]", eval_fixtures.rows(f"SELECT actor_id, repo_id, pos FROM {knn_queries.recs()}"), [(2, 2, 2), (2, 3, 1), (4, 1, 1)]),
        check("knn pure scored: actor 2 hit at position 2, actor 4 hit at position 1", eval_fixtures.rows(f"SELECT actor_id, recall, round(ndcg, 4) FROM ({evaluate.metrics_sql(knn_queries.recs(), 'targets', 2)})"), [(2, 0.5, 0.3869), (4, 1.0, 1.0)]),
        check("knn pure recommendations pass recs_violations", evaluate.recs_violations(eval_fixtures.eval_con(), knn_queries.recs(), "train", 2), (0, 0, 0, 0)),
        check("knn fill: actor 4's empty second slot becomes repo 3, marked filled", eval_fixtures.rows(f"SELECT actor_id, repo_id, pos, filled FROM {knn_queries.filled()}"), [(2, 2, 2, False), (2, 3, 1, False), (4, 1, 1, False), (4, 3, 2, True)]),
        check("knn fill: filled share is 1 of 4 slots", eval_fixtures.rows(f"SELECT avg(filled::INT) FROM {knn_queries.filled()}"), [(0.25,)]),
        check("knn fill recommendations pass recs_violations", evaluate.recs_violations(eval_fixtures.eval_con(), knn_queries.filled(), "train", 2), (0, 0, 0, 0)),
        check("knn script writes both tables (k = 2)", knn_runner_fixtures.run(), (0, [(2, 2, 2), (2, 3, 1), (4, 1, 1)], [(2, 2, 2, False), (2, 3, 1, False), (4, 1, 1, False), (4, 3, 2, True)])),
        check("compare parses a model results file", compare.parse_model_file(model_runner_fixtures.run()[1]), {"name": "fixture", "metrics": (0.75, 0.8066, 1.0, 0.75, 2.25), "actors_with_recs": 2, "bootstrap": [("most-popular (all training)", 0.0, 0.0, 0.0, False), ("most-popular (last 7 training days)", 0.0, 0.0, 0.0, False)]}),
        check("compare parses the baseline results file", compare.parse_baseline_file(eval_runner_fixtures.run()[1]), {"rows": [("most-popular (all training)", (0.75, 0.8066, 1.0, 0.75, 2.25)), ("most-popular (last 7 training days)", (0.75, 0.8066, 1.0, 0.75, 2.25))], "ceiling": 0.75, "floor": 0.5}),
        check("same-owner breakdown of the baseline (k = 2)", eval_fixtures.rows(f"SELECT recs, round(same_owner_share_of_recs, 4), hits, round(same_owner_share_of_hits, 4), round(recall_all_hits, 4), round(recall_other_owner_hits, 4) FROM ({compare.same_owner_sql(eval_queries.recs(), 'train', 'targets', '(SELECT * FROM (VALUES (1, ' + chr(39) + 'a/x' + chr(39) + '), (2, ' + chr(39) + 'a/y' + chr(39) + '), (3, ' + chr(39) + 'b/z' + chr(39) + '), (4, ' + chr(39) + 'c/w' + chr(39) + ')) v(repo_id, repo_name))')})"), [(4, 0.5, 2, 1.0, 0.75, 0.0)]),
        check("compare script exits 0 (k = 2)", compare_runner_fixtures.run()[0], 0),
        check("compare: the model row with its bootstrap cells", "| fixture | 0.7500 | 0.8066 | 1.0000 | 0.7500 | 2.25 | 2 | +0.0000 [+0.0000, +0.0000] no | +0.0000 [+0.0000, +0.0000] no |" in compare_runner_fixtures.run()[1], True),
        check("compare: the model's same-owner row", "| fixture | 4 | 0.5000 | 2 | 1.0000 | 0.7500 | 0.0000 |" in compare_runner_fixtures.run()[1], True),
        check("same-owner rule: a repo counts under every owner it has had", eval_fixtures.rows(f"SELECT recs, round(same_owner_share_of_recs, 4), hits, round(same_owner_share_of_hits, 4), round(recall_all_hits, 4), round(recall_other_owner_hits, 4) FROM ({compare.same_owner_sql(eval_queries.recs(), 'train', 'targets', compare_runner_fixtures.TWO_OWNERS)})"), [(4, 0.5, 2, 0.0, 0.75, 0.75)]),
    ]
    failed = results.count(False)
    print(f"{len(results) - failed} PASS, {failed} FAIL")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
