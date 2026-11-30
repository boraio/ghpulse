# Milestone 1, step 7: the most-popular baseline (pre-registration, progress)

Status as of 2026-11-30: **done and merged to `main` as `2c3d9e5`** (PR #5,
squash), 168 PASS, CI green. This page's protocol section was
written before any baseline number existed; changes after the first score are
recorded here with a reason, never silently.

## First results (2026-11-30, code version `955f824`)

424,020 training pairs over 207,490 repos; 36,516 test targets from 25,270
evaluable actors; k = 10.

| Baseline | Recall@10 | NDCG@10 | HitRate@10 | Catalogue coverage | Mean popularity rank of recommended |
|---|---|---|---|---|---|
| most-popular (all training), primary | 0.0081 | 0.0035 | 0.0093 | 0.0001 | 5.51 |
| most-popular (last 7 training days) | 0.0091 | 0.0048 | 0.0107 | 0.0001 | 52.68 |

- Reachability ceiling (mean per actor): 0.4790.
- Random floor (expected Recall@10, mean per actor): 2.309e-05, so the primary
  baseline is about 350× chance. The results file printed it as 0.0000 at four
  decimals; switching that line to scientific notation is a display change,
  not a protocol change.
- **Independent check:** the same numbers recomputed in plain Python from the
  gold files (own popularity counts, own top 10, own metrics) match to four
  decimals for both baselines. Actors with at least one hit: 236 (primary) and
  270 (recent); pooled hits 237 and 272.
- Reading: absolute values are low, as expected with a ~2% sample, a long tail
  and 56% of targets on repos unseen in training; the gap to the 0.479 ceiling
  is the room left for models. The recent variant is the stronger baseline
  (+12% Recall, +37% NDCG). Proposal for milestone 2, to confirm: a model must
  beat both.

## Closed (2026-11-30)

- The random floor is printed in scientific notation (`{floor:.3e}`): the
  expected string in the runner check changed first (`d6c6873`, guarded script,
  since the test file exceeds aider's context; red checkpoint seen: one FAIL),
  then the format by aider (`00e7d4f`), 168 PASS.
- `results/baseline_most_popular.md` regenerated at code version `00e7d4f` and
  committed (`960d0ff`): same numbers as above, floor `2.309e-05`. An earlier
  commit of the file (`9eee195`) was made before the format change and showed
  the floor as 0.0000; it is superseded on the branch and the squash merge
  carries only the final file. The metric code is unchanged since `955f824`.
- With the merge, every milestone 1 exit criterion holds.

## Open items after step 7 (all resolved 2026-11-30)

- **Milestone 2 rule:** decided; a model must beat **both** baselines, beyond
  noise (decisions 1 and 2 in `milestone_02.md`).
- The hygiene PR (branch `hygiene`) resolved the rest:
  - the duplicate `run_quality_script` in `tests/quality_fixtures.py` (ruff
    F811, identical bodies, most likely a duplicate insertion in step 4) was
    removed (`7beb65c`);
  - `tests/` is now linted in CI. Of the 17 findings: 7 fixed by ruff's safe
    fixes, 3 by an explicit `check=False` on `subprocess.run` (the helpers read
    the exit code on purpose), 1 by making `test_transform.py` executable, and
    4 (PLC3002 × 3, BLE001) ignored for `test_transform.py` only, with the
    reason in `ruff.toml`;
  - CI ran the offline suite twice ("Offline checks" and "Transform smoke
    test", the same command); it now runs once.

Data: `s3://ghpulse/gold/` from step 6 (window Sep 6 – Oct 5, cutoff
2026-09-29 00:00 UTC, 81 automation actors excluded).

## Protocol (agreed 2026-11-30)

**Who is scored:** every actor in `gold/test_targets`, the **25,270 evaluable
actors** (training history, and at least one repo first touched in the test
week).

**Primary baseline, most-popular:** training repos ranked by the number of
distinct training actors (`interactions_train`), ties broken by `repo_id`.
Each evaluable actor receives the top 10 repos **not already in that actor's
training history**.

**Pre-registered second baseline, recent most-popular:** the same, counting only
pairs last seen on or after **2026-09-22 00:00 UTC** (the last 7 training days).
Declared now so that neither variant is chosen after seeing results; the
primary stays the one `milestone_01.md` names.

**Metrics, k = 10, averaged per actor** (macro), so heavy actors count once:

- Recall@10 = hits in the top 10 / the actor's number of test repos.
- NDCG@10 with binary relevance: DCG = Σ 1/log2(pos + 1) over hits; IDCG =
  Σ 1/log2(i + 1) for i = 1 … min(number of test repos, 10).
- HitRate@10 = share of actors with at least one hit.

**Reported with every score:**

- Reachability ceiling: per actor, the share of their test repos that exist in
  training at all, averaged (pooled, about 44% of targets).
- Catalogue coverage: distinct repos recommended / training repos.
- Mean popularity rank of the recommended repos.
- A random-recommender floor, computed in expectation (not simulated).
- Caveats: 135 of 552 training hours masked as unstable; GH Archive holds about
  2% of PR activity, so targets are a sample; the test week runs at about 2.3×
  the Sep 22–28 capture rate.

**Results** are written to a file in the repo (`results/baseline_most_popular.md`),
which is what the milestone's exit criterion asks for.

## Fixture and hand-worked expectations (for the offline checks)

Training pairs (actor, repo, last seen): (1, 1, Sep 10), (1, 2, Sep 25),
(2, 1, Sep 10), (3, 1, Sep 24), (3, 3, Sep 24), (4, 2, Sep 26), (5, 4, Sep 5).
Test targets: actor 2 → repos 2 and 5 (5 never seen in training); actor 4 →
repo 1.

- Popularity, all training: repo 1 = 3 actors (rank 1), repo 2 = 2 (rank 2),
  repo 3 = 1 (rank 3), repo 4 = 1 (rank 4, tie broken by id).
- Popularity, since Sep 22: repo 2 = 2 (rank 1), repo 1 = 1 (rank 2), repo 3 =
  1 (rank 3); repo 4 drops out.
- Top 2 per actor (all-time): actor 2 has seen repo 1 → repos 2, 3; actor 4 has
  seen repo 2 → repos 1, 3.
- Actor 2: one hit (repo 2, position 1) of 2 targets → Recall 0.5; NDCG =
  1 / (1 + 1/log2 3) = 0.6131. Actor 4: hit at position 1 of 1 → Recall 1,
  NDCG 1. Means: Recall 0.75, NDCG 0.8066, HitRate 1.0.
- Reachability: actor 2 = 1/2, actor 4 = 1/1 → mean 0.75. Coverage of the
  all-time top 2: repos 1, 2, 3 of 4 → 0.75.

## Order of work (test-first, with aider; branch `baseline`)

A. `ingest/evaluate.py`: `K`, `RECENT_SINCE`, `popularity_sql`,
   `recommend_sql`; fixture `tests/eval_fixtures.py`.
B. `metrics_sql` (per-actor Recall, NDCG, hit), reachability and the random
   floor.
C. Runner: reads gold, scores both baselines, writes
   `results/baseline_most_popular.md`; live run.
