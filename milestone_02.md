# Milestone 2: the recommender (plan and pre-registration)

Status as of 2026-12-09: **steps 0–4 merged, plus the progress lines (PR #11);
step 5 (`results/models.md`) done on branch `compare`, PR open. With its merge,
every milestone 2 exit criterion holds.** Milestone 1 is complete (`2c3d9e5`); the baselines in
`results/baseline_most_popular.md` are fixed and are not re-scored except by the
same code on the same gold.

## Scope: a comprehensive proof of concept (agreed 2026-11-30)

The goal of this milestone is breadth, not accuracy: every piece of the
recommender path working end to end on the platform (Spark on Kubernetes reading
and writing Ceph, two models, one scoring path, an honest comparison table).
Higher accuracy comes later through continuous improvement. What does **not**
relax is credibility: the temporal split, both baselines, popularity bias
reported, and the test week never used to choose settings. So instead of tuning,
each model runs once with settings declared below, before any score exists.

## Decisions agreed 2026-11-30, before any model is fitted

1. **A model counts as an improvement only if it beats both baselines** on
   Recall@10: most-popular over all training (0.0081, the primary) and over the
   last 7 training days (0.0091, the stronger one). Beating them is reported,
   not required to finish the milestone; a model that does not beat them is a
   result, written down as such.
2. **"Beats" means beyond noise, not only a higher mean.** The baselines rest on
   about 250 actors with a hit, so small differences are noise. For each model
   and each baseline: a paired bootstrap over the 25,270 evaluable actors (1,000
   resamples, fixed seed) of the per-actor Recall@10 difference; the model beats
   the baseline when the 95% interval lies above 0. Means and intervals are both
   reported, whichever way they fall.
3. **Same protocol as step 7:** the same split (cutoff 2026-09-29 00:00 UTC),
   the same 25,270 evaluable actors, k = 10, repos already in the actor's
   training history excluded, per-actor averages, reachability ceiling 0.479.
   Every model's numbers sit in one table with Recall@10, NDCG@10, HitRate@10,
   catalogue coverage and mean popularity rank of the recommended repos.
4. **Fixed settings, declared now; the test week is scored once per model.** No
   tuning in this milestone. A setting changed after seeing a test score is
   reported as such, with both scores.
5. **Spark on Kubernetes for ALS** (the cluster principle in `PROJECT.md`).
   Spark work, including job submission and configuration, belongs to this
   project. Engine for item-kNN: decided by measurement (below), not by
   preference.
6. **Not a goal:** a two-tower model, or hyperparameter search (see "Later").
7. **The local GPU is not used in this milestone** (the cluster principle asks
   for the reason to be written down). Spark MLlib's ALS runs on CPU executors,
   and NVIDIA's spark-rapids-ml does not list ALS among its algorithms (checked
   2026-11-30: DBSCAN, KMeans, k-NN on dense vectors, linear and logistic
   regression, PCA, random forests, UMAP). Item-kNN here is a sparse
   co-occurrence join, not a dense-vector search, so its k-NN does not apply
   either. The data is small (424,020 training pairs), so the RAPIDS SQL
   accelerator would have no real job. Where a GPU would earn its place: a
   neural model such as a two-tower; an optional step after ALS at most, decided
   then, not now.
   Resources measured 2026-11-30: node `zeru` has 2 × RTX 3060 (12 GB, Ampere,
   no sharing), schedulable by Kubernetes. GPU 0 holds the `llama-server` model
   aider uses (about 10 GB used); GPU 1 was free (1 MiB used; Kubernetes
   reports 1 of 2 allocated), so a ghpulse GPU job would not compete with aider.
   Revisited 2026-12-04 after the ALS run: Canonical ships a GPU image
   (`ghcr.io/canonical/charmed-spark-gpu`) with NVIDIA's RAPIDS Accelerator
   (built on cuDF). It accelerates Spark SQL and DataFrame work, and for MLlib
   only the data-loading part; RDD-based internals, which is where ALS trains
   and where `recommendForUserSubset` spends its 7.8 minutes, stay on the CPU.
   Our DataFrame part is 424,020 rows. So it still has no real job here. Where
   a GPU would help: the top-k step from ALS's learned factors (one 25,270 × 32
   by 32 × 207,490 matrix product), and the optional neural model.

## Models and their settings (declared before any score)

**Item-kNN on co-occurrence.** Binary actor × repo matrix from
`interactions_train`; cosine similarity between repos; an actor's score for a
repo is the sum of its similarities to the repos in their history; top 10
excluding seen. **Neighbours kept per repo: 50.**
**Ties (agreed 2026-12-03, before any kNN score):** candidates with equal scores
are ordered by all-training popularity rank, then `repo_id`. With a median
history of one repo, ties are common; `repo_id` alone would quietly favour older
repos. Popularity only orders exact ties, so pure kNN still recommends only its
own candidates. Ties at the 50-neighbour cap are broken by `neighbour_id` (the
cap rarely binds: 44% of repos have any neighbour at all).
Engine: count the co-occurring repo pairs first. The automation rule caps
history at 50 repos per actor, so the self-join may well fit DuckDB; if the pair
count makes it a real shuffle, it runs in Spark. The measurement is recorded
either way.

**ALS, implicit feedback** (Spark MLlib `ALS(implicitPrefs=True)`). Confidence
from the summed pair weight (the step 6 `WEIGHTS`). **rank 32, regParam 0.1,
alpha 10, 15 iterations, fixed seed.** These are common starting values, not
tuned ones, and are reported as such.
MLlib ALS needs integer ids: checked in step 0, both fit (below).

## One scoring path for every model

Each model writes its recommendations as (actor_id, repo_id, pos) to
`s3://ghpulse/models/<model>/recs/`; `ingest/evaluate.py` scores any such table
with the existing `metrics_sql`, so baselines and models are measured by the
same code. The bootstrap is added there.

## Order of work (test-first, aider first)

Done before step 0 (off-milestone, 2026-11-30, merged as `1a46794`, PR #6): a
hygiene PR removed the
duplicate `run_quality_script`, brought `tests/` under ruff in CI (one scoped
ignore, with its reason) and made CI run the suite once. Details in
`milestone_01_step7.md`.

0. **Measurements:** id ranges against 2^31 − 1, co-occurrence pair count.
   Done 2026-12-01; results in "Step 0 measurements" below.
1. **Spark smoke test on the cluster:** a job submitted with `spark-client`
   reads `s3://ghpulse/gold/interactions_train` from Ceph and writes a row count
   back. Credentials from the environment, never in the repo. Done 2026-12-01;
   see "Step 1: Spark on the cluster" below.
2. **Scoring path:** `evaluate.py` scores a recommendations table from any
   model; bootstrap intervals.
3. **Item-kNN:** fitted with the declared setting, scored on test once.
4. **ALS on Spark:** fitted with the declared settings, scored on test once.
5. **Comparison:** `results/models.md` with all four rows, the intervals, the
   ceiling and the caveats.

New checks go in a new script (`tests/test_models.py`), since
`tests/test_transform.py` no longer fits aider's context. Whether CI can run
Spark checks in local mode is to be tested, not assumed.

## Exit criteria (from `PROJECT.md`, POC scope)

- ALS trained by a Spark job on the Kubernetes cluster, reading from and writing
  to Ceph.
- A table comparing most-popular (both variants), item-kNN and ALS on the same
  temporal split with the same metrics and bootstrap intervals, in the repo.
- Whether either model beats both baselines on Recall@10 (decision 2) is
  stated, with coverage and mean popularity rank beside accuracy so popularity
  bias is visible. Most-popular's coverage is 0.0001, so "without collapsing
  coverage" is a weak bar on its own. If nothing beats the baselines, that is
  reported as the result.

## Later (continuous improvement, not this milestone)

- **Tuning on a validation split inside training:** train before 2026-09-22
  00:00 UTC, validation targets first seen Sep 22–28 for actors with earlier
  history, stopping at Sep 29 00:00 so no test-week event enters tuning. Needs
  `train_sql` and `test_targets_sql` to take the cutoff and end as parameters.
  Known imperfection: the automation rule was measured on all of training, so
  Sep 22–28 behaviour helped decide who is excluded from validation. Candidate
  grids: kNN neighbours ∈ {20, 50, 100}; ALS rank ∈ {16, 32, 64}, regParam ∈
  {0.01, 0.1}, alpha ∈ {1, 10, 40}.
- A binary-weight ALS run as a sensitivity check on the interaction weights.

## Step 0 measurements (2026-12-01)

Training data only, plus the list of evaluable actor ids (no test target repos
were read). From `gold/interactions_train`, copied once into a local DuckDB file.

- Cross-check: 424,020 pairs, 327,704 actors, 207,490 repos (as in step 6).
- **Ids fit MLlib's integer range:** `actor_id` 7 … 335,246,132; `repo_id`
  130 … 1,393,948,454 (65% of 2^31 − 1). Fine for this window; GitHub repo ids
  keep growing, so a dense re-index is the durable choice later, not needed now.
- **History per actor:** median 1 repo, p99 5, max 50 (the automation cap).
- **Co-occurrence is small:** the self-join is 294,548 rows; 286,030 distinct
  repo pairs; 92,194 of the 207,490 training repos (44%) have at least one
  neighbour. Each query ran in well under a second.
- **Engine for item-kNN: DuckDB.** A 300k-row join is a scan, not a shuffle;
  running it in Spark would be using the cluster for its own sake. Spark keeps
  its real job, ALS.
- **kNN candidates per evaluable actor** (repos co-occurring with their history,
  not already seen; upper bound, ignoring the 50-neighbour cap), 25,270 actors:
  **10,552 (42%) have none**, 5,970 (24%) have 1–9, 8,748 (35%) have 10 or more;
  median 2. So item-kNN cannot fill ten slots for most actors, and what it does
  with the gap is declared below.

### Item-kNN variants (agreed 2026-12-01, before any kNN score)

Two variants are scored, both declared now.
- **Primary, pure kNN:** only its own candidates, even when fewer than 10
  (empty slots count as misses). Measures what co-occurrence alone can do.
- **Secondary, kNN with popularity fill:** empty slots filled from the
  all-training most-popular ranking, excluding seen and already-recommended
  repos; the share of filled slots is reported beside the scores.

## Step 1: Spark on the cluster (2026-12-01)

**Result:** `jobs/smoke_count.py`, submitted with `spark-client.spark-submit
--username ghpulse --namespace ghpulse --deploy-mode cluster`, read
`s3a://ghpulse/gold/interactions_train/` from Ceph and printed
`ghpulse-smoke rows=424020` (the step 6 count). The driver ran on node `zeru`,
exit code 0, application phase `Succeeded`, about 30 s from submit. The written
count was read back independently from DuckDB: `rows = 424020` at
`s3://ghpulse/models/_smoke/count/`.

**Setup (Spark configuration, in this project's scope):**

- `spark-client` 3.5.8 (snap, `3.5/stable`). The cluster's `spark` namespace is
  a Charmed Spark deployment with an integration hub related to an S3
  integrator; the hub wrote S3 settings for the existing account `boon:midi`
  (endpoint `http://10.0.20.252:80`, path-style, no SSL, event logs and uploads
  in the older `sila` bucket).
- A dedicated namespace and service account: `kubectl create namespace ghpulse`,
  then `spark-client.service-account-registry create --username ghpulse
  --namespace ghpulse`.
- **The integration hub did not configure the new account** (no
  `integrator-hub-conf-ghpulse` secret after more than 5 minutes). Why is a
  question for the cluster project. Instead the account carries its own
  settings via `service-account-registry add-config`: the same endpoint,
  path-style, SSL-off and `SimpleAWSCredentialsProvider` settings, the
  `s3env` access and secret keys passed as shell variables, and
  `spark.kubernetes.file.upload.path=s3a://ghpulse/_spark/uploads`. The keys
  live in the account's Kubernetes secret (`spark8t-sa-conf-ghpulse`), never in
  the repo or a file. Event logging is off: the history server reads `sila`.
  If the hub later configures `ghpulse` as well, which settings win is not
  known; `get-config` shows it.
- **A harmless error at shutdown:** after the job finished, Spark tried to delete
  persistent volume claims labelled with the app and was refused (`cannot
  deletecollection resource "persistentvolumeclaims"`). It is logged through
  `tryLogNonFatalError`, the job uses no PVCs, and the exit code was 0. Left
  as is; the fix (an RBAC grant or a Spark setting) is not tested.
- CI now lints and compiles `jobs/` as well (`compileall` needs no PySpark).

## Step 2: the scoring path (done 2026-12-03, branch `scoring`)

Plan agreed 2026-12-01. `metrics_sql` already starts from the targets table, so
an actor with no recommendations scores zero and stays in the average (pure kNN
leaves 42% of actors without any); a guard check pins this down, and a separate
per-actor query is not needed. The model runner is a new script,
`ingest/score_model.py`, so the baseline protocol in `evaluate.main()` stays
untouched.

New checks live in `tests/test_models.py` (standalone script, its own `check()`
and `raises()` helpers, run by its own CI step "Model checks").

Done (test-first, aider, all green unless noted):

- Guard: an actor with targets but no recommendations scores 0 / 0 / False.
- `paired_bootstrap(model, baseline, n=1000, seed=0)`: mean per-actor difference
  and a 95% percentile interval (26th and 975th smallest of 1,000 resampled
  means); resamples the paired differences; `ValueError` on unequal lengths.
  Seven checks, red seen first (2 PASS, 6 FAIL against a stub). At full scale
  (25,270 actors, 1,000 resamples, random inputs) it takes 2.6 s; the interval
  half-width (about 0.005) matches 1.96 × 0.41 / √25,270, so pure Python is
  enough.
- `summarise(con, recs, train, targets, pop_all, k)`: Recall, NDCG, HitRate,
  coverage and mean all-training popularity rank of any recommendations table,
  the same arithmetic `evaluate.main()` does for the baselines; its check
  reproduces the committed baseline fixture row 0.75 / 0.8066 / 1.0 / 0.75 /
  2.25.
- `recall_by_actor(con, recs, targets, k)`: per-actor Recall@k in `actor_id`
  order (the bootstrap's input); an actor with no recommendations stays in, as 0.
- `recs_violations(con, recs, train, k)`: four counts that must all be 0 before
  a table is scored: positions outside 1…k, repeated (actor, repo) pairs,
  repeated (actor, position) pairs (added to the agreed three, since it distorts
  NDCG the same way), and repos already in the actor's training history. A bad
  fixture table gives (1, 1, 1, 1), the baseline's gives (0, 0, 0, 0).
- `ingest/score_model.py --recs <parquet> --name <name>`: loads gold and the
  model's table (evaluable actors only, so others cannot inflate coverage),
  refuses with exit code 3 and writes nothing on any violation, scores with
  `summarise`, rebuilds both baselines with the step 7 code, runs the paired
  bootstrap against each and writes `results/models/<name>.md`. Script-run
  checks over fixture gold (`tests/model_runner_fixtures.py`): the baseline's
  own table exits 0 with the baseline row and +0.0000 against both baselines; a
  table with a seen repo exits 3 with no file.
- Each piece was red against a stub before its implementation. Suite: 17 PASS in
  `tests/test_models.py`, 168 in `tests/test_transform.py`, ruff clean over
  `ingest/ tests/ jobs/`.

**Live check on real gold (2026-12-03, code `8a2396a`):** the all-training
baseline's own recommendations (252,700 rows, 10 for each of the 25,270
evaluable actors), scored through `score_model.py`, reproduce the committed
baseline row exactly (0.0081 / 0.0035 / 0.0093 / 0.0001 / 5.51) and give
+0.0000 [+0.0000, +0.0000] against the all-training baseline. Run time 6.6 s.

**Finding: the two baselines are not distinguishable at this sample size.**
All-training minus recent, per-actor Recall@10: −0.0011, 95% interval
[−0.0023, +0.0002]. The interval includes 0, so step 7's reading that the
recent variant is "the stronger baseline" (+12% Recall) is within noise. The
pre-registered rule is unchanged (a model must beat both, beyond noise); in
practice the bar is set by whichever interval is harder to clear, and both sit
around a Recall of 0.008–0.009 with intervals about ±0.0012 wide.

Working notes: aider edits run as one shell block with `--message-file`; the
SEARCH/REPLACE leftover check is now `grep -c -E '<<<<<<< SEARCH|>>>>>>>
REPLACE|^=======$'` (the looser pattern matched `CREATE OR REPLACE` in the
runner).

## Step 3: item-kNN (built and scored 2026-12-03, audited 2026-12-04)

Built test-first in `ingest/knn.py` (DuckDB): `similarity_sql`, `knn_recs_sql`
(pure), `fill_sql` (popularity fill) and a runner; checks in
`tests/test_models.py` with fixtures `tests/knn_queries.py` and
`tests/knn_runner_fixtures.py`, each red against a stub first; 26 PASS, 168 in
the transform suite, ruff clean. Settings as declared (50 neighbours, binary
cosine, ties by popularity rank then `repo_id`, k = 10), code `4e990bb`.

**Fit (1.6 s):** 546,696 directed similarity rows over 92,194 repos; pure kNN
gives 108,263 recommendations to 14,718 of the 25,270 evaluable actors (the
other 10,552 have no candidates, as step 0 measured); the filled variant has
252,700 recommendations, **57.16% of slots filled** from most-popular.

**The single scoring of the test week** (`results/models/knn.md` and
`knn-fill.md`):

| Model | Recall@10 | NDCG@10 | HitRate@10 | Coverage | Mean popularity rank |
|---|---|---|---|---|---|
| most-popular (all training) | 0.0081 | 0.0035 | 0.0093 | 0.0001 | 5.51 |
| most-popular (last 7 days) | 0.0091 | 0.0048 | 0.0107 | 0.0001 | 52.68 |
| **knn (pure, primary)** | **0.0447** | **0.0337** | **0.0525** | **0.1421** | **65,094** |
| knn-fill (secondary) | 0.0477 | 0.0348 | 0.0558 | 0.1421 | 27,891 |

Paired bootstrap, per-actor Recall@10, model minus baseline (95% interval):

| Model | vs all training | vs last 7 days |
|---|---|---|
| knn | +0.0367 [+0.0342, +0.0395] | +0.0356 [+0.0329, +0.0383] |
| knn-fill | +0.0396 [+0.0372, +0.0424] | +0.0386 [+0.0359, +0.0413] |

**Reading (first pass):** pure kNN beats both baselines beyond noise (decision
2), at about 5.5 times the primary baseline's Recall, while 42% of actors get
no recommendation at all. It does so with the opposite popularity profile:
coverage 14% of training repos against 0.01%, and a mean popularity rank of
about 65,000 against 5.5, so it recommends the long tail, not the head.
Internal consistency: the fill adds +0.0030 Recall, close to what most-popular
alone would earn on the 10,552 actors kNN leaves empty (0.0081 × 10,552 /
25,270 ≈ 0.0034), so the filled variant's gain is the baseline's, not kNN's.

**Audit (2026-12-04, descriptive, no setting changed):**

- **No leakage found.** In `ingest/knn.py` the test targets are read for actor
  ids only (`SELECT actor_id FROM {targets}` and `SELECT DISTINCT actor_id ...`);
  no query takes a repo from them. In gold, training ends at 2026-09-28
  23:59:58 (cutoff 2026-09-29 00:00), no target pair exists in training, and
  every kNN recommendation is a training repo.
- **The gain comes from the same organisation.** Owner = the part of
  `repo_name` before the slash; own repos were already excluded in gold, so a
  match means an organisation (or another person's account) the actor already
  works in.

  | Measure | Value |
  |---|---|
  | kNN recommendations whose owner matches a repo in the actor's history | 13.6% of 108,263 |
  | kNN hits with a matching owner | **88.2% of 1,440** |
  | Reachable targets (in training) with a matching owner: the base rate | 20.8% of 15,969 |
  | kNN Recall@10, all hits (cross-check of `score_model.py`) | 0.0447 |
  | kNN Recall@10 counting only hits from other owners | **0.0059** |

**Reading (2026-12-04):** item-kNN beats both baselines beyond noise, as
pre-registered, and the claim stands. But almost all of its advantage is one
mechanism: recommending other repos of organisations the actor already works
in. On targets from other owners it does worse than plain popularity (0.0059
against 0.0081 and 0.0091). The write-up states this beside the score.

**Agreed 2026-12-04, before ALS is scored:** every model's results carry the same
breakdown (same-owner share of hits, and Recall@10 from other-owner hits only),
so ALS is read the same way.

**Later (agreed 2026-12-04: after ALS, labelled post hoc):** a "popular repos of your organisations"
heuristic as a reference point. It would be chosen after seeing kNN's result,
so it cannot be a pre-registered baseline; it would show how much of kNN is
that heuristic.

## Step 4: ALS on Spark (plan agreed, built and scored 2026-12-04)

- `jobs/als.py`, submitted to the cluster under the `ghpulse` service account.
  Train on `interactions_train` with `actor_id` as user, `repo_id` as item and
  the summed pair `weight` as the implicit rating (MLlib confidence
  1 + alpha * weight); rank 32, regParam 0.1, alpha 10, 15 iterations, seed 0.
- Recommend for the 25,270 evaluable actors only: the top 60 repos each (10 plus
  the longest possible history, 50), drop repos the actor has seen, keep the top
  10 by score then `repo_id`. Write `s3a://ghpulse/models/als/recs/`; score once
  with `score_model.py`, which refuses any integrity violation.
- Testing (agreed): CI has no Spark, so before the cluster run the job runs in
  local mode on the host over fixture gold and its output shape is checked;
  `recs_violations` gates the real output at scoring time.
- Reported with the scores: the same-owner breakdown (agreed above).

### Step 4 as built (2026-12-04)

- `jobs/als.py` with the declared settings as constants; `jobs/spark_local.sh`
  runs a job in local mode with the snap's Spark 3.5.8 and Java 17 (the
  `spark-client` wrapper itself refuses a local master: it read `local[2]` as an
  account name). Local check `tests/check_als_local.py` over fixture gold: 4
  PASS (exit 0, exactly k recommendations per evaluable actor, positions 1..k,
  no integrity violations), about 20 s. Not run in CI (no Spark there).
- Local harness on Python 3.12 needed `numpy<2` (pyspark.ml) and `setuptools`
  (Spark 3.5 imports `distutils`, removed in 3.12); both in
  `requirements-dev.txt`. The cluster image runs Python 3.10.12, so the local
  run checks logic and output shape, not Python-version behaviour.
- **The Charmed Spark image has no NumPy**, so the first cluster run failed at
  `import pyspark.ml`. Stop-gap: `jobs/build_pydeps.sh` builds
  `build/pydeps.tar.gz` (NumPy 1.26.4's Python 3.10 wheel, unpacked), shipped
  with `--archives build/pydeps.tar.gz#pydeps --conf
  spark.kubernetes.driverEnv.PYTHONPATH=./pydeps`; a probe job confirmed Python
  3.10.12, `/opt/spark/pydeps` on the path (Spark adds to the image's own
  `PYTHONPATH`) and NumPy importing. `build/` is git-ignored: the snap has its
  own private `/tmp`, so files must live under the home directory.
  **Platform dependency (cluster project):** a container registry the cluster
  can pull from, so the clean route works: an image derived from Charmed
  Spark's with NumPy, set as `spark.kubernetes.container.image` on the account.
- **Cluster run:** 2 executors × 2 cores × 4 GB, driver 2 GB (requested, not
  tuned). Ran twice (the second overwrote the first's output before any score
  was read; the scored table is the second run's). Each run: 252,700
  recommendations for 25,270 actors; fit 73.4 s and 64.3 s; fit to written
  543.2 s and 531.1 s; submit to finish 9 min 33 s and 9 min 21 s. Training is
  fast; `recommendForUserSubset` (every one of 207,490 repos scored for each
  actor) takes about 7.8 minutes and is the first thing to speed up later.

### ALS results: the single scoring (code `8c061e2`, `results/models/als.md`)

| Model | Recall@10 | NDCG@10 | HitRate@10 | Coverage | Mean popularity rank |
|---|---|---|---|---|---|
| most-popular (all training) | 0.0081 | 0.0035 | 0.0093 | 0.0001 | 5.51 |
| most-popular (last 7 days) | 0.0091 | 0.0048 | 0.0107 | 0.0001 | 52.68 |
| knn (pure) | 0.0447 | 0.0337 | 0.0525 | 0.1421 | 65,094 |
| **als** | **0.0173** | **0.0108** | **0.0203** | **0.0114** | **1,903** |

Paired bootstrap, ALS minus baseline, per-actor Recall@10: +0.0093 [+0.0076,
+0.0109] against all training and +0.0082 [+0.0065, +0.0100] against the last 7
days, so **ALS beats both baselines beyond noise** (decision 2).

Same-owner breakdown (agreed before scoring): 0.98% of ALS's 252,700
recommendations share an owner with the actor's history, but **58.1% of its 525
hits** do; Recall@10 from other-owner hits only is **0.0074** (kNN: 0.0059).

**Reading (2026-12-04, first pass):** ALS beats both baselines, at about twice
the primary's Recall, but reaches less than half of item-kNN's. Its profile sits
between the two: coverage 1.1% and a mean popularity rank near 1,900. Like kNN,
much of its gain comes from the actor's own organisations, though less of it
(58% of hits against 88%), and from other owners it does slightly better than
kNN and about as well as popularity. With a median history of one repo, a
factorisation has little to work with per actor, and the settings are untuned
starting values, so this is a lower bound for ALS on this data, not a verdict
on the method. No kNN-versus-ALS significance test was pre-registered; the
comparison between models is descriptive.

### Next (agreed 2026-12-04)

- **Progress lines in the Spark job (done 2026-12-04, branch `progress`)** (asked
  for after the 9.5-minute run gave no sign of life until the end): print a timestamped line at each phase
  (gold loaded with row counts, fit started and finished, recommending,
  written), so the driver log shows where a run is. Per-stage detail is what
  the cluster's Spark History Server is for (event logs to `s3a://sila/spark-events`,
  not yet enabled for the `ghpulse` account; see the timing note in step 4).
  As built: `progress()` in `jobs/als.py` prints `ghpulse-als HH:MM:SS UTC
  <message>` with `flush=True` at gold loaded (row counts), fit started (the
  settings), fit finished (seconds) and recommending-and-writing. Seen in a
  local run over fixture gold (four lines, then the final count line); local
  check still 4 PASS. Not rerun on the cluster: that would overwrite the scored
  `models/als/recs/`; a future cluster run uses another `--models-root`.
- Then step 5: `results/models.md`, the comparison table (all rows, intervals,
  same-owner breakdown, ceiling, caveats); then the post-hoc organisation
  heuristic; then the decision on an optional neural model on GPU 1.

## Step 5: the comparison table (built 2026-12-04, finished 2026-12-09)

`ingest/compare.py`, test-first (32 PASS in `tests/test_models.py`; fixtures
`tests/compare_runner_fixtures.py`): `parse_model_file` and
`parse_baseline_file` read the committed results files, `same_owner_sql` is the
agreed breakdown as a function, and the runner writes `results/models.md`. Scores
and intervals are read, not recomputed; the runner stops (exit 3) if the Recall
recomputed from a stored recommendations table disagrees with its results file.

Real run (code `c4831be`, 5 s, exit 0, so the guard passed for all five tables).
Everything matches what was recorded before (actors with recommendations, ALS's
breakdown, the baselines' difference −0.0011 [−0.0023, +0.0002], the filled share
0.5716, ceiling and floor), **except one figure: knn's same-owner share of hits
is 0.8812 here and was 0.8819 in the audit** (1,269 against 1,270 of 1,440
hits; every other knn figure matches). Likely cause, not yet verified: the owner
of a repo is taken with `any_value(repo_name)`, and a repo whose name changed
within the window (renamed or transferred between owners) has more than one; any_value
picks one arbitrarily, so the result can differ between runs.

**Open before committing (next session):**
1. Verify: count training repos with more than one owner, and run `compare.py`
   twice to see whether the figure moves.
2. If confirmed, make it deterministic, proposed rule: a recommended repo counts
   as same-owner if any owner it has had matches any owner of the actor's history
   repos (no arbitrary choice). A check with one repo under two owners pins it.
   Then rerun, and record the corrected knn figure beside the audit's 0.8819.

New in this table (not computed before): the baselines' same-owner shares are
near zero (0.03% and 0.06% of recommendations; 0% and 0.4% of hits), and
knn-fill's are 5.8% of recommendations and 83.3% of hits, with Recall@10 from
other-owner hits of 0.0089.

**Resolved 2026-12-09.** Verified: 160 training repos have more than one owner
(336 more than one name); 11 of kNN's hits touch one (1 as the hit, 10 through
the actor's history); and four runs of `compare.py` did not all agree (knn's
same-owner share of recommendations moved 0.1360 → 0.1359), so `any_value` was
picking owners arbitrarily. Rule now (test-first): a repo counts under **every
owner it has had**, and a recommendation is same-owner if any of its owners
matches any owner of the actor's history repos. The check uses a fixture repo
with two owners and two actors, one per owner, so the old code fails it whichever
owner it picked (0.25 against 0.5); the red output was not captured in the log.
Three runs now give byte-identical files (same md5).

Corrected same-owner figures (these replace the audit's and the first run's):

| Model | Same-owner share of recs | Hits | Same-owner share of hits | Recall@10 from other-owner hits |
|---|---|---|---|---|
| most-popular (all training) | 0.0003 | 237 | 0.0000 | 0.0081 |
| most-popular (last 7 days) | 0.0007 | 272 | 0.0037 | 0.0091 |
| knn | 0.1362 | 1,440 | **0.8826** (audit 0.8819, first run 0.8812) | 0.0059 |
| knn-fill | 0.0584 | 1,523 | 0.8345 | 0.0089 |
| als | 0.0098 | 525 | 0.5810 | 0.0074 |

None of the readings changes: kNN's gain is overwhelmingly same-organisation,
ALS's partly, and from other owners no model clearly beats popularity.

## Milestone 2 exit criteria (checked 2026-12-09)

- ALS trained by a Spark job on the Kubernetes cluster, reading from and writing
  to Ceph: **met** (step 4, PR #10).
- One table comparing most-popular (both variants), item-kNN and ALS on the same
  temporal split, same metrics and bootstrap intervals, in the repo: **met**
  with `results/models.md` (step 5).
- Whether either model beats both baselines on Recall@10, with coverage and mean
  popularity rank beside accuracy: **met**; both kNN (pure and filled) and ALS
  beat both baselines beyond noise, and the table carries coverage, mean rank
  and the same-owner breakdown.

Agreed follow-ups that are not exit criteria: the post-hoc "popular repos of
your organisations" heuristic, and the decision on an optional neural model on
GPU 1.

