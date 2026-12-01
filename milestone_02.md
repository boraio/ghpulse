# Milestone 2: the recommender (plan and pre-registration)

Status as of 2026-12-01: **steps 0 (measurements) and 1 (Spark smoke test) done; no model built.** Milestone 1 is complete (`2c3d9e5`); the baselines in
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

## Models and their settings (declared before any score)

**Item-kNN on co-occurrence.** Binary actor × repo matrix from
`interactions_train`; cosine similarity between repos; an actor's score for a
repo is the sum of its similarities to the repos in their history; top 10
excluding seen. **Neighbours kept per repo: 50.**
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

