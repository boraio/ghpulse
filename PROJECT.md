# ghpulse

A contributor-funnel analysis and recommender built on GH Archive, running on a
self-hosted production-mimicking data platform.

## The question

Most people who touch a GitHub repository never contribute to it. They push to
their own fork, star it, open one issue and leave. A small fraction become
reviewers and maintainers.

**Where do people drop out of the contribution funnel, and can we predict which
repositories a given actor is likely to engage with next?**

The funnel, as observed in GH Archive event types:

| Stage | Signal |
|---|---|
| 0 pusher only | PushEvent, nothing else |
| 1 observer | WatchEvent, ForkEvent |
| 2 reporter | IssuesEvent, IssueCommentEvent |
| 3 contributor | PullRequestEvent |
| 4 reviewer | PullRequestReviewEvent, PullRequestReviewCommentEvent |

From one hour of data (2026-09-14 12:00, 100,774 events) the funnel is brutally
top-heavy: 16,943 pusher-only actors, 106 observers, 169 reporters, 380
contributors, 95 reviewers. That shape is the thing worth modelling.

The recommender is the point of the project, not a bolt-on. Implicit feedback,
no explicit ratings, severe popularity skew — a realistic setting rather than a
MovieLens exercise.

## Why this architecture

**Medallion: bronze → silver → gold.** Bronze is immutable raw events per
partition. Silver is typed, deduplicated, bot-filtered extraction per event
type. Gold is the analysis-ready interactions matrix and funnel facts.

**DuckDB for bronze, Spark for silver onward.** 100 MB per hour does not
justify a distributed engine, and saying so is part of the point — reaching for
Spark at that scale would be the wrong engineering call. Spark earns its place
at milestone 1, where the silver transforms need shuffles (dedup across
partition boundaries, windowing per actor over a month) rather than scans.

**Revised 2026-10-23: silver is built in DuckDB, not Spark.** The measurements
removed both reasons above: duplicates occur only within single hours (5 in
14.9M rows), so dedup needs no cross-partition shuffle, and per-actor windowing
belongs to gold. Silver is a per-hour scan, filter and dedup, so it runs hour
by hour like the bronze backfill and never needs a month of bronze in one query.
Spark is introduced where a real shuffle or ALS appears (gold or milestone 2).

**Bronze is immutable per-partition.** Reprocessing after a schema change costs
one re-run of the affected partitions, not a migration. This has already paid
for itself twice.

**Object storage is Ceph RadosGW (S3-compatible)**, not a cloud bucket. The
platform is self-hosted; that constraint is deliberate and part of what the
project demonstrates.

**Use the cluster where a component has a job to do (agreed 2026-11-30).** The
platform is part of what the project demonstrates, so every stage asks first
whether a cluster component can do real work there, and uses it when it can.
Each component is justified by the job it does (a shuffle, a schedule, fan-out
to several consumers), not by being available, the same standard that rejected
"too big for DuckDB" as a reason for Spark. Where a component is not used, the
reason is written down. Plan as of 2026-11-30:

- **Ceph RadosGW:** all data and manifests (in use since milestone 0).
- **Spark on Kubernetes:** ALS in milestone 2, and any later step that needs a
  real shuffle. Spark work (jobs, submission, their configuration) belongs to
  this project (agreed 2026-11-30).
- **A Kubernetes CronJob with a service account:** scheduled hourly ingest, then
  silver, then the quality gates (milestone 3). This is also where live checks
  that need S3 credentials belong.
- **Kafka, a milestone 3 candidate (not decided):** an hourly event bus. Ingest
  publishes each new hour; the bronze writer, the live gates and dashboard
  counters consume it. GH Archive is hourly, so Kafka buys fan-out and replay,
  not lower latency.
- **Container registry (cluster project; needed):** Spark jobs that need extra
  Python packages (ALS needs NumPy, which the Charmed Spark image lacks) should
  run on an image derived from Charmed Spark's, pulled from a registry the
  cluster can reach. Until one exists, `jobs/build_pydeps.sh` ships NumPy with
  the job (`milestone_02.md`, step 4).
- **Not on the cluster today:** backfill, silver, gold and evaluation run as
  Python processes on the host (DuckDB was the right engine for each, see
  above); CI runs on GitHub-hosted runners since the repo went public.

## Where it runs

- **Bronze ingest**: `ingest/fetch.py`, DuckDB + httpfs, writes Parquet to
  `s3://ghpulse/bronze/events/dt=<date>/hour=<HH>/data.parquet`
- **Object storage**: Ceph RadosGW at `http://10.0.20.252:80`, bucket `ghpulse`
  (`sila` is an older Spark artifact bucket, not used here)
- **Credentials**: `AWS_*` env vars loaded by the `s3env` shell helper from
  `/etc/jenga.env`. Never in the repo.
- **Spark**: `spark-client` against the Kubernetes cluster (not Kyuubi — see
  non-goals), in its own namespace and service account, both named `ghpulse`,
  configured with `service-account-registry add-config` (the S3 keys live in
  the account's Kubernetes secret). Jobs live in `jobs/`. Setup and the first
  run are in `milestone_02.md`, step 1.
- **CI**: GitHub Actions on GitHub-hosted `ubuntu-latest` runners, since the repo
  became public (2026-11-12); the self-hosted ARC runners in the cluster were used before
- **Repo**: `boraio/ghpulse`

## Current state

**Milestone 0 is complete and verified.** One hour end to end: download,
transform, land on Ceph, query from DuckDB. 100,774 events, 17,948 actors,
22,661 repos, 16 event types. Nine offline checks green. CI passing.

**Milestone 1, step 0 (backfill mechanics) is complete**, last updated
2026-10-23, and merged to `main` as `201a19d` (PR #1, squash-merged).
Bronze covers 2026-09-01…28 contiguously, 672 hours.

Done and verified offline:

- `ingest/fetch.py` refactored into `gharchive_url`, `bronze_path` and a
  module-level `transform_sql`, with no behaviour change. Checked by comparing
  the Parquet output for 2026-09-01 hour 0 against a baseline copy (same schema,
  0 differing rows in both directions, 51,582 rows), after a control run proved
  the comparison passes on identical input.
- `ingest/backfill.py` pure functions: `parse_hour`, `hour_range`,
  `partition_key`, `plan`, `classify`, `count_lines`, `backoff_s`, `too_recent`.
  Each was driven by checks in `tests/test_transform.py`, written first and
  seen to fail before the implementation. The module is tidied (imports at the
  top, a module docstring, `partition_key` raising `ValueError` on a malformed
  path).
- Side-effect pieces, each test-first and then checked live: `download`
  (User-Agent required, injectable opener, `SuspiciousDownload` on a short read
  or a file under 100,000 bytes, classified as retry), `decompress` (line count
  via `count_lines`), and the manifest functions `marker_path`, `write_marker`,
  `read_marker`, `read_state`. Live: the downloaded byte count equalled the
  server's `Content-Length`; markers were written, overwritten and read back on
  RadosGW under a scratch prefix.
- `present_partitions`, the per-hour worker `ingest_one` (retries per
  `classify`, marker written after the data, no marker on ABORT) and the CLI
  (`--status`, `--dry-run`, `--retry-absent`, `--force --yes`, a spawn-based
  process pool). The suite is at 78 PASS, 0 FAIL. The interrupt-and-resume
  test passed on 2026-09-15…21 (details in the step 0 page).
- **Step 1 done:** 2026-09-01…07 and 2026-09-22…28 ingested, 168/168 hours each,
  with `rows = source_lines` on all 336 markers. Sep 1–7 turned out to contain
  upstream capture regime shifts (95 hours with no PushEvents at all), so the
  measurement week moved to Sep 22–28.
- **Step 2 measured on Sep 22–28:** 5 duplicate ids in 14.9M rows, all within
  single hours; `[bot]`-suffixed actors produce 18.0% of events and are 0.47% of
  actors; Parquet averages 14.6 MB per hour, about 10.5 GB per month. Details,
  the regime analysis and a proposed per-hour stability rule are in
  **`milestone_01_measurements.md`**.
- Pushed as draft PR #1 (`backfill-mechanics` → `main`). CI is green: ruff
  lint with the pinned version, `compileall`, and the offline checks, so the
  checks are verified on a clean runner, not only locally.

**Step 3 (silver, DuckDB) is done** and merged as `fe969ca` (2026-11-12): four silver
tables for Sep 22–28, reconciled hour by hour against bronze, 113 PASS. Step 4
(data-quality gates) is done, merged as `2237977`, and passes live over Sep 22–28,
136 PASS. **Step 5 is done** (2026-11-17): the month is fixed as Sep 6 – Oct 5
(train Sep 6–28, test week Sep 29 – Oct 5, every test hour stable), silver is
built over it and the gates report 0 violations across all 720 hours (details:
**`milestone_01_step3.md`** and **`milestone_01_step4.md`**). The recommender proceeds on GH Archive's
~2% sample (decided 2026-10-23).

**Step 6 (gold) is done** and merged as `49028d6` (2026-11-20): interactions, test targets and repo
funnel for the fixed window, 81 automation actors excluded, 25,270 evaluable
actors (see **`milestone_01_step6.md`**). **Step 7 (most-popular baseline) is done** and merged as `2c3d9e5` (PR #5,
2026-11-30): Recall@10 0.0081 / NDCG@10 0.0035 (all training) and 0.0091 / 0.0048 (last 7
training days), confirmed by an independent recount; ceiling 0.479, random floor
2.3e-05 (see **`milestone_01_step7.md`**). The results are committed in
`results/baseline_most_popular.md`; **milestone 1 is complete.** Milestone 2 (the recommender): steps 0–5 done as of
2026-12-09 (measurements, Spark on the cluster, the scoring path, item-kNN, ALS on
Spark, the comparison table `results/models.md`); every exit criterion holds with
the step 5 merge; its plan
and pre-registration are in **`milestone_02.md`**. Window decision and
capture-break record: **`milestone_01_measurements.md`**.

## Milestones

### Milestone 0 — bronze, one hour ✅

One hour of GH Archive as Parquet on Ceph, partitioned by date and hour,
queryable from DuckDB, with offline tests in CI.

### Milestone 1 — a month of data, and a silver layer ✅

See **`milestone_01.md`** for scope, the four open decisions, order of work and
exit criteria. In short: a resumable backfill with a manifest, a week ingested
and measured before committing to a month, silver tables for the four
funnel-relevant event types, and a `most-popular` baseline evaluated on a
temporal split. Progress on step 0 is in `milestone_01_step0.md`.

### Milestone 2 — the recommender

- Item–item kNN on co-occurrence
- Spark ALS on implicit feedback
- Optionally a two-tower model if the earlier stages justify it

Plan and pre-registration: **`milestone_02.md`** (agreed 2026-11-30),
scoped as a comprehensive proof of concept: every piece working end to end on
the platform, each model run once with settings declared before any score, no
tuning; accuracy comes later. A model counts as an improvement only if it beats
**both** most-popular baselines on Recall@10, with a paired bootstrap interval
above zero; whether it does is reported either way.

**Exit criteria**: a table comparing most-popular, kNN and ALS on the same
temporal split with the same metrics. A model that beats the baseline on
Recall@10 *without* collapsing catalogue coverage. If it doesn't beat the
baseline, that result is reported honestly rather than buried.

### Milestone 3 — serving and the write-up

- Model artifact and recommendations landed somewhere queryable
- A README a reviewer can read in five minutes and come away knowing the
  question, the pipeline, the evaluation protocol and the result
- Optionally a small dashboard over the funnel

## Evaluation discipline

These are decided up front because they are what a reviewer will question
first, and because deciding them after seeing results is how people fool
themselves.

- **Temporal split, never random.** Train on earlier weeks, evaluate on the
  last. A random split lets the model see the future and inflates every metric.
- **A stated baseline, committed before any model is fitted.** `most-popular`
  on the same split. Nothing counts as an improvement until it beats this.
- **Popularity bias measured, not assumed away.** Report catalogue coverage and
  the mean popularity rank of recommended items alongside accuracy. A model
  that recommends only the top 100 repos can score well and be useless.
- **Bots excluded before training.** They interact with enormous numbers of
  repositories and will dominate any co-occurrence signal.

## Hard-won facts

Each of these cost real time. Do not relitigate them without evidence.

- **`payload` is cast to JSON text, not left as a struct.** `read_json_auto`
  merges every event type's payload into one ~200-field struct, nearly all NULL
  per row, and DuckDB then crashes with `INTERNAL Error: Unsupported type for
  NumericValueUnionToValue` when querying it.
- **`union_by_name=true` is required.** Payload shapes differ per event type and
  drift as GitHub adds fields. Without it a file whose first rows lack a column
  fails on a later row that has it.
- **Never add `maximum_depth`.** It stops `actor` and `repo` being parsed as
  structs, so `actor.login` returns a quoted JSON value (`'"dave[bot]"'`) and
  every string comparison silently stops matching. This regression passed 7 of
  8 tests when it was introduced.
- **DuckDB reads `.gz` natively.** Verified: `gzip.open` and
  `read_json_auto('…json.gz')` both count 100,774 for 2026-09-14 hour 12. The
  decompress-to-disk step in `fetch.py` is a debugging convenience costing ~10x
  disk, not a correctness requirement. There is no multi-member gzip hazard —
  that claim was fabricated by a local model and tested false.
- **GH Archive URLs zero-pad the month but not the hour** —
  `2026-09-01-5.json.gz`, not `-05`. Getting it wrong yields a 404 that looks
  like missing data. Our own bronze paths do zero-pad the hour (`hour=05`).
- **GH Archive 403s `urllib` without a `User-Agent` header**, while returning
  200 to curl for the same URL.
- **GH Archive hourly files end without a trailing newline** (seen on
  2026-09-01 hour 0; one file, so a single reading). `wc -l` therefore reports
  one fewer than the record count: 51,581 against 51,582. `count_lines` counts
  the unterminated last line and matched DuckDB's 51,582 rows, which is why
  markers record `source_lines` from `count_lines`, never from `wc -l`.
- **Grouped multi-`count(DISTINCT)` over remote Parquet crashes DuckDB.**
  Worked around by materialising bronze into a local table — which is part of
  why a month needs Spark.
- **Bronze reads from the S3 path need `hive_partitioning=false`.** Without it,
  comparing a partition against an identical copy of itself failed (the schemas
  differed); with it, the control passed. The cause is believed to be DuckDB
  auto-detecting the `dt=` and `hour=` path segments as partition columns that
  clash with the `dt` and `hour` columns stored in the file. The fix is
  verified; the mechanism is not.
- **Comparing naive and timezone-aware datetimes raises `TypeError`**, while
  `==` between them silently returns `False`. Verified. `parse_hour` therefore
  returns tz-aware UTC and `too_recent` needs an aware `now`.
- **`plan()` is explicit per-key branches, with no catch-all `else`.** Its first
  version used one boolean expression with an `or`/`and` precedence slip, so a
  FAILED hour whose data existed was never retried. A later model rewrite added
  an `else` that appended every key and made the function return everything.
  Both are now covered by checks.
- **`tests/test_transform.py` is a standalone script**, run as
  `python tests/test_transform.py`, not pytest. It uses a `check(label, got,
  want)` helper and four deliberately ragged synthetic events. Add checks
  inside `main()`; never restructure it. For "raises" checks use the
  `raises(exc_type, fn)` helper inside `main()`, so a failure prints a FAIL line.
- **CI validates the code, not the data.** Nothing in `tests/` touches the
  network or object storage. Anything needing S3 credentials belongs in a
  scheduled job with a service account, not a PR check.
- **DuckDB's init file must not hard-fail.** `~/.duckdbrc` loads `httpfs` only;
  the S3 secret lives in `~/.duckdb-s3.sql` and is read on demand, so plain
  `duckdb` works with no credentials loaded.

## Conventions

- Virtualenv is `.ghpulsevenv`. Activate it before running anything — including
  before launching any assistant that will invoke `pytest` or `ruff`, or it
  resolves the system binaries and reports misleading failures. This includes
  the pane used for acceptance checks: without the venv, `python` is missing
  and the FAIL/PASS counts both print 0 (a PASS count of 0 is the tell).
- Dependencies in `requirements.txt`; dev tools in `requirements-dev.txt`
  (which pulls in `requirements.txt` and pins `ruff==0.17.1`; CI installs it).
- Lint: CI runs `ruff check ingest/ tests/` (`tests/` since 2026-11-30).
  `ruff.toml` sets `target-version = "py312"` and one per-file ignore (PLC3002
  and BLE001 in `tests/test_transform.py`, with the reason in the file);
  otherwise the rule set is the pinned ruff version's default (407 rules at
  0.17.1). Changing the pin is the only thing that changes the rules; review
  the lint output when bumping it.
  The `# noqa: SIM114` lines in `plan()` are deliberate: the merge ruff
  suggests is the `A or B and C` shape that once hid a bug there.
- Comments explain **why**, not what the next line does. Never state a claim
  about a tool's behaviour that hasn't been verified.
- Secrets live in `/etc/jenga.env`, loaded via shell helpers. `.gitignore`
  excludes `.env`, `*.pem`, `*.key`, `credentials`, `.ghpulsevenv/`.

### Working with aider and the local model

Code is written by aider with the local model; these rules come from what went
wrong in milestone 1 step 0.

- **aider first, always.** Every change to code, config or docs is attempted
  through aider first. An assert-guarded script or `sed` is the fallback only
  after aider has failed to apply an edit, and is said so in the commit.
- **One change per prompt, one anchor per edit.** An edit that touches two
  places (an import at the top and code far below) is split into two prompts.
  Multi-part prompts overran the 4096-token output cap and produced bad commits.
- **Insertions and single-line replacements are reliable; deletions and
  block replacements are not.** The model once deleted the wrong branch, and
  once wiped nine existing checks while "adding" below them. When it has to
  reproduce an anchor line, give that line verbatim in the prompt: a prompt
  that gave only a label made it guess the rest and fail to match. With the
  exact text supplied, a five-line deletion did work.
- **Every prompt gets a mechanical acceptance check in a second pane.** Record
  a base hash first. Then run `git diff <base> HEAD | grep '^-[^-]'` (it must
  print only the intended removals), the FAIL and PASS counts (PASS may only
  grow), and `git diff <base> HEAD --stat`. A green suite on its own is not
  evidence: the model once passed it by deleting the tests.
- **The removed-lines guard is blind to Markdown.** A removed bullet appears in
  the diff as `-- …` and a removed empty line as `-`, and `'^-[^-]'` filters out
  both. For docs use `grep '^-' | grep -v '^--- '`, and when line wrapping
  differs compare word streams (`tr -s '[:space:]' '\n'`) rather than lines.
- **Test first, against a stub that returns wrong values** (not one that
  raises), so the checks fail cleanly for the right reason.
- **Read every implementation, even when green.** `write_marker` once passed
  every check while doing nothing for `s3://` paths (the model nested the whole
  body under a local-path `if`). Local tests could not reach that case, so a
  fake connection that records its SQL now covers it.
- **Indentation changes are block edits in disguise.** Asked to dedent a block,
  the model deleted the `if` line instead. Phrase such changes as a
  single-line replacement that spells out every resulting line.
- **Quote every existing line of a block being replaced.** Identifying a block
  by its first and last words made the model reconstruct the middle from
  memory and fail to match.
- **Decline aider's offers to fix lint or test failures.** The auto-fix once
  added an import in the wrong place, rewrote a stub with the wrong
  signature, and implemented a function ahead of its red test; undoing it took
  two reverts.
- **Do not run `/test` while a check is red.** It feeds the failure to the
  model, which patches the failing line, and it twice fixed the wrong thing.
  Run the suite in the other pane.
- `/diff` goes through `less` and hides its output; use
  `git --no-pager diff`.
- **Merge with `gh pr merge <n> --squash --subject "<title> (#n)" --body-file
  <file>`**, which sets the squash message exactly. Wait (`sleep 5`) before
  `gh pr checks`: right after `gh pr create` the run is not registered yet and
  it reports "no checks". Delete a branch only after
  `git pull` on `main` shows the merge: deleting the head branch of an open PR
  closes it unmerged (happened with PR #3; restored and reopened).
- aider commits every edit, so the branch fills with small commits. Merge with
  GitHub's "Squash and merge" (enabled on the repo), so `main` gets one commit
  and the pushed branch is never rewritten.
- Observed limits: context of 16384 tokens per slot and a 4096-token output
  cap.
  With `tests/test_transform.py` this long, opening it beside another file plus
  the repo map overran the context. Open only the file a prompt edits, and
  start aider with `--map-tokens 0` for pure insertions.
- **The model can write aider's own system prompt into a file** (2026-11-12, step
  4). Asked to insert a 15-line helper into the 443-line test file, it inserted
  ~55 lines of aider's instructions ("Only create *SEARCH/REPLACE* blocks…")
  plus the helper, then a retry commit added the helper again. Lint caught it;
  the file was restored from the last good commit with `git checkout <good> --
  <file>` and a new commit, no history rewrite. New test helpers now go in small
  separate modules (e.g. `tests/quality_fixtures.py`) so the test file only
  receives one-line checks. After any large insertion, grep the file for
  `SEARCH/REPLACE`.
- **An anchor that is not unique lands at its first match.** In step 4 an
  insertion anchored on "the last two lines of table_violations" (an `append`
  line, then `return out`) was applied after the first `return out` in the file,
  because a blank line sat between those two lines in the real file. The
  storage gate and then `main` and its `__main__` guard landed above
  `table_violations`. Imports still saw every function, so the suite stayed
  green, while `python ingest/quality.py` failed with a `NameError`. Rules: check
  an anchor with `grep -n -A2` before using it; for "append at the end of the
  file", quote the file's actual last lines; and keep an offline check that runs
  each CLI module as a script, not only as an import.
- **An insertion anchored on an indented line comes out indented.** In step 6 a
  new top-level function anchored on the last lines of another function was
  nested inside it, so the module had no such function (a guarded script
  dedented it, `091cb19`). Prompts that add top-level code say "at column 0,
  with no indentation", and new fixtures go in new files, which need no anchor.
- **Take the red checkpoint before sending the implementation prompt.** A
  checkpoint taken after it shows green or mixed counts and proves nothing about
  the checks failing first.
- **aider's config is tracked and attribution is off** (2026-11-10).
  `.aider.conf.yml` and `.aider.model.settings.yml` were hidden by the `.aider*`
  ignore rule, so a fresh clone would have lost the 0.0 temperature; `.gitignore`
  now excepts both, and the chat history stays ignored. aider refuses to edit
  ignored files, which is why the config change itself was made with a shell
  append. `attribute-co-authored-by`, `attribute-author` and
  `attribute-committer` are all `false`: turning off only the first would make
  aider fall back to adding `(aider)` to the author and committer names.
  The 230 `Co-authored-by: aider` trailers already in history were removed on
  2026-11-10 with `git filter-repo` (messages only, and only where the trailer
  appeared), after a full backup bundle at
  `~/ghpulse-before-rewrite-2026-11-10.bundle`. Verified before pushing: 0
  trailers, identical tree hashes and commit counts on `main` and `silver`.
  Both were force-pushed (`main` now `d895bdd`, `silver` `a4aea2d`) and the
  merged `backfill-mechanics` branch was deleted locally and on GitHub. PR #1's
  page on GitHub still shows the original commits, which only GitHub support can
  purge. Squash merges should use "Pull request title and description" as the
  default message so branch commit messages are not pasted into `main`.
- **Temperature is set explicitly to `0.0`** in `.aider.model.settings.yml`
  (`extra_params: temperature: 0.0`; it was 0.1). Verified that the file's value
  reaches the server: the llama.cpp server's own default is 0.8 (from `/props`),
  yet after aider requests `/slots` showed the slot at the value set in the
  file (0.1, then 0.0 after the change). Keep the value explicit and do not
  delete the file: a request carrying no temperature would get the server's
  0.8. Whether 0.1 versus 0.0 changes the edit success rate was not measured;
  0.0 was chosen so that a failed prompt fails the same way each time, which
  suits diagnosing failures over re-sending them. aider's own default when the
  file is absent was not checked.
- **Each aider edit is one shell block with `--message-file`** (2026-11-30). A
  quoted heredoc writes the prompt to `/tmp/p_<name>.txt`, then `GIT_PAGER=cat
  aider --map-tokens 0 --message-file <file> <target>` runs it once and exits.
  The heredoc keeps the prompt exact; prompts given as nested quote blocks in
  chat had made it unclear what to paste where.
- **In `--message-file` mode aider answers its own questions with the
  default.** It adds any repo file named in the prompt *or in the model's
  reply*, so removing a CI step whose `run:` line names
  `tests/test_transform.py` pulled that file in and overran the 16k context
  three times (2026-11-30). Keep file names out of prompts; when a correct reply
  must quote such a line, aider cannot make the edit while that file exceeds the
  context, and a guarded script is the fallback (`75ad1f9`). Whether this mode
  also accepts the lint and test auto-fix offers by default is not verified:
  read the output after each run.
- **Re-running a prompt whose edit already landed** fails with "The REPLACE
  lines are already in …" and changes nothing. Check `git log` before
  re-running a prompt.

## Non-goals

- **Real-time.** Batch-first, deliberately. Streaming would be a different
  project. An hourly feed through Kafka (see "Use the cluster where a
  component has a job to do") is not real-time and is a milestone 3 candidate.
- **Kyuubi.** Abandoned after an unresolved `/opt/pebble/pebble` engine-launcher
  bug in the charm. `spark-client` works and is what we use.
- **Beating state of the art.** The goal is a defensible pipeline with an honest
  evaluation, not a leaderboard position.
- **Deep learning for its own sake.** A two-tower model only if the simpler
  stages justify the step up.
