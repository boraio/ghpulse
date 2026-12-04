"""ALS on implicit feedback (milestone 2, step 4): Spark MLlib, with the settings declared before any score."""

from __future__ import annotations

import argparse
import sys
import time

import pyspark.sql.functions as sf
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, Window

# Declared before any score (milestone_02.md, step 4): common starting values, not tuned.
RANK = 32
REG_PARAM = 0.1
ALPHA = 10.0
MAX_ITER = 15
SEED = 0
K = 10


def progress(msg: str) -> None:
    """One timestamped line in the driver log, flushed at once, so a long run shows which phase it is in."""
    print(f"ghpulse-als {time.strftime('%H:%M:%S', time.gmtime())} UTC {msg}", flush=True)


def main(argv=None) -> int:
    """Fit ALS on gold's training pairs and write top-k recommendations for the evaluable actors."""
    p = argparse.ArgumentParser(description=main.__doc__)
    p.add_argument("--gold-root", default="s3a://ghpulse/gold")
    p.add_argument("--models-root", default="s3a://ghpulse/models")
    p.add_argument("--k", type=int, default=K)
    args = p.parse_args(argv)
    k = args.k
    spark = SparkSession.builder.appName("ghpulse-als").getOrCreate()
    train = spark.read.parquet(f"{args.gold_root}/interactions_train/data.parquet").select("actor_id", "repo_id", "weight")
    actors = spark.read.parquet(f"{args.gold_root}/test_targets/data.parquet").select("actor_id").distinct()
    progress(f"gold loaded: {train.count():,} training pairs, {actors.count():,} evaluable actors")
    als = ALS(userCol="actor_id", itemCol="repo_id", ratingCol="weight", implicitPrefs=True, rank=RANK, regParam=REG_PARAM, alpha=ALPHA, maxIter=MAX_ITER, seed=SEED)
    progress(f"fit started: rank {RANK}, regParam {REG_PARAM}, alpha {ALPHA}, {MAX_ITER} iterations")
    t0 = time.monotonic()
    model = als.fit(train)
    t_fit = time.monotonic() - t0
    progress(f"fit finished in {t_fit:.1f} s")
    # Enough candidates that k remain after dropping each actor's seen repos.
    longest = train.groupBy("actor_id").count().agg(sf.max("count")).first()[0]
    recs = model.recommendForUserSubset(actors, k + longest)
    scored = recs.select("actor_id", sf.explode("recommendations").alias("r")).select("actor_id", sf.col("r.repo_id").alias("repo_id"), sf.col("r.rating").alias("score"))
    unseen = scored.join(train.select("actor_id", "repo_id"), ["actor_id", "repo_id"], "left_anti")
    ranked = unseen.withColumn("pos", sf.row_number().over(Window.partitionBy("actor_id").orderBy(sf.desc("score"), "repo_id")))
    out = ranked.where(sf.col("pos") <= k).select("actor_id", "repo_id", "pos")
    path = f"{args.models_root}/als/recs"
    progress(f"recommending {k} per actor from the top {k + longest} and writing to {path}")
    out.write.mode("overwrite").parquet(path)
    written = spark.read.parquet(path)
    print(f"ghpulse-als wrote {written.count()} recommendations for {written.select('actor_id').distinct().count()} actors to {path}; fit {t_fit:.1f} s, fit to written {time.monotonic() - t0:.1f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
