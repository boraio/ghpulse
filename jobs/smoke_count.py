"""Smoke test: a Spark job on Kubernetes reads gold from Ceph and writes a row count back."""
import sys

from pyspark.sql import SparkSession

SRC = "s3a://ghpulse/gold/interactions_train/data.parquet"
DST = "s3a://ghpulse/models/_smoke/count"


def main() -> int:
    spark = SparkSession.builder.appName("ghpulse-smoke").getOrCreate()
    n = spark.read.parquet(SRC).count()
    spark.createDataFrame([(n,)], "rows long").coalesce(1).write.mode("overwrite").json(DST)
    print(f"ghpulse-smoke rows={n}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
