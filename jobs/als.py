"""ALS on implicit feedback (milestone 2, step 4): Spark MLlib, with the settings declared before any score."""

from __future__ import annotations

import argparse
import sys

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


def main(argv=None) -> int:
    """Fit ALS on gold's training pairs and write top-k recommendations for the evaluable actors."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
