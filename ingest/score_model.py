"""Score one model's recommendations on gold with the step 7 protocol, against both most-popular baselines."""

from __future__ import annotations

import argparse
import os
import sys

import backfill
import duckdb
import evaluate
import fetch


def main(argv=None) -> int:
    """Score a recommendations table (actor_id, repo_id, pos) and write results/models/<name>.md."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
