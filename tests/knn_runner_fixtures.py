"""Run the item-kNN script on gold-shaped Parquet built from eval_fixtures; return its exit code and the two tables it wrote."""

from __future__ import annotations

import functools
import pathlib
import subprocess
import sys
import tempfile

import duckdb
import eval_fixtures


@functools.cache
def run() -> tuple:
    """(exit code, pure kNN rows, filled rows) for a k=2 run over the fixture; rows sorted, [] where a file is missing."""
    root = pathlib.Path(tempfile.mkdtemp(prefix="knn_runner_"))
    con = eval_fixtures.eval_con()
    for table, name in (("train", "interactions_train"), ("targets", "test_targets")):
        path = root / "gold" / name / "data.parquet"
        path.parent.mkdir(parents=True)
        con.execute(f"COPY {table} TO '{path}' (FORMAT PARQUET)")
    script = pathlib.Path(__file__).resolve().parent.parent / "ingest" / "knn.py"
    args = ["--gold-root", str(root / "gold"), "--models-root", str(root / "models"), "--k", "2"]
    code = subprocess.run([sys.executable, str(script), *args], check=False, capture_output=True).returncode
    tables = []
    for name in ("knn", "knn-fill"):
        path = root / "models" / name / "recs" / "data.parquet"
        tables.append(sorted(duckdb.connect().execute(f"SELECT * FROM read_parquet('{path}')").fetchall()) if path.exists() else [])
    return code, *tables
