"""Run ingest/evaluate.py as a script on gold-shaped Parquet built from eval_fixtures, once; return its exit code and the results text."""

from __future__ import annotations

import functools
import pathlib
import subprocess
import sys
import tempfile

import eval_fixtures


@functools.lru_cache(maxsize=None)
def run() -> tuple:
    """(exit code, results file text or "") for a k=2 run over the fixture."""
    root = pathlib.Path(tempfile.mkdtemp(prefix="eval_runner_"))
    con = eval_fixtures.eval_con()
    for table, name in (("train", "interactions_train"), ("targets", "test_targets")):
        path = root / "gold" / name / "data.parquet"
        path.parent.mkdir(parents=True)
        con.execute(f"COPY {table} TO '{path}' (FORMAT PARQUET)")
    out = root / "results.md"
    script = pathlib.Path(__file__).resolve().parent.parent / "ingest" / "evaluate.py"
    args = ["--gold-root", str(root / "gold"), "--out", str(out), "--k", "2"]
    code = subprocess.run([sys.executable, str(script), *args], capture_output=True).returncode
    return code, out.read_text() if out.exists() else ""
