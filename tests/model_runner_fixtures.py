"""Run the model-scoring script on gold-shaped Parquet built from eval_fixtures; return its exit code and the results text."""

from __future__ import annotations

import functools
import pathlib
import subprocess
import sys
import tempfile

import eval_fixtures
import eval_queries

# One recommendation of a repo the actor has already seen (actor 2 trained on repo 1), which the script must refuse.
SEEN = "(SELECT * FROM (VALUES (2, 1, 1)) v(actor_id, repo_id, pos))"


@functools.cache
def run(recs: str = "baseline") -> tuple:
    """(exit code, results file text or "") for a k=2 run; recs is "baseline" (the all-training most-popular table) or "seen"."""
    root = pathlib.Path(tempfile.mkdtemp(prefix="model_runner_"))
    con = eval_fixtures.eval_con()
    for table, name in (("train", "interactions_train"), ("targets", "test_targets")):
        path = root / "gold" / name / "data.parquet"
        path.parent.mkdir(parents=True)
        con.execute(f"COPY {table} TO '{path}' (FORMAT PARQUET)")
    source = eval_queries.recs() if recs == "baseline" else SEEN
    recs_path = root / "recs.parquet"
    con.execute(f"COPY (SELECT actor_id, repo_id, pos FROM {source}) TO '{recs_path}' (FORMAT PARQUET)")
    out_dir = root / "models"
    script = pathlib.Path(__file__).resolve().parent.parent / "ingest" / "score_model.py"
    args = ["--recs", str(recs_path), "--name", "fixture", "--gold-root", str(root / "gold"), "--out-dir", str(out_dir), "--k", "2"]
    code = subprocess.run([sys.executable, str(script), *args], check=False, capture_output=True).returncode
    out = out_dir / "fixture.md"
    return code, out.read_text() if out.exists() else ""
