"""Run the comparison script over fixture gold and fixture results files; return its exit code and the table it wrote."""

from __future__ import annotations

import functools
import pathlib
import subprocess
import sys
import tempfile

import eval_fixtures
import eval_queries
import eval_runner_fixtures
import model_runner_fixtures

# Owners for the fixture's training repos: 1 and 2 belong to "a", 3 to "b", 4 to "c".
NAMES = {1: "a/x", 2: "a/y", 3: "b/z", 4: "c/w"}


@functools.cache
def run() -> tuple:
    """(exit code, comparison text or "") for a k=2 run with one model, "fixture", whose table is the all-training baseline's."""
    root = pathlib.Path(tempfile.mkdtemp(prefix="compare_runner_"))
    con = eval_fixtures.eval_con()
    con.execute("ALTER TABLE train ADD COLUMN repo_name VARCHAR")
    for repo_id, name in NAMES.items():
        con.execute("UPDATE train SET repo_name = ? WHERE repo_id = ?", [name, repo_id])
    for table, name in (("train", "interactions_train"), ("targets", "test_targets")):
        path = root / "gold" / name / "data.parquet"
        path.parent.mkdir(parents=True)
        con.execute(f"COPY {table} TO '{path}' (FORMAT PARQUET)")
    recs = root / "recs.parquet"
    con.execute(f"COPY (SELECT actor_id, repo_id, pos FROM {eval_queries.recs()}) TO '{recs}' (FORMAT PARQUET)")
    (root / "results" / "models").mkdir(parents=True)
    (root / "results" / "baseline_most_popular.md").write_text(eval_runner_fixtures.run()[1])
    (root / "results" / "models" / "fixture.md").write_text(model_runner_fixtures.run()[1])
    out = root / "results" / "models.md"
    script = pathlib.Path(__file__).resolve().parent.parent / "ingest" / "compare.py"
    args = ["--results-dir", str(root / "results"), "--gold-root", str(root / "gold"), "--model", f"fixture={recs}", "--out", str(out), "--k", "2"]
    code = subprocess.run([sys.executable, str(script), *args], check=False, capture_output=True).returncode
    return code, out.read_text() if out.exists() else ""


# For the same-owner rule: repo 3 has two owners (b, then a); actor 2's history is owned by a, actor 4's by b.
TWO_OWNERS = "(SELECT * FROM (VALUES (1, 'a/x'), (2, 'b/y'), (3, 'b/z'), (3, 'a/z'), (4, 'c/w')) v(repo_id, repo_name))"
