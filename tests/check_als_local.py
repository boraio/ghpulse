#!/usr/bin/env python3
"""Local-mode check of the ALS job over fixture gold; needs the spark-client snap, so CI does not run it.

Run as a script: python tests/check_als_local.py. It checks the output's shape, not its scores.
"""

from __future__ import annotations

import pathlib
import subprocess
import sys
import tempfile


def check(label: str, got, want) -> bool:
    """Print one PASS or FAIL line and return whether got equals want."""
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {label}: {got!r}" + ("" if ok else f" (expected {want!r})"))
    return ok


def main() -> int:
    repo = pathlib.Path(__file__).resolve().parent.parent
    sys.path.insert(0, str(repo / "ingest"))
    import eval_fixtures
    import evaluate

    root = pathlib.Path(tempfile.mkdtemp(prefix="als_local_"))
    con = eval_fixtures.eval_con()
    con.execute("ALTER TABLE train ADD COLUMN weight DOUBLE DEFAULT 1.0")
    for table, name in (("train", "interactions_train"), ("targets", "test_targets")):
        path = root / "gold" / name / "data.parquet"
        path.parent.mkdir(parents=True)
        con.execute(f"COPY {table} TO '{path}' (FORMAT PARQUET)")
    args = [str(repo / "jobs" / "spark_local.sh"), str(repo / "jobs" / "als.py"), "--gold-root", str(root / "gold"), "--models-root", str(root / "models"), "--k", "2"]
    run = subprocess.run(args, check=False, capture_output=True, text=True)
    if not check("ALS job exits 0", run.returncode, 0):
        print(run.stderr[-3000:])
        return 1
    recs = f"(SELECT * FROM read_parquet('{root}/models/als/recs/*.parquet'))"
    results = [
        check("exactly k = 2 recommendations for each evaluable actor", eval_fixtures.rows(f"SELECT actor_id, count(*) FROM {recs} GROUP BY actor_id"), [(2, 2), (4, 2)]),
        check("positions are 1 and 2", eval_fixtures.rows(f"SELECT DISTINCT pos FROM {recs}"), [(1,), (2,)]),
        check("recs_violations all zero", evaluate.recs_violations(eval_fixtures.eval_con(), recs, "train", 2), (0, 0, 0, 0)),
    ]
    failed = results.count(False)
    print(f"{len(results) - failed + 1} PASS, {failed} FAIL")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
