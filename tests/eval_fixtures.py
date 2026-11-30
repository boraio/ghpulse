"""Tiny training pairs and test targets for the baseline checks; expected values are worked out by hand in milestone_01_step7.md."""

from __future__ import annotations

import duckdb

# (actor_id, repo_id, last_seen)
TRAIN = [
    (1, 1, "2026-09-10 12:00:00"),
    (1, 2, "2026-09-25 12:00:00"),
    (2, 1, "2026-09-10 12:00:00"),
    (3, 1, "2026-09-24 12:00:00"),
    (3, 3, "2026-09-24 12:00:00"),
    (4, 2, "2026-09-26 12:00:00"),
    (5, 4, "2026-09-05 12:00:00"),
]
# (actor_id, repo_id); repo 5 never appears in training.
TARGETS = [(2, 2), (2, 5), (4, 1)]


def eval_con():
    """A DuckDB connection holding tables train and targets."""
    con = duckdb.connect()
    con.execute("CREATE TABLE train (actor_id BIGINT, repo_id BIGINT, last_seen TIMESTAMP)")
    con.executemany("INSERT INTO train VALUES (?, ?, ?)", TRAIN)
    con.execute("CREATE TABLE targets (actor_id BIGINT, repo_id BIGINT)")
    con.executemany("INSERT INTO targets VALUES (?, ?)", TARGETS)
    return con


def rows(sql: str):
    """Sorted result rows of sql over eval_con(), or an error string, so a broken query fails a check instead of crashing."""
    try:
        return sorted(eval_con().execute(sql).fetchall())
    except Exception as exc:  # noqa: BLE001
        return f"error: {type(exc).__name__}: {exc}"[:200]
