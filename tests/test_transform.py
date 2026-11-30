#!/usr/bin/env python3
"""
test_transform.py — prove the JSON→Parquet transform without touching the
network or object storage.

This is the check that matters in CI: GH Archive's payload schema differs
per event type and drifts as GitHub adds fields, so the transform has to
survive rows that do not share a shape. Synthetic events are enough to
catch a regression in that handling, and they run in under a second.

    python tests/test_transform.py
"""
import json
import sys
import tempfile
from pathlib import Path

import duckdb

# One row per event type we care about, deliberately ragged: PushEvent has
# no `action`, WatchEvent has no `pull_request`, and the last row carries a
# field none of the others do. Without union_by_name this fails.
EVENTS = [
    {
        "id": "1", "type": "PushEvent",
        "actor": {"login": "alice"}, "repo": {"name": "a/b"},
        "payload": {"size": 3},
        "public": True, "created_at": "2026-09-14T12:00:01Z",
    },
    {
        "id": "2", "type": "PullRequestEvent",
        "actor": {"login": "bob"}, "repo": {"name": "a/b"},
        "payload": {"action": "opened",
                    "pull_request": {"additions": 10, "deletions": 2}},
        "public": True, "created_at": "2026-09-14T12:00:02Z",
    },
    {
        "id": "3", "type": "WatchEvent",
        "actor": {"login": "carol"}, "repo": {"name": "c/d"},
        "payload": {"action": "started"},
        "public": True, "created_at": "2026-09-14T12:00:03Z",
    },
    {
        "id": "4", "type": "IssuesEvent",
        "actor": {"login": "dave[bot]"}, "repo": {"name": "c/d"},
        "payload": {"action": "opened",
                    "issue": {"number": 7, "title": "a new field appeared"}},
        "public": True, "created_at": "2026-09-14T12:00:04Z",
    },
]

TRANSFORM = """
    COPY (
        SELECT
            id, type, actor, repo,
            CAST(payload AS JSON) AS payload,
            public,
            CAST(created_at AS TIMESTAMP) AS created_at,
            '{date}' AS dt,
            {hour} AS hour
        FROM read_json_auto('{src}', union_by_name=true, ignore_errors=true)
    ) TO '{dst}' (FORMAT PARQUET, COMPRESSION ZSTD)
"""


def check(label: str, got, want) -> bool:
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {label}: {got!r}" +
          ("" if ok else f" (expected {want!r})"))
    return ok


SILVER_EVENTS = [
    # (id, type, actor_id, actor_login, repo_id, repo_name, payload); "2" is duplicated on purpose.
    ("1", "PullRequestEvent", 10, "alice", 500, "org/proj", {"action": "opened", "number": 7, "pull_request": {"id": 9001, "number": 7, "head": {"repo": {"id": 600}}, "base": {"repo": {"id": 500}}}}),
    ("2", "PullRequestEvent", 11, "bob", 500, "org/proj", {"action": "merged", "number": 7, "pull_request": {"id": 9001, "number": 7, "head": {"repo": {"id": 500}}, "base": {"repo": {"id": 500}}}}),
    ("2", "PullRequestEvent", 11, "bob", 500, "org/proj", {"action": "merged", "number": 7, "pull_request": {"id": 9001, "number": 7, "head": {"repo": {"id": 500}}, "base": {"repo": {"id": 500}}}}),
    ("3", "PullRequestEvent", 12, "carol", 500, "org/proj", {"action": "opened", "number": 8, "pull_request": {"id": 9002, "number": 8, "head": {"repo": None}, "base": {"repo": {"id": 500}}}}),
    ("4", "PullRequestEvent", 13, "dependabot[bot]", 500, "org/proj", {"action": "opened", "number": 9, "pull_request": {"id": 9003, "number": 9, "head": {"repo": {"id": 500}}, "base": {"repo": {"id": 500}}}}),
    ("5", "IssuesEvent", 10, "alice", 500, "org/proj", {"action": "opened", "issue": {"id": 7001, "number": 9, "title": "Crash on start", "user": {"login": "alice"}}}),
    ("6", "WatchEvent", 14, "dave", 500, "org/proj", {"action": "started"}),
    ("7", "PullRequestReviewEvent", 11, "bob", 500, "org/proj", {"action": "created", "pull_request": {"id": 9001, "number": 7}, "review": {"id": 8001, "state": "approved"}}),
    ("8", "WatchEvent", 15, "eve[bot]", 501, "org/other", {"action": "started"}),
]

def silver_rows(table: str, events=SILVER_EVENTS) -> list[dict]:
    """Run silver.silver_sql(table) over synthetic bronze rows; return the rows as dicts sorted by id."""
    import silver
    con = duckdb.connect()
    # Only the bronze columns silver reads; the real actor and repo structs carry more fields.
    con.execute("CREATE TABLE bronze (id VARCHAR, type VARCHAR, actor STRUCT(id BIGINT, login VARCHAR), "
                "repo STRUCT(id BIGINT, name VARCHAR), payload JSON, created_at TIMESTAMP, dt VARCHAR, hour INTEGER)")
    for i, (eid, etype, aid, login, rid, rname, payload) in enumerate(events):
        con.execute("INSERT INTO bronze VALUES (?, ?, struct_pack(id := CAST(? AS BIGINT), login := CAST(? AS VARCHAR)), "
                    "struct_pack(id := CAST(? AS BIGINT), name := CAST(? AS VARCHAR)), CAST(? AS JSON), "
                    "CAST(? AS TIMESTAMP), '2026-09-23', 12)",
                    [eid, etype, aid, login, rid, rname, json.dumps(payload), f"2026-09-23 12:00:{i:02d}"])
    cur = con.execute(silver.silver_sql(table))
    cols = [d[0] for d in cur.description]
    return sorted((dict(zip(cols, row)) for row in cur.fetchall()), key=lambda r: str(r.get("id")))


import functools

SILVER_HOUR = ("2026-09-23", 12)
SILVER_PUSHES = [
    ("p1", "PushEvent", 20, "frank", 502, "frank/site", {"push_id": 1}),
    ("p2", "PushEvent", 20, "frank", 502, "frank/site", {"push_id": 2}),
]


def json_record(path) -> dict | None:
    """First record of a JSON file as a dict, or None when the file is missing."""
    import pathlib
    if not pathlib.Path(path).exists():
        return None
    cur = duckdb.connect().execute(f"SELECT * FROM read_json('{path}')")
    return dict(zip([d[0] for d in cur.description], cur.fetchone()))


def parquet_count(path) -> int | None:
    """Row count of a Parquet file, or None when the file is missing."""
    import pathlib
    if not pathlib.Path(path).exists():
        return None
    return duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]


@functools.lru_cache(maxsize=None)
def silver_one_result():
    """Write a synthetic bronze hour to a temp dir, run silver.silver_one on it once, return (record, root)."""
    import pathlib
    import backfill
    import silver
    root = pathlib.Path(tempfile.mkdtemp(prefix="silver_one_"))
    src = backfill.bronze_file(str(root / "bronze"), *SILVER_HOUR)
    pathlib.Path(src).parent.mkdir(parents=True)
    con = duckdb.connect()
    con.execute("CREATE TABLE b (id VARCHAR, type VARCHAR, actor STRUCT(id BIGINT, login VARCHAR), "
                "repo STRUCT(id BIGINT, name VARCHAR), payload JSON, created_at TIMESTAMP, dt VARCHAR, hour INTEGER)")
    for i, (eid, etype, aid, login, rid, rname, payload) in enumerate(SILVER_EVENTS + SILVER_PUSHES):
        con.execute("INSERT INTO b VALUES (?, ?, struct_pack(id := CAST(? AS BIGINT), login := CAST(? AS VARCHAR)), "
                    "struct_pack(id := CAST(? AS BIGINT), name := CAST(? AS VARCHAR)), CAST(? AS JSON), "
                    "CAST(? AS TIMESTAMP), ?, ?)",
                    [eid, etype, aid, login, rid, rname, json.dumps(payload), f"2026-09-23 12:00:{i:02d}", *SILVER_HOUR])
    con.execute(f"COPY b TO '{src}' (FORMAT PARQUET)")
    rec = silver.silver_one(duckdb.connect(), SILVER_HOUR, bronze_root=str(root / "bronze"),
                            silver_root=str(root / "silver"), manifest_root=str(root / "manifest"), code_version="test")
    return rec, root


TODO_KEYS = [("2026-09-23", h) for h in range(4)]
# Bronze: hours 0 and 1 ingested, hour 2 absent upstream, hour 3 never attempted.
TODO_BRONZE = {TODO_KEYS[0]: "ingested", TODO_KEYS[1]: "ingested", TODO_KEYS[2]: "absent"}

def main() -> int:
    tmp = Path(tempfile.mkdtemp())
    src, dst = tmp / "events.json", tmp / "out.parquet"
    src.write_text("\n".join(json.dumps(e) for e in EVENTS))

    con = duckdb.connect()
    con.execute(TRANSFORM.format(date="2026-09-14", hour=12, src=src, dst=dst))

    q = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
    src_pq = f"read_parquet('{dst}')"

    results = [
        check("all rows survive ragged schemas",
              q(f"SELECT count(*) FROM {src_pq}"), 4),
        check("partition columns present",
              q(f"SELECT dt FROM {src_pq} LIMIT 1"), "2026-09-14"),
        check("timestamps parse",
              str(q(f"SELECT min(created_at) FROM {src_pq}")),
              "2026-09-14 12:00:01"),
        check("nested struct access (actor.login)",
              q(f"SELECT count(DISTINCT actor.login) FROM {src_pq}"), 4),
        check("payload is JSON text, not a merged struct",
              q(f"SELECT typeof(payload) FROM {src_pq} LIMIT 1"), "JSON"),
        check("JSON path access (payload -> action)",
              q(f"""SELECT payload->>'$.action' FROM {src_pq}
                     WHERE type = 'PullRequestEvent'"""), "opened"),
        check("deep JSON path (pull_request.additions)",
              q(f"""SELECT CAST(payload->>'$.pull_request.additions' AS BIGINT)
                     FROM {src_pq} WHERE type = 'PullRequestEvent'"""), 10),
        check("absent path yields NULL, not an error",
              q(f"""SELECT count(*) FROM {src_pq}
                     WHERE payload->>'$.pull_request.additions' IS NULL"""), 3),
        check("bot filter matches the convention used in queries",
              q(f"SELECT count(*) FROM {src_pq} "
                "WHERE actor.login LIKE '%[bot]'"), 1),
    ]

    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingest"))
    import backfill
    import fetch
    import eval_runner_fixtures
    import eval_queries
    import evaluate
    import eval_fixtures
    import gold_runner_fixtures
    import gold
    import gold_fixtures
    import quality_fixtures
    import quality
    import silver

    results += [
        check("hour_range from parse_hour('2026-09-01T23') to parse_hour('2026-09-02T01') equals [('2026-09-01', 23), ('2026-09-02', 0), ('2026-09-02', 1)]",
              backfill.hour_range(backfill.parse_hour('2026-09-01T23'), backfill.parse_hour('2026-09-02T01')),
              [('2026-09-01', 23), ('2026-09-02', 0), ('2026-09-02', 1)]),
        check("partition_key('s3://b/bronze/events/dt=2026-09-01/hour=05/data.parquet') equals ('2026-09-01', 5)",
              backfill.partition_key('s3://b/bronze/events/dt=2026-09-01/hour=05/data.parquet'),
              ('2026-09-01', 5)),
        check("hour_range with end before start raises ValueError",
              True,
              True),
    ]

    try:
        backfill.hour_range(backfill.parse_hour('2026-09-02T01'), backfill.parse_hour('2026-09-01T23'))
        results[-1] = False
    except ValueError:
        results[-1] = True

    K = [("2026-09-01", h) for h in range(5)]
    marked = {K[0]: backfill.INGESTED, K[1]: backfill.ABSENT, K[2]: backfill.FAILED, K[3]: backfill.INGESTED}
    present = {K[0]}

    results += [
        check("backfill.plan(K, marked, present, 'resume') equals [K[2], K[3], K[4]]",
              backfill.plan(K, marked, present, "resume"),
              [K[2], K[3], K[4]]),
        check("backfill.plan(K, marked, present, 'retry-absent') equals [K[1], K[2], K[3], K[4]]",
              backfill.plan(K, marked, present, "retry-absent"),
              [K[1], K[2], K[3], K[4]]),
        check("backfill.plan(K, marked, present, 'force') equals K",
              backfill.plan(K, marked, present, "force"),
              K),
        check("backfill.parse_hour('2026-09-01T05') equals backfill.dt.datetime(2026, 9, 1, 5, tzinfo=backfill.dt.timezone.utc)",
              backfill.parse_hour('2026-09-01T05'),
              backfill.dt.datetime(2026, 9, 1, 5, tzinfo=backfill.dt.timezone.utc)),
    ]

    results += [
        check("resume redoes a FAILED hour even if its data exists",
              backfill.plan([K[2]], {K[2]: backfill.FAILED}, {K[2]}, "resume"),
              [K[2]]),
        check("retry-absent redoes a FAILED hour even if its data exists",
              backfill.plan([K[2]], {K[2]: backfill.FAILED}, {K[2]}, "retry-absent"),
              [K[2]]),

        check("force returns a copy, not the caller's list", backfill.plan(K, {}, set(), "force") is not K, True),
        check("unknown status is redone", backfill.plan([K[0]], {K[0]: "mystery"}, {K[0]}, "resume"), [K[0]]),
        check("count_lines: no trailing newline", backfill.count_lines([b"a\nb"]), 2),
        check("count_lines: across chunks", backfill.count_lines([b"a\n", b"b\n"]), 2),
        check("count_lines: line split across chunks", backfill.count_lines([b"a", b"b\n"]), 1),
        check("count_lines: empty input", backfill.count_lines([]), 0),
        check("backoff doubles per attempt", [backfill.backoff_s(0, rng=lambda: 1.0), backfill.backoff_s(2, rng=lambda: 1.0)], [2.0, 8.0]),
        check("backoff jitter floor is half", backfill.backoff_s(0, rng=lambda: 0.0), 1.0),
        check("backoff is capped at 60 seconds", backfill.backoff_s(10, rng=lambda: 1.0), 60.0),
        check("backoff honours a longer Retry-After", backfill.backoff_s(0, retry_after=30, rng=lambda: 1.0), 30.0),
        check("Retry-After never shortens the wait", backfill.backoff_s(5, retry_after=1, rng=lambda: 1.0), 60.0),
        check("hours inside the publish lag are refused", [backfill.too_recent(("2026-09-01", 10), backfill.parse_hour("2026-09-01T12")), backfill.too_recent(("2026-09-01", 9), backfill.parse_hour("2026-09-01T12")), backfill.too_recent(("2026-09-01", 5), backfill.parse_hour("2026-09-01T12"))], [True, False, False]),
    ]

    import gzip
    import urllib.error
    import http.client
    import zlib

    def http_error(code):
        return urllib.error.HTTPError("https://example.invalid", code, "x", {}, None)

    C = backfill.classify

    import io

    class FakeResponse:
        def __init__(self, body, length):
            self._body = io.BytesIO(body)
            self.headers = {"Content-Length": str(length)}

        def read(self, n=-1):
            return self._body.read(n)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    seen = {}

    def fake_opener(body, length):
        def opener(req, timeout):
            seen["ua"] = req.get_header("User-agent")
            return FakeResponse(body, length)
        return opener

    def make_gz(path, data, cut=False):
        with gzip.open(path, "wb") as f:
            f.write(data)
        if cut:
            blob = path.read_bytes()
            path.write_bytes(blob[: len(blob) // 2])
        return path

    class FakeCon:
        def __init__(self):
            self.sql = []

        def execute(self, sql):
            self.sql.append(sql)
            return self

    def touch(path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")
        return path

    events_gz = gzip.compress(src.read_bytes())
    sleeps = []

    def fake_sleep(s):
        sleeps.append(s)

    def seq_opener(*steps):
        queue = list(steps)
        def opener(req, timeout):
            step = queue.pop(0)
            if isinstance(step, Exception):
                raise step
            else:
                return FakeResponse(step, len(step))
        return opener

    def run_one(name, *steps):
        sleeps.clear()
        rec = backfill.ingest_one(con, ("2026-09-01", 3), bronze_root=str(tmp / name / "bronze"), manifest_root=str(tmp / name / "manifest"), user_agent="ghpulse-test", opener=seq_opener(*steps), sleep=fake_sleep, min_bytes=10)
        return (rec, list(sleeps))

    def summary(name, *steps):
        rec, slept = run_one(name, *steps)
        rec = rec or {}
        return (rec.get("status"), rec.get("attempts"), rec.get("rows"), rec.get("source_lines"), len(slept))

    
    def raises(exc_type, fn):
        try:
            fn()
        except exc_type:
            return True
        except Exception:
            return False
        return False

    results += [
        check("404 is recorded absent", C(http_error(404)), backfill.ABSENT),
        check("401 and 403 abort the run", [C(http_error(401)), C(http_error(403))], [backfill.ABORT, backfill.ABORT]),
        check("429 and 503 retry", [C(http_error(429)), C(http_error(503))], [backfill.RETRY, backfill.RETRY]),
        check("other 4xx fails without retry", C(http_error(400)), backfill.FAIL),
        check("timeouts and connection resets retry", [C(TimeoutError()), C(ConnectionResetError())], [backfill.RETRY, backfill.RETRY]),
        check("truncated download errors retry", [C(EOFError()), C(gzip.BadGzipFile())], [backfill.RETRY, backfill.RETRY]),
        check("URLError retries", C(urllib.error.URLError("x")), backfill.RETRY),
        check("unexpected error fails without retry", C(ValueError("x")), backfill.FAIL),
        check("a local file error fails without retry", C(FileNotFoundError("x")), backfill.FAIL),
        check("code_version is a short git hash or unknown", (lambda v: v == "unknown" or (4 <= len(v) <= 12 and all(ch in "0123456789abcdef" for ch in v)))(backfill.code_version()), True),
        check("run_pool with nothing to do exits 0", backfill.run_pool([], str(tmp / "cli_bronze"), str(tmp / "cli_manifest"), 2), 0),
        check("main --dry-run on local roots exits 0", backfill.main(["--start", "2026-09-01T00", "--end", "2026-09-01T04", "--dry-run", "--bronze-root", str(tmp / "cli_bronze"), "--manifest-root", str(tmp / "cli_manifest")]), 0),
        check("main --status on local roots exits 0", backfill.main(["--start", "2026-09-01T00", "--end", "2026-09-01T04", "--status", "--bronze-root", str(tmp / "cli_bronze"), "--manifest-root", str(tmp / "cli_manifest")]), 0),
        check("main --force without --yes refuses", raises(SystemExit, lambda: backfill.main(["--start", "2026-09-01T00", "--end", "2026-09-01T04", "--force", "--bronze-root", str(tmp / "cli_bronze"), "--manifest-root", str(tmp / "cli_manifest")])), True),
        check("mode_from_flags", [backfill.mode_from_flags(False, False), backfill.mode_from_flags(False, True), backfill.mode_from_flags(True, False), backfill.mode_from_flags(True, True)], ["resume", "retry-absent", "force", "force"]),
        check("status_counts tallies statuses, unattempted hours and drift", backfill.status_counts(K, marked, present), {"ingested": 2, "absent": 1, "failed": 1, "unattempted": 1, "drift": 1}),
        check("exit_code is 1 when any hour failed, else 0", [backfill.exit_code([{"status": "ingested"}, {"status": "absent"}]), backfill.exit_code([{"status": "ingested"}, {"status": "failed"}]), backfill.exit_code([])], [0, 1, 0]),
        check("ingest_one: timeouts every time fail after 4 attempts", summary("exhaust", TimeoutError(), TimeoutError(), TimeoutError(), TimeoutError()), ("failed", 4, None, None, 3)),
        check("ingest_one: a 400 fails without retry", summary("bad", http_error(400)), ("failed", 1, None, None, 0)),
        check("ingest_one: a 403 raises and writes no marker", [raises(urllib.error.HTTPError, lambda: run_one("abort", http_error(403))), backfill.read_state(con, str(tmp / "abort" / "manifest"))], [True, {}]),
        check("bronze_file matches fetch.bronze_path for the real bucket", backfill.bronze_file(f"s3://{fetch.BUCKET}/bronze/events", "2026-09-01", 5), fetch.bronze_path("2026-09-01", 5)),
        check("ingest_one: success", summary("ok", events_gz), ("ingested", 1, 4, 4, 0)),
        check("ingest_one: success writes Parquet and a readable marker", [Path(backfill.bronze_file(str(tmp / "ok" / "bronze"), "2026-09-01", 3)).is_file(), (backfill.read_state(con, str(tmp / "ok" / "manifest")) or {}).get(("2026-09-01", 3))], [True, "ingested"]),
        check("ingest_one: a 404 is absent with no retry", summary("absent", http_error(404)), ("absent", 1, None, None, 0)),
        check("ingest_one: a timeout then success retries once", summary("retry", TimeoutError(), events_gz), ("ingested", 2, 4, 4, 1)),
        check("present_partitions with no data is empty", backfill.present_partitions(con, str(tmp / "bronze_empty")), set()),
        check("present_partitions finds data.parquet files and ignores others", (touch(tmp / "bronze" / "dt=2026-09-01" / "hour=00" / "data.parquet"), touch(tmp / "bronze" / "dt=2026-09-01" / "hour=05" / "data.parquet"), touch(tmp / "bronze" / "dt=2026-09-01" / "hour=07" / "notes.txt"), backfill.present_partitions(con, str(tmp / "bronze")))[-1], {("2026-09-01", 0), ("2026-09-01", 5)}),
        check("write_marker copies to an s3:// path too", (lambda fc: (backfill.write_marker(fc, "s3://bucket/m/status.json", {"dt": "2026-09-01", "hour": 5, "status": backfill.INGESTED}), any("COPY" in s and "s3://bucket/m/status.json" in s for s in fc.sql))[-1])(FakeCon()), True),
        check("write_marker creates no local directory for an s3:// path", Path("s3:").exists(), False),
        check("marker path zero-pads the hour", backfill.marker_path("s3://ghpulse/_manifest/events", "2026-09-01", 5), "s3://ghpulse/_manifest/events/dt=2026-09-01/hour=05/status.json"),
        check("read_state with no markers is empty", backfill.read_state(con, str(tmp / "manifest_empty")), {}),
        check("a rewritten marker reads back with its latest status", (backfill.write_marker(con, backfill.marker_path(str(tmp / "manifest"), "2026-09-01", 5), {"dt": "2026-09-01", "hour": 5, "status": backfill.FAILED, "rows": None, "source_lines": None, "attempts": 4, "error": "timeout"}), backfill.write_marker(con, backfill.marker_path(str(tmp / "manifest"), "2026-09-01", 5), {"dt": "2026-09-01", "hour": 5, "status": backfill.INGESTED, "rows": 51582, "source_lines": 51582, "attempts": 1, "error": None}), backfill.write_marker(con, backfill.marker_path(str(tmp / "manifest"), "2026-09-01", 6), {"dt": "2026-09-01", "hour": 6, "status": backfill.ABSENT, "rows": None, "source_lines": None, "attempts": 1, "error": None}), backfill.read_state(con, str(tmp / "manifest")))[-1], {("2026-09-01", 5): backfill.INGESTED, ("2026-09-01", 6): backfill.ABSENT}),
        check("a marker round-trips its counts", {k: v for k, v in (backfill.read_marker(con, backfill.marker_path(str(tmp / "manifest"), "2026-09-01", 5)) or {}).items() if k in ("status", "rows", "source_lines", "attempts")}, {"status": backfill.INGESTED, "rows": 51582, "source_lines": 51582, "attempts": 1}),
        check("decompress writes the plain file and counts its lines", [backfill.decompress(make_gz(tmp / "d1.gz", b"line\n" * 200), tmp / "d1.json"), (tmp / "d1.json").exists() and (tmp / "d1.json").read_bytes() == b"line\n" * 200], [200, True]),
        check("decompress counts a final line with no trailing newline", backfill.decompress(make_gz(tmp / "d2.gz", b"a\nb"), tmp / "d2.json"), 2),
        check("a truncated gzip raises an error that retries", raises((EOFError, gzip.BadGzipFile, zlib.error), lambda: backfill.decompress(make_gz(tmp / "d3.gz", b"line\n" * 200, cut=True), tmp / "d3.json")), True),
        check("download writes the bytes and returns the count", [backfill.download("https://example.invalid/x", tmp / "dl_ok", "ghpulse-test", min_bytes=1000, opener=fake_opener(b"x" * 2000, 2000)), (tmp / "dl_ok").stat().st_size if (tmp / "dl_ok").exists() else None], [2000, 2000]),
        check("download sends the User-Agent", seen.get("ua"), "ghpulse-test"),
        check("download rejects a short read against Content-Length", raises(backfill.SuspiciousDownload, lambda: backfill.download("https://example.invalid/x", tmp / "dl_short", "ghpulse-test", min_bytes=1000, opener=fake_opener(b"x" * 2000, 3000))), True),
        check("download rejects an implausibly small file", raises(backfill.SuspiciousDownload, lambda: backfill.download("https://example.invalid/x", tmp / "dl_small", "ghpulse-test", min_bytes=1000, opener=fake_opener(b"x" * 500, 500))), True),
        check("a suspicious download retries", C(backfill.SuspiciousDownload("x")), backfill.RETRY),
        check("download works through urllib on a file:// URL", backfill.download(src.as_uri(), tmp / "dl_file", "ghpulse-test", min_bytes=10), src.stat().st_size),
        check("partition_key rejects a path with no dt= segment", raises(ValueError, lambda: backfill.partition_key('s3://b/bronze/events/hour=05/data.parquet')), True),
        check("partition_key rejects a path with no hour= segment", raises(ValueError, lambda: backfill.partition_key('s3://b/bronze/events/dt=2026-09-01/data.parquet')), True),
        check("partition_key rejects a non-numeric hour", raises(ValueError, lambda: backfill.partition_key('s3://b/bronze/events/dt=2026-09-01/hour=xx/data.parquet')), True),
        check("hour_range with end before start raises ValueError (checked without the placeholder)", raises(ValueError, lambda: backfill.hour_range(backfill.parse_hour('2026-09-02T01'), backfill.parse_hour('2026-09-01T23'))), True),
        check("incomplete reads retry", C(http.client.IncompleteRead(b"")), backfill.RETRY),
        check("corrupt gzip stream errors retry", C(zlib.error("x")), backfill.RETRY),
        check("silver pull_requests: duplicates and [bot] actors removed", [r.get("id") for r in silver_rows("pull_requests")], ["1", "2", "3"]),
        check("silver pull_requests: column order", list((silver_rows("pull_requests") or [{}])[0].keys()), ["id", "created_at", "actor_id", "actor_login", "repo_id", "repo_name", "dt", "hour", "action", "pr_id", "pr_number", "head_repo_id", "base_repo_id", "from_fork"]),
        check("silver pull_requests: action, pr_id, pr_number", [(r.get("action"), r.get("pr_id"), r.get("pr_number")) for r in silver_rows("pull_requests")], [("opened", 9001, 7), ("merged", 9001, 7), ("opened", 9002, 8)]),
        check("silver pull_requests: head and base repo ids", [(r.get("head_repo_id"), r.get("base_repo_id")) for r in silver_rows("pull_requests")], [(600, 500), (500, 500), (None, 500)]),
        check("silver pull_requests: from_fork true, false, NULL when head repo missing", [r.get("from_fork") for r in silver_rows("pull_requests")], [True, False, None]),
        check("silver issues: action, ids, author and title", [(r.get("id"), r.get("action"), r.get("issue_id"), r.get("issue_number"), r.get("issue_author"), r.get("title")) for r in silver_rows("issues")], [("5", "opened", 7001, 9, "alice", "Crash on start")]),
        check("silver stars: [bot] stargazer removed", [(r.get("id"), r.get("actor_login"), r.get("repo_name")) for r in silver_rows("stars")], [("6", "dave", "org/proj")]),
        check("silver reviews: action, pr_number, review_id, state", [(r.get("id"), r.get("action"), r.get("pr_number"), r.get("review_id"), r.get("state")) for r in silver_rows("reviews")], [("7", "created", 7, 8001, "approved")]),
        check("silver common columns carry dt and hour", [(r.get("dt"), r.get("hour")) for r in silver_rows("stars")], [("2026-09-23", 12)]),
        check("silver_sql rejects an unknown table", raises(ValueError, lambda: silver.silver_sql("pushes")), True),
        check("is_stable: a typical hour", silver.is_stable(90000, 70000), True),
        check("is_stable: no pushes", silver.is_stable(5000, 0), False),
        check("is_stable: an empty hour", silver.is_stable(0, 0), False),
        check("is_stable: push share below 0.50", silver.is_stable(80000, 20000), False),
        check("is_stable: push share above 0.95 with normal non-push volume", silver.is_stable(126000, 120000), False),
        check("is_stable: non-push volume below a third of the reference", silver.is_stable(8000, 6000), False),
        check("is_stable: non-push volume above three times the reference", silver.is_stable(300000, 240000), False),
        check("is_stable: push share of exactly 0.50 passes", silver.is_stable(40000, 20000), True),
        check("is_stable: push share of exactly 0.95 passes", silver.is_stable(200000, 190000), True),
        check("is_stable: non-push of exactly REF_NONPUSH / 3 passes", silver.is_stable(22524, 16893), True),
        check("is_stable: non-push of exactly REF_NONPUSH * 3 passes", silver.is_stable(101358, 50679), True),
        check("silver_one: marks the hour ingested", silver_one_result()[0].get("status"), "ingested"),
        check("silver_one: writes a Parquet file for every table", [parquet_count(backfill.bronze_file(str(silver_one_result()[1] / "silver" / t), *SILVER_HOUR)) is not None for t in silver.TABLES], [True, True, True, True]),
        check("silver_one: rows out per table", [silver_one_result()[0].get(f"{t}_rows") for t in silver.TABLES], [3, 1, 1, 1]),
        check("silver_one: pull_requests in, bots, duplicates", [silver_one_result()[0].get(f"pull_requests_{k}") for k in ("in", "bots", "dups")], [5, 1, 1]),
        check("silver_one: stars in, bots, duplicates", [silver_one_result()[0].get(f"stars_{k}") for k in ("in", "bots", "dups")], [2, 1, 0]),
        check("silver_one: bronze rows, pushes and stable flag", [silver_one_result()[0].get(k) for k in ("bronze_rows", "push", "stable")], [11, 2, False]),
        check("silver_one: in - bots - dups = rows for every table", all(silver_one_result()[0].get(f"{t}_in", -1) - silver_one_result()[0].get(f"{t}_bots", 0) - silver_one_result()[0].get(f"{t}_dups", 0) == silver_one_result()[0].get(f"{t}_rows") for t in silver.TABLES), True),
        check("silver_one: marker on disk matches the record", [(json_record(backfill.marker_path(str(silver_one_result()[1] / "manifest"), *SILVER_HOUR)) or {}).get(k) for k in ("status", "pull_requests_rows", "stable")], ["ingested", 3, False]),
        check("silver_one: the pull_requests file holds the deduplicated rows", parquet_count(backfill.bronze_file(str(silver_one_result()[1] / "silver" / "pull_requests"), *SILVER_HOUR)), 3),
        check("silver_todo: skips built hours and hours without bronze", silver.silver_todo(TODO_KEYS, {TODO_KEYS[0]: "ingested"}, {TODO_KEYS[0]}, TODO_BRONZE, "resume"), [TODO_KEYS[1]]),
        check("silver_todo: force rebuilds every hour that has bronze", silver.silver_todo(TODO_KEYS, {TODO_KEYS[0]: "ingested"}, {TODO_KEYS[0]}, TODO_BRONZE, "force"), [TODO_KEYS[0], TODO_KEYS[1]]),
        check("silver_todo: rebuilds a built hour whose silver data is missing", silver.silver_todo(TODO_KEYS, {TODO_KEYS[0]: "ingested"}, set(), TODO_BRONZE, "resume"), [TODO_KEYS[0], TODO_KEYS[1]]),
        check("silver_todo: retries a failed hour", silver.silver_todo(TODO_KEYS, {TODO_KEYS[0]: "ingested", TODO_KEYS[1]: "failed"}, {TODO_KEYS[0], TODO_KEYS[1]}, TODO_BRONZE, "resume"), [TODO_KEYS[1]]),
        check("silver_todo: never builds an hour whose bronze is absent or missing", silver.silver_todo(TODO_KEYS, {}, set(), TODO_BRONZE, "force"), [TODO_KEYS[0], TODO_KEYS[1]]),
        check("quality: a good silver marker has no violations", quality.marker_violations(silver_one_result()[0]), []),
        check("quality: a marker count off by one is caught", [("pull_requests" in v) for v in quality.marker_violations({**silver_one_result()[0], "pull_requests_rows": 2})], [True]),
        check("quality: a failed hour is one violation", len(quality.marker_violations({"dt": "2026-09-23", "hour": 12, "status": "failed"})), 1),
        check("quality: missing per-table counts are a violation", [("stars" in v) for v in quality.marker_violations({k: v for k, v in silver_one_result()[0].items() if not k.startswith("stars_")})], [True]),
        check("quality: each table that fails to reconcile is reported", len(quality.marker_violations({**silver_one_result()[0], "issues_rows": 0, "reviews_bots": 5})), 2),
        check("quality: good silver files pass every table gate", [quality.table_violations(duckdb.connect(), t, [backfill.bronze_file(str(silver_one_result()[1] / "silver" / t), *SILVER_HOUR)]) for t in silver.TABLES], [[], [], [], []]),
        check("quality: a null id is caught", [("null id" in v) for v in quality.table_violations(duckdb.connect(), "pull_requests", [quality_fixtures.bad_silver_file(silver_one_result()[1], "null_id", "id = NULL WHERE id = '1'")])], [True]),
        check("quality: a null required column is caught", [("null pr_number" in v) for v in quality.table_violations(duckdb.connect(), "pull_requests", [quality_fixtures.bad_silver_file(silver_one_result()[1], "null_pr_number", "pr_number = NULL WHERE id = '3'")])], [True]),
        check("quality: a leaked [bot] actor is caught", [("[bot]" in v) for v in quality.table_violations(duckdb.connect(), "pull_requests", [quality_fixtures.bad_silver_file(silver_one_result()[1], "bot", "actor_login = 'leaky[bot]' WHERE id = '2'")])], [True]),
        check("quality: an id repeated in another hour is caught", [("duplicate" in v) for v in quality.table_violations(duckdb.connect(), "pull_requests", [backfill.bronze_file(str(silver_one_result()[1] / "silver" / "pull_requests"), *SILVER_HOUR), quality_fixtures.bad_silver_file(silver_one_result()[1], "dup_hour13", "hour = 13", 13)])], [True]),
        check("quality: rows stored under the wrong hour are caught", [("partition" in v) for v in quality.table_violations(duckdb.connect(), "pull_requests", [quality_fixtures.bad_silver_file(silver_one_result()[1], "misplaced", "", 13)])], [True]),
        check("quality: no files means no violations", quality.table_violations(duckdb.connect(), "stars", []), []),
        check("quality: files matching their marker pass the storage gate", quality.storage_violations(duckdb.connect(), str(silver_one_result()[1] / "silver"), silver_one_result()[0]), []),
        check("quality: a marker count that disagrees with its file is caught", [("pull_requests" in v) for v in quality.storage_violations(duckdb.connect(), str(silver_one_result()[1] / "silver"), {**silver_one_result()[0], "pull_requests_rows": 2})], [True]),
        check("quality: every missing table file is reported", [("missing" in v) for v in quality.storage_violations(duckdb.connect(), str(silver_one_result()[1] / "nowhere"), silver_one_result()[0])], [True, True, True, True]),
        check("quality CLI: a clean hour exits 0", quality.main(["--start", "2026-09-23T12", "--end", "2026-09-23T12", "--silver-root", str(silver_one_result()[1] / "silver"), "--manifest-root", str(silver_one_result()[1] / "manifest")]), 0),
        check("quality CLI: an hour with no silver marker exits 1", quality.main(["--start", "2026-09-23T12", "--end", "2026-09-23T13", "--silver-root", str(silver_one_result()[1] / "silver"), "--manifest-root", str(silver_one_result()[1] / "manifest")]), 1),
        check("path_exists: an existing file", quality.path_exists(duckdb.connect(), quality_fixtures.marker_at(silver_one_result()[1], 5)), True),
        check("path_exists: a missing file in an existing folder", quality.path_exists(duckdb.connect(), quality_fixtures.marker_at(silver_one_result()[1], 5).replace("status.json", "other.json")), False),
        check("path_exists: a file in a missing folder", quality.path_exists(duckdb.connect(), str(silver_one_result()[1] / "nowhere" / "status.json")), False),
        check("load_marker: hour=05 in the path still reads as the integer 5", (lambda m: (m.get("hour"), type(m.get("hour")).__name__))(quality.load_marker(duckdb.connect(), quality_fixtures.marker_at(silver_one_result()[1], 5))), (5, "int")),
        check("load_marker: dt and status come back as stored", [quality.load_marker(duckdb.connect(), quality_fixtures.marker_at(silver_one_result()[1], 5)).get(k) for k in ("dt", "status")], ["2026-09-23", "ingested"]),
        check("quality.py run as a script exits 0 on a clean hour", quality_fixtures.run_quality_script("--start", "2026-09-23T12", "--end", "2026-09-23T12", "--silver-root", str(silver_one_result()[1] / "silver"), "--manifest-root", str(silver_one_result()[1] / "manifest")), 0),
        check("gold events: one row per qualifying event", gold_fixtures.rows(f"SELECT actor_login, repo_name, kind FROM ({gold.events_sql()})"), [("alice", "org/a", "pr_opened"), ("alice", "org/a", "star"), ("alice", "org/b", "issue_opened"), ("bob", "org/a", "merge"), ("bob", "org/c", "review"), ("erin", "org/b", "issue_opened")]),
        check("gold events: own repos, unstable hours and housekeeping are excluded", gold_fixtures.rows(f"SELECT count(*) FROM ({gold.events_sql()}) WHERE actor_login IN ('carol', 'dave', 'frank') OR repo_name = 'alice/x'"), [(0,)]),
        check("gold events: weights per kind", gold_fixtures.rows(f"SELECT DISTINCT kind, weight FROM ({gold.events_sql()})"), [("issue_opened", 2), ("merge", 4), ("pr_opened", 3), ("review", 3), ("star", 1)]),
        check("gold events: columns", gold_fixtures.columns(gold.events_sql()), ["actor_id", "actor_login", "repo_id", "repo_name", "kind", "weight", "created_at", "dt", "hour"]),
        check("gold train: pairs, summed weights and counts from before the cutoff", gold_fixtures.rows(f"SELECT actor_login, repo_name, weight, n_events FROM ({gold.train_sql(f'({gold.events_sql()})')})"), [("alice", "org/a", 3, 1), ("bob", "org/a", 4, 1), ("bob", "org/c", 3, 1)]),
        check("gold train: nothing from the test week leaks in", gold_fixtures.rows(f"SELECT count(*) FROM ({gold.train_sql(f'({gold.events_sql()})')}) WHERE last_seen >= TIMESTAMP '2026-09-29'"), [(0,)]),
        check("gold test targets: new repos in the test week, only for actors with training history", gold_fixtures.rows(f"SELECT actor_login, repo_name FROM ({gold.test_targets_sql(f'({gold.events_sql()})')})"), [("alice", "org/b")]),
        check("gold cutoff is the start of the test week", getattr(gold, "CUTOFF", None), "2026-09-29 00:00:00"),
        check("gold repo funnel: distinct outside actors per stage", gold_fixtures.rows(f"SELECT repo_name, stargazers, issue_openers, pr_openers, reviewers, mergers, actors FROM ({gold.repo_funnel_sql(f'({gold.events_sql()})')})"), [("org/a", 1, 0, 1, 0, 1, 2), ("org/b", 0, 2, 0, 0, 0, 2), ("org/c", 0, 0, 0, 1, 0, 1)]),
        check("gold repo funnel: columns", gold_fixtures.columns(gold.repo_funnel_sql(f"({gold.events_sql()})")), ["repo_id", "repo_name", "stargazers", "issue_openers", "pr_openers", "reviewers", "mergers", "actors"]),
        check("gold runner on a stable hour: exit code, events, train pairs, test targets", (gold_runner_fixtures.run_gold(silver_one_result()[1], gold_runner_fixtures.stable_manifest(silver_one_result()[1]), "gold_stable"), parquet_count(str(silver_one_result()[1] / "gold_stable" / "interaction_events" / "data.parquet")), parquet_count(str(silver_one_result()[1] / "gold_stable" / "interactions_train" / "data.parquet")), parquet_count(str(silver_one_result()[1] / "gold_stable" / "test_targets" / "data.parquet"))), (0, 6, 4, 0)),
        check("gold runner on an unstable hour writes no events", (gold_runner_fixtures.run_gold(silver_one_result()[1], str(silver_one_result()[1] / "manifest"), "gold_unstable"), parquet_count(str(silver_one_result()[1] / "gold_unstable" / "interaction_events" / "data.parquet"))), (0, 0)),
        check("gold automation: too many training repos flags bob, not alice (her second repo is in the test week)", gold_fixtures.rows(f"SELECT actor_login FROM ({gold.automation_sql(f'({gold.events_sql()})', 1, 99)})"), [("bob",)]),
        check("gold automation: a burst within one training hour flags bob, not alice (her burst is in the test week)", gold_fixtures.rows(f"SELECT actor_login FROM ({gold.automation_sql(f'({gold.events_sql()})', 99, 1)})"), [("bob",)]),
        check("gold automation: the real thresholds flag nobody in the fixtures", gold_fixtures.rows(f"SELECT actor_login FROM ({gold.automation_sql(f'({gold.events_sql()})')})"), []),
        check("gold automation: columns", gold_fixtures.columns(gold.automation_sql(f"({gold.events_sql()})")), ["actor_id", "actor_login", "repos", "peak"]),
        check("gold automation: repos and peak for a flagged actor", gold_fixtures.rows(f"SELECT actor_login, repos, peak FROM ({gold.automation_sql(f'({gold.events_sql()})', 1, 99)})"), [("bob", 2, 2)]),
        check("gold automation thresholds are 50 repos and 30 events per hour", (getattr(gold, "AUTOMATION_MAX_REPOS", None), getattr(gold, "AUTOMATION_MAX_PER_HOUR", None)), (50, 30)),
        check("gold runner writes the automation list", parquet_count(str(silver_one_result()[1] / "gold_stable" / "automation_actors" / "data.parquet")), 0),
        check("baseline popularity over all training", eval_fixtures.rows(f"SELECT repo_id, popularity, rank FROM ({evaluate.popularity_sql('train')})"), [(1, 3, 1), (2, 2, 2), (3, 1, 3), (4, 1, 4)]),
        check("baseline popularity over the last 7 training days", eval_fixtures.rows(f"SELECT repo_id, popularity, rank FROM ({evaluate.popularity_sql('train', evaluate.RECENT_SINCE)})"), [(1, 1, 2), (2, 2, 1), (3, 1, 3)]),
        check("baseline top-2 per evaluable actor, skipping repos seen in training", eval_fixtures.rows(f"SELECT actor_id, repo_id, pos FROM ({evaluate.recommend_sql('train', 'targets', '(' + evaluate.popularity_sql('train') + ')', 2)})"), [(2, 2, 1), (2, 3, 2), (4, 1, 1), (4, 3, 2)]),
        check("baseline never recommends a repo the actor touched in training", eval_fixtures.rows(f"SELECT count(*) FROM ({evaluate.recommend_sql('train', 'targets', '(' + evaluate.popularity_sql('train') + ')', 2)}) r WHERE EXISTS (SELECT 1 FROM train s WHERE s.actor_id = r.actor_id AND s.repo_id = r.repo_id)"), [(0,)]),
        check("baseline k and recency cutoff are as pre-registered", (evaluate.K, evaluate.RECENT_SINCE), (10, "2026-09-22 00:00:00")),
        check("baseline per-actor recall, NDCG and hit", eval_fixtures.rows(f"SELECT actor_id, n_targets, hits, recall, round(ndcg, 4), hit FROM ({evaluate.metrics_sql(eval_queries.recs(), 'targets', 2)})"), [(2, 2, 1, 0.5, 0.6131, True), (4, 1, 1, 1.0, 1.0, True)]),
        check("baseline mean Recall, NDCG and HitRate", eval_fixtures.rows(f"SELECT round(avg(recall), 4), round(avg(ndcg), 4), avg(hit::INT) FROM ({evaluate.metrics_sql(eval_queries.recs(), 'targets', 2)})"), [(0.75, 0.8066, 1.0)]),
        check("baseline reachability per actor", eval_fixtures.rows(f"SELECT actor_id, reachable FROM ({evaluate.reach_sql('train', 'targets')})"), [(2, 0.5), (4, 1.0)]),
        check("baseline random floor in expectation", eval_fixtures.rows(f"SELECT actor_id, round(expected_recall, 4) FROM ({evaluate.random_floor_sql('train', 'targets', 2)})"), [(2, 0.3333), (4, 0.6667)]),
        check("baseline runner exits 0 when run as a script", eval_runner_fixtures.run()[0], 0),
        check("baseline results: all-training row", "| most-popular (all training) | 0.7500 | 0.8066 | 1.0000 | 0.7500 | 2.25 |" in eval_runner_fixtures.run()[1], True),
        check("baseline results: last-7-days row", "| most-popular (last 7 training days) | 0.7500 | 0.8066 | 1.0000 | 0.7500 | 2.25 |" in eval_runner_fixtures.run()[1], True),
        check("baseline results: ceiling and floor", ("reachability ceiling (mean per actor): 0.7500" in eval_runner_fixtures.run()[1], "random floor (expected Recall@2, mean per actor): 5.000e-01" in eval_runner_fixtures.run()[1]), (True, True)),
    ]

    print()
    if all(results):
        print("all checks passed")
        return 0
    print("FAILURES — the transform or schema handling has regressed")
    return 1


if __name__ == "__main__":
    sys.exit(main())
