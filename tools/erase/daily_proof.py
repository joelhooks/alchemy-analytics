"""Prove `daily.py` on local Iceberg tables. No network."""
import contextlib
import datetime as dt
import io
import itertools
import json
import logging
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import warnings

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
warnings.filterwarnings("ignore")
logging.disable(logging.WARNING)

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, TimestampType

import daily
import erase as job
import sweep

ROOT = pathlib.Path(tempfile.mkdtemp(prefix="daily-proof-"))
SCHEMA = Schema(NestedField(1, "__ingest_ts", TimestampType(), required=True), NestedField(2, "value", StringType(), required=True))
ARROW = pa.schema([pa.field("__ingest_ts", pa.timestamp("us"), nullable=False), pa.field("value", pa.string(), nullable=False)])
REAL_NOW = dt.datetime.now(dt.timezone.utc)
SECRET = "do-not-log-this-row"
catalog = SqlCatalog("local", uri=f"sqlite:///{ROOT}/catalog.db", warehouse=f"file://{ROOT}/warehouse")
catalog.create_namespace("default")
number = itertools.count()


def rows(now, *ages):
    return pa.table({"__ingest_ts": [now.replace(tzinfo=None) - dt.timedelta(days=age) for age in ages], "value": [json.dumps({"age": age, "note": SECRET}) for age in ages]}, schema=ARROW)


def fresh(now, *ages):
    table = catalog.create_table(f"default.t{next(number)}", SCHEMA)
    table.append(rows(now, *ages))
    stray = pathlib.Path(table.location().removeprefix("file://")) / "data" / "stray.parquet"
    pq.write_table(pa.table({"value": ["stray"]}), stray)
    long_ago = (now - dt.timedelta(days=30)).timestamp()
    os.utime(stray, (long_ago, long_ago))
    return table, stray


def ages(table):
    table.refresh()
    return sorted(json.loads(value)["age"] for value in job.rows_of(table))


# A share over the limit deletes nothing at all, stray files included. At the limit, the day goes on.
for share, stops in ((50, False), (49.9, True), (0, True)):
    for delete in (False, True):
        table, stray = fresh(REAL_NOW, 1, 80, 91, 200)
        did = daily.run(table, REAL_NOW, keep_days=90, snapshot_days=7, delete=delete, max_share=share)
        gone = delete and not stops
        assert did["deletes"] is gone, did
        assert did["problems"] == ([f"share of rows to delete: 2 of 4 rows are past the age limit, more than {share:g}%. Nothing was deleted."] if stops else []), did
        assert ages(table) == ([1, 80] if gone else [1, 80, 91, 200]) and stray.exists() is not gone, (share, delete)

# Nothing old is never too much, not even in an empty table.
for table, rows_in in ((fresh(REAL_NOW, 1, 80)[0], 2), (catalog.create_table(f"default.t{next(number)}", SCHEMA), 0)):
    did = daily.run(table, REAL_NOW, keep_days=90, snapshot_days=7, delete=True, max_share=0)
    assert did["share of rows to delete"] == f"0 of {rows_in}", did
    assert not any("share" in problem for problem in did["problems"]), did

# If the count fails, nothing is deleted either.
table, stray = fresh(REAL_NOW, 1, 91)
counting = job.expire


def uncounted(*arguments, dry_run, **named):
    if dry_run:
        raise RuntimeError(SECRET)
    return counting(*arguments, dry_run=dry_run, **named)


job.expire = uncounted
did = daily.run(table, REAL_NOW, keep_days=90, snapshot_days=7, delete=True, max_share=100)
job.expire = counting
assert did["problems"][0] == "share of rows to delete: RuntimeError" and did["deletes"] is False, did
assert ages(table) == [1, 91] and stray.exists() and SECRET not in json.dumps(did), "it deleted without knowing how much"

# Counting changes nothing. Deleting takes the old rows and the stray, and nothing else.
for keep, delete in itertools.product((None, 90), (False, True)):
    table, stray = fresh(REAL_NOW, 1, 80, 91, 200)
    did = daily.run(table, REAL_NOW, keep_days=keep, snapshot_days=7, delete=delete)
    assert did["problems"] == [] and did["deletes"] is delete, did
    assert did.get("rows past the age limit") == (None if keep is None else 2), did
    assert did["unused files"]["data files"] == 1, did
    assert ages(table) == ([1, 80] if keep and delete else [1, 80, 91, 200]), "the wrong rows went"
    assert stray.exists() is not delete, "the stray file was handled wrongly"
    assert SECRET not in json.dumps(did)

# Old snapshots raise a problem, except the newest. The sweep still happens.
for days, writes, wrong in ((7.9, 3, 0), (8.1, 1, 0), (8.1, 3, 2)):
    now = REAL_NOW + dt.timedelta(days=days)
    table, stray = fresh(now, *([1] * 2))
    for _ in range(writes - 1):
        table.append(rows(now, 1))
    did = daily.run(table, now, keep_days=None, snapshot_days=7, delete=True)
    assert len(did["problems"]) == (1 if wrong else 0), (days, writes, did)
    assert not wrong or f"overdue snapshots: {wrong} snapshots" in did["problems"][0], did
    assert not stray.exists(), "a late expiry stopped the sweep"

# A step that breaks is reported by kind, without its text, and the others still run.
table, stray = fresh(REAL_NOW, 1, 200)
plain = job.expire


def breaks(*arguments, **named):
    raise RuntimeError(SECRET)


job.expire = breaks
did = daily.run(table, REAL_NOW, keep_days=90, snapshot_days=7, delete=True)
job.expire = plain
assert did["problems"] == ["rows past the age limit: RuntimeError"] and not stray.exists(), did

# Files the sweep says it removed but didn't are a problem.
table, stray = fresh(REAL_NOW, 1)
plain, sweep.remove = sweep.remove, lambda table, files: None
did = daily.run(table, REAL_NOW, keep_days=None, snapshot_days=7, delete=True)
sweep.remove = plain
assert did["problems"] == ["unused files: 1 unused files are still in storage after the sweep"], did

# A table nobody has written to yet is fine. Old files in its folder are not.
table = catalog.create_table("default.unwritten", SCHEMA)
did = daily.run(table, REAL_NOW, keep_days=90, snapshot_days=7, delete=True)
assert did["problems"] == [] and did["unused files"] == "the table is empty", did
stray = pathlib.Path(table.location().removeprefix("file://")) / "data" / "stray.parquet"
stray.parent.mkdir(parents=True, exist_ok=True)
stray.write_bytes(b"left by a refused write")
assert daily.run(table, REAL_NOW, keep_days=None, snapshot_days=7, delete=True)["problems"] == []
os.utime(stray, ((REAL_NOW - dt.timedelta(days=30)).timestamp(),) * 2)
did = daily.run(table, REAL_NOW, keep_days=None, snapshot_days=7, delete=True)
assert did["problems"] == ["unused files: the table is empty, but 1 old files are in its folder"] and stray.exists(), did

# Expiry takes an index file mid-read. The next try gets a fresh look. A problem that lasts is still reported.
table, stray = fresh(REAL_NOW, 1)
plain, vanished, waits = sweep.used, [1], []


def reads(one):
    if vanished:
        vanished.pop()
        raise FileNotFoundError(SECRET)
    return plain(one)


daily.time.sleep = waits.append
sweep.used = reads
with contextlib.redirect_stdout(io.StringIO()) as said:
    did = daily.until_good(lambda: daily.run(table, REAL_NOW, keep_days=None, snapshot_days=7, delete=True))
assert did["problems"] == [] and waits == [daily.WAIT_SECONDS] and not stray.exists(), (did, waits)
assert "FileNotFoundError" in said.getvalue() and SECRET not in said.getvalue()
sweep.used, vanished[:], waits[:] = reads, [1] * 9, []
with contextlib.redirect_stdout(io.StringIO()):
    did = daily.until_good(lambda: daily.run(table, REAL_NOW, keep_days=None, snapshot_days=7, delete=True))
sweep.used = plain
assert did["problems"] == ["unused files: FileNotFoundError"] and len(waits) == daily.TRIES - 1, (did, waits)

# The check: every way the job can go quiet or wrong.
state = str(ROOT / "last.json")
good, bad = {"deletes": True, "problems": []}, {"deletes": True, "problems": ["x"]}
hours = lambda n: REAL_NOW + dt.timedelta(hours=n)
ask = lambda at, **named: daily.trouble(state, at, **{"max_age_hours": 26, "count_ok": False, **named})
assert "no good run" in ask(REAL_NOW), "a job that never ran looked fine"
daily.remember(state, REAL_NOW, bad)
assert "no good run" in ask(REAL_NOW)
daily.remember(state, REAL_NOW, good)
assert ask(hours(0)) is None and ask(hours(25.9)) is None
assert "27 hours ago" in ask(hours(27)), "a job that stopped looked fine"
assert "future" in ask(hours(-2))
daily.remember(state, hours(24), bad)
assert "had a problem" in ask(hours(24)) and "30 hours ago" in ask(hours(30)), "a failed run hid the last good one"
daily.remember(state, hours(48), good)
assert ask(hours(48)) is None, "it did not recover"
daily.remember(state, hours(48), {"deletes": False, "problems": []})
assert "only counting" in ask(hours(48)) and ask(hours(48), count_ok=True) is None
for broken in ("", "{", "[]", "7", "{}", '{"last good": 7}', '{"last good": null}', '{"last good": "soon"}', '{"last good": "2026-01-01T00:00:00"}'):
    pathlib.Path(state).write_text(broken)
    assert ask(REAL_NOW) is not None, f"it trusted {broken!r}"

# From the command line: the check runs without the job's packages, and a table that won't open is recorded.
clean = {"PATH": os.environ["PATH"], "BASIN_CATALOG_URI": "http://127.0.0.1:9", "BASIN_WAREHOUSE": "w", "BASIN_CATALOG_TOKEN": SECRET}
command = lambda *arguments, flags=("-I",): subprocess.run([sys.executable, *flags, os.path.join(HERE, "daily.py"), *arguments], env=clean, capture_output=True, text=True)
os.remove(state)
opened = command("run", "--state", state, "--delete")
assert opened.returncode == 1 and "couldn't open the table" in opened.stdout, opened
assert SECRET not in opened.stdout + opened.stderr + pathlib.Path(state).read_text(), "it logged the token"
assert command("check", "--state", state, flags=("-I", "-S")).returncode == 1
# While it waits to try again, the last good run stands.
daily.remember(state, dt.datetime.now(dt.timezone.utc), good)
waiting = subprocess.Popen([sys.executable, "-I", os.path.join(HERE, "daily.py"), "run", "--state", state, "--delete", "--retry"], env=clean, stdout=subprocess.PIPE, text=True)
said = waiting.stdout.readline()
assert "trying again in seconds" in said and SECRET not in said, said
during = command("check", "--state", state)
waiting.kill()
waiting.wait()
assert (during.returncode, during.stdout) == (0, "ok\n"), "a check during the wait raised an alarm"
passed = command("check", "--state", state, flags=("-I", "-S"))
assert (passed.returncode, passed.stdout) == (0, "ok\n"), passed
assert command("run", "--state", state, "--keep-days", "6").returncode == 2
for wrong in (("--max-share", "10"), ("--keep-days", "90", "--max-share", "101"), ("--keep-days", "90", "--max-share", "nan")):
    assert command("run", "--state", state, *wrong).returncode == 2, wrong

# The limits reach the job when they're given on the command line.
import pyiceberg.catalog.rest

for share, code in (("50", 0), ("10", 1)):
    table, stray = fresh(REAL_NOW, 1, 80, 91, 200)
    opened_name = []

    class Local:
        def __init__(self, *_, **__):
            pass

        def load_table(self, name):
            opened_name.append(name)
            return table

    pyiceberg.catalog.rest.RestCatalog, real = Local, pyiceberg.catalog.rest.RestCatalog
    os.environ.update({name: "local" for name in ("BASIN_CATALOG_URI", "BASIN_WAREHOUSE", "BASIN_CATALOG_TOKEN")})
    sys.argv = ["daily.py", "run", "--state", state, "--keep-days", "90", "--max-share", share, "--delete"]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            daily.main()
        raise AssertionError("it did not exit")
    except SystemExit as left:
        assert left.code == code, (share, left.code)
    finally:
        pyiceberg.catalog.rest.RestCatalog = real
    assert opened_name == ["default.events_raw"]
    assert ages(table) == ([1, 80, 91, 200] if code else [1, 80]), f"--max-share {share} was not used"

shutil.rmtree(ROOT)
print("the daily job and its alarm hold")
