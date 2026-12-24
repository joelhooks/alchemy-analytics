"""Prove `sweep.py` on local Iceberg tables, over random histories. No network."""
import dataclasses
import datetime as dt
import glob
import json
import logging
import os
import pathlib
import random
import shutil
import sys
import tempfile
import warnings

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
warnings.filterwarnings("ignore")
logging.disable(logging.WARNING)

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException, TooManyRequestsError

import erase as job
import sweep

ROOT = tempfile.mkdtemp(prefix="sweep-proof-")
ARROW = pa.schema([("value", pa.string())])
NOW = dt.datetime.now(dt.timezone.utc)
DAYS = 3
job.WAIT_SECONDS = 0

catalog = SqlCatalog("local", uri=f"sqlite:///{ROOT}/catalog.db", warehouse=f"file://{ROOT}/warehouse")
catalog.create_namespace("default")
commit = SqlCatalog.commit_table
refusals: list[type[Exception]] = []


def sometimes(self, table, requirements, updates):
    """Refuses a commit the way Basin does: after the writer has already stored its files."""
    if refusals and any(update.action == "add-snapshot" for update in updates):
        raise refusals.pop()("refused on purpose")
    return commit(self, table, requirements, updates)


SqlCatalog.commit_table = sometimes


def event(tenant, n):
    return json.dumps({"messageId": f"m{n}", "body": {"type": "wide", "tenant": tenant, "n": n}})


def files_of(table):
    return [path for path in pathlib.Path(table.location().removeprefix("file://")).rglob("*") if path.is_file()]


def age(path, days):
    stamp = (NOW - dt.timedelta(days=days)).timestamp()
    os.utime(path, (stamp, stamp))


def history(table):
    """The rows of every kept snapshot, read back through Iceberg."""
    table.refresh()
    return {one.snapshot_id: sorted(table.scan(snapshot_id=one.snapshot_id).to_arrow().column("value").to_pylist()) for one in table.metadata.snapshots}


def rows_nobody_reads(table):
    """Values in data files that no kept snapshot shows."""
    seen = {value for rows in history(table).values() for value in rows}
    held = {value for path in files_of(table) if path.suffix == ".parquet" for value in pq.read_table(path).column("value").to_pylist()}
    return held - seen


seeds = int(sys.argv[1]) if len(sys.argv) > 1 else 20
stats = {"files swept": 0, "of them, certainly left by refused writes": 0, "rows nobody could read": 0}
for seed in range(seeds):
    rng = random.Random(seed)
    table = catalog.create_table(f"default.t{seed}", ARROW)
    for batch in range(rng.randrange(2, 6)):
        table.append(pa.table({"value": [event(rng.choice(["ann", "bob", "cat"]), batch * 100 + n) for n in range(rng.randrange(3, 20))]}, schema=ARROW))
    # Bob's delete is refused a few times first. Those tries leave copies of everyone else's rows.
    refusals[:] = rng.choices([TooManyRequestsError, CommitFailedException], k=rng.randrange(0, 5))
    job.erase(table, job.Target("bob", whole_tenant=True), dry_run=False)
    refusals.clear()
    # Then Ann leaves too. Her delete can't reach the copies.
    job.erase(table, job.Target("ann", whole_tenant=True), dry_run=False)
    table.append(pa.table({"value": [event("cat", 999)]}, schema=ARROW))
    expired = rng.random() < 0.7
    if expired:
        table.maintenance.expire_snapshots().older_than(NOW + dt.timedelta(days=1)).commit()
    kept = history(table)
    for path in files_of(table):
        age(path, rng.choice([DAYS + 1, 30]))
    folder = pathlib.Path(table.location().removeprefix("file://"))
    stray, fresh, other = folder / "data" / "stray.parquet", folder / "metadata" / "fresh.avro", folder / "data" / "notes.txt"
    pq.write_table(pa.table({"value": ["stray"]}), stray)
    fresh.write_bytes(b"a write in progress")
    other.write_bytes(b"not ours")
    age(stray, DAYS + 1), age(fresh, DAYS - 1), age(other, 30)

    before = set(files_of(table))
    lost = rows_nobody_reads(table)
    counted = sweep.sweep(table, NOW, DAYS, dry_run=True)
    assert set(files_of(table)) == before, "counting deleted something"
    assert sweep.sweep(table, NOW, DAYS, dry_run=False) == counted, "it counted one thing and deleted another"
    gone = before - set(files_of(table))
    assert len(gone) == counted["data files"] + counted["index files"]
    assert history(table) == kept, "a kept snapshot lost a file"
    assert stray in gone and {fresh, other} & gone == set(), "the wrong stray went"
    assert rows_nobody_reads(table) == set(), "rows nobody can read were left in storage"
    again = sweep.sweep(table, NOW, DAYS, dry_run=False)
    assert again["data files"] == again["index files"] == 0, "a second sweep found more"
    stats["files swept"] += len(gone)
    stats["of them, certainly left by refused writes"] += 0 if expired else len(gone) - 1
    stats["rows nobody could read"] += len(lost)

# A write that lands between listing storage and reading the table must be seen as used.
table = catalog.create_table("default.race", ARROW)
table.append(pa.table({"value": [event("cat", 1)]}, schema=ARROW))
listed = sweep.stored


def lands_late(one):
    catalog.load_table("default.race").append(pa.table({"value": [event("cat", 2)]}, schema=ARROW))
    files = listed(one)
    long_ago = NOW - dt.timedelta(days=30)
    return [dataclasses.replace(file, modified=long_ago) for file in files]


sweep.stored = lands_late
found = sweep.sweep(table, NOW, DAYS, dry_run=False)
sweep.stored = listed
assert found["data files"] == found["index files"] == 0, "it took files of a write that had just landed"
assert len(job.rows_of(table)) == 2

# If storage and the table disagree on what a path looks like, every live file would seem unused.
for wrong in (lambda one: [dataclasses.replace(file, path="/elsewhere" + file.path) for file in listed(one)], lambda one: []):
    sweep.stored = wrong
    try:
        sweep.sweep(table, NOW + dt.timedelta(days=30), DAYS, dry_run=False)
    except sweep.Mismatch:
        continue
    finally:
        sweep.stored = listed
    raise AssertionError("it trusted a listing that doesn't match the table")
assert len(job.rows_of(table)) == 2

# An index file that can't be read must stop the sweep, not shrink what counts as used.
broken = catalog.create_table("default.broken", ARROW)
broken.append(pa.table({"value": [event("cat", 1)]}, schema=ARROW))
broken.append(pa.table({"value": [event("cat", 2)]}, schema=ARROW))
broken.refresh()
manifest = broken.metadata.snapshots[0].manifests(broken.io)[0].manifest_path.removeprefix("file://")
os.remove(manifest)
count = len(files_of(broken))
try:
    sweep.sweep(broken, NOW + dt.timedelta(days=30), DAYS, dry_run=False)
except Exception:
    assert len(files_of(broken)) == count, "it deleted files without knowing what was used"
else:
    raise AssertionError("it carried on without an index file")

try:
    sweep.sweep(table, NOW, DAYS - 1, dry_run=True)
except ValueError:
    pass
else:
    raise AssertionError("it accepted an age that could catch a write in progress")

assert all(stats.values()), "the histories never left anything behind"
shutil.rmtree(ROOT)
print(json.dumps(stats))
