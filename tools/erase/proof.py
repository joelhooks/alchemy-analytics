"""Prove `erase.py` on a local Iceberg table, over random histories. No network."""
import contextlib
import datetime as dt
import glob
import io
import json
import os
import random
import shutil
import sys
import tempfile
import warnings

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
warnings.filterwarnings("ignore")

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import TooManyRequestsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import NestedField, StringType, TimestampType

import erase as job

ROOT = tempfile.mkdtemp(prefix="erase-proof-")
SCHEMA = Schema(NestedField(1, "__ingest_ts", TimestampType(), required=True), NestedField(2, "value", StringType(), required=True))
ARROW = pa.schema([pa.field("__ingest_ts", pa.timestamp("us"), nullable=False), pa.field("value", pa.string(), nullable=False)])
SCHEMA_LOOSE = Schema(NestedField(1, "__ingest_ts", TimestampType(), required=True), NestedField(2, "value", StringType()))
ARROW_LOOSE = pa.schema([pa.field("__ingest_ts", pa.timestamp("us"), nullable=False), pa.field("value", pa.string())])
PEOPLE = {name: [f"r{v}_{digit * 32}" for v in (1, 2)] for name, digit in (("ann", "a"), ("bob", "b"))}
TENANTS = ["acme", "acme2", "other"]


def event(rng, i):
    if rng.random() < 0.15:
        return json.dumps({"messageId": f"v{i}", "body": {"type": "request", "path": "/", "tenant": rng.choice(TENANTS)}})
    body = {"type": "wide", "tenant": rng.choice(TENANTS), "n": rng.randrange(5)}
    for field in ("actorRef", "ownerRef", "threadRef"):
        if rng.random() < 0.6:
            body[field] = rng.choice(PEOPLE[rng.choice(list(PEOPLE))])
    # A few messages repeat, as a retried send would.
    return json.dumps({"messageId": f"m{rng.randrange(i + 1)}", "body": body})


def on_disk(table_dir):
    """Every value in every data file, whether or not the table still points at it."""
    found = set()
    for path in glob.glob(f"{table_dir}/**/*.parquet", recursive=True):
        found.update(pq.read_table(path, columns=["value"]).column("value").to_pylist())
    return found


def expected_gone(value, tenant, refs, fields):
    """An independent reading of the rule, written without the job's code."""
    body = json.loads(value)["body"]
    if body["type"] != "wide" or body["tenant"] != tenant:
        return False
    return refs is None or bool({body.get(f) for f in fields} & set(refs))


catalog = SqlCatalog("local", uri=f"sqlite:///{ROOT}/catalog.db", warehouse=f"file://{ROOT}/warehouse")
catalog.create_namespace("default")
seeds = int(sys.argv[1]) if len(sys.argv) > 1 else 25
stats = {"rows": 0, "erased": 0, "still in old files": 0, "after expiry": 0}

for seed in range(seeds):
    rng = random.Random(seed)
    name = f"default.events_{seed}"
    table = catalog.create_table(name, SCHEMA, partition_spec=PartitionSpec(PartitionField(1, 1000, DayTransform(), "day")),
                                 properties={"write.delete.mode": "copy-on-write"})
    n = 0
    for _ in range(rng.randrange(1, 6)):
        batch = [event(rng, n + k) for k in range(rng.randrange(1, 40))]
        n += len(batch)
        stamps = [dt.datetime(2026, 1, 1) + dt.timedelta(hours=rng.randrange(72)) for _ in batch]
        table.append(pa.table({"__ingest_ts": stamps, "value": batch}, schema=ARROW))
    before = job.rows_of(table)
    if seed % 3 == 0:
        target, rule = job.Target("acme", whole_tenant=True), ("acme", None, ())
    else:
        refs = PEOPLE["ann"]
        target = job.Target("acme", frozenset(refs), frozenset({"actorRef", "ownerRef"}))
        rule = ("acme", refs, ("actorRef", "ownerRef"))
    gone = {v for v in before if expected_gone(v, *rule)}

    assert job.erase(table, target, dry_run=True) == len(gone)
    assert job.rows_of(table) == before, "a dry run changed the table"
    assert job.erase(table, target, dry_run=False) == len(gone)
    assert job.rows_of(table) == [v for v in before if v not in gone], "the wrong rows went, or a repeat was lost"
    assert job.erase(table, target, dry_run=False) == 0, "a second run found more"

    data = f"{ROOT}/warehouse/default/events_{seed}"
    data = data if os.path.isdir(data) else glob.glob(f"{ROOT}/warehouse/**/events_{seed}", recursive=True)[0]
    lingering = on_disk(data) & gone
    assert lingering == gone, "expected the old files to still hold every erased row"

    # What Cloudflare's snapshot expiry does: keep the newest snapshot, drop files nothing points at.
    table.refresh()
    current = {task.file.file_path.removeprefix("file://") for task in table.scan().plan_files()}
    for path in glob.glob(f"{data}/**/*.parquet", recursive=True):
        if path not in current:
            os.remove(path)
    assert not (on_disk(data) & gone), "an erased row outlived expiry"
    assert job.rows_of(table) == [v for v in before if v not in gone]

    stats["rows"] += len(before)
    stats["erased"] += len(gone)
    stats["still in old files"] += len(lingering)

# A write that collides: another writer commits after the job has looked and before it deletes.
table = catalog.create_table("default.busy", SCHEMA, properties={"write.delete.mode": "copy-on-write"})
mine = json.dumps({"messageId": "0199a3b2-6f1e-7c3d-8a4b-000000000001", "body": {"type": "wide", "tenant": "acme"}})
late = json.dumps({"messageId": "0199a3b2-6f1e-7c3d-8a4b-000000000002", "body": {"type": "wide", "tenant": "acme"}})
keep = json.dumps({"messageId": "0199a3b2-6f1e-7c3d-8a4b-000000000003", "body": {"type": "request"}})
row = lambda value: pa.table({"__ingest_ts": [dt.datetime(2026, 1, 1)], "value": [value]}, schema=ARROW)
table.append(row(mine))
real, writes, looks = job.matching, [late, keep], []


def busy(one, target):
    found = real(one, target)
    looks.append(len(found))
    if writes:
        catalog.load_table("default.busy").append(row(writes.pop(0)))
    return found


job.matching = busy
passes = []
while not passes or passes[-1]:
    passes.append(job.erase(table, job.Target("acme", whole_tenant=True), dry_run=False))
assert sum(passes) == 2, f"the late row was missed: {passes}"
assert len(looks) == len(passes), "a new row was treated as a clash"
job.matching = real
table.refresh()
assert job.rows_of(table) == [keep], "a collision lost or kept the wrong row"
ids = frozenset({"0199a3b2-6f1e-7c3d-8a4b-000000000003"})
assert job.erase(table, job.Messages(ids), dry_run=False) == 1
assert job.rows_of(table) == []

# Compaction rewrites the files after the job has looked. The delete must be refused, then redone.
table.append(row(mine))
table.append(row(keep))
compactions = [1, 1]


def compacted(one, target):
    found = real(one, target)
    if compactions and found:
        compactions.pop()
        other = catalog.load_table("default.busy")
        other.overwrite(other.scan().to_arrow().cast(ARROW))
    return found


job.matching = compacted
assert job.erase(table, job.Target("acme", whole_tenant=True), dry_run=False) == 1, "compaction hid a row"
job.matching = real
table.refresh()
assert not compactions and job.rows_of(table) == [keep], "a clash with compaction lost or kept the wrong row"

for bad in (lambda: job.Messages(frozenset()), lambda: job.Messages(frozenset({"%"}))):
    try:
        bad()
    except ValueError:
        continue
    raise AssertionError("accepted a bad message id")

# Basin refuses a commit when the table has had too many. The job waits and tries again.
waits, refusals, plain = [], [1, 1], type(table).delete


def refused(self, *arguments, **named):
    if refusals:
        refusals.pop()
        raise TooManyRequestsError("too many commits to this table or view")
    return plain(self, *arguments, **named)


type(table).delete, job.time.sleep = refused, waits.append
table.append(row(mine))
assert job.erase(table, job.Target("acme", whole_tenant=True), dry_run=False) == 1
assert waits == [job.WAIT_SECONDS] * 2, f"it did not wait: {waits}"
type(table).delete = plain
table.refresh()
assert job.rows_of(table) == [keep]

# The age limit: exactly the rows that arrived before it, whoever they belong to.
table = catalog.create_table("default.ages", SCHEMA, partition_spec=PartitionSpec(PartitionField(1, 1000, DayTransform(), "day")))
today = dt.datetime(2026, 6, 1, 12)
arrivals = [today - dt.timedelta(days=90, seconds=second) for second in (-86400, -1, 0, 1, 86400)] + [today, today - dt.timedelta(days=400)]
values = [json.dumps({"messageId": f"age{n}", "body": {"type": "wide" if n % 2 else "request", "tenant": TENANTS[n % 3]}}) for n in range(len(arrivals))]
for arrived, value in zip(arrivals, values):
    table.append(pa.table({"__ingest_ts": [arrived], "value": [value]}, schema=ARROW))
limit = job.Older(90)
young = sorted(value for arrived, value in zip(arrivals, values) if arrived >= today - dt.timedelta(days=90))
assert job.expire(table, limit, today, dry_run=True) == len(values) - len(young) == 3
assert len(job.rows_of(table)) == len(values), "counting by age deleted something"
assert job.expire(table, limit, today, dry_run=False) == 3
assert job.rows_of(table) == young, "the age limit took or left the wrong rows"
assert job.expire(table, limit, today, dry_run=False) == 0

# The same from the command line, against the real clock.
now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None, microsecond=0)
table.append(pa.table({"__ingest_ts": [now - dt.timedelta(days=100), now - dt.timedelta(days=80)], "value": [values[0], values[1]]}, schema=ARROW))
before = len(job.rows_of(table))
with contextlib.redirect_stdout(io.StringIO()) as said:
    assert job.run(table, limit, delete=False) == 0
assert json.loads(said.getvalue())["would delete"] >= 1 and len(job.rows_of(table)) == before, "a count by age deleted rows"

# One junk row must not stop a delete, or be deleted by it.
table = catalog.create_table("default.junk", SCHEMA_LOOSE)
ann = PEOPLE["ann"][0]
junk = [None, "", "not json", "[]", "7", '{"body": 7}', '{"body": {"type": "wide", "tenant": ["acme"]}}']
junk += [json.dumps({"messageId": ["m"], "body": {"type": "wide", "tenant": "acme", "actorRef": odd}}) for odd in ([ann], {"a": ann}, None, 7, True)]
good = json.dumps({"messageId": "0199a3b2-6f1e-7c3d-8a4b-000000000004", "body": {"type": "wide", "tenant": "acme", "actorRef": ann}})
table.append(pa.table({"__ingest_ts": [dt.datetime(2026, 1, 1)] * (len(junk) + 1), "value": [*junk, good]}, schema=ARROW_LOOSE))
target = job.Target("acme", frozenset({ann}), frozenset({"actorRef"}))
assert job.explain(table, target)["matching"] == 1
assert job.erase(table, target, dry_run=False) == 1
assert job.explain(table, job.Messages(ids))["matching"] == 0
left = table.scan(selected_fields=("value",)).to_arrow().column("value").to_pylist()
assert sorted(left, key=repr) == sorted(junk, key=repr), "a junk row was lost"

# What an operator can get wrong. Each of these once reported 0 rows, or a whole customer.
table = catalog.create_table("default.mistakes", SCHEMA)
ann, bob = PEOPLE["ann"][0], PEOPLE["bob"][0]
rows = [json.dumps({"messageId": f"m{n}", "body": {"type": "wide", "tenant": "acme", "actorRef": ann}}) for n in range(5)]
rows += [json.dumps({"messageId": "m9", "body": {"type": "wide", "tenant": "other", "ownerRef": bob}})]
table.append(pa.table({"__ingest_ts": [dt.datetime(2026, 1, 1)] * len(rows), "value": rows}, schema=ARROW))
before = job.rows_of(table)


def asked(*arguments):
    """Runs the command as an operator would. Gives its exit code, or what it refused with."""
    options = job.arguments().parse_args(list(arguments))
    said = io.StringIO()
    try:
        with contextlib.redirect_stdout(said), contextlib.redirect_stderr(io.StringIO()):
            code = job.run(table, job.target_from(options), delete=options.delete, unused_ok=options.unused_ok)
    except ValueError as refusal:
        return "refused", str(refusal)
    return code, json.loads(said.getvalue())


person = ("--tenant", "acme", "--ref", ann, "--field", "actorRef")
code, said = asked(*person)
assert code == 0 and said["would delete"] == 5, said
assert said["looked at"] == {"read": 6, "matching": 5, "tenant": 5, "with actorRef": 5}, said
for wrong in (
    ("--tenant", "acme", "--ref", ann + "\n", "--field", "actorRef"),
    ("--tenant", "acme\n", "--ref", ann, "--field", "actorRef"),
    ("--tenant", "acme", "--ref", ann, "--field", "actorRef\n"),
    ("--tenant", "acme"),
    ("--tenant", "acme", "--ref", "", "--field", ""),
    ("--tenant", "acme", "--field", "actorRef"),
    ("--tenant", "acme", "--ref", ann),
    ("--tenant", "acme", "--whole-tenant", "--ref", ann, "--field", "actorRef"),
    ("--tenant", "", "--whole-tenant"),
    ("--older-than-days", "0"),
    ("--older-than-days", "-90"),
    ("--older-than-days", "90", "--tenant", "acme", "--whole-tenant"),
    ("--message", "0199a3b2-6f1e-7c3d-8a4b-000000000001\n"),
    ("--message", "0199a3b2-6f1e-7c3d-8a4b-000000000001", "--tenant", "acme"),
):
    assert asked(*wrong, "--delete")[0] == "refused", f"accepted {wrong}"
code, said = asked("--tenant", "acme", "--ref", ann, "--field", "actorref", "--delete")
assert code == 2 and said["fields"] == ["actorref"], "a misspelt field passed as nothing to delete"
code, said = asked(*person, "--field", "ownerRef", "--delete")
assert code == 2 and said["fields"] == ["ownerRef"], "a field the tenant never uses went unnoticed"
code, said = asked(*person, "--field", "ownerRef", "--unused-ok")
assert code == 0 and said["would delete"] == 5 and said["fields never seen"] == ["ownerRef"], said
code, said = asked("--tenant", "acme", "--ref", bob, "--field", "actorRef")
assert code == 0 and said["would delete"] == 0 and said["looked at"]["with actorRef"] == 5, said
assert job.rows_of(table) == before, "a refused request changed the table"
code, said = asked("--tenant", "acme", "--whole-tenant", "--delete")
assert code == 0 and said["deleted"] == 5 and job.rows_of(table) == before[-1:], said

for bad in (dict(tenant="", whole_tenant=True), dict(tenant="Acme", whole_tenant=True), dict(tenant="acme", refs=frozenset({"account-1"}), fields=frozenset({"actorRef"})), dict(tenant="acme", refs=frozenset(PEOPLE["ann"]))):
    try:
        job.Target(**bad)
    except ValueError:
        continue
    raise AssertionError(f"accepted {bad}")
print(f"{seeds} histories passed:", stats)
shutil.rmtree(ROOT)
