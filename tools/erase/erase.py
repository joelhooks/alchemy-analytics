"""Erase events from an Iceberg table: one person, one departing tenant, or named messages.

The table keeps each event as JSON text in `value`, so Iceberg can't filter on what's inside. This
reads the rows, decides in Python, and deletes by exact text. Iceberg then rewrites each file that
held one. The old files stay until their snapshots expire.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, TooManyRequestsError, ValidationException
from pyiceberg.expressions import In, LessThan
from pyiceberg.table import Table

REF = re.compile(r"r[1-9][0-9]{0,3}_[0-9a-f]{32}")
TENANT = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}")
MESSAGE = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
FIELD = re.compile(r"[a-z][A-Za-z0-9]{0,63}")
ISOLATION = "write.delete.isolation-level"
ATTEMPTS = 6
MIN_AGE_DAYS = 7
WAIT_SECONDS = 20


@dataclass(frozen=True)
class Older:
    """Every row, of any kind and any tenant, that arrived more than this many days ago."""

    days: int

    def __post_init__(self) -> None:
        if self.days < MIN_AGE_DAYS:
            raise ValueError(f"an age limit is at least {MIN_AGE_DAYS} days")

    def before(self, now: dt.datetime) -> dt.datetime:
        return (now - dt.timedelta(days=self.days)).replace(microsecond=0)


def one_of(value: object, wanted: frozenset[str]) -> bool:
    """Whether a value from a row is one of these. A junk row can hold a list here, which is no match."""
    return isinstance(value, str) and value in wanted


@dataclass(frozen=True)
class Target:
    """Whose rows go: one person at a tenant, or, only when asked by name, the whole tenant."""

    tenant: str
    refs: frozenset[str] = frozenset()
    fields: frozenset[str] = frozenset()
    whole_tenant: bool = False

    def __post_init__(self) -> None:
        # `fullmatch`, because `$` also accepts a newline at the end, and that would match no row.
        if not TENANT.fullmatch(self.tenant):
            raise ValueError("tenant is not a tenant id")
        if not all(REF.fullmatch(ref) for ref in self.refs):
            raise ValueError("a ref is not a ref")
        if not all(FIELD.fullmatch(field) for field in self.fields):
            raise ValueError("a field is not a field name")
        if self.whole_tenant and (self.refs or self.fields):
            raise ValueError("a whole tenant has no refs or fields: ask for one or the other")
        if not self.whole_tenant and not (self.refs and self.fields):
            raise ValueError("give refs and the fields to look in, or ask for the whole tenant by name")

    def body_of(self, value: str) -> dict | None:
        """The event's body, when it is one of this tenant's."""
        try:
            body = json.loads(value).get("body")
        except (AttributeError, ValueError):
            return None
        ours = isinstance(body, dict) and body.get("type") == "wide" and body.get("tenant") == self.tenant
        return body if ours else None

    def holds(self, value: str) -> bool:
        body = self.body_of(value)
        if body is None:
            return False
        return self.whole_tenant or any(one_of(body.get(field), self.refs) for field in self.fields)


@dataclass(frozen=True)
class Messages:
    """Rows picked out by id, of any kind. For a value that should never have been stored."""

    ids: frozenset[str]

    def __post_init__(self) -> None:
        if not self.ids or not all(MESSAGE.fullmatch(one) for one in self.ids):
            raise ValueError("give message ids")

    def holds(self, value: str) -> bool:
        try:
            return one_of(json.loads(value).get("messageId"), self.ids)
        except (AttributeError, ValueError):
            return False


def matching(table: Table, target: Target | Messages) -> list[str]:
    values: set[str] = set()
    for batch in table.scan(selected_fields=("value",)).to_arrow_batch_reader():
        values.update(v for v in batch.column("value").to_pylist() if v is not None and target.holds(v))
    return sorted(values)


def explain(table: Table, target: Target | Messages) -> dict:
    """What was looked at, so that finding nothing can be told from looking in the wrong place."""
    table.refresh()
    seen = {"read": 0, "matching": 0}
    if isinstance(target, Target):
        seen |= {"tenant": 0} | {f"with {field}": 0 for field in sorted(target.fields)}
    for batch in table.scan(selected_fields=("value",)).to_arrow_batch_reader():
        for value in batch.column("value").to_pylist():
            seen["read"] += 1
            if value is None:
                continue
            seen["matching"] += target.holds(value)
            body = target.body_of(value) if isinstance(target, Target) else None
            if body is not None:
                seen["tenant"] += 1
                for field in target.fields:
                    seen[f"with {field}"] += field in body
    return seen


def never_seen(target: Target | Messages, seen: dict) -> list[str]:
    """Fields that no row of the tenant has. Most likely a typing mistake."""
    return [field for field in sorted(getattr(target, "fields", ())) if seen[f"with {field}"] == 0]


def patiently(commit: Callable[[], None]) -> None:
    """Runs one commit, and waits when Basin says the table has had too many. It allows about 26 in 80 seconds."""
    for attempt in range(ATTEMPTS):
        try:
            commit()
            return
        except TooManyRequestsError:
            if attempt == ATTEMPTS - 1:
                raise
            time.sleep(WAIT_SECONDS)


def starting_over(table: Table, attempt: Callable[[], int]) -> int:
    """Runs a delete, and again from a fresh look when compaction got in first and Iceberg refused it."""
    for _ in range(ATTEMPTS):
        table.refresh()
        try:
            return attempt()
        except (CommitFailedException, ValidationException):
            continue
    raise RuntimeError("other writers kept getting in first; nothing is half-deleted, so run it again")


def allow_other_writers(table: Table) -> None:
    """Lets a delete commit while new rows arrive. The default treats every new row as a clash."""
    if table.properties.get(ISOLATION) != "snapshot":
        patiently(lambda: table.transaction().set_properties({ISOLATION: "snapshot"}).commit_transaction())


def erase(table: Table, target: Target | Messages, *, dry_run: bool) -> int:
    """One pass: deletes every matching row it can see, and returns how many distinct ones.

    A row that arrives during the pass is left for the next one, so run it again until it returns 0.
    Compaction rewrites files too. When that gets in first, Iceberg refuses the delete whole, and
    this looks again and starts over.
    """
    table.refresh()
    if dry_run:
        return len(matching(table, target))
    allow_other_writers(table)

    def attempt() -> int:
        values = matching(table, target)
        if values:
            patiently(lambda: table.delete(In("value", values)))
        return len(values)

    return starting_over(table, attempt)


def rows_of(table: Table) -> list[str]:
    arrow: pa.Table = table.scan(selected_fields=("value",)).to_arrow()
    return sorted(arrow.column("value").to_pylist())


def expire(table: Table, limit: Older, now: dt.datetime, *, dry_run: bool) -> int:
    """Deletes rows past the age limit. Arrival time is a column, so Iceberg finds them by itself."""
    old = LessThan("__ingest_ts", limit.before(now).isoformat())
    table.refresh()
    if dry_run:
        return table.scan(row_filter=old).count()
    allow_other_writers(table)

    def attempt() -> int:
        count = table.scan(row_filter=old).count()
        if count:
            patiently(lambda: table.delete(old))
        return count

    return starting_over(table, attempt)


def target_from(options: argparse.Namespace) -> Target | Messages | Older:
    if options.older_than_days is not None:
        if options.message or options.tenant or options.ref or options.field or options.whole_tenant:
            raise ValueError("an age limit covers every row: give it alone")
        return Older(options.older_than_days)
    if options.message:
        if options.tenant or options.ref or options.field or options.whole_tenant:
            raise ValueError("give message ids alone, or a tenant")
        return Messages(frozenset(options.message))
    return Target(options.tenant or "", frozenset(options.ref), frozenset(options.field), options.whole_tenant)


def run(table: Table, target: Target | Messages | Older, *, delete: bool, unused_ok: bool = False) -> int:
    """Prints what was looked at and what went. Returns the exit code."""
    if isinstance(target, Older):
        now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
        found = expire(table, target, now, dry_run=not delete)
        print(json.dumps({"deleted" if delete else "would delete": found, "arrived before": target.before(now).isoformat()}))
        return 0
    seen = explain(table, target)
    missing = never_seen(target, seen)
    if missing and not unused_ok:
        print(json.dumps({"error": "no row of this tenant has these fields", "fields": missing, "looked at": seen}))
        print("Nothing was deleted. Check the names. If they are right, this tenant never used those fields, or the rows that did are gone: add --unused-ok.", file=sys.stderr)
        return 2
    found = erase(table, target, dry_run=not delete)
    print(json.dumps({"deleted" if delete else "would delete": found, "looked at": seen, "fields never seen": missing}))
    return 0


def arguments() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Count matching rows. Deletes them only with --delete.")
    parser.add_argument("--table", default="default.events_raw")
    parser.add_argument("--tenant", help="whose rows")
    parser.add_argument("--whole-tenant", action="store_true", help="every wide event the tenant has")
    parser.add_argument("--ref", action="append", default=[], help="one of the person's refs; repeat for each")
    parser.add_argument("--field", action="append", default=[], help="a person field to look in; repeat for each")
    parser.add_argument("--unused-ok", action="store_true", help="carry on when no row of the tenant has one of the fields")
    parser.add_argument("--older-than-days", type=int, help="every row of any kind that arrived longer ago; at least 7")
    parser.add_argument("--message", action="append", default=[], help="a message id, for a row of any kind")
    parser.add_argument("--delete", action="store_true", help="really delete")
    return parser


def main() -> None:
    parser = arguments()
    options = parser.parse_args()
    try:
        target = target_from(options)
    except ValueError as refusal:
        parser.error(str(refusal))

    if isinstance(target, Older):
        import daily

        try:
            daily.right_clock(os.environ["BASIN_CATALOG_URI"], dt.datetime.now(dt.timezone.utc))
        except daily.Problem as problem:
            parser.exit(1, f"{problem}\n")

    from pyiceberg.catalog.rest import RestCatalog

    catalog = RestCatalog(
        "basin",
        uri=os.environ["BASIN_CATALOG_URI"],
        warehouse=os.environ["BASIN_WAREHOUSE"],
        token=os.environ["BASIN_CATALOG_TOKEN"],
    )
    sys.exit(run(catalog.load_table(options.table), target, delete=options.delete, unused_ok=options.unused_ok))


if __name__ == "__main__":
    main()
