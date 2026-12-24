"""Erase events from an Iceberg table: one person, one departing tenant, or named messages.

The table keeps each event as JSON text in `value`, so Iceberg can't filter on what's inside. This
reads the rows, decides in Python, and deletes by exact text. Iceberg then rewrites each file that
held one. The old files stay until their snapshots expire.
"""
from __future__ import annotations

import argparse
import json
import os
import re
from dataclasses import dataclass

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import In
from pyiceberg.table import Table

REF = re.compile(r"^r[1-9]\d{0,3}_[0-9a-f]{32}$")
TENANT = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")
MESSAGE = re.compile(r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
ISOLATION = "write.delete.isolation-level"
ATTEMPTS = 6


@dataclass(frozen=True)
class Target:
    """Whose rows go. With refs, one person at that tenant. Without, the whole tenant."""

    tenant: str
    refs: frozenset[str] = frozenset()
    fields: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if not TENANT.match(self.tenant):
            raise ValueError("tenant is not a tenant id")
        if not all(REF.match(ref) for ref in self.refs):
            raise ValueError("a ref is not a ref")
        if bool(self.refs) != bool(self.fields):
            raise ValueError("give refs and the fields to look in, or neither")

    def holds(self, value: str) -> bool:
        try:
            body = json.loads(value).get("body")
        except (AttributeError, ValueError):
            return False
        if not isinstance(body, dict) or body.get("type") != "wide" or body.get("tenant") != self.tenant:
            return False
        return not self.refs or any(body.get(field) in self.refs for field in self.fields)


@dataclass(frozen=True)
class Messages:
    """Rows picked out by id, of any kind. For a value that should never have been stored."""

    ids: frozenset[str]

    def __post_init__(self) -> None:
        if not self.ids or not all(MESSAGE.match(one) for one in self.ids):
            raise ValueError("give message ids")

    def holds(self, value: str) -> bool:
        try:
            return json.loads(value).get("messageId") in self.ids
        except (AttributeError, ValueError):
            return False


def matching(table: Table, target: Target | Messages) -> list[str]:
    values: set[str] = set()
    for batch in table.scan(selected_fields=("value",)).to_arrow_batch_reader():
        values.update(v for v in batch.column("value").to_pylist() if v is not None and target.holds(v))
    return sorted(values)


def allow_other_writers(table: Table) -> None:
    """Lets a delete commit while new rows arrive. The default treats every new row as a clash."""
    if table.properties.get(ISOLATION) != "snapshot":
        with table.transaction() as change:
            change.set_properties({ISOLATION: "snapshot"})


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
    for _ in range(ATTEMPTS):
        table.refresh()
        values = matching(table, target)
        if not values:
            return 0
        try:
            table.delete(In("value", values))
        except (CommitFailedException, ValidationException):
            continue
        return len(values)
    raise RuntimeError("other writers kept getting in first; nothing is half-deleted, so run it again")


def rows_of(table: Table) -> list[str]:
    arrow: pa.Table = table.scan(selected_fields=("value",)).to_arrow()
    return sorted(arrow.column("value").to_pylist())


def target_from(options: argparse.Namespace) -> Target | Messages:
    if options.message:
        if options.tenant or options.ref or options.field:
            raise ValueError("give message ids alone, or a tenant")
        return Messages(frozenset(options.message))
    return Target(options.tenant or "", frozenset(options.ref), frozenset(options.field))


def main() -> None:
    parser = argparse.ArgumentParser(description="Count matching rows. Deletes them only with --delete.")
    parser.add_argument("--table", default="default.events_raw")
    parser.add_argument("--tenant", help="whose rows; alone, it means every one of them")
    parser.add_argument("--ref", action="append", default=[], help="one of the person's refs; repeat for each")
    parser.add_argument("--field", action="append", default=[], help="a person field to look in; repeat for each")
    parser.add_argument("--message", action="append", default=[], help="a message id, for a row of any kind")
    parser.add_argument("--delete", action="store_true", help="really delete")
    options = parser.parse_args()
    target = target_from(options)

    from pyiceberg.catalog.rest import RestCatalog

    catalog = RestCatalog(
        "basin",
        uri=os.environ["BASIN_CATALOG_URI"],
        warehouse=os.environ["BASIN_WAREHOUSE"],
        token=os.environ["BASIN_CATALOG_TOKEN"],
    )
    found = erase(catalog.load_table(options.table), target, dry_run=not options.delete)
    print(json.dumps({"deleted" if options.delete else "would delete": found}))


if __name__ == "__main__":
    main()
